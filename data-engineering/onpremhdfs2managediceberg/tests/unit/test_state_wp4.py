"""WP4 pure logic: event schemas (§7.1), derived state (v_cycle_state / v_watermark / v_verified), partition state for
hive-partition (HWM after VALIDATED, backfill never moves it), ddl_events adapter (DDL-12), lease protocol on a fake
atomic FS (OPS-03, L-9 logic), maintenance statements, mirror DDL, run context (AUD-02)."""
import json
import threading
from dataclasses import asdict

import pytest

from h2mi.state import events as ev
from h2mi.state import maintain, uc_mirror
from h2mi.state.leases_hdfs import LeaseLost, LeaseManager, MemoryLeaseFS
from h2mi.state.store import MemoryBackend, StateStore, StoreDdlEventLog, StoreInventorySink, StorePartitionState
from h2mi.util.errors import ConfigError, LeaseHeldError


def test_event_rows_are_complete_and_checked():
    r = ev.event("cycle_events", "run1", table_id="DB.T", cycle_id="3", status="STARTED", partitions=["dt=1"])
    assert set(r) == set(ev.columns("cycle_events")) and r["table_id"] == "db.t" and r["cycle_id"] == 3
    assert r["event_id"] and r["event_ts"].endswith("+00:00")
    with pytest.raises(ValueError, match="unknown columns"):
        ev.event("cycle_events", "r", table_id="t", cycle_id=1, status="STARTED", nope=1)
    with pytest.raises(ValueError, match="cycle status"):
        ev.event("cycle_events", "r", table_id="t", cycle_id=1, status="DONE")
    assert "PARTITIONED BY (days(event_ts))" in ev.onprem_ddl("cycle_events")
    assert ev.mirror_ddl("run_events", "c").startswith("CREATE TABLE IF NOT EXISTS c.h2mi_ctl.run_events (")


def test_schemas_cover_the_producers():
    from h2mi.ddl.apply import DdlEvent
    from h2mi.inventory.inventory import InventoryRecord

    inv = set(InventoryRecord.__dataclass_fields__)
    assert inv == set(ev.columns("inventory_snapshots"))
    assert set(DdlEvent.__dataclass_fields__) == set(ev.columns("ddl_events"))


def _cycle(store, cid, *statuses, **kw):
    for s in statuses:
        store.cycle_event("db.t", cid, s, **kw)


def test_watermark_includes_verified_and_skips_failed_restored_backfill():
    store = StateStore(MemoryBackend(), "r1")
    _cycle(store, 1, "PLANNED", "STARTED", "COMMITTED", "VALIDATED", "VERIFIED", to_wm="100", target_version=10)
    _cycle(store, 2, "PLANNED", "STARTED", "COMMITTED", "VALIDATED", to_wm="200", target_version=11)
    _cycle(store, 3, "PLANNED", "STARTED", "FAILED", to_wm="300")
    _cycle(store, 4, "PLANNED", "STARTED", "COMMITTED", "VALIDATED", kind="BACKFILL", to_wm="backfill")
    wm = store.watermark("db.t")
    assert (wm.cycle_id, wm.to_wm, wm.target_version) == (2, "200", 11)
    assert store.restore_point("db.t").cycle_id == 1 and store.next_cycle_id("DB.T") == 5
    store.cycle_event("db.t", 2, "RESTORED")
    assert store.watermark("db.t").cycle_id == 1                      # a restored cycle no longer counts
    states = store.cycles("db.t")
    assert states[3].status == "FAILED" and states[1].to_wm == "100"


def test_buffer_flush_and_dedupe():
    b = MemoryBackend()
    store = StateStore(b, "r1")
    row = store.append("run_events", command="sync", status="STARTED")
    assert store.rows("run_events")[0]["event_id"] == row["event_id"] and b.read("run_events") == []
    assert store.flush() == {"run_events": 1} and len(store.rows("run_events")) == 1
    b.persist("run_events", [row])                                     # a replayed duplicate
    assert b.flush() == {"run_events": 0}


def test_partition_state_counts_only_validated_cycles():
    from h2mi.sync.hive_partition import PartitionStatus

    store = StateStore(MemoryBackend(), "r1")
    ps = StorePartitionState(store)

    def part(k, reason="new"):
        return PartitionStatus(k, None, [], 1, 10, 100, f"d-{k}", reason=reason)

    ps.record("db.t", 1, [part("dt=2026-10-01"), part("dt=2026-10-02")])
    store.cycle_event("db.t", 1, "COMMITTED")
    assert ps.synced("db.t") == {} and ps.hwm("db.t") is None          # not VALIDATED yet
    store.cycle_event("db.t", 1, "VALIDATED")
    assert set(ps.synced("db.t")) == {"dt=2026-10-01", "dt=2026-10-02"} and ps.hwm("db.t") == "dt=2026-10-02"
    ps.record("db.t", 2, [part("dt=2026-10-09", reason="backfill")])
    store.cycle_event("db.t", 2, "VALIDATED", kind="BACKFILL")
    assert ps.hwm("db.t") == "dt=2026-10-02" and "dt=2026-10-09" in ps.synced("db.t")
    ps.record_dropped("db.t", 3, ["dt=2026-10-01"])
    assert "dt=2026-10-01" not in ps.synced("db.t")


def test_ddl_log_and_inventory_sink_adapters():
    from h2mi.ddl.apply import DdlEvent
    from h2mi.inventory.inventory import InventoryRecord, TableInventory

    store = StateStore(MemoryBackend(), "r1")
    log = StoreDdlEventLog(store)
    log.append(DdlEvent("e1", "2026-11-30T00:00:00+00:00", "r1", "db.t", "c.s.t", "GRANT", "h1", "APPLIED"))
    log.append(DdlEvent("e2", "2026-11-30T00:00:01+00:00", "r1", "db.t", "c.s.t", "TAG", "h2", "FAILED"))
    assert log.applied("db.t") == {"h1"}
    assert store.rows("ddl_events")[0]["event_id"] == "e1"
    StoreInventorySink(store).write(TableInventory(InventoryRecord("e9", "2026-11-30T00:00:00+00:00", "r1", "db.t",
                                                                   "EXTERNAL", "EXTERNAL_TABLE", partition_keys=["dt"])))
    assert store.rows("inventory_snapshots", "db.t")[0]["partition_keys"] == ["dt"]


# ------------------------------------------------------------------------------------------------ leases
class Clock:
    def __init__(self, t=1_000_000):
        self.t = t

    def __call__(self):
        return self.t


def test_lease_acquire_held_release():
    clk = Clock()
    fs = MemoryLeaseFS(clk)
    a, b = LeaseManager(fs, "/r", "A", clock=clk), LeaseManager(fs, "/r", "B", clock=clk)
    la = a.acquire("db.t")
    with pytest.raises(LeaseHeldError, match="held by run A"):
        b.acquire("db.t")
    a.fence(la)
    a.heartbeat(la)
    a.release(la)
    b.fence(b.acquire("db.t"))
    assert json.loads(fs.read(a.path("db.t")))["run_id"] == "B"


def test_stale_takeover_and_the_late_owner_cannot_commit():
    clk = Clock()
    fs = MemoryLeaseFS(clk)
    a = LeaseManager(fs, "/r", "A", ttl_s=60, grace_s=10, clock=clk)
    b = LeaseManager(fs, "/r", "B", ttl_s=60, grace_s=10, clock=clk)
    la = a.acquire("db.t")
    clk.t += 65_000
    with pytest.raises(LeaseHeldError):                                # within ttl + grace: still A's
        b.acquire("db.t")
    clk.t += 10_000
    lb = b.acquire("db.t")                                             # stale: B takes over
    with pytest.raises(LeaseLost):
        a.fence(la)                                                    # A wakes up: must not commit
    with pytest.raises(LeaseLost):
        a.heartbeat(la)
    b.fence(lb)
    a.release(la)                                                      # not ours: no-op
    b.fence(lb)


def test_heartbeat_keeps_the_lease_alive():
    clk = Clock()
    fs = MemoryLeaseFS(clk)
    a = LeaseManager(fs, "/r", "A", ttl_s=60, grace_s=0, clock=clk)
    b = LeaseManager(fs, "/r", "B", ttl_s=60, grace_s=0, clock=clk)
    la = a.acquire("db.t")
    for _ in range(5):
        clk.t += 30_000
        a.heartbeat(la)
        with pytest.raises(LeaseHeldError):
            b.acquire("db.t")


def test_contention_exactly_one_winner():
    clk = Clock()
    fs = MemoryLeaseFS(clk)
    mgrs = [LeaseManager(fs, "/r", f"R{i}", clock=clk) for i in range(16)]
    wins, errs = [], []
    barrier = threading.Barrier(len(mgrs))

    def go(m):
        barrier.wait()
        try:
            wins.append(m.acquire("db.t"))
        except LeaseHeldError as e:
            errs.append(e)

    ts = [threading.Thread(target=go, args=(m,)) for m in mgrs]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert len(wins) == 1 and len(errs) == 15


def test_contended_stale_takeover_exactly_one_winner():
    clk = Clock()
    fs = MemoryLeaseFS(clk)
    LeaseManager(fs, "/r", "DEAD", ttl_s=1, grace_s=0, clock=clk).acquire("db.t")
    clk.t += 10_000
    mgrs = [LeaseManager(fs, "/r", f"R{i}", ttl_s=1, grace_s=0, clock=clk) for i in range(16)]
    wins, barrier = [], threading.Barrier(len(mgrs))

    def go(m):
        barrier.wait()
        try:
            wins.append(m.acquire("db.t"))
        except LeaseHeldError:
            pass

    ts = [threading.Thread(target=go, args=(m,)) for m in mgrs]
    [t.start() for t in ts]
    [t.join() for t in ts]
    owner = json.loads(fs.read(mgrs[0].path("db.t")))["run_id"]
    assert [w.run_id for w in wins] == [owner]                        # one winner, and it is the lock's owner
    assert not [p for p in fs.files if ".stale." in p]


# ------------------------------------------------------------------------------------------------ misc
def test_maintain_and_mirror_statements():
    from datetime import datetime, timezone

    st = maintain.statements(now=datetime(2026, 11, 30, tzinfo=timezone.utc), tables=["cycle_events"])
    assert st[0] == "CALL hms.system.rewrite_data_files(table => 'h2mi_ctl.cycle_events')"
    assert "older_than => TIMESTAMP '2026-11-23 00:00:00', retain_last => 50" in st[2]
    with pytest.raises(ConfigError):
        maintain.statements(orphan_days=1)
    assert maintain.run(None, st, dry_run=True)[0][1] == "DRY_RUN"
    ms = uc_mirror.mirror_statements("<uc_catalog>")
    assert len(ms) == len(ev.TABLES) + 5 and ms[-1].startswith("CREATE OR REPLACE VIEW <uc_catalog>.h2mi_ctl.v_table_runs")
    g = uc_mirror.mirror_statements("<uc_catalog>", sync_sps=["<sp>"])
    assert "GRANT SELECT, MODIFY ON TABLE <uc_catalog>.h2mi_ctl.cycle_events TO `<sp>`" in g        # AUD-08
    assert "IN ('VALIDATED', 'VERIFIED')" in [m for m in ms if ".v_watermark AS" in m][0]


def test_run_context_without_spark():
    from h2mi.audit.run_context import capture

    ctx = capture("sync", config_hash="abc", sync_sp="<sp>", environ={"RUN_ID": "sched-42"}, run_id="r-1")
    row = ctx.event("STARTED")
    assert row["run_id"] == "r-1" and row["scheduler_run_id"] == "sched-42" and row["command"] == "sync"
    assert row["host"] and row["status"] == "STARTED" and set(row) == set(ev.columns("run_events"))
    assert "secret" not in json.dumps(asdict(ctx)).lower()


# ------------------------------------------------------------------------------------------------ review regressions
def _ev(cid, status, ts, run="r1", **kw):
    r = ev.event("cycle_events", run, table_id="db.t", cycle_id=cid, status=status, **kw)
    r["event_ts"] = ts
    return r


def test_status_is_monotone_not_latest_timestamp():
    """Review #11: an async FAILED from a host whose clock lags must still win over VALIDATED."""
    from h2mi.state.store import cycle_states

    st = cycle_states([_ev(1, "PLANNED", "2026-11-30T10:00:00+00:00"), _ev(1, "VALIDATED", "2026-11-30T10:05:00+00:00"),
                       _ev(1, "FAILED", "2026-11-30T10:04:00+00:00")])
    assert st[1].status == "FAILED"


def test_null_fields_take_the_first_non_null():
    from h2mi.state.store import cycle_states

    st = cycle_states([_ev(1, "PLANNED", "2026-11-30T10:00:00+00:00"),
                       _ev(1, "STARTED", "2026-11-30T10:01:00+00:00", to_wm="77", batch_id="b")])
    assert (st[1].to_wm, st[1].batch_id) == ("77", "b")


def test_restore_voids_every_later_cycle():
    """Review #10: 1 VERIFIED, 2 VALIDATED, 3 VALIDATED; 2's async L2 fails; RESTORE to 1 -> watermark is 1."""
    from h2mi.state.store import cycle_states, watermark

    rows = [_ev(1, "VERIFIED", "2026-11-30T01:00:00+00:00", to_wm="10"),
            _ev(2, "VALIDATED", "2026-11-30T02:00:00+00:00", to_wm="20"),
            _ev(3, "VALIDATED", "2026-11-30T03:00:00+00:00", to_wm="30"),
            _ev(2, "FAILED", "2026-11-30T03:30:00+00:00"), _ev(2, "RESTORED", "2026-11-30T03:40:00+00:00")]
    st = cycle_states(rows)
    assert st[3].voided and watermark(st).to_wm == "10"
    st2 = cycle_states(rows + [_ev(4, "VALIDATED", "2026-11-30T04:00:00+00:00", to_wm="40")])
    assert watermark(st2).to_wm == "40"                               # cycles after the restore count again


def test_two_runs_planning_one_cycle_is_blocked():
    from h2mi.state.store import cycle_states
    from h2mi.util.errors import BlockedError

    with pytest.raises(BlockedError, match="replay"):
        cycle_states([_ev(5, "PLANNED", "2026-11-30T01:00:00+00:00", run="crashed"),
                       _ev(5, "PLANNED", "2026-11-30T02:00:00+00:00", run="next")])


def test_backfill_of_the_hwm_partition_keeps_the_hwm():
    from h2mi.sync.hive_partition import PartitionStatus

    store = StateStore(MemoryBackend(), "r1")
    ps = StorePartitionState(store)
    mk = lambda k, reason: PartitionStatus(k, None, [], 1, 10, 1, f"d-{k}-{reason}", reason=reason)  # noqa: E731
    ps.record("db.t", 1, [mk("dt=1", "new"), mk("dt=2", "new")])
    store.cycle_event("db.t", 1, "VALIDATED")
    ps.record("db.t", 2, [mk("dt=2", "backfill")])
    store.cycle_event("db.t", 2, "VALIDATED", kind="BACKFILL")
    assert ps.hwm("db.t") == "dt=2" and ps.synced("db.t")["dt=2"].digest == "d-dt=2-backfill"


def test_takeover_race_leaves_no_stale_file():
    """Review #9: B renames A's fresh lock away, C re-creates it in the gap; B must not strand a .stale file."""
    clk = Clock()
    fs = MemoryLeaseFS(clk)
    mgr = LeaseManager(fs, "/r", "B", ttl_s=1, grace_s=0, clock=clk)
    path = mgr.path("db.t")
    fs.files[path] = (json.dumps({"run_id": "OLD", "token": "t-old"}), 0)          # stale lease B read earlier
    clk.t = 10_000
    real_rename = fs.rename

    def racing_rename(src, dst):
        ok = real_rename(src, dst)
        if ok and ".stale." in dst:                     # between B's rename and its check, A and C interleave
            fs.files[dst] = (json.dumps({"run_id": "A", "token": "t-a"}), clk.t)
            fs.files[path] = (json.dumps({"run_id": "C", "token": "t-c"}), clk.t)
        return ok

    fs.rename = racing_rename
    with pytest.raises(LeaseHeldError):
        mgr.acquire("db.t")
    assert json.loads(fs.read(path))["run_id"] == "C" and not [p for p in fs.files if ".stale." in p]


def test_lease_keeper_heartbeats_and_reports_loss():
    import time as _time

    clk = Clock()
    fs = MemoryLeaseFS(clk)
    a = LeaseManager(fs, "/r", "A", ttl_s=60, clock=clk)
    beats = []
    from h2mi.state.leases_hdfs import LeaseKeeper

    lease = a.acquire("db.t")
    with LeaseKeeper(a, lease, interval_s=0.01, on_beat=lambda: beats.append(1)) as k:
        _time.sleep(0.1)
        assert beats and k.lost is None
        k.fence()
        fs.files[lease.path] = (json.dumps({"run_id": "X", "token": "other"}), clk.t)  # taken over
        _time.sleep(0.1)
        with pytest.raises(LeaseLost):
            k.fence()


def test_local_spool_temp_files_are_hidden(tmp_path):
    from h2mi.state.iceberg_hms_store import LocalSpoolFS

    fs = LocalSpoolFS()
    fs.write(str(tmp_path / "seg" / "t" / "a.jsonl"), "{}\n")
    assert sorted(p.name for p in (tmp_path / "seg" / "t").iterdir()) == ["a.jsonl"]
    fs.touch(str(tmp_path / "run" / "_alive"))
    assert fs.newest_mtime_ms(str(tmp_path / "run")) > 0
