"""WP3 pure logic: hive-partition planning (INC-05/06/07, INC-18 rungs), iceberg range splitting (INC-02, INI-02),
file matching for append_files, batch plans + tags (AUD-03), waves (INI-05, INI-09), D12 over sync/ and engines/."""
import json
import pathlib

import pytest

from h2mi.engines.base import BatchPlan
from h2mi.inventory.hdfs import FileStat
from h2mi.inventory.iceberg_meta import parse_snapshots
from h2mi.sync import hive_partition as hp
from h2mi.sync import iceberg_append as ia
from h2mi.util.errors import BlockedError, SourceSnapshotExpired

ROOT = pathlib.Path(__file__).resolve().parents[2]


def f(name, size, mtime):
    return FileStat(f"hdfs://nn/w/t/{name}", size, mtime)


def listing(**parts):
    return {k.replace("_", "-").replace("dt-", "dt="): (f"hdfs://nn/w/t/{k}", v) for k, v in parts.items()}


L0 = {"dt=2026-10-01": ("hdfs://nn/w/t/dt=2026-10-01", [f("dt=2026-10-01/a", 10, 100)]),
      "dt=2026-10-02": ("hdfs://nn/w/t/dt=2026-10-02", [f("dt=2026-10-02/a", 20, 200), f("dt=2026-10-02/b", 5, 210)]),
      "dt=2026-10-03": ("hdfs://nn/w/t/dt=2026-10-03", [f("dt=2026-10-03/a", 30, 300)])}


def plan(listing_, state, **kw):
    kw.setdefault("lookback", 7)
    kw.setdefault("target_bytes", 1000)
    kw.setdefault("target_partitioned_by", ["dt"])
    return hp.plan_cycle("db.t", ["dt"], listing_, state, **kw)


def test_historical_then_noop_then_backlog():
    st = hp.MemoryPartitionState()
    p = plan(L0, st)
    assert [m for m, _ in p.batches] == ["partition_replace"] and len(p.pending) == 3 and p.new_hwm == "dt=2026-10-03"
    st.mark_synced("db.t", p.pending)
    assert plan(L0, st).pending == [] and plan(L0, st).unchanged == 3
    backlog = dict(L0, **{f"dt=2026-10-0{i}": (f"hdfs://nn/w/t/dt=2026-10-0{i}", [f(f"dt=2026-10-0{i}/a", 1, 400 + i)])
                          for i in (4, 5, 6)})
    p2 = plan(backlog, st)
    assert [x.partition_key for x in p2.pending] == ["dt=2026-10-04", "dt=2026-10-05", "dt=2026-10-06"]
    assert {x.reason for x in p2.pending} == {"new"} and p2.new_hwm == "dt=2026-10-06"


def test_late_file_is_append_files_and_rewrite_is_replace():
    st = hp.MemoryPartitionState()
    st.mark_synced("db.t", plan(L0, st).pending)
    late = dict(L0)
    late["dt=2026-10-02"] = (L0["dt=2026-10-02"][0], L0["dt=2026-10-02"][1] + [f("dt=2026-10-02/c", 7, 500)])
    p = plan(late, st)
    [(method, [part])] = p.batches
    assert method == "append_files" and part.reason == "late" and [x.path for x in part.new_files] == [
        "hdfs://nn/w/t/dt=2026-10-02/c"] and part.bytes_to_send == 7
    rewritten = dict(L0)
    rewritten["dt=2026-10-01"] = (L0["dt=2026-10-01"][0], [f("dt=2026-10-01/z", 11, 600)])       # INSERT OVERWRITE
    assert [m for m, _ in plan(rewritten, st).batches] == ["partition_replace"]
    touched = dict(L0)
    touched["dt=2026-10-02"] = (L0["dt=2026-10-02"][0], [f("dt=2026-10-02/a", 20, 200), f("dt=2026-10-02/c", 7, 500)])
    assert [m for m, _ in plan(touched, st).batches] == ["partition_replace"]     # b vanished: not append-only


def test_lookback_window_and_backfill_and_drops():
    st = hp.MemoryPartitionState()
    st.mark_synced("db.t", plan(L0, st).pending)
    late_old = dict(L0)
    late_old["dt=2026-10-01"] = (L0["dt=2026-10-01"][0], L0["dt=2026-10-01"][1] + [f("dt=2026-10-01/n", 1, 900)])
    assert plan(late_old, st, lookback=2).pending == []                         # outside the window
    assert len(plan(late_old, st, lookback=3).pending) == 1
    b = plan(L0, st, backfill=["dt=2026-10-01"])
    assert [(m, [x.reason for x in ps]) for m, ps in b.batches] == [("partition_replace", ["backfill"])]
    with pytest.raises(BlockedError, match="not in the source"):
        plan(L0, st, backfill=["dt=2099-01-01"])
    gone = {k: v for k, v in L0.items() if k != "dt=2026-10-02"}
    assert plan(gone, st).dropped == ["dt=2026-10-02"]
    emptied = dict(L0)
    emptied["dt=2026-10-03"] = (L0["dt=2026-10-03"][0], [])
    e = plan(emptied, st)                                               # source partition now has no rows: clear it
    assert [(m, [x.partition_key for x in ps]) for m, ps in e.batches] == [("partition_replace", ["dt=2026-10-03"])]
    assert e.dropped == []


def test_layout_guard_unpartitioned_and_batching():
    with pytest.raises(BlockedError, match="PARTITIONED BY the Hive keys"):
        plan(L0, hp.MemoryPartitionState(), target_partitioned_by=["other"])
    st = hp.MemoryPartitionState()
    one = {hp.ALL: ("hdfs://nn/w/u", [f("u/a", 10, 1)])}
    p = hp.plan_cycle("db.u", [], one, st, lookback=7, target_bytes=100)
    assert [m for m, _ in p.batches] == ["table_replace"]
    st.mark_synced("db.u", p.pending)
    assert hp.plan_cycle("db.u", [], one, st, lookback=7, target_bytes=100).pending == []
    many = plan(L0, hp.MemoryPartitionState(), target_bytes=35)        # 30 | 25 + 10
    assert len(many.batches) == 2 and all(sum(p.bytes_to_send for p in ps) <= 35 for _, ps in many.batches)


def test_partition_predicate_and_order():
    assert hp.partition_predicate(["dt", "r"], ["dt=2026-10-01/r=eu%2Fwest", "dt=2026-10-02/r=__HIVE_DEFAULT_PARTITION__"]) \
        == "(`dt` = '2026-10-01' AND `r` = 'eu/west') OR (`dt` = '2026-10-02' AND `r` IS NULL)"
    assert hp.partition_predicate(["k"], ["k=it's"]) == "(`k` = 'it\\'s')"
    with pytest.raises(BlockedError):
        hp.partition_predicate(["dt"], ["x=1"])
    assert hp.order_key("dt=2026-10-10") > hp.order_key("dt=2026-10-09")


def test_match_files_across_encodings():
    wanted = [FileStat("hdfs://nn/w/t/k=a%3Ab/000000_0", 5, 1), FileStat("file:/tmp/t/dt=1/part-0.parquet", 5, 1),
              FileStat("hdfs://nn/w/t/k=x/missing", 5, 1), FileStat("hdfs://nn/w/t/k=x/empty", 0, 1)]
    spark_names = ["hdfs://nn/w/t/k=a%253Ab/000000_0",          # datasource scan: URI-encoded
                   "file:///tmp/t/dt=1/part-0.parquet", "hdfs://nn/w/t/k=x/other"]
    exact, missing = hp.match_files(spark_names, wanted)
    assert exact == ["file:///tmp/t/dt=1/part-0.parquet", "hdfs://nn/w/t/k=a%253Ab/000000_0"]
    assert [m.path.rsplit("/", 1)[1] for m in missing] == ["missing", "empty"]


def test_batch_plans_carry_all_tags():
    st = hp.MemoryPartitionState()
    ids = iter(["b1", "b2"])
    bps = hp.batch_plans(plan(L0, st), table_id="db.t", target_fq="c.s.t", source="db.t", keys=["dt"],
                         projection=["`id`"], cycle_id=7, run_id="r1", principal="svc@REALM", new_id=lambda: next(ids))
    [(bp, parts)] = bps
    assert bp.method == "partition_replace" and bp.to_wm == "dt=2026-10-03" and len(parts) == 3
    assert bp.tags["snapshot-property.h2mi.batch_id"] == "b1" and bp.tags["snapshot-property.h2mi.cycle_id"] == "7"
    assert bp.tags["snapshot-property.h2mi.src_watermark"] == "dt=2026-10-03"
    assert {"run_id", "onprem_principal", "version"} <= {k.rsplit(".", 1)[1] for k in bp.tags}
    bf = hp.batch_plans(plan(L0, st, backfill=["dt=2026-10-01"]), table_id="db.t", target_fq="c.s.t", source="db.t",
                        keys=["dt"], projection=["`id`"], cycle_id=8, run_id="r1", kind="BACKFILL",
                        new_id=lambda: "b9")
    assert bf[0][0].to_wm == "backfill" and bf[0][0].kind == "BACKFILL"
    with pytest.raises(ValueError):
        BatchPlan("t", "c.s.t", "m", "b", 1, None, None, method="nope")


SNAPS = parse_snapshots([
    {"snapshot_id": 1, "parent_id": None, "committed_at": "1", "operation": "append", "summary": {"added-files-size": "50"}},
    {"snapshot_id": 2, "parent_id": 1, "committed_at": "2", "operation": "append", "summary": {"added-files-size": "60"}},
    {"snapshot_id": 3, "parent_id": 2, "committed_at": "3", "operation": "replace", "summary": {}},
    {"snapshot_id": 4, "parent_id": 3, "committed_at": "4", "operation": "append", "summary": {"added-files-size": "30"}},
    {"snapshot_id": 5, "parent_id": 4, "committed_at": "5", "operation": "overwrite", "summary": {}},
])


def test_iceberg_incremental_split_and_guard():
    mode, rs = ia.plan_incremental(SNAPS, 1, 4, has_live_delete_files=True, keys=[], configured_mode="auto",
                                   target_bytes=70)
    assert mode == "iceberg-append" and [(r.from_id, r.to_id, r.snapshots) for r in rs] == [(1, 3, [2, 3]), (3, 4, [4])]
    mode, rs = ia.plan_incremental(SNAPS, 1, 5, has_live_delete_files=False, keys=["id"], configured_mode="auto",
                                   target_bytes=70)
    assert mode == "iceberg-upsert" and rs == []                     # not executed by append
    assert ia.plan_incremental(SNAPS, 4, 4, has_live_delete_files=False, keys=[], configured_mode="auto",
                               target_bytes=70) == ("iceberg-append", [])
    with pytest.raises(BlockedError):
        ia.plan_incremental(SNAPS, None, 4, has_live_delete_files=False, keys=[], configured_mode="auto", target_bytes=1)
    with pytest.raises(SourceSnapshotExpired):
        ia.plan_incremental(SNAPS, 99, 4, has_live_delete_files=False, keys=[], configured_mode="auto", target_bytes=1)


def test_iceberg_historical_slices_and_plans():
    def sql(q):
        assert "VERSION AS OF 9" in q
        return [{"partition": {"dt": "2026-10-01"}, "b": 40}, {"partition": {"dt": "2026-10-02"}, "b": 40},
                {"partition": {"dt": None}, "b": 10}]

    sl = ia.plan_historical(sql, "hms.db.t", ["dt"], 9, target_bytes=50, total_bytes=90, spec_ids=[0])
    assert sorted(s.est_bytes for s in sl) == [40, 50]
    assert any("`dt` IS NULL" in s.predicate for s in sl)
    assert ia.plan_historical(sql, "t", [], 9, 50, 90)[0].predicate is None
    assert ia.plan_historical(sql, "t", ["dt"], 9, 50, 90)[0].predicate is None        # spec ids unknown: one slice
    bps = ia.batch_plans(table_id="db.t", target_fq="c.s.t", source="hms.db.t", projection=["`id`"], cycle_id=1,
                         run_id="r", historical=sl, s0=9)
    assert all(b.kind == "HISTORICAL" and b.snapshot_id == 9 and b.to_wm == "9" for b in bps)
    assert len({b.batch_id for b in bps}) == len(bps)


def test_waves(examples):
    from h2mi.config import effective, load_env, load_table
    from h2mi.inventory.inventory import InventoryRecord
    from h2mi.planner.waves import plan_waves, report

    env = load_env(examples / "env.yaml")
    a = effective(env, load_table(examples / "tables" / "payments.txn_daily.yaml"))
    b = effective(env, load_table(examples / "tables" / "events.clicks_raw.yaml"))
    gib = 1024 ** 3
    recs = [InventoryRecord("e", "t", "r", "hive_db.txn_daily", "ICEBERG", "", bytes=600 * gib, partitions=30),
            InventoryRecord("e", "t", "r", "hive_db.clicks_raw", "EXTERNAL", "", bytes=100 * gib, partitions=365)]
    waves = plan_waves([(a, recs[0]), (b, recs[1])], batch_target_bytes=256 * gib,
                       throughput_bytes_per_s=100 * 1024 ** 2)
    rep = {r["wave"]: r for r in report(waves, 100 * 1024 ** 2)}
    assert set(rep) == {"domain:events", "domain:payments"}
    assert rep["domain:payments"]["commits"] == 3                   # 600 GiB / min(256 GiB, 100 MiB/s x 40 min)
    assert rep["domain:events"]["eta_hours"] == round(100 * gib / (100 * 1024 ** 2) / 3600, 2)
    split = plan_waves([(a, recs[0]), (b, recs[1])], batch_target_bytes=256 * gib, max_wave_bytes=1)
    assert [w.name for w in split] == ["domain:events", "domain:payments"]


def test_d12_no_v1_overwrite_in_writers():
    """D12 / ARC-09: the writer modules use DataFrameWriterV2 only."""
    import subprocess
    import sys

    r = subprocess.run([sys.executable, str(ROOT / "scripts" / "lint_no_v1_overwrite.py"), str(ROOT / "src" / "h2mi")],
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stdout
    src = (ROOT / "src" / "h2mi" / "engines" / "onprem_push.py").read_text()
    assert ".writeTo(" in src and "w.overwrite(F.expr(" in src and json.dumps(".mode(") not in src



# ------------------------------------------------------------------------------------------------ review regressions
def test_hwm_cannot_jump_over_a_failed_batch():
    """Review #2: size-ordered packing let a big newest partition commit first; a failure of the rest then left
    01..19 below the HWM and outside the lookback forever."""
    parts = {f"dt=2026-10-{d:02d}": (f"hdfs://nn/w/t/dt=2026-10-{d:02d}",
                                      [f(f"dt=2026-10-{d:02d}/a", 1000 if d == 20 else 10, d)]) for d in range(1, 21)}
    st = hp.MemoryPartitionState()
    p = plan(parts, st, target_bytes=200, lookback=3)
    keys = [[x.partition_key for x in ps] for _, ps in p.batches]
    assert keys[0][0] == "dt=2026-10-01" and keys[-1] == ["dt=2026-10-20"]          # contiguous, in key order
    st.mark_synced("db.t", p.batches[-1][1])                                         # only the LAST batch commits
    again = plan(parts, st, target_bytes=200, lookback=3)
    assert len(again.pending) == 19 and {x.reason for x in again.pending} == {"never_synced"}


def test_empty_precreated_partitions_do_not_move_the_hwm():
    parts = {f"h={h:02d}": (f"hdfs://nn/w/t/h={h:02d}", [f(f"h={h:02d}/a", 5, h)] if h < 6 else [])
             for h in range(24)}
    st = hp.MemoryPartitionState()
    p = hp.plan_cycle("db.t", ["h"], parts, st, lookback=1, target_bytes=10 ** 6, target_partitioned_by=["h"])
    assert p.new_hwm == "h=05" and len(p.pending) == 6
    st.mark_synced("db.t", p.pending)
    assert st.hwm("db.t") == "h=05"
    parts["h=09"] = (parts["h=09"][0], [f("h=09/a", 5, 99)])                         # a pre-created hour fills up
    later = hp.plan_cycle("db.t", ["h"], parts, st, lookback=1, target_bytes=10 ** 6, target_partitioned_by=["h"])
    assert [x.partition_key for x in later.pending] == ["h=09"] and later.new_hwm == "h=09"


def test_natural_partition_order():
    assert hp.order_key("hr=9") < hp.order_key("hr=10") < hp.order_key("hr=100")
    assert hp.order_key("dt=2026-10-09") < hp.order_key("dt=2026-10-10")
    assert hp.order_key("k=__HIVE_DEFAULT_PARTITION__") < hp.order_key("k=1")


def test_resolve_names_flags_orphans():
    files = [FileStat("hdfs://nn/w/t/k=a%3Ab/000000_0", 5, 1), FileStat("file:/tmp/t/dt=1/p.parquet", 5, 1)]
    hits, orphans = hp.resolve_names(["hdfs://nn/w/t/k=a%253Ab/000000_0", "file:///tmp/t/dt=1/p.parquet",
                                      "hdfs://other/x"], files)
    assert set(hits) == {f.path for f in files} and orphans == ["hdfs://other/x"]


def test_historical_slices_dedupe_and_refuse_evolved_specs():
    rows = [{"partition": {"dt": "d1", "id_bucket": b}, "b": 10} for b in range(4)]

    def sql(q):
        return rows

    sl = ia.plan_historical(sql, "t", ["dt"], 1, target_bytes=1, total_bytes=40, spec_ids=[0])
    assert len(sl) == 1 and sl[0].est_bytes == 40 and sl[0].predicate == "(`dt` = 'd1')"   # 4 rows, one slice
    assert ia.plan_historical(sql, "t", ["dt"], 1, 1, 40, spec_ids=[0, 1])[0].predicate is None   # evolved
    assert ia.plan_historical(sql, "t", ["region"], 1, 1, 40, spec_ids=[0])[0].predicate is None  # unmapped field


def test_replace_snapshots_do_not_cut_subranges():
    rs = ia.split_range([s for s in SNAPS if s.snapshot_id in (2, 3, 4)], 1, target_bytes=90)
    assert [(r.from_id, r.to_id) for r in rs] == [(1, 4)]


class _FakeWriter:
    def __init__(self, spark, fail=None):
        self.spark, self.fail = spark, fail

    def options(self, **kw):
        return self

    def append(self):
        if self.fail:
            if self.fail.get("lands"):
                self.spark.committed = True
            raise RuntimeError(self.fail["msg"])
        self.spark.committed = True


class _FakeDF:
    def __init__(self, spark):
        self.spark = spark

    def selectExpr(self, *a):
        return self

    def writeTo(self, t):
        return _FakeWriter(self.spark, self.spark.fail)


class _FakeReader:
    def __init__(self, spark):
        self.spark = spark

    def option(self, *a):
        return self

    def table(self, t):
        return _FakeDF(self.spark)


class _FakeSpark:
    """Just enough of a SparkSession for OnPremPush.run_batch on an Iceberg append batch."""

    def __init__(self, fail=None, stale=False):
        self.committed, self.fail, self.stale, self.refreshed = False, fail, stale, 0
        self.read = _FakeReader(self)

    def sql(self, q):
        spark = self
        if q.startswith("REFRESH"):                     # commands run eagerly in spark.sql()
            spark.refreshed += 1

        class R:
            def collect(self_):
                if q.startswith("REFRESH"):
                    return []
                visible = spark.committed and (not spark.stale or spark.refreshed)
                return [{"snapshot_id": 7, "summary": {"h2mi.batch_id": "b1", "added-records": "3"}}] if visible else []
        return R()


def _bp():
    from h2mi.audit.tagging import batch_tags

    return BatchPlan("db.t", "c.s.t", "iceberg-append", "b1", 1, "1", "2", source="hms.db.t", source_kind="iceberg",
                     projection=["`id`"], tags=batch_tags("r", "b1", 1, "2"))


def test_engine_outcomes_by_tag():
    """Review #4: a write that raises after its commit landed is COMMITTED (after a refresh, the cache may be stale);
    a 5xx / timeout without the tag is UnknownCommitOutcome; anything else is a pre-commit failure."""
    from h2mi.engines.onprem_push import OnPremPush
    from h2mi.util.errors import UnknownCommitOutcome

    ctx = type("C", (), {"run_id": "r"})()
    ok = OnPremPush(_FakeSpark()).run_batch(_bp(), ctx)
    assert ok.tags_found and ok.target_snapshot_id == 7 and ok.rows_written == 3
    landed = OnPremPush(_FakeSpark(fail={"msg": "503 Service Unavailable", "lands": True}, stale=True))
    r = landed.run_batch(_bp(), ctx)
    assert r.tags_found and landed.spark.refreshed >= 1
    with pytest.raises(UnknownCommitOutcome):
        OnPremPush(_FakeSpark(fail={"msg": "CommitStateUnknownException: 504"})).run_batch(_bp(), ctx)
    with pytest.raises(RuntimeError, match="schema mismatch"):
        OnPremPush(_FakeSpark(fail={"msg": "schema mismatch"})).run_batch(_bp(), ctx)



def test_rewritten_big_partition_goes_to_hash_diff():
    st = hp.MemoryPartitionState()
    st.mark_synced("db.t", plan(L0, st).pending)
    rewritten = dict(L0)
    rewritten["dt=2026-10-03"] = (L0["dt=2026-10-03"][0], [f("dt=2026-10-03/z", 31, 900)])
    p = plan(rewritten, st, hash_diff_min_bytes=30)
    assert [m for m, _ in p.batches] == ["hash_diff"]
    assert [m for m, _ in plan(rewritten, st, hash_diff_min_bytes=100).batches] == ["partition_replace"]
    late = dict(L0)
    late["dt=2026-10-03"] = (L0["dt=2026-10-03"][0], L0["dt=2026-10-03"][1] + [f("dt=2026-10-03/n", 1, 900)])
    assert [m for m, _ in plan(late, st, hash_diff_min_bytes=1).batches] == ["append_files"]   # append beats hash-diff
