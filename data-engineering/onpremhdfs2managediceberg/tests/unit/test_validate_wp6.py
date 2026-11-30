"""WP6 pure logic: tier M comparison (VAL-04, VAL-12), L2 / per-partition comparison (VAL-02), decisions and
validation_events (VAL-07, VAL-10), the rotating L2 sample and the async queue, restore planning (VAL-05, VAL-11, R8)."""
import pytest

from h2mi.dbx import restore as rs
from h2mi.state.store import MemoryBackend, StateStore
from h2mi.util.errors import BlockedError
from h2mi.validate import compare as cmp
from h2mi.validate import fingerprints as fp


def _src(**kw):
    m = fp.Metrics(rows=3, hash_sum="42", nulls={"id": 0, "v": 1}, mins={"id": "1"}, maxs={"id": "3"},
                   maxlen={"v": 5})
    for k, v in kw.items():
        setattr(m, k, v)
    return m


def _tgt(**kw):
    t = fp.CommitMetrics(7, 3, ["s3://b/f1.parquet"], 3, {"id": 0, "v": 1}, {"id": "1"}, {"id": "3"})
    for k, v in kw.items():
        setattr(t, k, v)
    return t


def test_tier_m_match_and_mismatches():
    assert cmp.compare_m(_src(), _tgt()).match
    o = cmp.compare_m(_src(), _tgt(added_records=4, file_records=4))
    assert not o.match and len(o.mismatches) == 2
    assert "null count v" in cmp.compare_m(_src(), _tgt(nulls={"id": 0, "v": 0})).mismatches[0]
    assert "bounds id" in cmp.compare_m(_src(), _tgt(maxs={"id": "4"})).mismatches[0]
    assert "no data files" in " ".join(cmp.compare_m(_src(), _tgt(files=[])).mismatches)
    un = cmp.compare_m(_src(), _tgt(nulls={"id": 0, "v": None}, mins={"id": None}, maxs={"id": None}))
    assert un.match and sorted(un.unchecked) == ["bounds:id", "null:v"]
    merge = cmp.compare_m(_src(), _tgt(added_records=99), expect_added_records=False)    # MERGE: summary not used
    assert merge.match


def test_l2_partitions_and_flat_metrics():
    assert cmp.compare_l2(cmp.L2S, (3, "42"), (3, "42")).match
    assert not cmp.compare_l2(cmp.L2S, (3, "42"), (3, "43")).match
    o = cmp.compare_partitions({"d1": (1, "5"), "d2": (2, "9")}, {"d1": (1, "5"), "d2": (2, "8"), "d3": (1, "1")})
    assert not o.match and [m.split(":")[0] for m in o.mismatches] == ["partition d2", "partition d3"]
    flat = _src().flat()
    assert flat["rows"] == "3" and flat["null:v"] == "1" and flat["min:id"] == "1" and flat["maxlen:v"] == "5"
    assert fp.metrics_from({"rows": 2, "hash_sum": "7", "null:a": 1, "min:a": "x", "maxlen:b": None}).nulls == {"a": 1}


def test_decide_record_and_pending_queue():
    store = StateStore(MemoryBackend(), "r1")
    for c in (1, 2, 3):
        store.cycle_event("db.t", c, "COMMITTED", to_wm=str(c))
    ok = cmp.compare_m(_src(), _tgt())
    for c in (1, 2, 3):
        assert cmp.decide(store, "db.t", c, ok) == "VALIDATED"
    cmp.record(store, "db.t", 1, cmp.L2S, {"rows": "3"}, {"rows": "3"}, cmp.compare_l2(cmp.L2S, (3, "1"), (3, "1")))
    assert cmp.decide(store, "db.t", 1, cmp.compare_l2(cmp.L2S, (3, "1"), (3, "1"))) == "VERIFIED"
    assert cmp.pending_l2(store, "db.t") == [2, 3]
    bad = cmp.compare_l2(cmp.L2S, (3, "1"), (3, "2"))
    cmp.record(store, "db.t", 2, cmp.L2S, {"rows": "3"}, {"rows": "3"}, bad, sample='[{"row_hash": 1}]')
    assert cmp.decide(store, "db.t", 2, bad) == "FAILED" and store.cycles("db.t")[2].status == "FAILED"
    ev = [r for r in store.rows("validation_events") if r["cycle_id"] == 2]
    assert {r["side"] for r in ev} == {"SRC", "TGT"} and {r["result"] for r in ev} == {"MISMATCH"}
    assert [r["sample"] for r in ev if r["side"] == "TGT"] == ['[{"row_hash": 1}]']


def test_rotating_sample_covers_everything():
    parts = [f"dt={i}" for i in range(10)]
    seen = set()
    for c in range(5):
        s = cmp.sample_partitions(parts, 2, c)
        assert len(s) == 2
        seen |= set(s)
    assert seen == set(parts) and cmp.sample_partitions(parts, 0, 3) == parts


def test_restore_version_mapping_and_history():
    rows = [{"timestamp": "2026-11-01 00:00:00", "file": "s3://b/t/metadata/00003-9f1c2a7e-1111-2222-3333-444455556666"
                                                         ".metadata.json", "latest_snapshot_id": 77},
            {"timestamp": "2026-11-01 00:01:00", "file": "s3://b/t/metadata/00004-aa.metadata.json",
             "latest_snapshot_id": 78}]
    assert rs.version_from_metadata_log(rows, 77) == 3 and rs.version_from_metadata_log(rows, 99) is None
    hist = rs.parse_history([[4, "2026-11-01 00:01:00", "u", "n", "MERGE"], [3, "2026-11-01 00:00:00", "u", "n", "WRITE"]])
    assert rs.check_version(hist, 3).operation == "WRITE"
    with pytest.raises(BlockedError, match="retention"):
        rs.check_version(hist, 1)
    assert rs.restore_sql("c.s.t", 3) == "RESTORE TABLE c.s.t TO VERSION AS OF 3"


def test_restore_plan_and_void():
    store = StateStore(MemoryBackend(), "r1")
    store.cycle_event("db.t", 1, "VERIFIED", to_wm="10", target_version=3, target_snapshot_id=77)
    store.cycle_event("db.t", 2, "VALIDATED", to_wm="20", target_version=4, target_snapshot_id=78)
    store.cycle_event("db.t", 3, "VALIDATED", to_wm="30", target_version=5, target_snapshot_id=79)
    store.cycle_event("db.t", 2, "FAILED", error="L2 mismatch")
    plan = rs.plan_restore(store, "db.t", "c.s.t", history=[[3, "2026-11-01", "u", "n", "WRITE"]])
    assert (plan.to_cycle, plan.version, plan.first_bad_cycle) == (1, 3, 2) and plan.statement.endswith("OF 3")
    ran = []

    class R:
        def execute(self, sql):
            ran.append(sql)
            return []

    from h2mi.state.store import StoreDdlEventLog

    rs.execute_restore(plan, R(), store, ddl_log=StoreDdlEventLog(store), actor_sp="ddl-admin")
    assert ran == [plan.statement] and store.watermark("db.t").cycle_id == 1
    assert [r["action"] for r in store.rows("ddl_events")] == ["RESTORE"]
    with pytest.raises(BlockedError, match="no VERIFIED"):
        rs.plan_restore(StateStore(MemoryBackend(), "r"), "db.t", "c.s.t")
    roll = rs.plan_restore(store, "db.t", "local.s.t", to_cycle=1, rollback=rs.IcebergRollback(R(), "local"))
    assert roll.statement == "CALL local.system.rollback_to_snapshot('s.t', 77)"


def test_l2_scope_builders():
    q = fp.scoped_sql("c.s.t", [("id", "bigint")], fp.file_scope(["s3://b/f'1"], "_metadata.file_path"))
    assert q.startswith("SELECT count(*) AS n, CAST(coalesce(sum(CAST(xxhash64(") and "FROM c.s.t t WHERE" in q
    assert "t._metadata.file_path IN ('s3://b/f\\'1')" in q and fp.file_scope([]) == "FALSE"
    ks = fp.key_scope("c.s.__h2mi_stg_t", "b1", ["id"], "t.`dt` BETWEEN 'a' AND 'b'")
    assert ks.startswith("(t.`dt` BETWEEN 'a' AND 'b') AND EXISTS (SELECT 1 FROM c.s.__h2mi_stg_t s WHERE")
    assert "s.`id` <=> t.`id`" in ks
    pf = fp.partition_fingerprints_sql("c.s.t", [("id", "bigint")], ["dt"])
    assert "concat_ws('/', coalesce(CAST(CAST(t.`dt` AS STRING) AS STRING), '\\u0000N')) AS p" in pf
    assert pf.endswith("GROUP BY 1")
    tsp = fp.partition_fingerprints_sql("c.s.t", [("ts", "timestamp")], ["ts"], at="VERSION AS OF 7")
    assert "unix_micros(t.`ts`)" in tsp and "FROM c.s.t VERSION AS OF 7 t" in tsp          # zone-safe key, pinned
    assert "FROM c.s.t VERSION AS OF 3 t" in fp.scoped_sql("c.s.t", [("id", "bigint")], None, at="VERSION AS OF 3")



def test_review_regressions_validation():
    from h2mi.state.store import lowest_failed

    # restore point below the lowest post-commit FAILED cycle (review #1)
    store = StateStore(MemoryBackend(), "r1")
    store.cycle_event("db.t", 1, "VERIFIED", to_wm="1", target_version=1, target_snapshot_id=11)
    store.cycle_event("db.t", 2, "FAILED", to_wm="2", target_version=2, target_snapshot_id=12)
    store.cycle_event("db.t", 3, "VERIFIED", to_wm="3", target_version=3, target_snapshot_id=13)
    assert lowest_failed(store.cycles("db.t")) == 2 and store.restore_point("db.t").cycle_id == 1
    plan = rs.plan_restore(store, "db.t", "c.s.t", history=[[1, "x", "u", "n", "WRITE"]])
    assert (plan.to_cycle, plan.first_bad_cycle) == (1, 2)
    with pytest.raises(BlockedError, match="above the FAILED"):
        rs.plan_restore(store, "db.t", "c.s.t", to_cycle=3, history=[[3, "x", "u", "n", "WRITE"]])
    with pytest.raises(BlockedError, match="DESCRIBE HISTORY"):
        rs.plan_restore(store, "db.t", "c.s.t")                              # history is required (review #7)

    # the queue is by status: a recorded MISMATCH whose decision was lost is retried (review #5)
    s2 = StateStore(MemoryBackend(), "r1")
    s2.cycle_event("db.t", 1, "VALIDATED")
    bad = cmp.compare_l2(cmp.L2S, (1, "1"), (1, "2"))
    cmp.record(s2, "db.t", 1, cmp.L2S, {}, {}, bad)                       # crash before decide
    assert cmp.pending_l2(s2, "db.t") == [1]
    assert cmp.conclude(s2, "db.t", 1, cmp.L2S, {}, {}, bad) == "FAILED" and cmp.pending_l2(s2, "db.t") == []

    # replaces: the scope's records must equal the observed rows; a missing fingerprint fails closed (#6, #8)
    o = cmp.compare_m(_src(), _tgt(), scope=(5, 0))
    assert not o.match and "old files left" in o.mismatches[0]
    assert "delete files" in cmp.compare_m(_src(), _tgt(), scope=(3, 1)).mismatches[0]
    assert cmp.compare_m(_src(), _tgt(), scope=(3, 0)).match
    with pytest.raises(BlockedError, match="no source fingerprint"):
        cmp.compare_m(None, _tgt())
    assert "added-records" in cmp.compare_m(_src(), _tgt(added_records=None)).unchecked
    assert "bounds:id" in cmp.compare_m(_src(), _tgt(mins={}, maxs={})).unchecked
