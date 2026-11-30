"""WP4 on local Spark + embedded HMS (Iceberg 1.12): the HDFS-spool -> h2mi_ctl backend, crash replay without
duplicates, SQL views == Python rules, UC mirror (local catalog as the stand-in) idempotent and never raising, and the
Hadoop lease FS (create-exclusive / setTimes / rename) on a real Hadoop FileSystem."""
import os

import pytest

from h2mi.state import events as ev
from h2mi.state import uc_mirror
from h2mi.state.iceberg_hms_store import HadoopSpoolFS, IcebergHmsBackend
from h2mi.state.leases_hdfs import HadoopLeaseFS, LeaseLost, LeaseManager
from h2mi.state.store import StateStore, cycle_states, view_sql, watermark
from h2mi.util.errors import LeaseHeldError

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def root(spark):
    if not spark.h2mi_iceberg:
        pytest.skip("set H2MI_ICEBERG_JARS to local iceberg-spark-runtime jars")
    r = f"file://{spark.h2mi_root}/state"
    IcebergHmsBackend(spark, HadoopSpoolFS.from_spark(spark), r, "setup").ensure_tables()
    return r


def _count(spark, t, where="true"):
    return spark.sql(f"SELECT count(*) AS n FROM hms.h2mi_ctl.{t} WHERE {where}").collect()[0]["n"]


def test_spool_flush_read_and_one_commit_per_table(spark, root):
    be = IcebergHmsBackend(spark, HadoopSpoolFS.from_spark(spark), root, "run-a")
    store = StateStore(be, "run-a")
    for cid, statuses in ((1, ("PLANNED", "STARTED", "COMMITTED", "VALIDATED")), (2, ("PLANNED", "STARTED"))):
        for s in statuses:
            store.cycle_event("it.t", cid, s, to_wm=str(cid * 10), batch_id=f"b{cid}")
    store.append("run_events", command="sync", status="STARTED")
    before = spark.sql("SELECT count(*) AS n FROM hms.h2mi_ctl.cycle_events.snapshots").collect()[0]["n"]
    assert store.watermark("it.t").to_wm == "10"                       # visible before the flush (buffer)
    assert store.flush() == {"cycle_events": 6, "run_events": 1}
    after = spark.sql("SELECT count(*) AS n FROM hms.h2mi_ctl.cycle_events.snapshots").collect()[0]["n"]
    assert after == before + 1                                         # one HMS commit for six events (§7.2)
    fresh = StateStore(IcebergHmsBackend(spark, HadoopSpoolFS.from_spark(spark), root, "run-b"), "run-b")
    assert fresh.watermark("it.t").to_wm == "10" and fresh.next_cycle_id("it.t") == 3
    # SQL view == Python rule
    spark.sql(f"CREATE OR REPLACE TEMP VIEW v_cycle_state AS {view_sql('v_cycle_state', 'hms.h2mi_ctl')}")
    vs = {r["cycle_id"]: r["status"] for r in spark.sql("SELECT * FROM v_cycle_state WHERE table_id='it.t'").collect()}
    py = cycle_states(fresh.rows("cycle_events", "it.t"))
    assert vs == {k: v.status for k, v in py.items()} == {1: "VALIDATED", 2: "STARTED"}
    wm_sql = view_sql("v_watermark", "CTL").replace("CTL.v_cycle_state", "v_cycle_state")
    wm = {r["table_id"]: r["watermark"] for r in spark.sql(wm_sql).collect()}
    assert wm["it.t"] == watermark(py).to_wm == "10"


def test_crash_replay_is_exactly_once(spark, root):
    fs = HadoopSpoolFS.from_spark(spark)
    crashed = StateStore(IcebergHmsBackend(spark, fs, root, "run-crash"), "run-crash")
    for i in range(3):
        crashed.cycle_event("it.replay", 1, "PLANNED" if i == 0 else "STARTED", batch_id=f"x{i}")
    # the process dies here: no flush. A new run starts (spool considered stale immediately for the test).
    live = IcebergHmsBackend(spark, fs, root, "run-next", stale_ms=0)
    assert live.replay() == {"run-crash:0": {"cycle_events": 3}}
    assert _count(spark, "cycle_events", "table_id = 'it.replay'") == 3
    assert live.replay() == {}                                         # nothing left
    # crash AFTER the append but BEFORE the spool was removed: the tag makes the replay skip the append
    c2 = IcebergHmsBackend(spark, fs, root, "run-crash2")
    StateStore(c2, "run-crash2").cycle_event("it.replay", 2, "PLANNED")
    seg = f"{root}/spool/run-crash2/0/cycle_events"
    df = spark.read.schema(ev.spark_schema_ddl("cycle_events")).json(seg)
    df.writeTo("hms.h2mi_ctl.cycle_events").option("snapshot-property.h2mi.spool_id", "run-crash2:0").append()
    assert live.replay() == {"run-crash2:0": {"cycle_events": 0}}
    assert _count(spark, "cycle_events", "table_id = 'it.replay'") == 4
    # a live run's spool is never taken
    StateStore(IcebergHmsBackend(spark, fs, root, "run-alive"), "run-alive").cycle_event("it.alive", 1, "PLANNED")
    assert IcebergHmsBackend(spark, fs, root, "run-x", stale_ms=3_600_000).replay() == {}


def test_mirror_idempotent_and_never_raises(spark, root):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.h2mi_ctl")
    for t in ("cycle_events", "run_events"):
        spark.sql(ev.mirror_ddl(t, "local"))
    r1 = uc_mirror.mirror(spark, mirror_ctl="local.h2mi_ctl", tables=["cycle_events", "run_events"])
    n = spark.table("local.h2mi_ctl.cycle_events").count()
    assert r1.ok and r1.appended["cycle_events"] == n == spark.table("hms.h2mi_ctl.cycle_events").count()
    r2 = uc_mirror.mirror(spark, mirror_ctl="local.h2mi_ctl", tables=["cycle_events"])
    assert r2.ok and r2.appended == {"cycle_events": 0} and spark.table("local.h2mi_ctl.cycle_events").count() == n
    r3 = uc_mirror.mirror(spark, mirror_ctl="local.h2mi_ctl", tables=["ddl_events"])   # no mirror table
    assert not r3.ok and "ddl_events" in r3.errors


def test_hadoop_lease_fs(spark):
    root = f"file://{spark.h2mi_root}/leases_it"
    os.makedirs(f"{spark.h2mi_root}/leases_it/leases", exist_ok=True)
    fs = HadoopLeaseFS.from_spark(spark)
    clock = [10 ** 12]
    a = LeaseManager(fs, root, "A", ttl_s=60, grace_s=0, clock=lambda: clock[0])
    b = LeaseManager(fs, root, "B", ttl_s=60, grace_s=0, clock=lambda: clock[0])
    la = a.acquire("db.t")
    with pytest.raises(LeaseHeldError):
        b.acquire("db.t")
    a.heartbeat(la)                                                    # setTimes to the injected clock
    assert fs.mtime_ms(la.path) == clock[0]
    clock[0] += 120_000
    lb = b.acquire("db.t")                                             # stale -> rename + re-create
    with pytest.raises(LeaseLost):
        a.fence(la)
    b.fence(lb)
    b.release(lb)
    assert fs.read(lb.path) is None


def test_review_regressions_state(spark, root):
    import time
    from datetime import datetime, timedelta, timezone

    fs = HadoopSpoolFS.from_spark(spark)

    # 1. a driver east of UTC reads back exactly the UTC event_ts it wrote
    old_tz = os.environ.get("TZ")
    os.environ["TZ"] = "Asia/Kolkata"
    time.tzset()
    try:
        s = StateStore(IcebergHmsBackend(spark, fs, root, "run-tz"), "run-tz")
        row = s.cycle_event("it.tz", 1, "PLANNED", to_wm="1")
        s.flush()
        back = StateStore(IcebergHmsBackend(spark, fs, root, "run-tz2"), "run-tz2").rows("cycle_events", "it.tz")
        assert [r["event_ts"] for r in back] == [row["event_ts"]]
    finally:
        if old_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = old_tz
        time.tzset()

    # 5. a flush that fails half way loses nothing, also for rows persisted after the failure
    be = IcebergHmsBackend(spark, fs, root, "run-ff")
    s = StateStore(be, "run-ff")
    s.append("run_events", command="sync", status="STARTED")
    s.cycle_event("it.ff", 1, "PLANNED")
    real, calls = be._tagged, []

    def flaky(table, spool_id):
        calls.append(table)
        if table == "run_events" and len(calls) <= 2:
            raise RuntimeError("HMS lock timeout")
        return real(table, spool_id)

    be._tagged = flaky
    with pytest.raises(RuntimeError):
        s.flush()
    s.cycle_event("it.ff", 1, "STARTED")
    s.append("run_events", command="sync", status="SUCCEEDED")
    s.flush()
    assert _count(spark, "cycle_events", "table_id = 'it.ff'") == 2
    assert _count(spark, "run_events", "run_id = 'run-ff'") == 2

    # 6. a half-written (hidden) temp file in a spool segment is never read
    be2 = IcebergHmsBackend(spark, fs, root, "run-tmp")
    StateStore(be2, "run-tmp").cycle_event("it.tmp", 1, "PLANNED")
    seg = f"{root}/spool/run-tmp/0/cycle_events"
    fs.write(f"{seg}/zz.jsonl", '{"event_id": "x", "event_ts": "2026-11-30T00:00:00+00:00", "table_')  # truncated
    import glob
    local = seg.replace("file://", "")
    [visible] = [p for p in glob.glob(f"{local}/*") if p.endswith("zz.jsonl")]
    os.rename(visible, f"{local}/.zz.jsonl.tmp")                      # what a crash mid-write leaves behind
    be2.flush()
    assert _count(spark, "cycle_events", "table_id = 'it.tmp'") == 1
    assert _count(spark, "cycle_events", "event_id IS NULL") == 0

    # 7. views skip NULL fields like the Python rule does
    s = StateStore(IcebergHmsBackend(spark, fs, root, "run-null"), "run-null")
    s.cycle_event("it.null", 1, "PLANNED")
    s.cycle_event("it.null", 1, "STARTED", to_wm="77", batch_id="b77")
    s.cycle_event("it.null", 1, "VALIDATED")
    s.flush()
    spark.sql(f"CREATE OR REPLACE TEMP VIEW v_cycle_state AS {view_sql('v_cycle_state', 'hms.h2mi_ctl')}")
    wm_sql = view_sql("v_watermark", "CTL").replace("CTL.v_cycle_state", "v_cycle_state")
    wm = {r["table_id"]: r["watermark"] for r in spark.sql(wm_sql).collect()}
    assert wm["it.null"] == s.watermark("it.null").to_wm == "77"

    # 4. an event flushed hours after its event_ts still reaches the mirror
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.h2mi_ctl")
    spark.sql(ev.mirror_ddl("cycle_events", "local"))
    uc_mirror.mirror(spark, mirror_ctl="local.h2mi_ctl", tables=["cycle_events"])
    late = StateStore(IcebergHmsBackend(spark, fs, root, "run-late"), "run-late")
    row = late.cycle_event("it.late", 1, "PLANNED")
    row_old = dict(row, event_id="late-old",
                   event_ts=(datetime.now(timezone.utc) - timedelta(hours=3)).isoformat(timespec="microseconds"))
    late.append_rows("cycle_events", [row_old])
    late.flush()
    r = uc_mirror.mirror(spark, mirror_ctl="local.h2mi_ctl", tables=["cycle_events"])
    assert r.ok and r.appended["cycle_events"] == 2
    assert spark.sql("SELECT count(*) n FROM local.h2mi_ctl.cycle_events WHERE event_id = 'late-old'").collect()[0]["n"] == 1
    assert uc_mirror.mirror(spark, mirror_ctl="local.h2mi_ctl", tables=["cycle_events"]).appended == {"cycle_events": 0}
    assert spark.table("local.h2mi_ctl.cycle_events").count() == spark.table("hms.h2mi_ctl.cycle_events").count()
