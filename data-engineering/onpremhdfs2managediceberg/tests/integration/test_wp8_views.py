"""WP8: the dashboard and alert queries run on Spark over mirror-shaped tables and mean what they say: freshness from
the last SUCCEEDED run per registered table (quiet tables stay fresh, never-synced ones are over SLA), state-based
alerts (open failures, blocked, expired snapshot, lag). Plus `load --restart` and `validate --full` on real tables."""
from datetime import datetime, timedelta, timezone

import pytest

from h2mi.audit import views
from h2mi.state import events as ev
from h2mi.state.store import VIEWS, view_sql

pytestmark = pytest.mark.integration


def _put(spark, ctl, table, rows):
    df = spark.createDataFrame([[r[c] for c in ev.columns(table)] for r in rows],
                               ev.spark_schema_ddl(table).replace("`event_ts` TIMESTAMP", "`event_ts` STRING"))
    df.withColumn("event_ts", df["event_ts"].cast("timestamp")).writeTo(f"{ctl}.{table}").append()


def test_dashboard_and_alerts(spark):
    if not spark.h2mi_iceberg:
        pytest.skip("set H2MI_ICEBERG_JARS to local iceberg-spark-runtime jars")
    ctl = "local.obs"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ctl}")
    for t in ev.TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {ctl}.{t}")
        spark.sql(ev.mirror_ddl(t, "local", "obs"))
    now = datetime.now(timezone.utc)

    def ts(hours):
        return (now - timedelta(hours=hours)).isoformat()

    def run(tid, status, hours, details=None, command="sync"):
        r = ev.event("run_events", f"r-{tid}-{hours}", table_id=tid, command=command, status=status, details=details)
        r["event_ts"] = ts(hours)
        return r

    def cyc(tid, cid, status, hours=1, **kw):
        r = ev.event("cycle_events", "r1", table_id=tid, cycle_id=cid, status=status, **kw)
        r["event_ts"] = ts(hours)
        return r

    tables = ["db.quiet", "db.stale", "db.never", "db.blocked", "db.bad"]
    _put(spark, ctl, "table_registry", [ev.event("table_registry", "r0", table_id=t, target=f"c.s.{t[3:]}")
                                        for t in tables])
    _put(spark, ctl, "run_events", [
        run("db.quiet", "SUCCEEDED", 2),                       # no cycles at all: still fresh
        run("db.stale", "SUCCEEDED", 40),
        run("db.blocked", "SUCCEEDED", 3), run("db.blocked", "FAILED", 1, "BLOCKED: schema drift"),
        run("db.bad", "FAILED", 1, "VALIDATION_MISMATCH")])
    _put(spark, ctl, "cycle_events", [
        cyc("db.bad", 1, "COMMITTED", 2, target_snapshot_id=7, rows_written=10, bytes_written=100),
        cyc("db.bad", 1, "FAILED", 1, error="tier M"),
        cyc("db.old", 1, "FAILED", 5), cyc("db.old", 2, "VALIDATED", 4),        # pre-commit failure, then retried
        cyc("db.r", 1, "COMMITTED", 9, target_snapshot_id=1), cyc("db.r", 1, "FAILED", 8),
        cyc("db.r", 1, "RESTORED", 7)])                                     # restored: no longer open

    def local(q):
        for name in VIEWS:
            q = q.replace(f"{ctl}.{name}", name)
        return q

    for name in VIEWS:                     # the Hadoop catalog cannot hold views: temp views stand in
        spark.sql(f"CREATE OR REPLACE TEMP VIEW {name} AS {local(view_sql(name, ctl))}")
    d = {k: local(q) for k, q in views.dashboard_sql(ctl, 24).items()}
    a = {k: local(q) for k, q in views.alert_sql(ctl, 24).items()}
    for q in d.values():
        spark.sql(q).collect()
    fresh = {r["table_id"]: r["over_sla"] for r in spark.sql(d["freshness"]).collect()}
    assert fresh == {"db.quiet": False, "db.stale": True, "db.never": True, "db.blocked": False, "db.bad": True}
    got = {k: spark.sql(q).collect() for k, q in a.items()}
    assert sorted(r["table_id"] for r in got["cycle_failed"]) == ["db.bad"]            # db.old retried, db.r restored
    assert [r["table_id"] for r in got["blocked"]] == ["db.blocked"]
    assert sorted(r["table_id"] for r in got["lag_over_sla"]) == ["db.bad", "db.never", "db.stale"]
    assert got["source_snapshot_expired"] == []
    tp = {r["table_id"]: r["bytes_uploaded"] for r in spark.sql(d["throughput_daily"]).collect()}
    assert tp["db.bad"] == 100


def test_restart_and_l2_full(spark):
    if not spark.h2mi_iceberg:
        pytest.skip("set H2MI_ICEBERG_JARS to local iceberg-spark-runtime jars")
    from h2mi.state.store import MemoryBackend, StateStore, StorePartitionState
    from h2mi.sync import staging as st
    from h2mi.sync.cycle import Services, TableContext, TableRun
    from h2mi.util.errors import BlockedError
    from h2mi.validate.canonical import multiset_diff

    src, tgt = "hms.it_m.c8", "local.tgt.c8"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hms.it_m")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.tgt")
    for t in (src, tgt, st.Names(tgt).staging):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(f"CREATE TABLE {src} (id BIGINT, dt STRING) USING iceberg PARTITIONED BY (dt)")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, dt STRING) USING iceberg PARTITIONED BY (dt)")
    spark.sql(f"CREATE TABLE {st.Names(tgt).staging} (id BIGINT, dt STRING, _h2mi_change STRING, _h2mi_row_hash BIGINT,"
              " _h2mi_batch_id STRING) USING iceberg PARTITIONED BY (_h2mi_batch_id)")
    spark.sql(f"INSERT INTO {src} VALUES (1, 'a'), (2, 'b')")
    cols = [("id", "bigint"), ("dt", "string")]
    ctx = TableContext("it_m.c8", "iceberg", src, tgt, cols, ["`id`", "`dt`"], partitioned_by=["dt"], spec_ids=[0],
                       identity_cols=["dt"], batch_target_bytes=1)
    backend = MemoryBackend()
    r = st.SparkRunner(spark)

    def svc():
        store = StateStore(backend, "r")
        return Services(spark, store, StorePartitionState(store), {"onprem": r, "databricks": r}, "local",
                        ddl_runner=r)

    s1 = svc()
    TableRun(ctx, s1, "r").sync()
    backend.flush()
    assert TableRun(ctx, svc(), "r").historical_complete()
    o = TableRun(ctx, svc(), "r").l2_full()
    assert o.match
    spark.sql(f"DELETE FROM {tgt} WHERE id = 2")                         # damage: L2-full names the partition
    o = TableRun(ctx, svc(), "r").l2_full()
    assert not o.match and o.mismatches[0].startswith("partition b")
    with pytest.raises(BlockedError, match="truncate-target"):
        TableRun(ctx, svc(), "r").restart(truncate_target=False)
    s2 = svc()
    TableRun(ctx, s2, "r").restart(truncate_target=True)
    TableRun(ctx, s2, "r").sync()                                      # a fresh historical load at a new S0
    backend.flush()
    assert multiset_diff(spark, spark.table(src), spark.table(tgt)) == (0, 0)
