"""WP7 acceptance (chaos, implementation plan WP7) on local Spark + Iceberg 1.12: kill the run at each state transition
of a cycle; the next run reconciles to the right state every time (no duplicates, no gaps, L2-equal to the source,
nothing left FAILED after a commit, staging empty). The memory state backend stands in for h2mi_ctl; `flush()` at the
restart is what spool replay does (§7.2)."""
import uuid

import pytest

from h2mi.inventory import hdfs, hms_client, inventory
from h2mi.scanner.classify import scan_record
from h2mi.state.store import MemoryBackend, StateStore, StorePartitionState
from h2mi.sync import staging as st
from h2mi.sync.cycle import Services, TableContext, TableRun
from h2mi.validate.canonical import multiset_diff

pytestmark = pytest.mark.integration
POINTS = ["after_planned", "after_started", "after_staged", "after_commit", "after_committed_event",
          "after_validated"]


class Kill(BaseException):
    pass


@pytest.fixture(scope="module")
def env(spark):
    if not spark.h2mi_iceberg:
        pytest.skip("set H2MI_ICEBERG_JARS to local iceberg-spark-runtime jars")
    hms = hms_client.JvmHmsClient.from_spark(spark, None)
    yield hms, hdfs.HadoopLister.from_spark(spark)
    hms.close()


class Harness:
    def __init__(self, spark, hms, lister, ctx, src_df):
        self.spark, self.hms, self.lister, self.ctx, self.src_df = spark, hms, lister, ctx, src_df
        self.backend = MemoryBackend()
        self.fired: list[str] = []

    def services(self, hooks=None):
        store = StateStore(self.backend, f"run-{uuid.uuid4().hex[:6]}")
        r = st.SparkRunner(self.spark)
        return Services(self.spark, store, StorePartitionState(store), {"onprem": r, "databricks": r}, "local",
                        hms=self.hms, lister=self.lister, hooks=hooks or {})

    def run(self, kill: str | None = None):
        hooks = {}
        if kill:
            def k():
                self.fired.append(kill)
                raise Kill(kill)
            hooks[kill] = k
        svc = self.services(hooks)
        try:
            res = TableRun(self.ctx, svc, svc.store.run_id).sync()
        except Kill:
            self.backend.flush()                                         # the crashed run's spool, replayed
            return None
        self.backend.flush()
        return res

    def check(self):
        assert multiset_diff(self.spark, self.src_df(), self.spark.table(self.ctx.target)) == (0, 0)
        states = StateStore(self.backend, "check").cycles(self.ctx.table_id)
        bad = {c: s.status for c, s in states.items() if s.status == "FAILED" and s.target_snapshot_id is not None}
        assert not bad, bad
        assert st.staged_batches(self.spark, self.ctx.names) == set()


def _hive_table(spark, name, partitioned=True):
    spark.sql("CREATE DATABASE IF NOT EXISTS it_src")
    spark.sql(f"DROP TABLE IF EXISTS it_src.{name}")
    part = "PARTITIONED BY (dt STRING)" if partitioned else ""
    spark.sql(f"CREATE TABLE it_src.{name} (id BIGINT, v STRING) {part} STORED AS PARQUET")
    tgt = f"local.tgt.{name}"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.tgt")
    for t in (tgt, st.Names(tgt).staging):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    cols = "id BIGINT, v STRING" + (", dt STRING" if partitioned else "")
    spark.sql(f"CREATE TABLE {tgt} ({cols}) USING iceberg " + ("PARTITIONED BY (dt)" if partitioned else ""))
    spark.sql(f"CREATE TABLE {st.Names(tgt).staging} ({cols}, _h2mi_change STRING, _h2mi_row_hash BIGINT, "
              "_h2mi_batch_id STRING) USING iceberg PARTITIONED BY (_h2mi_batch_id)")
    return tgt


def _hive_ctx(spark, hms, lister, name, tgt, keys):
    [inv] = inventory.run_inventory(hms, lister, None, [("it_src", name)], "it")
    return TableContext(f"it_src.{name}", "hive", f"it_src.{name}", tgt,
                        columns=[(f.name, f.dataType.simpleString()) for f in spark.table(tgt).schema.fields],
                        projection=[p.expr for p in scan_record(inv.record).plans], partitioned_by=keys,
                        hive_db="it_src", hive_table=name, hive_keys=keys, location=inv.record.location,
                        batch_target_bytes=10 ** 9)


def test_hive_chaos_every_point(spark, env):
    hms, lister = env
    tgt = _hive_table(spark, "c7")
    spark.sql("INSERT INTO it_src.c7 PARTITION (dt='d00') VALUES (0, 'a')")
    ctx = _hive_ctx(spark, hms, lister, "c7", tgt, ["dt"])
    h = Harness(spark, hms, lister, ctx, lambda: spark.table("it_src.c7").selectExpr(*ctx.projection))
    h.run()
    h.check()
    n = 0
    for point in POINTS:
        for change in ("new", "late"):                                    # partition_replace and append_files
            n += 1
            if change == "new":
                spark.sql(f"INSERT INTO it_src.c7 PARTITION (dt='d{n:02d}') VALUES ({n * 10}, 'n')")
            else:
                spark.sql(f"INSERT INTO it_src.c7 PARTITION (dt='d00') VALUES ({n * 10 + 1}, 'late')")
            assert h.run(kill=point) is None or point == "after_staged"  # no staging step outside MERGE batches
            res = h.run()
            h.check()
            if point in ("after_planned", "after_started", "after_commit", "after_committed_event"):
                assert res.reconciled, (point, change)                   # an unfinished cycle was resolved
    assert set(h.fired) == set(POINTS) - {"after_staged"}


def test_hive_hash_diff_noop_and_unpartitioned(spark, env):
    hms, lister = env
    tgt = _hive_table(spark, "c7h")
    spark.sql("INSERT INTO it_src.c7h PARTITION (dt='d1') SELECT id, concat('v', id) FROM range(500)")
    ctx = _hive_ctx(spark, hms, lister, "c7h", tgt, ["dt"])
    ctx.hash_diff_min_bytes = 1                                           # every rewrite goes to the hash-diff
    h = Harness(spark, hms, lister, ctx, lambda: spark.table("it_src.c7h").selectExpr(*ctx.projection))
    h.run()
    for i, point in enumerate(["after_staged", "after_commit", "after_validated"], start=1):
        spark.sql("INSERT OVERWRITE TABLE it_src.c7h PARTITION (dt='d1') "
                  f"SELECT id, CASE WHEN id = {i} THEN 'changed{i}' ELSE concat('v', id) END FROM range(500)")
        h.run(kill=point)
        res = h.run()
        h.check()
        assert res.reconciled
    # rewritten with identical content: a no-op cycle (nothing staged, nothing written)
    spark.sql("INSERT OVERWRITE TABLE it_src.c7h PARTITION (dt='d1') SELECT * FROM (SELECT id, CASE WHEN id = 3 "
              "THEN 'changed3' ELSE concat('v', id) END FROM range(500))")
    res = h.run()
    assert [m for _, m, _ in res.cycles] == ["hash_diff"] and res.cycles[0][2] == "VERIFIED"
    h.check()
    assert "after_staged" in h.fired

    # unpartitioned table rewritten in place: whole-table scope, never blocked
    tgt_u = _hive_table(spark, "c7u", partitioned=False)
    spark.sql("INSERT INTO it_src.c7u SELECT id, concat('v', id) FROM range(300)")
    ctx_u = _hive_ctx(spark, hms, lister, "c7u", tgt_u, [])
    ctx_u.hash_diff_min_bytes = 1
    hu = Harness(spark, hms, lister, ctx_u, lambda: spark.table("it_src.c7u").selectExpr(*ctx_u.projection))
    hu.run()
    spark.sql("INSERT OVERWRITE TABLE it_src.c7u SELECT id, CASE WHEN id = 7 THEN 'x' ELSE concat('v', id) END "
              "FROM range(300)")
    res = hu.run()
    assert res.blocked is None and [m for _, m, _ in res.cycles] == ["hash_diff"]
    hu.check()


def _ice(spark, name, props):
    src, tgt = f"hms.it_m.{name}", f"local.tgt.{name}"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hms.it_m")
    for t in (src, tgt, st.Names(tgt).staging):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(f"CREATE TABLE {src} (id BIGINT, dt STRING, v STRING) USING iceberg PARTITIONED BY (dt) {props}")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, dt STRING, v STRING) USING iceberg PARTITIONED BY (dt)")
    spark.sql(f"CREATE TABLE {st.Names(tgt).staging} (id BIGINT, dt STRING, v STRING, _h2mi_change STRING, "
              "_h2mi_row_hash BIGINT, _h2mi_batch_id STRING) USING iceberg PARTITIONED BY (_h2mi_batch_id)")
    return src, tgt


MOR = ("TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', "
       "'write.update.mode'='merge-on-read')")


def _ice_ctx(spark, src, tgt, keys, name):
    cols = [(f.name, f.dataType.simpleString()) for f in spark.table(tgt).schema.fields]
    return TableContext(f"it_m.{name}", "iceberg", src, tgt, columns=cols, projection=[f"`{c}`" for c, _ in cols],
                        keys=keys, partitioned_by=["dt"], locality=("dt", "string") if keys else None, spec_ids=[0],
                        identity_cols=["dt"], batch_target_bytes=1, budget_bytes=10 ** 12)


def test_iceberg_chaos_historical_append_and_merges(spark, env):
    hms, lister = env
    src, tgt = _ice(spark, "c7i", MOR)
    spark.sql(f"INSERT INTO {src} VALUES (1,'d1','a'),(2,'d1','b'),(3,'d2','c'),(4,'d3','d')")
    ctx = _ice_ctx(spark, src, tgt, ["id"], "c7i")
    h = Harness(spark, hms, lister, ctx, lambda: spark.table(src))
    for point in ("after_started", "after_commit", "after_validated"):   # historical killed at three points
        h.run(kill=point)
    h.run()
    h.check()
    n = 10
    for point in POINTS:                                                  # append ranges at every point
        n += 1
        spark.sql(f"INSERT INTO {src} VALUES ({n}, 'd{n % 3}', 'n')")
        h.run(kill=point)
        h.run()
        h.check()
    merges = [f"UPDATE {src} SET v = 'x' WHERE id = 2", f"DELETE FROM {src} WHERE id = 3",
              f"UPDATE {src} SET dt = 'd3' WHERE id = 1", f"UPDATE {src} SET v = 'y' WHERE id = 4",
              f"UPDATE {src} SET v = v WHERE id = 4", f"INSERT INTO {src} VALUES (99, 'd1', 'm')"]
    for point, change in zip(POINTS, merges, strict=True):               # MoR keyed MERGE incl. a zero-change range
        spark.sql(change)
        h.run(kill=point)
        res = h.run()
        h.check()
        assert res.blocked is None
    assert {"after_staged", "after_validated"} <= set(h.fired)


def test_iceberg_chaos_keyless_and_changelog(spark, env):
    hms, lister = env
    src, tgt = _ice(spark, "c7k", MOR)                                    # keyless MoR -> row-value replace
    spark.sql(f"INSERT INTO {src} VALUES (1,'d1','a'),(1,'d1','a'),(2,'d2','b')")
    ctx = _ice_ctx(spark, src, tgt, [], "c7k")
    h = Harness(spark, hms, lister, ctx, lambda: spark.table(src))
    h.run()
    for point, change in zip(["after_staged", "after_commit", "after_validated"],
                             [f"UPDATE {src} SET v = 'z' WHERE id = 2", f"INSERT INTO {src} VALUES (1, 'd1', 'a')",
                              f"DELETE FROM {src} WHERE v = 'z'"], strict=True):
        spark.sql(change)
        h.run(kill=point)
        h.run()
        h.check()
    src2, tgt2 = _ice(spark, "c7u", "TBLPROPERTIES ('format-version'='2')")      # CoW keyed -> changelog upsert
    spark.sql(f"INSERT INTO {src2} VALUES (1,'d1','a'),(2,'d1','b')")
    h2 = Harness(spark, hms, lister, _ice_ctx(spark, src2, tgt2, ["id"], "c7u"), lambda: spark.table(src2))
    h2.run()
    for point, change in zip(["after_staged", "after_commit"], [f"UPDATE {src2} SET v = 'x' WHERE id = 1",
                                                                 f"DELETE FROM {src2} WHERE id = 2"], strict=True):
        spark.sql(change)
        h2.run(kill=point)
        h2.run()
        h2.check()
