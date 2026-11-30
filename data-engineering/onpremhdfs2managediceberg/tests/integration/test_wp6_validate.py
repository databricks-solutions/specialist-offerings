"""WP6 acceptance (implementation plan WP6) on local Spark + Iceberg 1.12, the on-prem runner standing in for DBSQL:
tier M from commit metadata gates VALIDATED; file-scoped L2 gives VERIFIED; an injected one-row corruption on the target
is caught by the asynchronous L2, localized to a bucket and a key by the drill-down, and RESTOREd to the last VERIFIED
cycle; the voided range re-syncs and L2-full per partition matches. MERGE batches: tier M through the staging commit,
L2 over the changed keys."""
import types

import pytest

from h2mi.dbx import restore as rs
from h2mi.engines.onprem_push import OnPremPush
from h2mi.inventory import hdfs, hms_client, inventory
from h2mi.inventory.iceberg_meta import spark_sql
from h2mi.scanner.classify import scan_record
from h2mi.state.store import MemoryBackend, StateStore, StorePartitionState
from h2mi.sync import hive_partition as hp
from h2mi.sync import staging as st
from h2mi.validate import compare as cmp
from h2mi.validate import drilldown
from h2mi.validate import fingerprints as fp

pytestmark = pytest.mark.integration
CTX = types.SimpleNamespace(run_id="it6")


@pytest.fixture(scope="module")
def env(spark):
    if not spark.h2mi_iceberg:
        pytest.skip("set H2MI_ICEBERG_JARS to local iceberg-spark-runtime jars")
    hms = hms_client.JvmHmsClient.from_spark(spark, None)
    yield types.SimpleNamespace(hms=hms, lister=hdfs.HadoopLister.from_spark(spark))
    hms.close()


def _cols(spark, fq, drop=()):
    return [(f.name, f.dataType.simpleString()) for f in spark.table(fq).schema.fields if f.name not in drop]


def test_tiers_corruption_drilldown_restore(spark, env):
    spark.sql("CREATE DATABASE IF NOT EXISTS it_src")
    spark.sql("DROP TABLE IF EXISTS it_src.v6")
    spark.sql("CREATE TABLE it_src.v6 (id BIGINT, amt DECIMAL(18,2), ts TIMESTAMP, m MAP<STRING,INT>) "
              "PARTITIONED BY (dt STRING) STORED AS PARQUET")
    for d, ids in (("d1", (1, 2, 3)), ("d2", (4, 5))):
        vals = ", ".join(f"({i}, CAST(1234567890123456.{i:02d} AS DECIMAL(18,2)), TIMESTAMP'2026-10-0{i} 01:02:03', "
                         f"map('k', {i}))" for i in ids)
        spark.sql(f"INSERT INTO it_src.v6 PARTITION (dt='{d}') VALUES {vals}")
    tgt = "local.tgt.v6"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.tgt")
    spark.sql(f"DROP TABLE IF EXISTS {tgt}")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, amt DECIMAL(18,2), ts TIMESTAMP_NTZ, m MAP<STRING,INT>, dt STRING) "
              "USING iceberg PARTITIONED BY (dt) TBLPROPERTIES ('format-version'='2')")
    [inv] = inventory.run_inventory(env.hms, env.lister, None, [("it_src", "v6")], "it")
    proj = [p.expr for p in scan_record(inv.record).plans]
    cols = _cols(spark, tgt)
    store = StateStore(MemoryBackend(), "it6")
    pstate = StorePartitionState(store)
    eng = OnPremPush(spark, lister=env.lister, observe_columns=cols)
    runner = st.SparkRunner(spark)

    def cycle():
        listing = hp.list_partitions(env.hms, env.lister, "it_src", "v6", ["dt"], inv.record.location)
        plan = hp.plan_cycle("it_src.v6", ["dt"], listing, pstate, lookback=7, target_bytes=10 ** 9,
                             target_partitioned_by=["dt"])
        out = []
        for bp, parts in hp.batch_plans(plan, table_id="it_src.v6", target_fq=tgt, source="it_src.v6", keys=["dt"],
                                        projection=proj, cycle_id=store.next_cycle_id("it_src.v6"), run_id="it6"):
            store.cycle_event("it_src.v6", bp.cycle_id, "STARTED", batch_id=bp.batch_id, to_wm=bp.to_wm)
            res = eng.run_batch(bp, CTX, parts)
            store.cycle_event("it_src.v6", bp.cycle_id, "COMMITTED", target_snapshot_id=res.target_snapshot_id)
            pstate.record("it_src.v6", bp.cycle_id, parts)
            cm = fp.commit_metrics(spark, tgt, res.target_snapshot_id, cols)
            scope = None
            if bp.method == "partition_replace":
                from h2mi.inventory.describe import parse_partition_spec
                scope = fp.scope_records(spark, tgt, res.target_snapshot_id,
                                         [parse_partition_spec(p) for p in bp.partitions])
            o = cmp.compare_m(res.observed, cm, scope=scope)
            assert cmp.conclude(store, "it_src.v6", bp.cycle_id, cmp.M, res.observed.flat(), {}, o) == "VALIDATED", o
            out.append((bp, res, cm))
        return out

    def l2(cycle_id, res, cm):
        q = fp.scoped_sql(tgt, cols, fp.file_scope(cm.files, "_file"), at=f"VERSION AS OF {res.target_snapshot_id}")
        n, s = runner.execute(q)[0]
        o = cmp.compare_l2(cmp.L2S, (res.observed.rows, res.observed.hash_sum), (n, s))
        return cmp.conclude(store, "it_src.v6", cycle_id, cmp.L2S, {"rows": res.observed.rows}, {"rows": n}, o)

    [(bp1, r1, cm1)] = cycle()
    assert r1.observed.rows == 5 and r1.observed.nulls == {c: 0 for c, _ in cols}
    assert cm1.mins["amt"] == "1234567890123456.01" and cm1.maxs["ts"] == "2026-10-05 01:02:03"
    assert l2(bp1.cycle_id, r1, cm1) == "VERIFIED"

    spark.sql("INSERT INTO it_src.v6 PARTITION (dt='d1') VALUES "
              "(6, CAST(1234567890123456.06 AS DECIMAL(18,2)), TIMESTAMP'2026-10-06 01:02:03', map('k', 6))")
    [(bp2, r2, cm2)] = cycle()
    assert bp2.method == "append_files" and r2.observed.rows == 1
    assert store.watermark("it_src.v6").cycle_id == bp2.cycle_id
    # corruption IN the commit (what L2 exists for): the batch's file is rewritten with +0.01 on an 18-digit decimal,
    # standing in for a projection bug, and the cycle's snapshot is that corrupted state
    spark.sql(f"UPDATE {tgt} SET amt = amt + 0.01 WHERE id = 6")
    bad_snap = spark.sql(f"SELECT snapshot_id FROM {tgt}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
    r2.target_snapshot_id = bad_snap
    cm2 = fp.CommitMetrics(bad_snap, None, sorted(r["p"] for r in spark.sql(
        f"SELECT data_file.file_path p FROM {tgt}.all_entries WHERE snapshot_id = {bad_snap} AND status = 1 "
        "AND data_file.content = 0").collect()), 0, {}, {}, {})
    assert cmp.pending_l2(store, "it_src.v6") == [bp2.cycle_id]
    assert l2(bp2.cycle_id, r2, cm2) == "FAILED"

    # drill-down over the partition: one bucket pair, the key of the corrupted row
    spark.table("it_src.v6").where("dt = 'd1'").selectExpr(*proj).createOrReplaceTempView("v6_src_d1")
    d = drilldown.drill(spark, "v6_src_d1", tgt, cols, runner, source_scope=None, target_scope="t.`dt` = 'd1'",
                        keys=["id"], target_at=f"VERSION AS OF {bad_snap}")
    assert 1 <= len(d.buckets_mismatched) <= 2 and len(d.changed) == 2
    assert {tuple(r.get("source_keys") or r.get("target_keys")) for r in d.sample} == {(6,)}

    # RESTORE to the last VERIFIED cycle; the store voids the failed cycle; the next cycle re-syncs the late file
    plan = rs.plan_restore(store, "it_src.v6", tgt, rollback=rs.IcebergRollback(runner, "local"))
    assert plan.to_cycle == bp1.cycle_id and plan.first_bad_cycle == bp2.cycle_id
    rs.execute_restore(plan, runner, store)
    spark.sql(f"REFRESH TABLE {tgt}")
    assert spark.table(tgt).count() == 5 and store.watermark("it_src.v6").cycle_id == bp1.cycle_id
    [(bp3, r3, cm3)] = cycle()
    assert bp3.method == "append_files" and l2(bp3.cycle_id, r3, cm3) == "VERIFIED"

    # L2-full per partition (VAL-02)
    spark.table("it_src.v6").selectExpr(*proj).createOrReplaceTempView("v6_src")
    src = {r[0]: (int(r[1]), r[2]) for r in runner.execute(fp.partition_fingerprints_sql("v6_src", cols, ["dt"]))}
    tg = {r[0]: (int(r[1]), r[2]) for r in runner.execute(fp.partition_fingerprints_sql(tgt, cols, ["dt"]))}
    assert cmp.compare_partitions(src, tg).match and set(src) == {"d1", "d2"}
    spark.sql(f"DELETE FROM {tgt} WHERE id = 4")
    tg2 = {r[0]: (int(r[1]), r[2]) for r in runner.execute(fp.partition_fingerprints_sql(tgt, cols, ["dt"]))}
    o = cmp.compare_partitions(src, tg2)
    assert not o.match and o.mismatches[0].startswith("partition d2")


def test_merge_batch_tier_m_and_key_scoped_l2(spark, env):
    from h2mi.audit.tagging import batch_tags
    from h2mi.inventory.iceberg_meta import snapshots
    from h2mi.scanner.typemap import quote
    from h2mi.sync import iceberg_mor as mor
    from h2mi.sync.iceberg_append import read_snapshot

    src, tgt = "hms.it_m.v6k", "local.tgt.v6k"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hms.it_m")
    for t in (src, tgt, st.Names(tgt).staging):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(f"CREATE TABLE {src} (id BIGINT, dt STRING, v STRING) USING iceberg PARTITIONED BY (dt) "
              "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read')")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, dt STRING, v STRING) USING iceberg TBLPROPERTIES ('format-version'='2')")
    spark.sql(f"CREATE TABLE {st.Names(tgt).staging} (id BIGINT, dt STRING, v STRING, _h2mi_change STRING, "
              "_h2mi_row_hash BIGINT, _h2mi_batch_id STRING) USING iceberg PARTITIONED BY (_h2mi_batch_id)")
    spark.sql(f"INSERT INTO {src} VALUES (1,'d1','a'),(2,'d1','b'),(3,'d2','c')")
    spark.sql(f"INSERT INTO {tgt} SELECT * FROM {src}")
    s0 = snapshots(spark_sql(spark), src)[-1].snapshot_id
    spark.sql(f"UPDATE {src} SET v = 'x' WHERE id = 2")
    spark.sql(f"DELETE FROM {src} WHERE id = 3")
    cur = snapshots(spark_sql(spark), src)[-1].snapshot_id
    cols = _cols(spark, src)
    proj = [quote(c) for c, _ in cols]
    rows, loc, n = mor.keyed_diff(read_snapshot(spark, src, s0).selectExpr(*proj),
                                  read_snapshot(spark, src, cur).selectExpr(*proj), ["id"], cols, ("dt", "string"))
    res = st.apply_batch(spark, names=st.Names(tgt), uc_catalog="<uc_catalog>", batch_id="m1",
                         tags=batch_tags("it6", "m1", 1, str(cur)), rows=rows, method="upsert", columns=cols,
                         keys=["id"], locality=loc, executor="onprem", runners={"onprem": st.SparkRunner(spark)})
    staged_cols = cols + [("_h2mi_change", "string"), ("_h2mi_row_hash", "bigint")]
    cm = fp.commit_metrics(spark, st.Names(tgt).staging, res.staged_snapshot_id, staged_cols)
    assert cmp.compare_m(res.observed, cm).match and res.observed.rows == 2          # tier M on the staging commit
    expected = fp.aggregate(rows.where("_h2mi_change = 'U'").select(*[quote(c) for c, _ in cols]), cols)
    scope = fp.key_scope(st.Names(tgt).staging, "m1", ["id"], loc.predicate("t"))
    n_t, s_t = st.SparkRunner(spark).execute(fp.scoped_sql(tgt, cols, scope))[0]
    assert cmp.compare_l2(cmp.L2S, (expected.rows, expected.hash_sum), (n_t, s_t)).match      # changed keys only



def test_review_regressions_validation(spark, env):
    """Pinned L2 survives compaction; a sorted target does not double the fingerprint."""
    from h2mi.audit.tagging import batch_tags
    from h2mi.engines.base import BatchPlan

    src, tgt = "hms.it_m.v6s", "local.tgt.v6s"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hms.it_m")
    for t in (src, tgt):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(f"CREATE TABLE {src} (id BIGINT, v STRING) USING iceberg")
    spark.sql(f"INSERT INTO {src} SELECT id, concat('v', id) FROM range(1000)")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, v STRING) USING iceberg")
    spark.sql(f"ALTER TABLE {tgt} WRITE ORDERED BY id")
    s0 = spark.sql(f"SELECT snapshot_id FROM {src}.snapshots").first()[0]
    cols = _cols(spark, tgt)
    eng = OnPremPush(spark, observe_columns=cols)
    runner = st.SparkRunner(spark)
    for i in range(3):
        bp = BatchPlan("it.v6s", tgt, "iceberg-append", f"s{i}", i + 1, None, str(s0), source=src,
                       source_kind="iceberg", kind="HISTORICAL", snapshot_id=s0, predicate=f"id % 3 = {i}",
                       projection=["`id`", "`v`"], tags=batch_tags("it6", f"s{i}", i + 1, str(s0)))
        r = eng.run_batch(bp, CTX)
        cm = fp.commit_metrics(spark, tgt, r.target_snapshot_id, cols)
        assert r.observed.rows == cm.file_records and cmp.compare_m(r.observed, cm).match   # not doubled
        last = (r, cm)
    spark.sql("CALL local.system.rewrite_data_files(table => 'tgt.v6s', options => map('rewrite-all', 'true'))")
    r, cm = last
    unpinned = runner.execute(fp.scoped_sql(tgt, cols, fp.file_scope(cm.files, "_file")))[0]
    pinned = runner.execute(fp.scoped_sql(tgt, cols, fp.file_scope(cm.files, "_file"),
                                          at=f"VERSION AS OF {r.target_snapshot_id}"))[0]
    assert int(unpinned[0]) == 0                                             # compaction removed the commit's files
    assert cmp.compare_l2(cmp.L2S, (r.observed.rows, r.observed.hash_sum), pinned).match
