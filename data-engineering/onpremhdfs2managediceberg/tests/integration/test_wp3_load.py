"""WP3 acceptance (implementation plan WP3) on local Spark + embedded HMS, a local Iceberg catalog standing in for MI:
  * historical load of a 3-partition Hive table and of an Iceberg table, one tagged commit per batch
  * a late file in an old Hive partition is picked up by fingerprint and appended (file-delta, no duplicates)
  * a rewritten Hive partition is replaced (overwritePartitions); an Iceberg append range syncs incrementally
"""
import types

import pytest

from h2mi.engines.onprem_push import OnPremPush
from h2mi.inventory import hdfs, hms_client, inventory
from h2mi.inventory.iceberg_meta import snapshots, spark_sql
from h2mi.scanner.classify import scan_record
from h2mi.sync import hive_partition as hp
from h2mi.sync import iceberg_append as ia

pytestmark = pytest.mark.integration
CTX = types.SimpleNamespace(run_id="it-run")


@pytest.fixture(scope="module")
def env(spark):
    if not spark.h2mi_iceberg:
        pytest.skip("set H2MI_ICEBERG_JARS to local iceberg-spark-runtime jars")
    hms = hms_client.JvmHmsClient.from_spark(spark, None, page_size=2)
    yield types.SimpleNamespace(hms=hms, lister=hdfs.HadoopLister.from_spark(spark), sql=spark_sql(spark))
    hms.close()


def _projection(env, table_id):
    db, t = table_id.split(".")
    [inv] = inventory.run_inventory(env.hms, env.lister, env.sql, [(db, t)], "it")
    r = scan_record(inv.record)
    assert r.loadable, r.blockers
    return inv.record, [p.expr for p in r.plans]


def _tagged(spark, fq):
    return [r for r in spark.sql(f"SELECT summary FROM {fq}.snapshots").collect()
            if "h2mi.batch_id" in (r["summary"] or {})]


def _hive_cycle(spark, env, state, rec, proj, target, cycle, **kw):
    listing = hp.list_partitions(env.hms, env.lister, "it_src", "wp3", ["dt"], rec.location)
    plan = hp.plan_cycle("it_src.wp3", ["dt"], listing, state, lookback=7, target_partitioned_by=["dt"], **kw)
    eng = OnPremPush(spark, lister=env.lister)
    results = []
    for bp, parts in hp.batch_plans(plan, table_id="it_src.wp3", target_fq=target, source="it_src.wp3", keys=["dt"],
                                    projection=proj, cycle_id=cycle, run_id=CTX.run_id):
        res = eng.run_batch(bp, CTX, parts)
        assert res.tags_found and res.target_snapshot_id
        state.mark_synced("it_src.wp3", parts)
        results.append((bp, res))
    return plan, results


def test_hive_historical_late_file_and_rewrite(spark, env):
    spark.sql("CREATE DATABASE IF NOT EXISTS it_src")
    spark.sql("DROP TABLE IF EXISTS it_src.wp3")
    spark.sql("CREATE TABLE it_src.wp3 (id BIGINT, qty TINYINT, ts TIMESTAMP) PARTITIONED BY (dt STRING) STORED AS PARQUET")
    for d, ids in (("2026-10-01", (1, 2)), ("2026-10-02", (3, 4)), ("2026-10-03", (5,))):
        vals = ", ".join(f"({i}, {i}, TIMESTAMP'2026-10-01 0{i}:00:00')" for i in ids)
        spark.sql(f"INSERT INTO it_src.wp3 PARTITION (dt='{d}') VALUES {vals}")
    tgt = "local.tgt.wp3"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.tgt")
    spark.sql(f"DROP TABLE IF EXISTS {tgt}")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, qty INT, ts TIMESTAMP_NTZ, dt STRING) USING iceberg "
              "PARTITIONED BY (dt) TBLPROPERTIES ('format-version'='2')")
    rec, proj = _projection(env, "it_src.wp3")
    assert proj[1] == "CAST(`qty` AS INT) AS `qty`" and "TIMESTAMP_NTZ" in proj[2]
    state = hp.MemoryPartitionState()

    # historical: 3 partitions, packed into 2 batches -> 2 tagged commits
    sizes = sorted(sum(f.size for f in st) for _, st in
                   hp.list_partitions(env.hms, env.lister, "it_src", "wp3", ["dt"], rec.location).values())
    plan, res = _hive_cycle(spark, env, state, rec, proj, tgt, 1, target_bytes=sizes[-1] + sizes[0])
    historical_commits = len(res)
    assert len(res) == len(plan.batches) >= 2 and len(_tagged(spark, tgt)) == len(res)
    assert spark.table(tgt).count() == 5 and plan.new_hwm == "dt=2026-10-03"
    assert {r["summary"]["h2mi.batch_id"] for r in _tagged(spark, tgt)} == {bp.batch_id for bp, _ in res}

    # nothing changed: no batches
    plan, res = _hive_cycle(spark, env, state, rec, proj, tgt, 2, target_bytes=10 ** 9)
    assert res == [] and plan.unchanged == 3

    # late file in an old partition -> append_files, only the new rows
    spark.sql("INSERT INTO it_src.wp3 PARTITION (dt='2026-10-01') VALUES (6, 6, TIMESTAMP'2026-10-01 06:00:00')")
    plan, res = _hive_cycle(spark, env, state, rec, proj, tgt, 3, target_bytes=10 ** 9)
    assert [bp.method for bp, _ in res] == ["append_files"] and res[0][1].rows_written == 1
    assert spark.table(tgt).count() == 6 == spark.table(tgt).select("id").distinct().count()

    # rewritten partition -> overwritePartitions, tag carried
    spark.sql("INSERT OVERWRITE TABLE it_src.wp3 PARTITION (dt='2026-10-02') VALUES (30, 3, TIMESTAMP'2026-10-02 00:00:00')")
    plan, res = _hive_cycle(spark, env, state, rec, proj, tgt, 4, target_bytes=10 ** 9)
    assert [bp.method for bp, _ in res] == ["partition_replace"]
    got = sorted(r["id"] for r in spark.table(tgt).collect())
    assert got == sorted(r["id"] for r in spark.table("it_src.wp3").collect()) == [1, 2, 5, 6, 30]
    assert len(_tagged(spark, tgt)) == historical_commits + 2          # + the append_files and the replace commits

    # running the same batch twice is refused (reconcile, never re-run a committed batch)
    from h2mi.util.errors import BlockedError
    with pytest.raises(BlockedError, match="already committed"):
        OnPremPush(spark).run_batch(res[0][0], CTX)


def test_iceberg_historical_then_append_range(spark, env):
    src, tgt = "hms.it_ice.wp3", "local.tgt.wp3_ice"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hms.it_ice")
    spark.sql(f"DROP TABLE IF EXISTS {src}")
    spark.sql(f"CREATE TABLE {src} (id BIGINT, v STRING, dt STRING) USING iceberg PARTITIONED BY (dt) "
              "TBLPROPERTIES ('format-version'='2')")
    spark.sql(f"INSERT INTO {src} VALUES (1, 'a', 'd1'), (2, 'b', 'd2')")
    spark.sql(f"INSERT INTO {src} VALUES (3, 'c', 'd1')")
    spark.sql(f"DROP TABLE IF EXISTS {tgt}")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, v STRING, dt STRING) USING iceberg PARTITIONED BY (dt) "
              "TBLPROPERTIES ('format-version'='2')")
    rec, proj = _projection(env, "it_ice.wp3")
    s0 = rec.current_snapshot_id
    assert rec.spec_ids == [0] and rec.partition_keys == ["dt"]
    slices = ia.plan_historical(env.sql, src, rec.partition_keys, s0, target_bytes=1, total_bytes=rec.bytes,
                                spec_ids=rec.spec_ids)
    assert len(slices) == 2
    eng = OnPremPush(spark)
    for bp in ia.batch_plans(table_id="it_ice.wp3", target_fq=tgt, source=src, projection=proj, cycle_id=1,
                             run_id=CTX.run_id, historical=slices, s0=s0):
        assert eng.run_batch(bp, CTX).tags_found
    assert spark.table(tgt).count() == 3 and len(_tagged(spark, tgt)) == 2

    spark.sql(f"INSERT INTO {src} VALUES (4, 'd', 'd3')")                 # after S0
    spark.sql(f"INSERT INTO {src} VALUES (5, 'e', 'd1')")
    snaps = snapshots(env.sql, src)
    mode, ranges = ia.plan_incremental(snaps, s0, snaps[-1].snapshot_id, has_live_delete_files=False, keys=[],
                                       configured_mode="auto", target_bytes=1)
    assert mode == "iceberg-append" and len(ranges) == 2
    for bp in ia.batch_plans(table_id="it_ice.wp3", target_fq=tgt, source=src, projection=proj, cycle_id=2,
                             run_id=CTX.run_id, subranges=ranges):
        r = eng.run_batch(bp, CTX)
        assert r.tags_found and r.rows_written == 1
    assert sorted(x["id"] for x in spark.table(tgt).collect()) == [1, 2, 3, 4, 5]
    last = [r["summary"] for r in spark.sql(f"SELECT summary FROM {tgt}.snapshots ORDER BY committed_at").collect()][-1]
    assert last["h2mi.src_watermark"] == str(snaps[-1].snapshot_id)


def test_review_regressions_hive(spark, env):
    """Review findings on real Spark: a file landing between planning and the write is not duplicated later (#1),
    an emptied partition is cleared on the target (#5), a zero-row late file does not block append_files (#6)."""
    import glob
    import shutil

    spark.sql("CREATE DATABASE IF NOT EXISTS it_src")
    spark.sql("DROP TABLE IF EXISTS it_src.wp3")
    spark.sql("CREATE TABLE it_src.wp3 (id BIGINT, qty TINYINT, ts TIMESTAMP) PARTITIONED BY (dt STRING) STORED AS PARQUET")
    spark.sql("INSERT INTO it_src.wp3 PARTITION (dt='d1') VALUES (1, 1, NULL), (2, 2, NULL)")
    spark.sql("INSERT INTO it_src.wp3 PARTITION (dt='d2') VALUES (3, 3, NULL)")
    tgt = "local.tgt.wp3r"
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.tgt")
    spark.sql(f"DROP TABLE IF EXISTS {tgt}")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, qty INT, ts TIMESTAMP_NTZ, dt STRING) USING iceberg PARTITIONED BY (dt) "
              "TBLPROPERTIES ('format-version'='2')")
    rec, proj = _projection(env, "it_src.wp3")
    state, eng = hp.MemoryPartitionState(), OnPremPush(spark, lister=env.lister)

    def cycle(n, between=None):
        listing = hp.list_partitions(env.hms, env.lister, "it_src", "wp3", ["dt"], rec.location)
        plan = hp.plan_cycle("it_src.wp3", ["dt"], listing, state, lookback=7, target_bytes=10 ** 9,
                             target_partitioned_by=["dt"])
        if between:
            between()
        out = []
        for bp, parts in hp.batch_plans(plan, table_id="it_src.wp3", target_fq=tgt, source="it_src.wp3", keys=["dt"],
                                        projection=proj, cycle_id=n, run_id=CTX.run_id):
            out.append((bp.method, eng.run_batch(bp, CTX, parts)))
            state.mark_synced("it_src.wp3", parts)
        return out

    def ids():
        return sorted(r["id"] for r in spark.table(tgt).collect())

    # 1. a file lands after planning, before the write: not read now, appended exactly once next cycle
    res = cycle(1, between=lambda: spark.sql("INSERT INTO it_src.wp3 PARTITION (dt='d1') VALUES (99, 9, NULL)"))
    assert ids() == [1, 2, 3] and res[0][1].source_changed == ["dt=d1"]
    assert [m for m, _ in cycle(2)] == ["append_files"] and ids() == [1, 2, 3, 99]
    assert cycle(3) == [] and ids() == [1, 2, 3, 99]

    # 6. a zero-row late file (Parquet footer only) in d2: append_files must not block
    tmp = f"{spark.h2mi_root}/empty_parquet"
    spark.sql("SELECT CAST(1 AS BIGINT) id, CAST(1 AS TINYINT) qty, CAST(NULL AS TIMESTAMP) ts WHERE 1 = 0") \
        .coalesce(1).write.parquet(tmp)                                         # test fixture, not a writer
    [empty] = glob.glob(f"{tmp}/part-*.parquet")
    d2 = rec.location.replace("file:", "") + "/dt=d2"
    shutil.copy(empty, f"{d2}/zz_empty_000")
    res = cycle(4)
    assert [m for m, _ in res] == ["append_files"] and ids() == [1, 2, 3, 99]

    # 5. d2 rewritten to nothing: the target partition is cleared
    spark.sql("INSERT OVERWRITE TABLE it_src.wp3 PARTITION (dt='d2') "
              "SELECT CAST(1 AS BIGINT), CAST(1 AS TINYINT), CAST(NULL AS TIMESTAMP) WHERE 1 = 0")
    res = cycle(5)
    assert [m for m, _ in res] == ["partition_replace"] and res[0][1].tags_found
    assert ids() == [1, 2, 99] == sorted(r["id"] for r in spark.table("it_src.wp3").collect())
