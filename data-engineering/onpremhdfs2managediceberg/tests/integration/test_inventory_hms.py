"""WP1 acceptance on local Spark + embedded HMS (implementation plan WP1):
  * a table with `timestamp with local time zone` / `uniontype` columns inventories without CANNOT_RECOGNIZE_HIVE_TYPE
    (Spark's own catalog fails on it, D4)
  * partition fingerprints are stable across two runs with no change and differ after a file is appended
  * Iceberg metadata (needs H2MI_ICEBERG_JARS): delete files detected, format version and snapshots read
"""
import os

import pytest

from h2mi.inventory import hdfs, hms_client, inventory
from h2mi.inventory.iceberg_meta import spark_sql

pytestmark = pytest.mark.integration


def _raw_table(spark, db, name, cols, location):
    """Create a table through the Thrift API so the HMS stores type strings Spark cannot create (or read)."""
    jvm = spark._jvm
    api = jvm.org.apache.hadoop.hive.metastore.api
    fields = jvm.java.util.ArrayList()
    for n, t in cols:
        fields.add(api.FieldSchema(n, t, None))
    serde = api.SerDeInfo()
    serde.setSerializationLib("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")
    serde.setParameters(jvm.java.util.HashMap())
    sd = api.StorageDescriptor()
    sd.setCols(fields)
    sd.setLocation(location)
    sd.setInputFormat("org.apache.hadoop.mapred.TextInputFormat")
    sd.setOutputFormat("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat")
    sd.setSerdeInfo(serde)
    t = api.Table()
    t.setDbName(db)
    t.setTableName(name)
    t.setSd(sd)
    t.setPartitionKeys(jvm.java.util.ArrayList())
    t.setTableType("EXTERNAL_TABLE")
    params = jvm.java.util.HashMap()
    params.put("EXTERNAL", "TRUE")
    t.setParameters(params)
    c = hms_client.JvmHmsClient.from_spark(spark, None)
    try:
        c._c.createTable(t)
    finally:
        c.close()


@pytest.fixture(scope="module")
def fixtures(spark):
    root = spark.h2mi_root
    spark.sql("CREATE DATABASE IF NOT EXISTS it_src")
    spark.sql("CREATE TABLE IF NOT EXISTS it_src.clicks (id BIGINT, qty TINYINT, code CHAR(3)) "
              "PARTITIONED BY (dt STRING) STORED AS PARQUET")
    spark.sql("INSERT INTO it_src.clicks PARTITION (dt='2026-10-01') VALUES (1, 1, 'a'), (2, 2, 'b')")
    spark.sql("INSERT INTO it_src.clicks PARTITION (dt='2026-10-02') VALUES (3, 3, 'c')")
    os.makedirs(f"{root}/raw/barrier", exist_ok=True)
    _raw_table(spark, "it_src", "barrier", [("id", "bigint"), ("ts", "timestamp with local time zone"),
                                            ("u", "uniontype<int,string>"), ("iv", "interval_day_time")],
               f"file://{root}/raw/barrier")
    return root


def test_spark_catalog_hits_the_barrier_but_raw_client_does_not(spark, fixtures):
    with pytest.raises(Exception, match="CANNOT_RECOGNIZE_HIVE_TYPE|ParseException|DataType"):
        _ = spark.table("it_src.barrier").schema
    hms = hms_client.JvmHmsClient.from_spark(spark, None)
    try:
        t = hms.table("it_src", "barrier")
        assert [(c.name, c.type) for c in t.columns] == [
            ("id", "bigint"), ("ts", "timestamp with local time zone"), ("u", "uniontype<int,string>"),
            ("iv", "interval_day_time")]
        [inv] = inventory.run_inventory(hms, hdfs.HadoopLister.from_spark(spark), spark_sql(spark),
                                        [("it_src", "barrier")], "it")
        assert inv.record.error is None and inv.record.storage_family == "read_through"
        with pytest.raises(hms_client.SourceNotFound):
            hms.table("it_src", "does_not_exist")
    finally:
        hms.close()


def test_partition_fingerprints_stable_then_change(spark, fixtures):
    hms = hms_client.JvmHmsClient.from_spark(spark, None, page_size=1)
    lister = hdfs.HadoopLister.from_spark(spark)
    try:
        targets = inventory.expand(hms, dbs=["it_src"])
        assert ("it_src", "clicks") in targets
        a = next(inventory.run_inventory(hms, lister, None, [("it_src", "clicks")], "r1"))
        b = next(inventory.run_inventory(hms, lister, None, [("it_src", "clicks")], "r2"))
        assert a.record.error is None and a.record.partitions == 2 and a.record.files >= 2
        assert a.record.columns() == [("id", "bigint"), ("qty", "tinyint"), ("code", "char(3)"), ("dt", "string")]
        assert [p.fp_digest for p in a.partitions] == [p.fp_digest for p in b.partitions]
        spark.sql("INSERT INTO it_src.clicks PARTITION (dt='2026-10-01') VALUES (9, 9, 'z')")   # late data
        c = next(inventory.run_inventory(hms, lister, None, [("it_src", "clicks")], "r3"))
        old = {p.partition_key: p.fp_digest for p in a.partitions}
        new = {p.partition_key: p.fp_digest for p in c.partitions}
        assert new["dt=2026-10-01"] != old["dt=2026-10-01"] and new["dt=2026-10-02"] == old["dt=2026-10-02"]
    finally:
        hms.close()


def test_iceberg_metadata(spark, fixtures):
    if not spark.h2mi_iceberg:
        pytest.skip("set H2MI_ICEBERG_JARS to local iceberg-spark-runtime jars")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hms.it_ice")
    spark.sql("CREATE TABLE IF NOT EXISTS hms.it_ice.mor (id BIGINT, v STRING) USING iceberg "
              "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')")
    # one data file, so the DELETE below writes a position-delete file instead of dropping a whole file
    spark.sql("INSERT INTO hms.it_ice.mor SELECT /*+ REPARTITION(1) */ * FROM VALUES (1, 'a'), (2, 'b') AS v(id, v)")
    spark.sql("DELETE FROM hms.it_ice.mor WHERE id = 1")
    hms = hms_client.JvmHmsClient.from_spark(spark, None)
    try:
        [inv] = inventory.run_inventory(hms, hdfs.HadoopLister.from_spark(spark), spark_sql(spark),
                                        [("it_ice", "mor")], "it")
    finally:
        hms.close()
    r = inv.record
    assert r.error is None and r.table_type == "ICEBERG" and r.iceberg_format_version == 2
    assert r.has_delete_files and r.delete_files["position_deletes"] >= 1 and r.snapshot_count == 2


def test_iceberg_empty_and_transform_partitioned(spark, fixtures):
    """Review regressions on a real catalog: an empty table (current-snapshot-id = none), PARTITIONED BY (c, days(ts)),
    and all_manifests listing a manifest once per referencing snapshot."""
    if not spark.h2mi_iceberg:
        pytest.skip("set H2MI_ICEBERG_JARS to local iceberg-spark-runtime jars")
    from h2mi.inventory import iceberg_meta

    spark.sql("CREATE NAMESPACE IF NOT EXISTS hms.it_ice")
    spark.sql("CREATE TABLE IF NOT EXISTS hms.it_ice.empty (id BIGINT) USING iceberg")
    spark.sql("CREATE TABLE IF NOT EXISTS hms.it_ice.ev (c STRING, ts TIMESTAMP) USING iceberg "
              "PARTITIONED BY (c, days(ts))")
    for i in range(3):
        spark.sql(f"INSERT INTO hms.it_ice.ev VALUES ('c{i}', TIMESTAMP'2026-10-0{i + 1} 00:00:00')")
    hms = hms_client.JvmHmsClient.from_spark(spark, None)
    try:
        out = {i.record.table_id: i.record for i in inventory.run_inventory(
            hms, hdfs.HadoopLister.from_spark(spark), spark_sql(spark), [("it_ice", "empty"), ("it_ice", "ev")], "it")}
    finally:
        hms.close()
    assert out["it_ice.empty"].error is None and out["it_ice.empty"].current_snapshot_id is None
    ev = out["it_ice.ev"]
    assert ev.error is None and ev.partition_keys == ["c", "days(ts)"] and ev.partitions == 3
    assert ev.last_modified_ms and ev.snapshot_count == 3
    sql = spark_sql(spark)
    snaps = [s.snapshot_id for s in iceberg_meta.snapshots(sql, "hms.it_ice.ev")]
    rows = iceberg_meta.manifests_added(sql, "hms.it_ice.ev", snaps)
    assert len(rows) == len({r["path"] for r in rows}) == 3
