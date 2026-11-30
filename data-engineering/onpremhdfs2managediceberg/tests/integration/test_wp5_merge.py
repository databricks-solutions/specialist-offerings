"""WP5 acceptance (L-2 shape) on local Spark + Iceberg 1.12, the on-prem executor standing in for the SQL warehouse
(the statements are the same text; DBSQL runs them with UC names). After every cycle the target equals the source:
L0 count, L1 fingerprint, L2 multiset (duplicates included)."""
import pytest

from h2mi.audit.tagging import batch_tags
from h2mi.inventory.iceberg_meta import ancestry_range, snapshots, spark_sql
from h2mi.planner.modes import resolve_mode
from h2mi.scanner.typemap import quote
from h2mi.sync import hash_diff as hd
from h2mi.sync import iceberg_mor as mor
from h2mi.sync import staging as st
from h2mi.sync.iceberg_append import read_snapshot
from h2mi.sync.iceberg_upsert import prepare
from h2mi.util.errors import BlockedError
from h2mi.validate.canonical import fingerprint, multiset_diff

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def ice(spark):
    if not spark.h2mi_iceberg:
        pytest.skip("set H2MI_ICEBERG_JARS to local iceberg-spark-runtime jars")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hms.it_m")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.tgt")
    return spark


MOR = ("TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
       "'write.merge.mode'='merge-on-read')")


def _tables(spark, src, tgt, ddl_cols, src_part="PARTITIONED BY (dt)", tgt_part="", props=MOR):
    for t in (src, tgt, st.Names(tgt).staging):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(f"CREATE TABLE {src} ({ddl_cols}) USING iceberg {src_part} {props}")
    spark.sql(f"CREATE TABLE {tgt} ({ddl_cols}) USING iceberg {tgt_part} TBLPROPERTIES ('format-version'='2')")
    spark.sql(f"CREATE TABLE {st.Names(tgt).staging} ({ddl_cols}, _h2mi_change STRING, _h2mi_row_hash BIGINT, "
              "_h2mi_batch_id STRING) USING iceberg PARTITIONED BY (_h2mi_batch_id) TBLPROPERTIES ('format-version'='2')")


def _cols(spark, fq):
    return [(f.name, f.dataType.simpleString()) for f in spark.table(fq).schema.fields]


def _in_sync(spark, src, tgt):
    a, b = spark.table(src), spark.table(tgt)
    assert a.count() == b.count()                                           # L0
    assert str(fingerprint(spark, a)) == str(fingerprint(spark, b))          # L1
    assert multiset_diff(spark, a, b) == (0, 0)                              # L2


def _range(spark, src, s0):
    snaps = snapshots(spark_sql(spark), src)
    cur = snaps[-1].snapshot_id
    chain = ancestry_range(snaps, s0, cur)
    return cur, [s.snapshot_id for s in chain if s.operation != "replace"], [s.operation for s in chain]


def _apply(spark, tgt, bid, rows, method, cols, **kw):
    return st.apply_batch(spark, names=st.Names(tgt), uc_catalog="<uc_catalog>", batch_id=bid,
                          tags=batch_tags("it", bid, 1, "x"), rows=rows, method=method, columns=cols,
                          executor="onprem", runners={"onprem": st.SparkRunner(spark)}, **kw)


def _scopes(spark, src, ids):
    touched = mor.touched_partitions(spark_sql(spark), src, ids)
    spec_map = mor.specs(spark, src)
    types = {c.lower(): t for c, t in _cols(spark, src)}
    return mor.scope_of(touched, spec_map, types), mor.scope_of(touched, spec_map, types, alias="t")


def test_mor_keyed_merge_reconcile_and_single_batch(ice):
    spark, src, tgt = ice, "hms.it_m.mork", "local.tgt.mork"
    _tables(spark, src, tgt, "id BIGINT, dt STRING, v STRING")
    spark.sql(f"INSERT INTO {src} VALUES (1,'d1','a'),(2,'d1','b'),(3,'d2','c'),(4,'d2','d'),(5,'d3','e'),(6,'d3','f')")
    spark.sql(f"INSERT INTO {tgt} SELECT * FROM {src}")                     # historical (WP3 path)
    s0 = snapshots(spark_sql(spark), src)[-1].snapshot_id
    spark.sql(f"UPDATE {src} SET v = 'x' WHERE id = 2")
    spark.sql(f"DELETE FROM {src} WHERE id = 3")
    spark.sql(f"INSERT INTO {src} VALUES (10, 'd3', 'n')")
    spark.sql(f"UPDATE {src} SET dt = 'd3' WHERE id = 1")                    # the locality value moves
    cur, ids, ops = _range(spark, src, s0)
    assert resolve_mode("iceberg", ops, True, ["id"]) == "iceberg-mor"
    scope, scope_t = _scopes(spark, src, ids)
    assert "d1" in scope and "d2" in scope and "d3" in scope
    cols = _cols(spark, src)
    proj = [quote(c) for c, _ in cols]
    old = read_snapshot(spark, src, s0, scope).selectExpr(*proj)
    new = read_snapshot(spark, src, cur, scope).selectExpr(*proj)
    rows, loc, n = mor.keyed_diff(old, new, ["id"], cols, locality=("dt", "string"))
    assert n == 4 and (loc.lo, loc.hi) == ("'d1'", "'d3'")                   # both images: d1 (old id 1) .. d3
    res = _apply(spark, tgt, "k1", rows, "upsert", cols, keys=["id"], locality=loc)
    assert res.staged_rows == 4 and res.target_snapshot_id
    _in_sync(spark, src, tgt)
    st.remerge(res.details(), {"onprem": st.SparkRunner(spark)})            # reconcile re-MERGE: idempotent
    _in_sync(spark, src, tgt)

    # one batch staged at a time
    spark.sql(f"UPDATE {src} SET v = 'y' WHERE id = 4")
    cur2, ids2, _ = _range(spark, src, cur)
    scope2, _ = _scopes(spark, src, ids2)
    old2 = read_snapshot(spark, src, cur, scope2).selectExpr(*proj)
    new2 = read_snapshot(spark, src, cur2, scope2).selectExpr(*proj)
    rows2, loc2, _ = mor.keyed_diff(old2, new2, ["id"], cols, locality=("dt", "string"))
    with pytest.raises(BlockedError, match="still staged"):
        _apply(spark, tgt, "k2", rows2, "upsert", cols, keys=["id"], locality=loc2)
    st.SparkRunner(spark).execute(st.clear_sql(st.Names(tgt), "k1"))
    assert st.staged_batches(spark, st.Names(tgt)) == set()

    # crash between the staging commit and the MERGE: the re-run finds the staging tag, merges, never re-stages
    st.stage(rows2, st.Names(tgt), "k2", batch_tags("it", "k2", 2, "x"))
    res2 = _apply(spark, tgt, "k2", rows2, "upsert", cols, keys=["id"], locality=loc2)
    assert res2.staged_rows == 1
    assert spark.sql(f"SELECT count(*) n FROM {st.Names(tgt).staging} WHERE _h2mi_batch_id = 'k2'").first()["n"] == 1
    _in_sync(spark, src, tgt)


def test_cow_upsert_via_changelog(ice):
    spark, src, tgt = ice, "hms.it_m.cowk", "local.tgt.cowk"
    _tables(spark, src, tgt, "id BIGINT, dt STRING, v STRING", props="TBLPROPERTIES ('format-version'='2')")
    spark.sql(f"INSERT INTO {src} VALUES (1,'d1','a'),(2,'d1','b'),(3,'d2','c')")
    spark.sql(f"INSERT INTO {tgt} SELECT * FROM {src}")
    s0 = snapshots(spark_sql(spark), src)[-1].snapshot_id
    spark.sql(f"UPDATE {src} SET v = 'x' WHERE id = 1")
    spark.sql(f"UPDATE {src} SET v = 'y' WHERE id = 1")                      # two changes to one key: net = last
    spark.sql(f"DELETE FROM {src} WHERE id = 3")
    spark.sql(f"INSERT INTO {src} VALUES (4, 'd2', 'n')")
    cur, _, ops = _range(spark, src, s0)
    has_deletes = spark.sql(f"SELECT count(*) n FROM {src}.delete_files").first()["n"] > 0
    assert not has_deletes and resolve_mode("iceberg", ops, False, ["id"]) == "iceberg-upsert"
    cols = _cols(spark, src)
    rows, loc = prepare(spark, catalog="hms", table="it_m.cowk", keys=["id"], start=s0, end=cur,
                        projection=[quote(c) for c, _ in cols], locality=("dt", "string"))
    assert sorted((r["id"], r["_h2mi_change"]) for r in rows.collect()) == [(1, "U"), (3, "D"), (4, "U")]
    _apply(spark, tgt, "u1", rows, "upsert", cols, keys=["id"], locality=loc)
    _in_sync(spark, src, tgt)


def test_mor_keyless_row_value_and_slice_replace(ice):
    spark, src = ice, "hms.it_m.monk"
    tgt_p, tgt_c = "local.tgt.monk_p", "local.tgt.monk_c"
    _tables(spark, src, tgt_p, "dt STRING, v STRING", tgt_part="PARTITIONED BY (dt)")
    for t in (tgt_c, st.Names(tgt_c).staging):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(f"CREATE TABLE {tgt_c} (dt STRING, v STRING) USING iceberg {MOR}")      # clustered stand-in: MoR
    spark.sql(f"CREATE TABLE {st.Names(tgt_c).staging} (dt STRING, v STRING, _h2mi_change STRING, "
              "_h2mi_row_hash BIGINT, _h2mi_batch_id STRING) USING iceberg PARTITIONED BY (_h2mi_batch_id)")
    spark.sql(f"INSERT INTO {src} VALUES ('d1','a'),('d1','a'),('d1','b'),('d2','c'),('d3','q')")
    for t in (tgt_p, tgt_c):
        spark.sql(f"INSERT INTO {t} SELECT * FROM {src}")
    s0 = snapshots(spark_sql(spark), src)[-1].snapshot_id
    spark.sql(f"UPDATE {src} SET v = 'z' WHERE v = 'b'")
    spark.sql(f"INSERT INTO {src} VALUES ('d1', 'a')")                       # a third duplicate
    spark.sql(f"DELETE FROM {src} WHERE v = 'c'")
    cur, ids, ops = _range(spark, src, s0)
    assert resolve_mode("iceberg", ops, True, []) == "iceberg-mor"
    scope, scope_t = _scopes(spark, src, ids)
    assert "d3" not in scope                                                 # untouched partition stays out
    cols = _cols(spark, src)
    proj = [quote(c) for c, _ in cols]
    old = read_snapshot(spark, src, s0, scope).selectExpr(*proj)
    new = read_snapshot(spark, src, cur, scope).selectExpr(*proj)
    rows, delta, in_scope = mor.keyless_diff(old, new, cols)
    assert delta == 4 and in_scope == 4                                      # b->z (2), +a, -c
    _apply(spark, tgt_p, "r1", rows, "row_value_replace", cols, scope_t=scope_t)
    _in_sync(spark, src, tgt_p)
    with pytest.raises(BlockedError, match="copy-on-write"):                 # partitioned CoW: use overwrite instead
        _apply(spark, tgt_p, "s0", mor.full_rows(new, cols), "slice_replace", cols, scope_t=scope_t)
    _apply(spark, tgt_c, "s1", mor.full_rows(new, cols), "slice_replace", cols, scope_t=scope_t)
    _in_sync(spark, src, tgt_c)


def test_hive_hash_diff_restate(ice):
    spark = ice
    spark.sql("CREATE DATABASE IF NOT EXISTS it_src")
    spark.sql("DROP TABLE IF EXISTS it_src.hd")
    spark.sql("CREATE TABLE it_src.hd (id BIGINT, v STRING) PARTITIONED BY (dt STRING) STORED AS PARQUET")
    spark.sql("INSERT INTO it_src.hd PARTITION (dt='d1') SELECT id, concat('v', id) FROM range(1000)")
    spark.sql("INSERT INTO it_src.hd PARTITION (dt='d2') VALUES (5000, 'other')")
    tgt = "local.tgt.hd"
    for t in (tgt, st.Names(tgt).staging):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, v STRING, dt STRING) USING iceberg PARTITIONED BY (dt)")
    spark.sql(f"CREATE TABLE {st.Names(tgt).staging} (id BIGINT, v STRING, dt STRING, _h2mi_change STRING, "
              "_h2mi_row_hash BIGINT, _h2mi_batch_id STRING) USING iceberg PARTITIONED BY (_h2mi_batch_id)")
    spark.sql(f"INSERT INTO {tgt} SELECT id, v, dt FROM it_src.hd")
    # the partition is rewritten in place with one row changed (compaction-like INSERT OVERWRITE)
    spark.sql("INSERT OVERWRITE TABLE it_src.hd PARTITION (dt='d1') "
              "SELECT id, CASE WHEN id = 7 THEN 'changed' ELSE concat('v', id) END FROM range(1000)")
    cols = _cols(spark, tgt)
    src_df = spark.table("it_src.hd").where("dt = 'd1'").selectExpr(*[quote(c) for c, _ in cols])
    src_df.createOrReplaceTempView("h2mi_src_hd")
    d = hd.diff(spark, "h2mi_src_hd", tgt, cols, st.SparkRunner(spark), source_scope=None,
                target_scope="`dt` = 'd1'")
    assert d.buckets_mismatched <= 2 and d.changed_rows == 2 and d.source_rows == 1000
    rows = hd.staging_rows(spark, src_df, cols, d)
    res = _apply(spark, tgt, "h1", rows, "row_value_replace", cols, scope_t="t.`dt` = 'd1'")
    staged = {r["_h2mi_change"]: r["n"] for r in spark.sql(
        f"SELECT _h2mi_change, count(*) n FROM {st.Names(tgt).staging} WHERE _h2mi_batch_id = 'h1' GROUP BY 1").collect()}
    assert staged == {"INS": 1, "DEL": 2} and res.staged_rows == 3          # one data row + two hash markers
    a = spark.table("it_src.hd").selectExpr(*[quote(c) for c, _ in cols])
    assert multiset_diff(spark, a, spark.table(tgt)) == (0, 0)


def test_routing_from_target_file_metrics(ice):
    """D11 / INC-16: the on-prem MERGE download estimate comes from <tgt>.files bounds and column sizes."""
    from h2mi.planner.executor import column_fraction, file_bounds, route

    spark, tgt = ice, "local.tgt.route"
    spark.sql(f"DROP TABLE IF EXISTS {tgt}")
    spark.sql(f"CREATE TABLE {tgt} (id BIGINT, dt STRING, payload STRING) USING iceberg PARTITIONED BY (dt) {MOR}")
    for d in ("d1", "d2", "d3"):
        spark.sql(f"INSERT INTO {tgt} SELECT id, '{d}', repeat('x', 200) FROM range(200)")
    files = file_bounds(spark, tgt, "dt")
    assert len(files) == 3 and {f[1] for f in files} == {"d1", "d2", "d3"}
    frac = column_fraction(spark, tgt, ["id", "dt"])
    assert 0 < frac < 0.5                                                    # the payload dominates
    ex, est = route(spark, tgt, column="dt", lo="d2", hi="d2", read_columns=["id", "dt"], configured="auto",
                    budget_bytes=10 ** 9)
    assert ex == "onprem" and est.candidate_files == 1 and est.expected_download_bytes < est.candidate_bytes
    ex2, _ = route(spark, tgt, column="dt", lo="d1", hi="d3", read_columns=None, configured="auto", budget_bytes=1)
    assert ex2 == "databricks"                                               # over budget -> warehouse (default)
    _, cow = route(spark, tgt, column="dt", lo="d2", hi="d2", read_columns=["id", "dt"], configured="auto",
                   budget_bytes=10 ** 9, merge_on_read=False)
    assert cow.expected_download_bytes == cow.candidate_bytes               # copy-on-write reads whole files
    _, forced = route(spark, tgt, column="dt", lo="d2", hi="d2", read_columns=None, configured="databricks",
                      budget_bytes=1)
    assert forced.candidate_files == 1                                       # recorded even when forced (NFR-11)
    _, full = route(spark, tgt, column="dt", lo="d2", hi="d2", read_columns=None, configured="auto",
                    budget_bytes=10 ** 9, full_scan=True)
    assert full.candidate_files == 3                                         # slice_replace cannot prune
    assert route(spark, tgt, column="dt", lo="d1", hi="d1", read_columns=None, configured="databricks",
                 budget_bytes=10 ** 12)[0] == "databricks"



def _mor_cycle(spark, src, tgt, s0, keys, locality, **kw):
    cur, ids, _ = _range(spark, src, s0)
    scope, scope_t = _scopes(spark, src, ids)
    cols = _cols(spark, src)
    proj = [quote(c) for c, _ in cols]
    old = read_snapshot(spark, src, s0, scope).selectExpr(*proj)
    new = read_snapshot(spark, src, cur, scope).selectExpr(*proj)
    rows, loc, n = mor.keyed_diff(old, new, keys, cols, locality=locality)
    return cur, scope, rows, loc, n, cols


def test_review_regressions_merge(ice):
    import os
    import time

    spark = ice

    # 1. timestamptz locality + identity timestamp partitions on a driver west of UTC: no duplicate, no missed scope
    old_tz = os.environ.get("TZ")
    os.environ["TZ"] = "America/New_York"
    time.tzset()
    try:
        src, tgt = "hms.it_m.tsk", "local.tgt.tsk"
        _tables(spark, src, tgt, "id BIGINT, ts TIMESTAMP, v STRING", src_part="PARTITIONED BY (ts)")
        spark.sql(f"INSERT INTO {src} VALUES (1, TIMESTAMP'2026-10-01 03:00:00+00:00', 'a'), "
                  "(2, TIMESTAMP'2026-10-02 03:00:00+00:00', 'b')")
        spark.sql(f"INSERT INTO {tgt} SELECT * FROM {src}")
        s0 = snapshots(spark_sql(spark), src)[-1].snapshot_id
        spark.sql(f"UPDATE {src} SET v = 'x' WHERE id = 1")
        cur, scope, rows, loc, n, cols = _mor_cycle(spark, src, tgt, s0, ["id"], ("ts", "timestamp"))
        assert spark.table(src).where(scope).count() == 1                     # the scope matches the partition
        assert loc.lo.startswith("timestamp_micros(")
        _apply(spark, tgt, "tz1", rows, "upsert", cols, keys=["id"], locality=loc)
        _in_sync(spark, src, tgt)
    finally:
        if old_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = old_tz
        time.tzset()

    # 2. decimals beyond double precision; 5. a NULL key; string locality with a quote and a backslash
    src, tgt = "hms.it_m.deck", "local.tgt.deck"
    _tables(spark, src, tgt, "id BIGINT, loc STRING, amt DECIMAL(18,2)", src_part="")
    spark.sql(f"INSERT INTO {src} VALUES (1, 'a\\\\b''c', 1234567890123456.78), (NULL, 'z', 1.00)")
    spark.sql(f"INSERT INTO {tgt} SELECT * FROM {src}")
    s0 = snapshots(spark_sql(spark), src)[-1].snapshot_id
    spark.sql(f"UPDATE {src} SET amt = 1234567890123456.79 WHERE id = 1")     # +0.01 at 18 digits
    spark.sql(f"UPDATE {src} SET amt = 2.00 WHERE id IS NULL")
    cur, scope, rows, loc, n, cols = _mor_cycle(spark, src, tgt, s0, ["id"], ("loc", "string"))
    assert scope is None and n == 2                                           # 4. unpartitioned source: whole table
    _apply(spark, tgt, "d1", rows, "upsert", cols, keys=["id"], locality=loc)
    _in_sync(spark, src, tgt)

    # 6. kill between staging and MERGE: the statement was recorded first; reconcile re-runs it
    spark.sql(f"UPDATE {src} SET amt = 3.00 WHERE id IS NULL")
    cur2, _, rows2, loc2, _, cols = _mor_cycle(spark, src, tgt, cur, ["id"], ("loc", "string"))
    st.SparkRunner(spark).execute(st.clear_sql(st.Names(tgt), "d1"))
    recorded = []

    class Killed(Exception):
        pass

    def record(details):
        recorded.append(details)
        raise Killed()

    with pytest.raises(Killed):
        _apply(spark, tgt, "d2", rows2, "upsert", cols, keys=["id"], locality=loc2, record=record)
    assert multiset_diff(spark, spark.table(src), spark.table(tgt)) != (0, 0)  # not applied yet
    st.remerge(recorded[0], {"onprem": st.SparkRunner(spark)})
    _in_sync(spark, src, tgt)

    # 3. a partition field renamed after the files were written
    src, tgt = "hms.it_m.renk", "local.tgt.renk"
    _tables(spark, src, tgt, "id BIGINT, dt STRING, v STRING")
    spark.sql(f"INSERT INTO {src} VALUES (1, 'a', 'x'), (2, 'b', 'y')")
    spark.sql(f"INSERT INTO {tgt} SELECT * FROM {src}")
    s0 = snapshots(spark_sql(spark), src)[-1].snapshot_id
    jt = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, src)
    jt.updateSpec().renameField("dt", "dt_p").commit()
    spark.sql(f"REFRESH TABLE {src}")
    spark.sql(f"DELETE FROM {src} WHERE id = 1")
    cur, scope, rows, loc, n, cols = _mor_cycle(spark, src, tgt, s0, ["id"], None)
    assert n == 1 and (scope is None or "IS NULL" not in scope)
    _apply(spark, tgt, "rn1", rows, "upsert", cols, keys=["id"])
    _in_sync(spark, src, tgt)


def test_row_value_replace_is_verified(ice):
    """7. the post-MERGE check compares every changed hash's count with the source's."""
    from h2mi.util.errors import ValidationMismatch

    spark, src, tgt = ice, "hms.it_m.vrf", "local.tgt.vrf"
    _tables(spark, src, tgt, "dt STRING, v STRING", tgt_part="PARTITIONED BY (dt)")
    spark.sql(f"INSERT INTO {src} VALUES ('d1','a'),('d1','a'),('d1','b')")
    spark.sql(f"INSERT INTO {tgt} SELECT * FROM {src}")
    s0 = snapshots(spark_sql(spark), src)[-1].snapshot_id
    spark.sql(f"DELETE FROM {src} WHERE v = 'b'")
    cur, ids, _ = _range(spark, src, s0)
    scope, scope_t = _scopes(spark, src, ids)
    cols = _cols(spark, src)
    proj = [quote(c) for c, _ in cols]
    rows, delta, _, expected = mor.keyless_diff(read_snapshot(spark, src, s0, scope).selectExpr(*proj),
                                                read_snapshot(spark, src, cur, scope).selectExpr(*proj), cols,
                                                with_counts=True)
    _apply(spark, tgt, "v1", rows, "row_value_replace", cols, scope_t=scope_t, expected_counts=expected,
           verify_scope=scope)
    _in_sync(spark, src, tgt)
    st.SparkRunner(spark).execute(st.clear_sql(st.Names(tgt), "v1"))
    wrong = {h: c + 1 for h, c in expected.items()}
    with pytest.raises(ValidationMismatch):
        _apply(spark, tgt, "v2", rows, "row_value_replace", cols, scope_t=scope_t, expected_counts=wrong,
               verify_scope=scope)
