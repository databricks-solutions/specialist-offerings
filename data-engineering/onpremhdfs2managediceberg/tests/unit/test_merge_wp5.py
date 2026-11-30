"""WP5 pure logic: MERGE-family SQL (INC-08, INC-16, INC-17, INC-18), literals, locality, Iceberg transform ->
predicate inversion and scope (INC-04), hash-diff bucket logic, changelog statement, reconcile re-MERGE."""
from datetime import date, datetime

import pytest

from h2mi.sync import hash_diff as hd
from h2mi.sync import iceberg_mor as mor
from h2mi.sync import staging as st
from h2mi.sync.iceberg_upsert import changelog_sql
from h2mi.util.errors import BlockedError

N = st.Names("uc.payments.txn")
COLS = ["txn_id", "txn_date", "amount"]


def test_names_per_engine():
    assert N.staging == "uc.payments.__h2mi_stg_txn"
    assert N.on("prod_cat").target == "prod_cat.payments.txn" and N.on("prod_cat").staging.startswith("prod_cat.")


def test_literals_and_locality():
    assert st.sql_literal(None) == "NULL" and st.sql_literal(5) == "5" and st.sql_literal("it's") == "'it\\'s'"
    assert st.sql_literal(date(2026, 10, 1)) == "DATE '2026-10-01'"
    assert st.sql_literal("2026-10-01 01:02:03", "timestamp_ntz") == "TIMESTAMP_NTZ '2026-10-01 01:02:03'"
    with pytest.raises(ValueError, match="naive"):
        st.sql_literal(datetime(2026, 10, 1, 1, 2, 3), "timestamp")              # driver-zone shift (WP5 review)
    from datetime import timedelta, timezone
    aware = datetime(2026, 10, 1, 1, 2, 3, tzinfo=timezone(timedelta(hours=-4)))
    assert st.sql_literal(aware, "timestamp") == "TIMESTAMP '2026-10-01 05:02:03.000000+00:00'"
    from decimal import Decimal
    assert st.sql_literal(Decimal("0E-10")) == "0.0000000000" and st.sql_literal(b"\x01\xff") == "X'01ff'"
    assert st.sql_literal(float("nan")) == "CAST('NaN' AS DOUBLE)" and "-Infinity" in st.sql_literal(float("-inf"))
    assert st.Locality("ts", "timestamp", "timestamp_micros(5)", "timestamp_micros(9)", rendered=True).predicate() == \
        "t.`ts` BETWEEN timestamp_micros(5) AND timestamp_micros(9)"
    assert st.sql_literal("2026-10-01", "date") == "DATE '2026-10-01'"
    loc = st.Locality("txn_date", "date", date(2026, 10, 1), date(2026, 10, 3))
    assert loc.predicate() == "t.`txn_date` BETWEEN DATE '2026-10-01' AND DATE '2026-10-03'"
    assert st.Locality("d", "date", date(2026, 1, 1), date(2026, 1, 2), True).predicate().endswith("OR t.`d` IS NULL)")
    assert st.Locality("d", "date", None, None, True).predicate() == "t.`d` IS NULL"
    assert st.Locality("d", "date").predicate() is None


def test_upsert_merge_sql():
    loc = st.Locality("txn_date", "date", date(2026, 10, 1), date(2026, 10, 3))
    sql = st.upsert_merge_sql(N, "b1", COLS, ["txn_id"], loc)
    assert sql.startswith("MERGE INTO uc.payments.txn t USING (SELECT * FROM uc.payments.__h2mi_stg_txn "
                          "WHERE `_h2mi_batch_id` = 'b1') s ON t.`txn_id` <=> s.`txn_id` AND t.`txn_date` BETWEEN")
    assert "WHEN MATCHED AND s.`_h2mi_change` = 'D' THEN DELETE" in sql
    assert "UPDATE SET t.`txn_date` = s.`txn_date`, t.`amount` = s.`amount`" in sql and "t.`txn_id` = s" not in sql
    assert sql.endswith("WHEN NOT MATCHED AND s.`_h2mi_change` <> 'D' THEN INSERT (`txn_id`, `txn_date`, `amount`) "
                        "VALUES (s.`txn_id`, s.`txn_date`, s.`amount`)")
    keys_only = st.upsert_merge_sql(N, "b1", ["k"], ["k"])
    assert "UPDATE SET" not in keys_only


def test_row_value_and_slice_replace_sql():
    rv = st.row_value_replace_sql(N, "b2", COLS, "xxhash64(t.x)", "t.`dt` = '1'")
    assert "ON s.`_h2mi_change` = 'DEL' AND xxhash64(t.x) = s.`_h2mi_row_hash` AND (t.`dt` = '1')" in rv
    assert "WHEN MATCHED THEN DELETE" in rv and "WHEN NOT MATCHED AND s.`_h2mi_change` = 'INS' THEN INSERT" in rv
    sl = st.slice_replace_sql(N, "b3", COLS, "t.`dt` = '1'")
    assert " ON FALSE\n" in sl and sl.endswith("WHEN NOT MATCHED BY SOURCE AND (t.`dt` = '1') THEN DELETE")
    assert "`_h2mi_change` = 'INS')" in sl
    with pytest.raises(BlockedError):
        st.slice_replace_sql(N, "b3", COLS, "")
    assert st.clear_sql(N, "b1") == "DELETE FROM uc.payments.__h2mi_stg_txn WHERE `_h2mi_batch_id` = 'b1'"


def test_remerge_runs_the_recorded_statement():
    ran = []

    class R:
        def execute(self, sql):
            ran.append(sql)
            return []

    res = st.MergeResult("b1", "upsert", "databricks", "MERGE INTO x ...", 5, 6, 3, {"expected_download_bytes": 0})
    assert st.remerge(res.details(), {"databricks": R()}) == "MERGE INTO x ..." and ran == ["MERGE INTO x ..."]


def test_transform_inversion():
    F = mor.SpecField
    assert mor.field_predicate(F("dt", "identity", "dt"), "2026-10-01", "string") == "`dt` = '2026-10-01'"
    assert mor.field_predicate(F("dt", "identity", "dt"), None, "string") == "`dt` IS NULL"
    day = mor.field_predicate(F("ts_day", "day", "ts"), date(2026, 10, 1), "timestamp", alias="t")
    assert day == "t.`ts` >= TIMESTAMP '2026-10-01 00:00:00+00:00' AND t.`ts` < TIMESTAMP '2026-10-02 00:00:00+00:00'"
    assert mor.field_predicate(F("d_day", "day", "d"), date(2026, 10, 1), "date") == "`d` = DATE '2026-10-01'"
    hour = mor.field_predicate(F("h", "hour", "ts"), 24, "timestamp_ntz")
    assert hour == "`ts` >= TIMESTAMP_NTZ '1970-01-02 00:00:00' AND `ts` < TIMESTAMP_NTZ '1970-01-02 01:00:00'"
    assert "'2026-12-01" in mor.field_predicate(F("m", "month", "ts"), (2026 - 1970) * 12 + 10, "timestamp")
    assert "'2027-01-01" in mor.field_predicate(F("m", "month", "ts"), (2026 - 1970) * 12 + 11, "timestamp")
    assert "DATE '2026-01-01'" in mor.field_predicate(F("y", "year", "d"), 56, "date")
    assert mor.field_predicate(F("b", "bucket[16]", "id"), 3, "bigint") is None           # widen
    assert mor.field_predicate(F("x", "identity", None), 3, "bigint") is None              # dropped column


def test_scope_of_touched_partitions():
    F = mor.SpecField
    specs = {0: [F("dt", "identity", "dt")], 1: [F("dt", "identity", "dt"), F("id_bucket", "bucket[4]", "id")],
             2: []}
    types = {"dt": "string", "id": "bigint"}
    s = mor.scope_of([(0, {"dt": "a"}), (1, {"dt": "b", "id_bucket": 2}), (0, {"dt": "a"})], specs, types, alias="t")
    assert s == "((t.`dt` = 'a')) OR ((t.`dt` = 'b'))"
    assert mor.scope_of([(0, {"dt": "a"}), (2, {})], specs, types) is None                 # unpartitioned: whole table
    assert mor.scope_of([], specs, types) == "FALSE"
    with pytest.raises(BlockedError):
        mor.scope_of([(9, {})], specs, types)


def test_touched_partitions_query():
    seen = []

    def sql(q):
        seen.append(q)
        return [{"spec_id": 0, "p": '{"dt":"a","ts_day":"2026-10-01","n":null}'}]

    assert mor.touched_partitions(sql, "hms.d.t", [11, 12]) == [(0, {"dt": "a", "ts_day": "2026-10-01", "n": None})]
    assert "all_entries WHERE snapshot_id IN (11, 12) AND status IN (1, 2)" in seen[0] and "to_json(" in seen[0]
    assert mor.touched_partitions(sql, "hms.d.t", []) == []

    def unpartitioned(q):                                         # no data_file.partition on such a table
        if "to_json" in q:
            raise RuntimeError("[FIELD_NOT_FOUND] No such struct field `partition` in data_file")
        return [{"spec_id": 0}]

    assert mor.touched_partitions(unpartitioned, "hms.d.t", [1]) == [(0, {})]


def test_hash_diff_logic():
    src = {1: (10, "100"), 2: (5, "50"), 3: (1, "7")}
    tgt = {1: (10, "100"), 2: (5, "51"), 4: (1, "9")}
    assert hd.mismatched(src, tgt) == [2, 3, 4]
    ch = hd.changed_hashes({7: 2, 8: 1}, {7: 1, 9: 1})
    assert ch == {7: (1, 2), 8: (0, 1), 9: (1, 0)}
    assert hd.HashDiff(3, 3, ch, 3).changed_rows == 3
    sql = hd.digest_sql("tgt", [("a", "bigint")], "`dt` = '1'")
    assert sql.startswith("SELECT pmod(xxhash64(") and "4096) AS b" in sql and sql.endswith("WHERE `dt` = '1' GROUP BY 1")
    hs = hd.hashes_sql("tgt", [("a", "bigint")], None, [3, 1])
    assert "pmod(xxhash64(" in hs and "IN (1, 3)" in hs


def test_changelog_sql():
    s = changelog_sql("hms", "db.t", "v", ["id", "dt"], 11, 13)
    assert s == ("CALL hms.system.create_changelog_view(table => 'db.t', options => map('start-snapshot-id', '11', "
                 "'end-snapshot-id', '13'), identifier_columns => array('id', 'dt'), compute_updates => true, "
                 "changelog_view => 'v')")
    with pytest.raises(BlockedError):
        changelog_sql("hms", "db.t", "v", [], 1, 2)



def test_renamed_partition_field_widens_instead_of_is_null():
    F = mor.SpecField
    old_spec = [F("dt", "identity", "dt")]
    # the metadata struct carries the current name `dt_p`: the old field is absent -> widen, never `dt IS NULL`
    assert mor.partition_scope(old_spec, {"dt_p": "a"}, {"dt": "string"}) == "TRUE"
    assert mor.partition_scope(old_spec, {"dt": None}, {"dt": "string"}) == "(`dt` IS NULL)"
    day = [F("ts_day", "day", "ts")]
    assert "2026-10-01 00:00:00" in mor.partition_scope(day, {"ts_day": "2026-10-01"}, {"ts": "timestamp"})


def test_hash_diff_dense_and_expected_counts():
    d = hd.HashDiff(4096, 4000, {}, 10, dense=True)
    with pytest.raises(BlockedError, match="dense"):
        hd.staging_rows(None, None, [("a", "bigint")], d)
    assert hd.HashDiff(3, 2, {7: (1, 2), 9: (1, 0)}, 3).expected_counts == {7: 2, 9: 0}
