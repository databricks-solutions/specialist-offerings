"""WP1: raw HMS mapping (D4), HDFS fingerprints (INC-06), Iceberg metadata (SRC-10), inventory records (SRC-01),
throttling (OPS-11). Fakes mimic the Thrift getters the py4j proxies expose."""
import json
import os
import time

import pytest

from h2mi.inventory import hdfs, hms_client, iceberg_meta, inventory
from h2mi.util.errors import SourceSnapshotExpired
from h2mi.util.retry import Throttle


# ------------------------------------------------------------------------------------------------ Thrift fakes
class G:
    """Object whose getX() methods return the given values."""

    def __init__(self, **kv):
        for k, v in kv.items():
            setattr(self, "get" + k[0].upper() + k[1:], (lambda v=v: v))


def fs(name, typ, comment=None):
    return G(name=name, type=typ, comment=comment)


def thrift_table(db, name, cols, parts=(), location="file:///x", serde="org.apache.hadoop.hive.ql.io.orc.OrcSerde",
                 params=None, table_type="EXTERNAL_TABLE", inputf="org.apache.hadoop.hive.ql.io.orc.OrcInputFormat"):
    sd = G(cols=[fs(*c) for c in cols], location=location, inputFormat=inputf, outputFormat="o",
           serdeInfo=G(serializationLib=serde, parameters={"serialization.format": "1"}), numBuckets=-1, bucketCols=[])
    return G(dbName=db, tableName=name, tableType=table_type, sd=sd, partitionKeys=[fs(*p) for p in parts],
             parameters=params or {}, owner="hive", createTime=1700000000, viewOriginalText=None)


class FakeHms:
    def __init__(self, tables: dict, partitions: dict | None = None):
        self._t, self._p = tables, partitions or {}

    def databases(self):
        return sorted({k.split(".")[0] for k in self._t})

    def tables(self, db):
        return sorted(k.split(".")[1] for k in self._t if k.startswith(db + "."))

    def table(self, db, name):
        if f"{db}.{name}" not in self._t:
            raise hms_client.SourceNotFound(f"{db}.{name}")
        return hms_client.table_from_thrift(self._t[f"{db}.{name}"])

    def partitions(self, db, name, keys=None):
        keys = keys or [k.name for k in self.table(db, name).partition_keys]
        for vals, loc in self._p.get(f"{db}.{name}", []):
            yield hms_client.partition_from_thrift(G(values=vals, sd=G(location=loc), createTime=1, parameters={}), keys)


# ------------------------------------------------------------------------------------------------ hms_client
def test_raw_types_survive_and_kind():
    t = hms_client.table_from_thrift(thrift_table("d", "t", [
        ("id", "bigint", "the key"), ("ts", "timestamp with local time zone"), ("u", "uniontype<int,string>"),
        ("iv", "interval_day_time")], parts=[("dt", "string")]))
    assert [(c.name, c.type) for c in t.columns][1:] == [
        ("ts", "timestamp with local time zone"), ("u", "uniontype<int,string>"), ("iv", "interval_day_time")]
    assert t.columns[0].comment == "the key" and t.partition_keys[0].name == "dt"
    assert t.kind == "EXTERNAL" and t.serde.endswith("OrcSerde") and t.serde_params == {"serialization.format": "1"}
    assert hms_client.table_from_thrift(thrift_table("d", "i", [], params={"table_type": "ICEBERG"})).kind == "ICEBERG"
    assert hms_client.table_from_thrift(thrift_table("d", "a", [], params={"transactional": "true"},
                                                     table_type="MANAGED_TABLE")).kind == "ACID"
    assert hms_client.table_from_thrift(thrift_table("d", "v", [], table_type="VIRTUAL_VIEW")).kind == "VIEW"


def test_part_name_escaping_matches_hive():
    assert hms_client.make_part_name(["DT", "region"], ["2026-10-01", "eu/west"]) == "dt=2026-10-01/region=eu%2Fwest"
    assert hms_client.make_part_name(["dt"], [None]) == "dt=__HIVE_DEFAULT_PARTITION__"
    assert hms_client.make_part_name(["k"], ["a:b=c%"]) == "k=a%3Ab%3Dc%25"
    with pytest.raises(ValueError):
        hms_client.make_part_name(["a", "b"], ["1"])


def test_jvm_client_pages_throttles_and_maps_not_found():
    calls = []

    class Jc:
        def getTable(self, db, t):
            if t == "nope":
                raise RuntimeError("py4j.protocol.Py4JJavaError: NoSuchObjectException(message:d.nope table not found)")
            return thrift_table(db, t, [("id", "int")], parts=[("dt", "string")])

        def listPartitionNames(self, db, t, mx):
            assert mx == -1
            return [f"dt=2026-10-0{i}" for i in range(1, 6)]

        def getPartitionsByNames(self, db, t, names):
            calls.append(list(names))
            return [G(values=[n.split("=")[1]], sd=G(location=f"file:///w/{n}"), createTime=1, parameters={})
                    for n in names]

    th = Throttle(0)
    c = hms_client.JvmHmsClient(Jc(), page_size=2, throttle=th)
    parts = list(c.partitions("d", "t"))
    assert [p.spec for p in parts] == [f"dt=2026-10-0{i}" for i in range(1, 6)]
    assert [len(x) for x in calls] == [2, 2, 1]                     # paged (OPS-11)
    assert th.calls == 1 + 1 + 3                                     # getTable + names + 3 pages, all throttled
    with pytest.raises(hms_client.SourceNotFound):
        c.table("d", "nope")


def test_throttle_spaces_calls():
    t, slept = [0.0], []
    th = Throttle(4, clock=lambda: t[0], sleep=lambda s: (slept.append(s), t.__setitem__(0, t[0] + s)))
    for _ in range(3):
        th.wait()
    assert slept == [0.25, 0.25]
    Throttle(0, sleep=lambda s: pytest.fail("no sleep when disabled")).wait()


# ------------------------------------------------------------------------------------------------ hdfs
def _write(path, n):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(b"x" * n)


def test_fingerprint_skips_hidden_and_detects_append(tmp_path):
    root = tmp_path / "t" / "dt=2026-10-01"
    _write(str(root / "000000_0"), 100)
    _write(str(root / "sub" / "000001_0"), 50)
    _write(str(root / "_SUCCESS"), 0)
    _write(str(root / ".hive-staging_hive_1" / "x"), 999)
    _write(str(root / "_temporary" / "0" / "y"), 999)
    lister = hdfs.LocalLister()
    a = hdfs.fingerprint_location(lister, str(root))
    b = hdfs.fingerprint_location(lister, f"file://{root}")
    assert (a.files, a.bytes) == (2, 150) and a.digest == b.digest            # stable across runs
    assert a.hist["lt_1m"] == 2 and sum(a.hist.values()) == 2
    time.sleep(0.01)
    _write(str(root / "000002_0"), 10)                                          # a late file lands
    c = hdfs.fingerprint_location(lister, str(root))
    assert (c.files, c.bytes) == (3, 160) and c.digest != a.digest
    missing = hdfs.fingerprint_location(lister, str(tmp_path / "nope"))
    assert missing.missing and missing.files == 0


def test_buckets_and_hidden_rules():
    assert hdfs.bucket(0) == "lt_1m" and hdfs.bucket(hdfs.MIB) == "1m_16m" and hdfs.bucket(2 * 1024 ** 3) == "ge_1g"
    assert hdfs.is_hidden("_tmp.0/f") and hdfs.is_hidden("a/.x") and not hdfs.is_hidden("dt=1/part-0.parquet")
    assert hdfs.relative("hdfs://nn/w/t", "hdfs://nn/w/t/dt=1/f") == "dt=1/f"
    assert hdfs.relative("/w/t", "hdfs://nn/w/t/_x/f") == "_x/f"


# ------------------------------------------------------------------------------------------------ iceberg_meta
S = [  # snapshot chain 11 -> 12 -> 13, plus 99 (rolled-back branch off 11)
    {"snapshot_id": 11, "parent_id": None, "committed_at": "2026-10-01T00:00", "operation": "append", "summary": {}},
    {"snapshot_id": 12, "parent_id": 11, "committed_at": "2026-10-02T00:00", "operation": "overwrite", "summary": {}},
    {"snapshot_id": 99, "parent_id": 11, "committed_at": "2026-10-02T01:00", "operation": "append", "summary": {}},
    {"snapshot_id": 13, "parent_id": 12, "committed_at": "2026-10-03T00:00", "operation": "delete", "summary": {}},
]


def fake_sql(responses):
    seen = []

    def sql(q):
        seen.append(q)
        for needle, rows in responses.items():
            if needle in q:
                return rows
        raise AssertionError(f"unexpected query {q}")

    sql.seen = seen
    return sql


def test_ancestry_range():
    snaps = iceberg_meta.parse_snapshots(S)
    assert [s.snapshot_id for s in iceberg_meta.ancestry_range(snaps, 11, 13)] == [12, 13]
    assert [s.snapshot_id for s in iceberg_meta.ancestry_range(snaps, None, 13)] == [11, 12, 13]
    assert iceberg_meta.ancestry_range(snaps, 13, 13) == []
    with pytest.raises(SourceSnapshotExpired):
        iceberg_meta.ancestry_range(snaps, 99, 13)                 # not an ancestor (rolled back)
    with pytest.raises(SourceSnapshotExpired):
        iceberg_meta.ancestry_range(snaps, 11, 404)


def test_read_meta_detects_delete_files_and_spec_evolution():
    sql = fake_sql({
        "SHOW TBLPROPERTIES": [{"key": "format-version", "value": "2"}, {"key": "current-snapshot-id", "value": "13"},
                               {"key": "write.delete.mode", "value": "merge-on-read"}],
        ".snapshots": S,
        ".data_files": [{"bucket": "lt_1m", "file_format": "PARQUET", "n": 3, "b": 300},
                        {"bucket": "64m_128m", "file_format": "ORC", "n": 1, "b": 100 * 1024 ** 2}],
        ".delete_files": [{"content": 1, "n": 2, "r": 7}, {"content": 2, "n": 1, "r": 1}],
        ".all_manifests": [{"partition_spec_id": 0}, {"partition_spec_id": 1}],
    })
    m = iceberg_meta.read_meta(sql, "`hms`.`d`.`t`")
    assert m.format_version == 2 and m.current_snapshot_id == 13 and m.snapshot_count == 4
    assert m.has_delete_files and m.delete_files == {"position_deletes": 2, "equality_deletes": 1}
    assert m.delete_records == 8 and m.spec_evolved and m.spec_ids == [0, 1]
    assert m.write_modes == {"write.delete.mode": "merge-on-read", "write.update.mode": "copy-on-write",
                             "write.merge.mode": "copy-on-write"}
    assert m.data_files == 4 and m.file_formats == ["orc", "parquet"] and m.file_size_hist["64m_128m"] == 1
    assert "CASE WHEN file_size_in_bytes < 1048576 THEN 'lt_1m'" in iceberg_meta.hist_case()
    assert iceberg_meta.range_operations(sql, "t", 11, 13) == ["overwrite", "delete"]
    sql2 = fake_sql({".all_manifests": [{"path": "m1"}]})
    assert iceberg_meta.manifests_added(sql2, "t", [12, 13]) == [{"path": "m1"}]
    assert "added_snapshot_id IN (12, 13)" in sql2.seen[0] and iceberg_meta.manifests_added(sql2, "t", []) == []


# ------------------------------------------------------------------------------------------------ inventory
def test_inventory_hive_partitioned_end_to_end(tmp_path):
    base = tmp_path / "w" / "clicks"
    _write(str(base / "dt=2026-10-01" / "f0"), 10)
    _write(str(base / "dt=2026-10-02" / "f0"), 20)
    _write(str(base / "dt=2026-10-02" / "f1"), 30)
    hms = FakeHms(
        {"d.clicks": thrift_table("d", "clicks", [("id", "bigint"), ("ts", "timestamp with local time zone")],
                                  parts=[("dt", "string")], location=str(base))},
        {"d.clicks": [(["2026-10-01"], str(base / "dt=2026-10-01")), (["2026-10-02"], str(base / "dt=2026-10-02")),
                      (["2026-10-03"], str(base / "dt=2026-10-03"))]})          # registered, no directory
    targets = inventory.expand(hms, tables=["d.*", "d.clicks"])
    assert targets == [("d", "clicks")]
    [inv] = list(inventory.run_inventory(hms, hdfs.LocalLister(), None, targets, run_id="r1"))
    r = inv.record
    assert r.error is None and r.table_type == "EXTERNAL" and r.storage_family == "read_through"
    assert (r.partitions, r.files, r.bytes, r.missing_partition_dirs) == (3, 3, 60, 1)
    assert r.partition_keys == ["dt"] and r.columns() == [("id", "bigint"), ("ts", "timestamp with local time zone"),
                                                          ("dt", "string")]
    assert json.loads(r.raw_schema)[-1] == {"name": "dt", "type": "string", "comment": None, "partition": True}
    assert [p.partition_key for p in inv.partitions] == ["dt=2026-10-01", "dt=2026-10-02", "dt=2026-10-03"]
    assert inv.partitions[1].fp_files == 2 and inv.partitions[2].missing

    sink = inventory.JsonlSink(tmp_path / "out")
    sink.write(inv)
    loaded = inventory.load_records(tmp_path / "out")
    assert loaded["d.clicks"].columns() == r.columns() and loaded["d.clicks"].file_size_hist == r.file_size_hist
    assert (tmp_path / "out" / "partition_fingerprints.jsonl").read_text().count("\n") == 3


def test_inventory_iceberg_uses_iceberg_schema_and_records_errors():
    hms = FakeHms({"d.ice": thrift_table("d", "ice", [("ts", "timestamp")], params={"table_type": "ICEBERG"}),
                   "d.broken": thrift_table("d", "broken", [("x", "int")], params={"table_type": "ICEBERG"})})
    good = fake_sql({
        "DESCRIBE TABLE `hms`.`d`.`ice`": [{"col_name": "ts", "data_type": "timestamp", "comment": None},
                                           {"col_name": "id", "data_type": "bigint", "comment": None}],
        "SHOW TBLPROPERTIES": [{"key": "format-version", "value": "2"}],
        ".snapshots": S[:1], ".data_files": [], ".delete_files": [], ".all_manifests": [{"partition_spec_id": 0}],
    })

    def sql(q):
        if "`broken`" in q:
            raise RuntimeError("metadata file not found")
        return good(q)

    out = {i.record.table_id: i.record for i in inventory.run_inventory(
        hms, hdfs.LocalLister(), sql, [("d", "ice"), ("d", "broken"), ("d", "gone")], "r1")}
    ice = out["d.ice"]
    assert ice.schema_source == "iceberg" and ice.columns() == [("ts", "timestamp"), ("id", "bigint")]
    assert ice.has_delete_files is False and ice.iceberg_format_version == 2 and ice.current_snapshot_id == 11
    assert ice.storage_family is None
    assert out["d.broken"].error.startswith("RuntimeError: metadata file not found")
    assert out["d.gone"].error.startswith("SourceNotFound") and out["d.gone"].table_type == "UNKNOWN"


def test_review_fixes_iceberg_meta():
    # empty table: current-snapshot-id = none must not crash
    sql = fake_sql({"SHOW TBLPROPERTIES": [{"key": "format-version", "value": "2"},
                                           {"key": "current-snapshot-id", "value": "none"}],
                    ".snapshots": [], ".data_files": [], ".delete_files": [], ".all_manifests": []})
    m = iceberg_meta.read_meta(sql, "t")
    assert m.current_snapshot_id is None and m.snapshot_count == 0 and m.last_commit_ms is None
    # all_manifests repeats a manifest per referencing snapshot: the query must de-duplicate
    sql2 = fake_sql({".all_manifests": []})
    iceberg_meta.manifests_added(sql2, "t", [1])
    assert sql2.seen[0].startswith("SELECT DISTINCT ")


def test_iceberg_transforms_comments_and_last_modified():
    from datetime import datetime, timezone

    hms = FakeHms({"d.ev": thrift_table("d", "ev", [("c", "string")], params={"table_type": "ICEBERG",
                                                                                "comment": "events"})})
    ts = datetime(2026, 10, 1, tzinfo=timezone.utc)
    sql = fake_sql({
        "DESCRIBE TABLE": [{"col_name": "c", "data_type": "string", "comment": "country"},
                           {"col_name": "ts", "data_type": "timestamp", "comment": None},
                           {"col_name": "", "data_type": "", "comment": ""},
                           {"col_name": "# Partitioning", "data_type": "", "comment": ""},
                           {"col_name": "Part 0", "data_type": "c", "comment": ""},
                           {"col_name": "Part 1", "data_type": "days(ts)", "comment": ""}],
        "SHOW TBLPROPERTIES": [{"key": "format-version", "value": "2"}],
        ".snapshots": [{"snapshot_id": 5, "parent_id": None, "committed_at": ts, "operation": "append", "summary": {}}],
        ".data_files": [], ".delete_files": [], ".all_manifests": [{"partition_spec_id": 0}],
        ".partitions": [{"n": 4}],
    })
    [inv] = inventory.run_inventory(hms, hdfs.LocalLister(), sql, [("d", "ev")], "r")
    r = inv.record
    assert r.error is None and r.partition_keys == ["c", "days(ts)"] and r.partitions == 4
    assert r.comments() == {"c": "country"} and r.table_comment == "events"
    assert r.last_modified_ms == int(ts.timestamp() * 1000)


def test_expand_fails_closed_on_unknown_db():
    hms = FakeHms({"d.t": thrift_table("d", "t", [("id", "int")])})
    with pytest.raises(hms_client.SourceNotFound, match="nope"):
        inventory.expand(hms, dbs=["nope"])
    with pytest.raises(hms_client.SourceNotFound):
        inventory.expand(hms, tables=["nope.*"])
    from h2mi.util.errors import ConfigError

    with pytest.raises(ConfigError):
        inventory.expand(hms, tables=["no_dot"])
