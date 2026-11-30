"""WP2: bridge scripts (TYP-08, DT-03, DT-04), post-bridge LTZ decision, scan verdicts (TYP-01, SRC-02), CLI wiring."""
import json

import pytest

from h2mi import cli
from h2mi.inventory.inventory import InventoryRecord, JsonlSink, TableInventory
from h2mi.scanner import bridges as b
from h2mi.scanner.classify import classify_columns, scan_record
from h2mi.util.errors import BlockedError

RAW = [("id", "bigint"), ("ts", "timestamp with local time zone"), ("u", "uniontype<int,string>"),
       ("iv", "interval_day_time"), ("ym", "interval_year_month"), ("v", "void"), ("s", "array<string>")]
DEC = {"iv": {"redesign": "bigint_seconds"}, "ym": {"redesign": "bigint_months"}}


def test_bridge_script_unpartitioned():
    br = b.bridge_script("db", "t", RAW, decisions=DEC, comments={"ts": "event time, it's UTC"})
    s = br.script
    assert "SET hive.local.time.zone=UTC;" in s and "ADD JAR <path>/union_to_struct.jar;" in s
    assert "h2mi.bridge_of=db.t, stop" in s
    assert "CREATE TEMPORARY FUNCTION union_to_struct AS 'UnionToStruct';" in s
    assert "CREATE TABLE IF NOT EXISTS `db`.`t_bridged` (" in s and "STORED AS PARQUET" in s
    assert "`ts` timestamp COMMENT 'event time, it\\'s UTC'" in s
    assert "`u` struct<tag:tinyint,field0:int,field1:string>" in s
    assert "CAST(`ts` AS TIMESTAMP) AS `ts`" in s and "union_to_struct(`u`) AS `u`" in s
    assert "unix_timestamp(CAST('2000-01-01 00:00:00' AS TIMESTAMP) + `iv`)" in s
    assert "CAST(NULL AS STRING) AS `v`" in s and "PARTITION (" not in s and "CREATE VIEW" not in s
    assert s.rstrip().endswith("FROM `db`.`t`;")
    assert br.needs_jar and {c.name for c in br.bridged} == {"ts", "u", "iv", "ym", "v"}
    assert br.table_yaml_hint() == {"source": "db.t_bridged", "column_decisions": {
        "ts": {"bridged_from": "ltz"}, "iv": {"redesign": "bigint_seconds"}, "ym": {"redesign": "bigint_months"}}}


def test_bridge_script_partitioned_with_filter():
    br = b.bridge_script("db", "t", [("id", "bigint"), ("ts", "timestamp with local time zone")], [("dt", "string")],
                         partition_filter="dt >= '2026-11-01'")
    s = br.script
    assert "PARTITIONED BY (`dt` string)" in s and "SET hive.exec.dynamic.partition.mode=nonstrict;" in s
    assert "SET hive.exec.max.dynamic.partitions=100000;" in s and "pernode=100000;" in s
    assert "INSERT OVERWRITE TABLE `db`.`t_bridged` PARTITION (`dt`)" in s and "WHERE dt >= '2026-11-01';" in s
    assert not br.needs_jar and "ADD JAR" not in s


def test_bridge_blocks_without_decisions_or_on_nested_barriers():
    with pytest.raises(BlockedError, match="DT-04"):
        b.bridge_script("db", "t", [("iv", "interval_day_time")])
    with pytest.raises(BlockedError, match="bigint_months"):
        b.bridge_script("db", "t", [("ym", "interval_year_month")], decisions={"ym": {"redesign": "bigint_seconds"}})
    with pytest.raises(BlockedError, match="nested"):
        b.bridge_script("db", "t", [("a", "array<uniontype<int,string>>")])
    with pytest.raises(BlockedError, match="union member"):
        b.bridge_script("db", "t", [("u", "uniontype<int,timestamp with local time zone>")])
    with pytest.raises(BlockedError, match="nothing to emit"):
        b.bridge_script("db", "t", [("id", "bigint")])
    with pytest.raises(BlockedError, match="partitioned"):
        b.bridge_script("db", "t", [("ts", "timestamp with local time zone")], partition_filter="dt > 'x'")


def test_bridged_ltz_lands_as_timestamp_not_ntz():
    plain, bridged, stale, wrong = classify_columns(
        [("a", "timestamp"), ("b", "timestamp"), ("c", "timestamp with local time zone"), ("d", "string")],
        decisions={"b": {"bridged_from": "ltz"}, "c": {"bridged_from": "ltz"}, "d": {"bridged_from": "ltz"}})
    assert plain.target_type == "TIMESTAMP_NTZ" and bridged.target_type == "TIMESTAMP" and bridged.expr == "`b`"
    assert stale.action == "bridge" and wrong.action == "block"


def _rec(**kw):
    base = dict(event_id="e", event_ts="t", run_id="r", table_id="hive_db.txn_daily", table_type="EXTERNAL",
                hms_table_type="EXTERNAL_TABLE", storage_family="read_through",
                schema=json.dumps([{"name": n, "type": t, "comment": None} for n, t in
                                   [("txn_id", "bigint"), ("account_id", "bigint"), ("amount", "decimal(14,2)"),
                                    ("qty", "tinyint"), ("txn_date", "string")]]))
    base.update(kw)
    return InventoryRecord(**base)


def test_scan_record_table_level_blockers():
    assert scan_record(_rec()).loadable
    assert not scan_record(_rec(table_type="VIEW")).loadable
    assert "Q-11" in scan_record(_rec(table_type="ACID")).blockers[0]
    assert "SRC-02" in scan_record(_rec(storage_family="refuse", serde="com.acme.Serde")).blockers[0]
    assert "lab-tested" in scan_record(_rec(storage_tested=False, storage_label="sequencefile (Q-12)")).blockers[0]
    assert not scan_record(_rec(error="SourceNotFound: x")).loadable
    csv = scan_record(_rec(storage_family="string_only"))
    assert csv.loadable and {p.target_type for p in csv.plans} == {"STRING"}


def _inventory_dir(tmp_path, *records):
    sink = JsonlSink(tmp_path / "inv")
    for r in records:
        sink.write(TableInventory(r))
    return str(tmp_path / "inv")


def test_cli_scan_bridge_and_offline_ddl_from_inventory(examples, tmp_path, capsys):
    env, table = str(examples / "env.yaml"), str(examples / "tables" / "payments.txn_daily.yaml")
    raw = [("txn_id", "bigint"), ("account_id", "bigint"), ("amount", "decimal(14,2)"), ("txn_date", "string"),
           ("duration", "interval_day_time")]
    rec = _rec(schema=json.dumps([{"name": n, "type": t, "comment": None} for n, t in raw]),
               raw_schema=json.dumps([{"name": n, "type": t, "comment": None, "partition": False} for n, t in raw]))
    inv = _inventory_dir(tmp_path, rec)
    assert cli.main(["scan", "--env", env, "--table", table, "--inventory", inv, "--out", str(tmp_path / "scan")]) == 4
    assert "[REDESIGN] duration interval_day_time" in capsys.readouterr().out
    assert cli.main(["bridge", "--env", env, "--table", table, "--inventory", inv, "--out", str(tmp_path / "br")]) == 0
    out = capsys.readouterr().out
    assert "redesign: bigint_seconds" in out and "source: hive_db.txn_daily_bridged" in out
    assert "unix_timestamp" in (tmp_path / "br" / "hive_db.txn_daily.hql").read_text()
    # after the bridge: the copy has the interval as bigint
    ok = _rec(table_id="hive_db.txn_daily")
    inv2 = _inventory_dir(tmp_path / "2", ok)
    rc = cli.main(["ddl", "plan", "--offline", "--env", env, "--table", table, "--inventory", inv2,
                   "--out", str(tmp_path / "ddl")])
    out = capsys.readouterr().out
    assert rc == 0 and "-- target" in out and "CREATE" in out and "SET TAGS" in out
    assert list((tmp_path / "ddl").glob("*.sql"))


def test_cli_ddl_plan_and_apply_online(examples, tmp_path, capsys, monkeypatch):
    from tests.unit.test_ddl_diff_apply import FakeStmts

    env, table = str(examples / "env.yaml"), str(examples / "tables" / "events.clicks_raw.yaml")
    rec = _rec(table_id="hive_db.clicks_raw", schema=json.dumps([{"name": "id", "type": "bigint", "comment": None},
                                                                  {"name": "dt", "type": "string", "comment": None}]))
    inv = _inventory_dir(tmp_path, rec)
    from tests.unit.test_ddl_diff_apply import KEYLESS_LIVE, KEYLESS_STG_LIVE

    st = FakeStmts(on_create={"<uc_catalog>.events.clicks_raw": KEYLESS_LIVE,
                              "<uc_catalog>.events.__h2mi_stg_clicks_raw": KEYLESS_STG_LIVE})
    monkeypatch.setattr(cli, "_statements", lambda env, run_id: st)
    assert cli.main(["--json", "ddl", "plan", "--env", env, "--table", table, "--inventory", inv]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["offline"] is False and doc["tables"][0]["plans"][0]["action"] == "CREATE"
    state = str(tmp_path / "state")
    assert cli.main(["ddl", "apply", "--env", env, "--table", table, "--inventory", inv, "--state-dir", state]) == 0
    assert any(s.startswith("CREATE TABLE IF NOT EXISTS") for s in st.sql)
    assert "applied=" in capsys.readouterr().out
    assert (tmp_path / "state" / "ddl_events.jsonl").read_text().count("APPLIED") >= 3
    assert cli.main(["--json", "ddl", "apply", "--dry-run", "--env", env, "--table", table, "--inventory", inv,
                     "--state-dir", state]) == 0
    doc = json.loads(capsys.readouterr().out)                       # pure JSON on --dry-run --json
    assert doc["tables"][0]["actions"] == {"<uc_catalog>.events.clicks_raw": "NO-OP",
                                           "<uc_catalog>.events.__h2mi_stg_clicks_raw": "NO-OP"}


def test_union_only_bridge_still_pins_utc():
    s = b.bridge_script("db", "t", [("ts", "timestamp"), ("u", "uniontype<int,string>")]).script
    assert "SET hive.local.time.zone=UTC;" in s


def test_target_with_catalog_is_rejected():
    from h2mi.config.models import Layout, TableConfig

    with pytest.raises(ValueError, match="catalog comes from env.yaml"):
        TableConfig(source="d.t", domain="x", target="cat.s.t", layout=Layout(partitioned_by=["dt"]))
