"""WP7 pure parts: TableContext from config + inventory + scan (runtime.build_context), doctor hints, run result."""
import json

import pytest

from h2mi import doctor as dr
from h2mi.config import effective, load_env, load_table
from h2mi.inventory.inventory import InventoryRecord
from h2mi.runtime import build_context, onprem_target, run_result
from h2mi.scanner.classify import scan_record
from h2mi.sync.cycle import RunSummary
from h2mi.util.errors import BlockedError


def _rec(table_id, kind, cols, **kw):
    return InventoryRecord("e", "t", "r", table_id, kind, "", storage_family="read_through",
                           schema=json.dumps([{"name": n, "type": t, "comment": None} for n, t in cols]), **kw)


def test_build_context_hive_and_iceberg(examples):
    env = load_env(examples / "env.yaml")
    clicks = effective(env, load_table(examples / "tables" / "events.clicks_raw.yaml"))
    rec = _rec("hive_db.clicks_raw", "EXTERNAL", [("id", "bigint"), ("ts", "timestamp"), ("dt", "string")],
               partition_keys=["dt"], location="hdfs://nn/w/clicks")
    ctx = build_context(clicks, rec, scan_record(rec).plans, defaults=env.defaults)
    assert ctx.source == "hive_db.clicks_raw" and ctx.target == "uc.events.clicks_raw" and ctx.hive_keys == ["dt"]
    assert ctx.columns == [("id", "bigint"), ("ts", "timestamp_ntz"), ("dt", "string")]
    assert ctx.projection[1] == "CAST(`ts` AS TIMESTAMP_NTZ) AS `ts`" and ctx.lookback == 7
    assert ctx.hash_diff_min_bytes == env.defaults.small_partition_bytes

    txn = effective(env, load_table(examples / "tables" / "payments.txn_daily.yaml"))
    irec = _rec("hive_db.txn_daily", "ICEBERG", [("txn_id", "bigint"), ("txn_date", "string"), ("amount", "decimal(14,2)"),
                                                 ("account_id", "bigint")], partition_keys=["txn_date", "days(ts)"],
                spec_ids=[0])
    ictx = build_context(txn, irec, scan_record(irec).plans)
    assert ictx.source == "hms.`hive_db`.`txn_daily`" and ictx.keys == ["txn_id"]
    assert ictx.locality == ("txn_date", "string") and ictx.identity_cols == ["txn_date"]
    assert ictx.merge_executor == "auto" and onprem_target(txn) == "uc.payments.txn_daily"
    bad = _rec("hive_db.clicks_raw", "EXTERNAL", [("u", "uniontype<int,string>")])
    with pytest.raises(BlockedError, match="scan the table"):
        build_context(clicks, bad, scan_record(bad).plans)


def test_doctor_hints_and_report():
    assert "IP access list" in dr.explain("403 Source IP address: x is blocked by Databricks IP ACL")
    assert "EXTERNAL USE SCHEMA" in dr.explain("PERMISSION_DENIED: User does not have EXTERNAL USE SCHEMA on schema")
    assert "Iceberg < 1.11" in dr.explain("S3Exception: ExpiredToken")
    assert dr.explain("all good") is None
    ok = dr.run_check("a", lambda: "fine")
    bad = dr.run_check("b", lambda: (_ for _ in ()).throw(RuntimeError("TABLE_OR_VIEW_NOT_FOUND uc.x.y")))
    assert ok.ok and not bad.ok and "ddl apply" in bad.hint
    rep = dr.report([ok, bad])
    assert rep["ok"] is False and [c["name"] for c in rep["checks"]] == ["a", "b"]


def test_run_result_shape():
    s = RunSummary("db.t", ["3: STARTED -> COMMITTED -> VALIDATED"], [(4, "append", "VALIDATED")])
    assert run_result(s, "r1") == {"run_id": "r1", "table_id": "db.t", "reconciled": s.reconciled,
                                   "cycles": [{"cycle_id": 4, "method": "append", "status": "VALIDATED"}],
                                   "blocked": None}


def test_doctor_reads_through_py4j_wrapping():
    """Review: a raw Py4JJavaError's first line is 'An error occurred while calling o35.sql.'; the cause and the
    hint come from the lines after it."""
    text = ("An error occurred while calling o35.sql.\n"
            ": org.apache.iceberg.exceptions.ForbiddenException: Forbidden: User does not have EXTERNAL USE SCHEMA "
            "on Schema 'cat.payments'\n\tat org.apache.iceberg.rest.ErrorHandlers...")
    c = dr.run_check("load_table", lambda: (_ for _ in ()).throw(RuntimeError(text)))
    assert not c.ok and "ForbiddenException" in c.detail and "EXTERNAL USE SCHEMA" in c.hint
