"""Control-table schemas and event construction for `h2mi_ctl` (design §7.1, ARC-07, INC-10, AUD-02, DDL-12).

Every table is an append-only event log. Common columns: `event_id` (UUID, the idempotency key for the spool replay
and the mirror), `event_ts` (UTC instant), `run_id`, and `table_id` (source `db.table`, lower case) where the event
belongs to a table. One schema list per table here drives: the on-prem CREATE (OSS Iceberg v2 in the HMS,
`PARTITIONED BY (days(event_ts))`), the explicit schema the spool is read back with (never inferred), and the UC
mirror DDL.

Additions to the §7.1 sketch, each needed by a consumer:
  table_registry    format_version / partitioned_by / cluster_by: the spec guard's registry side (DDL-16)
  partition_events  fp_digest (stable compare), reason (new | late | backfill: a backfill never moves the HWM, INC-07)
  inventory_snapshots  every InventoryRecord field (inventory.inventory)
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

CYCLE_STATUSES = ("PLANNED", "STARTED", "COMMITTED", "VALIDATED", "VERIFIED", "FAILED", "RESTORED", "BLOCKED")
RUN_STATUSES = ("STARTED", "SUCCEEDED", "FAILED")
PARTITION_STATUSES = ("SYNCED", "CHANGED", "DROPPED")

_COMMON = [("event_id", "STRING"), ("event_ts", "TIMESTAMP"), ("run_id", "STRING")]
_T = [("table_id", "STRING")]

SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "run_events": _COMMON + [
        ("table_id", "STRING"),                          # one run event per (run, table): per-table alerts / freshness
        ("command", "STRING"), ("status", "STRING"), ("env", "STRING"), ("h2mi_version", "STRING"),
        ("config_hash", "STRING"), ("kerberos_principal", "STRING"), ("real_user", "STRING"), ("os_user", "STRING"),
        ("host", "STRING"), ("yarn_app_id", "STRING"), ("scheduler_run_id", "STRING"), ("egress_ip", "STRING"),
        ("sync_sp", "STRING"), ("ddl_sp", "STRING"), ("spark_version", "STRING"), ("iceberg_version", "STRING"),
        ("session_tz", "STRING"), ("char_padding", "STRING"), ("details", "STRING")],
    "cycle_events": _COMMON + _T + [
        ("cycle_id", "BIGINT"), ("kind", "STRING"), ("mode", "STRING"), ("engine", "STRING"), ("batch_id", "STRING"),
        ("from_wm", "STRING"), ("to_wm", "STRING"), ("partitions", "ARRAY<STRING>"), ("status", "STRING"),
        ("target_snapshot_id", "BIGINT"), ("target_version", "BIGINT"), ("rows_written", "BIGINT"),
        ("bytes_written", "BIGINT"), ("merge_executor", "STRING"), ("candidate_files", "BIGINT"),
        ("candidate_bytes", "BIGINT"), ("expected_download_bytes", "BIGINT"), ("error", "STRING"),
        ("details", "STRING")],
    "table_registry": _COMMON + _T + [
        ("target", "STRING"), ("domain", "STRING"), ("engine", "STRING"), ("mode", "STRING"),
        ("config_hash", "STRING"), ("lifecycle", "STRING"), ("format_version", "INT"),
        ("partitioned_by", "ARRAY<STRING>"), ("cluster_by", "ARRAY<STRING>")],
    "inventory_snapshots": _COMMON + _T + [
        ("table_type", "STRING"), ("hms_table_type", "STRING"), ("input_format", "STRING"),
        ("output_format", "STRING"), ("serde", "STRING"), ("serde_props", "MAP<STRING,STRING>"),
        ("storage_family", "STRING"), ("storage_label", "STRING"), ("storage_tested", "BOOLEAN"),
        ("location", "STRING"), ("owner", "STRING"), ("partition_keys", "ARRAY<STRING>"), ("table_comment", "STRING"),
        ("partitions", "BIGINT"), ("missing_partition_dirs", "BIGINT"), ("files", "BIGINT"), ("bytes", "BIGINT"),
        ("file_size_hist", "MAP<STRING,BIGINT>"), ("last_modified_ms", "BIGINT"), ("num_buckets", "INT"),
        ("raw_schema", "STRING"), ("schema", "STRING"), ("schema_source", "STRING"),
        ("iceberg_format_version", "INT"), ("write_modes", "MAP<STRING,STRING>"), ("has_delete_files", "BOOLEAN"),
        ("delete_files", "MAP<STRING,BIGINT>"), ("delete_records", "BIGINT"), ("snapshot_count", "BIGINT"),
        ("current_snapshot_id", "BIGINT"), ("spec_ids", "ARRAY<INT>"), ("data_file_formats", "ARRAY<STRING>"),
        ("table_props", "MAP<STRING,STRING>"), ("error", "STRING")],
    "scan_findings": _COMMON + _T + [
        ("column", "STRING"), ("hive_type", "STRING"), ("target_type", "STRING"), ("class", "STRING"),
        ("rule_id", "STRING"), ("message", "STRING"), ("decision", "STRING")],
    "ddl_events": _COMMON + _T + [
        ("object", "STRING"), ("action", "STRING"), ("ddl_sha256", "STRING"), ("status", "STRING"),
        ("actor_sp", "STRING"), ("warehouse_id", "STRING"), ("statement_id", "STRING"), ("error", "STRING"),
        ("sql", "STRING")],
    "partition_events": _COMMON + _T + [
        ("partition_key", "STRING"), ("fp_files", "BIGINT"), ("fp_bytes", "BIGINT"), ("fp_max_mtime", "BIGINT"),
        ("fp_digest", "STRING"), ("cycle_id", "BIGINT"), ("status", "STRING"), ("reason", "STRING")],
    "validation_events": _COMMON + _T + [
        ("cycle_id", "BIGINT"), ("partition_key", "STRING"), ("level", "STRING"), ("side", "STRING"),
        ("metrics", "MAP<STRING,STRING>"), ("result", "STRING"), ("sample", "STRING")],
    "file_ledger": _COMMON + _T + [
        ("source_path", "STRING"), ("size", "BIGINT"), ("mtime", "BIGINT"), ("target_path", "STRING"),
        ("snapshot_id", "BIGINT")],
}
TABLES = tuple(SCHEMAS)
_INT_TYPES = {"BIGINT", "INT"}


def columns(table: str) -> list[str]:
    return [n for n, _ in SCHEMAS[table]]


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def event(table: str, run_id: str, **fields) -> dict:
    """A complete row for `table`: unknown keys are refused (schema drift in code is a bug), missing ones are None."""
    if table not in SCHEMAS:
        raise KeyError(f"unknown control table {table!r}")
    cols = columns(table)
    unknown = set(fields) - set(cols)
    if unknown:
        raise ValueError(f"{table}: unknown columns {sorted(unknown)}")
    row = {c: None for c in cols}
    row.update(event_id=str(uuid.uuid4()), event_ts=now_utc(), run_id=run_id)
    row.update(fields)
    for name, typ in SCHEMAS[table]:
        v = row[name]
        if v is not None and typ in _INT_TYPES:
            row[name] = int(v)
    if table == "cycle_events" and row["status"] not in CYCLE_STATUSES:
        raise ValueError(f"cycle status {row['status']!r} not in {CYCLE_STATUSES}")
    if table == "partition_events" and row["status"] not in PARTITION_STATUSES:
        raise ValueError(f"partition status {row['status']!r} not in {PARTITION_STATUSES}")
    if row.get("table_id") is not None:
        row["table_id"] = str(row["table_id"]).lower()
    return row


def from_record(table: str, record: dict, run_id: str | None = None) -> dict:
    """Project an existing dict (e.g. asdict(InventoryRecord), asdict(DdlEvent)) onto a table's columns."""
    cols = set(columns(table))
    out = event(table, run_id or record.get("run_id") or "", **{k: v for k, v in record.items()
                                                                if k in cols and k not in ("event_id", "event_ts", "run_id")})
    for k in ("event_id", "event_ts"):
        if record.get(k):
            out[k] = record[k]
    return out


def to_json(row: dict) -> str:
    return json.dumps(row, sort_keys=True, default=str)


def spark_schema_ddl(table: str) -> str:
    """`a STRING, b BIGINT, ...` for spark.read.schema(...) and CREATE TABLE."""
    return ", ".join(f"`{n}` {t}" for n, t in SCHEMAS[table])


def onprem_ddl(table: str, catalog: str = "hms", database: str = "h2mi_ctl") -> str:
    return (f"CREATE TABLE IF NOT EXISTS {catalog}.{database}.{table} ({spark_schema_ddl(table)}) USING iceberg "
            "PARTITIONED BY (days(event_ts)) TBLPROPERTIES ('format-version'='2', 'write.metadata.delete-after-commit"
            ".enabled'='true', 'write.metadata.previous-versions-max'='50')")


def mirror_ddl(table: str, uc_catalog: str, schema: str = "h2mi_ctl") -> str:
    """UC mirror table, created by ddl-admin through the Statement API (D9, §7.4). Unpartitioned: whether MI accepts
    Iceberg partition transforms is open (DDL-05 🔵); the mirror is small."""
    return (f"CREATE TABLE IF NOT EXISTS {uc_catalog}.{schema}.{table} ({spark_schema_ddl(table)}) USING ICEBERG "
            "TBLPROPERTIES ('format-version'='2')")
