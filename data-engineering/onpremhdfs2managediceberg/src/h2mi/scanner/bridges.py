"""`h2mi bridge`: emit the Hive-side script that materializes a Spark-readable copy of a table with metastore
read-barrier columns (TYP-08, DT-03, DT-04). The customer runs it in Hive (beeline); the table config then points
`source` at the copy and carries the column decisions the script prints.

Per top-level column (raw HMS type strings from the inventory, D4):
  TIMESTAMP WITH LOCAL TIME ZONE  CAST(c AS TIMESTAMP) under hive.local.time.zone=UTC (lab 2026-09-24); the copy's
                                  column is tagged `bridged_from: ltz` so it lands as TIMESTAMP (instant), not NTZ
  INTERVAL_DAY_TIME               needs `redesign: bigint_seconds`: total seconds via timestamp arithmetic (Hive 3.1.3
                                  has no CAST(interval AS STRING), lab 2026-10-28); sub-second digits are dropped
  INTERVAL_YEAR_MONTH             needs `redesign: bigint_months`: total months via date arithmetic (not lab-tested)
  UNIONTYPE<...>                  union_to_struct(c) from bridges/union_to_struct -> struct<tag:tinyint,field0..N>
  VOID                            CAST(NULL AS STRING): Hive 3 cannot write a void column
  anything else                   copied as is
A barrier type nested inside array / map / struct / union has no generated bridge: BlockedError (fix the producer).

Never a view: Spark re-resolves the base table and hits the barrier again. The copy is written with CREATE TABLE IF
NOT EXISTS + INSERT OVERWRITE rather than CTAS (the lab-proven form) because Hive 3 cannot CTAS into a partitioned
table, and the same script then refreshes the copy; `partition_filter` limits a refresh to recent partitions so
hive-partition sync only sees those as changed.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .. import __version__
from ..util.errors import BlockedError
from .typemap import _split_top, parse_type, quote

LTZ = ("timestamp with local time zone", "timestamplocaltz")
INTERVALS = ("interval_day_time", "interval_year_month")
BARRIER = (*LTZ, *INTERVALS, "uniontype")
_EPOCH_TS = "CAST('2000-01-01 00:00:00' AS TIMESTAMP)"
_EPOCH_DATE = "CAST('2000-01-01' AS DATE)"


@dataclass
class BridgeColumn:
    name: str
    source_type: str
    bridge_type: str            # Hive DDL type of the copy's column
    expr: str                   # Hive SELECT expression, aliased
    kind: str                   # copy | ltz | interval_seconds | interval_months | union | void


@dataclass
class Bridge:
    source: str
    target: str
    script: str
    columns: list[BridgeColumn]
    needs_jar: bool
    column_decisions: dict[str, dict[str, str]] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    @property
    def bridged(self) -> list[BridgeColumn]:
        return [c for c in self.columns if c.kind != "copy"]

    def table_yaml_hint(self) -> dict:
        return {"source": self.target, "column_decisions": self.column_decisions}


def _contains_barrier(t: str) -> bool:
    node = parse_type(t)
    stack = [node]
    while stack:
        n = stack.pop()
        if n.name in BARRIER or n.name.startswith("interval"):
            return True
        stack.extend(n.children)
        stack.extend(f for _, f in n.fields)
    return False


def _union_members(t: str) -> list[str]:
    inner = t.strip()[t.strip().index("<") + 1:-1]
    return _split_top(inner)


def plan_bridge_column(name: str, typ: str, decision: dict | None = None) -> BridgeColumn:
    q, low = quote(name), typ.strip().lower()
    redesign = (decision or {}).get("redesign")
    if low in LTZ:
        return BridgeColumn(name, typ, "timestamp", f"CAST({q} AS TIMESTAMP) AS {q}", "ltz")
    if low == "interval_day_time":
        if redesign != "bigint_seconds":
            raise BlockedError(f"{name} {typ}: needs column_decisions.{name}.redesign = bigint_seconds (DT-04); got "
                               f"{redesign!r}. STRING is not offered: Hive 3.1.3 cannot cast an interval to STRING")
        return BridgeColumn(name, typ, "bigint",
                            f"unix_timestamp({_EPOCH_TS} + {q}) - unix_timestamp({_EPOCH_TS}) AS {q}",
                            "interval_seconds")
    if low == "interval_year_month":
        if redesign != "bigint_months":
            raise BlockedError(f"{name} {typ}: needs column_decisions.{name}.redesign = bigint_months (DT-04); got "
                               f"{redesign!r}")
        d = f"({_EPOCH_DATE} + {q})"
        return BridgeColumn(name, typ, "bigint", f"CAST((year({d}) - 2000) * 12 + month({d}) - 1 AS BIGINT) AS {q}",
                            "interval_months")
    if low.startswith("uniontype<"):
        members = _union_members(typ)
        if any(_contains_barrier(m) for m in members):
            raise BlockedError(f"{name} {typ}: a union member is itself a barrier type; no generated bridge (TYP-08)")
        fields = ",".join(["tag:tinyint"] + [f"field{i}:{m}" for i, m in enumerate(members)])
        return BridgeColumn(name, typ, f"struct<{fields}>", f"union_to_struct({q}) AS {q}", "union")
    if low in ("void", "null"):
        return BridgeColumn(name, typ, "string", f"CAST(NULL AS STRING) AS {q}", "void")
    if _contains_barrier(typ):
        raise BlockedError(f"{name} {typ}: barrier type nested in a complex type; no generated bridge, fix the "
                           "producer or hand-write the copy (TYP-08)")
    return BridgeColumn(name, typ, typ, q, "copy")


def _hive_str(s: str) -> str:
    return s.replace("\\", "\\\\").replace("'", "\\'")


def bridge_script(db: str, table: str, columns: list[tuple[str, str]], partition_keys: list[tuple[str, str]] = (),
                  decisions: dict | None = None, comments: dict[str, str] | None = None, *,
                  jar_path: str = "<path>/union_to_struct.jar", suffix: str = "_bridged",
                  partition_filter: str | None = None, max_dynamic_partitions: int = 100000) -> Bridge:
    """`columns` are data columns, `partition_keys` the partition columns, both as raw HMS (name, type)."""
    dec = {k: (v if isinstance(v, dict) else v.model_dump(exclude_none=True)) for k, v in (decisions or {}).items()}
    cols = [plan_bridge_column(n, t, dec.get(n)) for n, t in columns]
    keys = [plan_bridge_column(n, t) for n, t in partition_keys]
    if any(k.kind != "copy" for k in keys):
        raise BlockedError(f"{db}.{table}: a partition key has a barrier type; no generated bridge (TYP-08)")
    if not any(c.kind != "copy" for c in cols):
        raise BlockedError(f"{db}.{table}: no column needs a bridge; nothing to emit")
    if partition_filter and not keys:
        raise BlockedError("partition_filter needs a partitioned source")
    src, tgt = f"{quote(db)}.{quote(table)}", f"{quote(db)}.{quote(table + suffix)}"
    needs_jar = any(c.kind == "union" for c in cols)
    comments = comments or {}

    def coldef(c: BridgeColumn) -> str:
        cm = comments.get(c.name)
        return f"{quote(c.name)} {c.bridge_type}" + (f" COMMENT '{_hive_str(cm)}'" if cm else "")

    lines = [f"-- h2mi {__version__} bridge: {db}.{table} -> {db}.{table}{suffix} (TYP-08). Run in Hive (beeline), "
             "not Spark.",
             "-- Never replace this with a view: Spark re-resolves the base table's types and fails again.",
             "-- Re-runnable: INSERT OVERWRITE rewrites the copy (only the selected partitions when filtered).",
             f"-- If {db}.{table}{suffix} already exists and is not TBLPROPERTIES h2mi.bridge_of={db}.{table}, stop: "
             "the INSERT OVERWRITE would replace someone else's table."]
    # Always UTC: LTZ / INTERVAL arithmetic needs it (lab 2026-09-24), and plain TIMESTAMP columns rewritten to Parquet
    # must not pick up the HiveServer2 zone (🔵 confirm on Hive 3.1.3 for zone-less TIMESTAMP copies).
    lines.append("SET hive.local.time.zone=UTC;")
    if keys:
        lines += ["SET hive.exec.dynamic.partition=true;", "SET hive.exec.dynamic.partition.mode=nonstrict;",
                  f"SET hive.exec.max.dynamic.partitions={max_dynamic_partitions};",          # defaults 1000 / 100
                  f"SET hive.exec.max.dynamic.partitions.pernode={max_dynamic_partitions};"]
    if needs_jar:
        lines += [f"ADD JAR {jar_path};", "CREATE TEMPORARY FUNCTION union_to_struct AS 'UnionToStruct';"]
    ddl = f"CREATE TABLE IF NOT EXISTS {tgt} (\n  " + ",\n  ".join(coldef(c) for c in cols) + "\n)"
    if keys:
        ddl += "\nPARTITIONED BY (" + ", ".join(coldef(k) for k in keys) + ")"
    ddl += f"\nSTORED AS PARQUET\nTBLPROPERTIES ('h2mi.bridge_of'='{_hive_str(db + '.' + table)}');"
    lines.append(ddl)
    select = ",\n       ".join([c.expr for c in cols] + [k.expr for k in keys])
    part = f" PARTITION ({', '.join(quote(k.name) for k in keys)})" if keys else ""
    where = f"\nWHERE {partition_filter}" if partition_filter else ""
    lines.append(f"INSERT OVERWRITE TABLE {tgt}{part}\nSELECT {select}\nFROM {src}{where};")

    decisions_out, notes = {}, []
    for c in cols:
        if c.kind == "ltz":
            decisions_out[c.name] = {"bridged_from": "ltz"}
        elif c.kind.startswith("interval"):
            decisions_out[c.name] = {"redesign": dec[c.name]["redesign"]}
    if any(c.kind == "interval_seconds" for c in cols):
        notes.append("INTERVAL_DAY_TIME -> BIGINT seconds drops sub-second digits")
    if any(c.kind == "interval_months" for c in cols):
        notes.append("INTERVAL_YEAR_MONTH -> BIGINT months is not lab-tested yet: check a sample before sign-off")
    if needs_jar:
        notes.append("needs bridges/union_to_struct built on the Hive box (./build.sh); union tag lands as INT")
    if keys:
        notes.append("partitioned copy via CREATE + INSERT OVERWRITE (Hive 3 cannot CTAS a partitioned table)")
    return Bridge(f"{db}.{table}", f"{db}.{table}{suffix}", "\n".join(lines) + "\n", cols + keys, needs_jar,
                  decisions_out, notes)
