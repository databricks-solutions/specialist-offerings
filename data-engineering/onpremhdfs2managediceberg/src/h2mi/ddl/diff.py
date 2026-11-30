"""`h2mi ddl plan`: expected state (config + typemap) vs live state (DESCRIBE TABLE EXTENDED + SHOW TBLPROPERTIES via
the Statement API) -> CREATE / NO-OP / ALTER-ADDITIVE / DRIFT (DDL-02, DDL-03, §8.3 step 3, §8.9).

| live vs expected                                          | result                                        |
|-----------------------------------------------------------|-----------------------------------------------|
| table absent                                              | CREATE                                        |
| the live object is not an Iceberg table (Delta, a view)   | DRIFT: never ALTER / GRANT someone else's table |
| partition spec / CLUSTER BY / format-version differ       | DRIFT (spec guard, DDL-16: table_replaced)    |
| a live column is not expected (source drop / rename)      | DRIFT                                         |
| a column's type differs (incl. widening, §8.9 default)    | DRIFT                                         |
| expected columns missing on the target                    | ALTER-ADDITIVE: ALTER TABLE ... ADD COLUMNS   |
| an h2mi-managed table property is missing or different    | ALTER-ADDITIVE: ALTER TABLE ... SET TBLPROPERTIES |
| otherwise                                                 | NO-OP                                         |
DRIFT is never applied: the table is BLOCKED for a person (exit 4). Live-only properties are ignored (UC adds its own).
Columns compare by lower-cased name; order is not compared (Iceberg resolves by field id).

The spec guard (`spec_guard`) is the same layout comparison, run before every cycle against the registry (DDL-16, R12):
a REPLACE TABLE over IRC (the V1 overwrite hazard, L-17) drops the partition spec and the clustering, which it catches.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from ..scanner.typemap import ColumnPlan, TypeNode, parse_type, quote
from ..util.errors import BlockedError, ConfigError
from . import generate as g

CREATE, NOOP, ALTER, DRIFT = "CREATE", "NO-OP", "ALTER-ADDITIVE", "DRIFT"
_ALIASES = {"integer": "int", "long": "bigint", "short": "smallint", "byte": "tinyint", "real": "float",
            "bool": "boolean", "timestamp_ltz": "timestamp"}


# ------------------------------------------------------------------------------------------------ types
def _canon(n: TypeNode) -> str:
    name = _ALIASES.get(n.name, n.name)
    if name == "array":
        return f"array<{_canon(n.children[0])}>"
    if name == "map":
        return f"map<{_canon(n.children[0])},{_canon(n.children[1])}>"
    if name == "struct":
        return "struct<" + ",".join(f"{f.lower()}:{_canon(t)}" for f, t in n.fields) + ">"
    if n.args:
        return f"{name}({','.join(a.strip() for a in n.args)})"
    return name


def canon_type(t: str) -> str:
    """Normalize a type string so `STRUCT<\\`a\\`: INT>` (our DDL) and `struct<a:int>` (DESCRIBE) compare equal."""
    return _canon(parse_type(t.replace("NOT NULL", "").strip()))


# ------------------------------------------------------------------------------------------------ models
@dataclass(frozen=True)
class Spec:
    format_version: int | None
    partitioned_by: tuple[str, ...] = ()
    cluster_by: tuple[str, ...] = ()

    @classmethod
    def of(cls, format_version, partitioned_by=(), cluster_by=()) -> Spec:
        return cls(int(format_version) if format_version not in (None, "") else None,
                   tuple(c.lower() for c in partitioned_by or ()), tuple(c.lower() for c in cluster_by or ()))


@dataclass
class ExpectedTable:
    fq: str
    role: str                                       # target | staging
    columns: list[ColumnPlan]
    spec: Spec
    props: dict[str, str]                           # the properties h2mi owns on this table
    create_sql: str


@dataclass
class LiveTable:
    fq: str
    columns: list[tuple[str, str]]
    spec: Spec
    props: dict[str, str]
    comments: dict[str, str] = field(default_factory=dict)
    provider: str | None = None                     # DESCRIBE `Provider` (iceberg, delta, ...)
    table_type: str | None = None                   # DESCRIBE `Type` (MANAGED, EXTERNAL, VIEW, ...)


@dataclass
class Statement:
    kind: str                                       # CREATE | ALTER | GRANT | OWNER | TAG
    object: str
    sql: str


@dataclass
class DdlPlan:
    fq: str
    role: str
    action: str
    statements: list[Statement] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


# ------------------------------------------------------------------------------------------------ expected
def expected_props(cluster_by, format_version: int, retention=None, extra: dict | None = None) -> dict[str, str]:
    props = {"format-version": str(format_version)}
    if cluster_by:
        props.update(g.MOR_PROPS)
    if retention:
        props["delta.logRetentionDuration"] = retention.log_retention
        props["delta.deletedFileRetentionDuration"] = retention.deleted_file_retention
    props.update(extra or {})
    g.check_denylist(props)
    return props


def _check_layout_columns(e, plans: list[ColumnPlan]) -> None:
    names = {p.name.lower() for p in plans}
    t = e.table
    wanted = {"keys": t.keys, "cluster_by": t.layout.cluster_by or [], "partitioned_by": t.layout.partitioned_by or [],
              "locality_column": [t.locality_column] if t.locality_column else []}
    bad = {k: [c for c in v if c.lower() not in names] for k, v in wanted.items()}
    bad = {k: v for k, v in bad.items() if v}
    if bad:
        raise ConfigError(f"{t.source}: table config names columns the source does not have: {bad}")


def expected_tables(e, plans: list[ColumnPlan], comment: str | None = None) -> list[ExpectedTable]:
    """The target, plus its staging table when the table has keys (the MERGE modes, §8.3 step 4). `e` is an
    EffectiveTable; `comment` is the HMS table comment (DDL-09)."""
    _check_layout_columns(e, plans)
    t = e.table
    cb, pb = t.layout.cluster_by, t.layout.partitioned_by
    out = [ExpectedTable(e.target_fq, "target", plans, Spec.of(e.format_version, pb, cb),
                         expected_props(cb, e.format_version, e.retention),
                         g.create_table_ddl(e.target_fq, plans, cluster_by=cb, partitioned_by=pb,
                                            format_version=e.format_version, retention=e.retention,
                                            comment=comment or None))]
    if t.keys:
        stg = g.staging_name(e.target_fq)
        stg_cols = plans + [ColumnPlan(n, typ, typ, quote(n), "pass") for n, typ in g.STAGING_COLS]
        out.append(ExpectedTable(stg, "staging", stg_cols, Spec.of(e.format_version, ["_h2mi_batch_id"]),
                                 {"format-version": str(e.format_version)},
                                 g.staging_table_ddl(e.target_fq, plans, e.format_version)))
    return out


# ------------------------------------------------------------------------------------------------ live
def live_from_rows(fq: str, describe_rows: list, prop_rows: list) -> LiveTable:
    from ..inventory.describe import identity_columns, parse_describe, parse_iceberg_partitioning

    info = parse_describe(describe_rows)
    props = {str(r[0]): str(r[1]) for r in prop_rows if r and r[0] is not None}
    transforms = parse_iceberg_partitioning(describe_rows)
    ident, other = identity_columns(transforms) if transforms else (info.partition_cols, [])
    parts = list(ident) + list(other)
    fv = props.get("format-version") or info.detail.get("format-version") or info.properties.get("format-version")
    seen, cols = set(), []
    for n, t in info.columns:                     # partition columns may be listed twice
        if n.lower() not in seen:
            seen.add(n.lower())
            cols.append((n, t))
    return LiveTable(fq, cols, Spec.of(fv, parts, info.cluster_cols), props, info.comments,
                     info.detail.get("Provider") or None, info.detail.get("Type") or None)


def _not_found(msg: str) -> bool:
    low = msg.lower()
    return "TABLE_OR_VIEW_NOT_FOUND" in msg or ("does not exist" in low and "table" in low)


def fetch_live(stmts, fq: str) -> LiveTable | None:
    """DESCRIBE + SHOW TBLPROPERTIES through the Statement API; None when the table does not exist."""
    from ..dbx.statements import StatementError

    try:
        rows = stmts.execute(f"DESCRIBE TABLE EXTENDED {fq}")
    except StatementError as e:
        msg = str(e)
        if "SCHEMA_NOT_FOUND" in msg:
            raise ConfigError(f"{fq}: the UC schema does not exist; schemas are created by the platform team with "
                              "Predictive Optimization enabled (DDL-10)") from None
        if _not_found(msg):
            return None
        raise
    return live_from_rows(fq, rows, stmts.execute(f"SHOW TBLPROPERTIES {fq}"))


# ------------------------------------------------------------------------------------------------ compare
def spec_guard(expected: Spec, live: Spec) -> list[str]:
    """Layout differences that mean the table is not the one h2mi created (DDL-16). Unknown live format-version is
    not a difference (reported as a note by `diff`)."""
    out = []
    if live.format_version is not None and expected.format_version is not None \
            and live.format_version != expected.format_version:
        out.append(f"format-version {live.format_version} != expected {expected.format_version}")
    if live.partitioned_by != expected.partitioned_by:
        out.append(f"partitioning {list(live.partitioned_by)} != expected {list(expected.partitioned_by)}")
    if live.cluster_by != expected.cluster_by:
        out.append(f"clustering {list(live.cluster_by)} != expected {list(expected.cluster_by)}")
    return out


def assert_spec(fq: str, expected: Spec, live: LiveTable | None) -> None:
    """Pre-cycle spec guard: BlockedError(table_replaced) on any layout difference (DDL-16, R12)."""
    if live is None:
        raise BlockedError(f"{fq}: BLOCKED(table_missing): the target no longer exists")
    bad = spec_guard(expected, live.spec)
    if bad:
        raise BlockedError(f"{fq}: BLOCKED(table_replaced): {'; '.join(bad)}. Recover with RESTORE TABLE to the "
                           "version before the replace (within the DDL-07 retention), then re-run")


def _esc(s: str) -> str:
    return s.replace("\\", "\\\\").replace("'", "\\'")


def diff(exp: ExpectedTable, live: LiveTable | None) -> DdlPlan:
    if live is None:
        return DdlPlan(exp.fq, exp.role, CREATE, [Statement("CREATE", exp.fq, exp.create_sql)], ["table does not exist"])
    plan = DdlPlan(exp.fq, exp.role, NOOP)
    foreign = []
    if live.provider and live.provider.lower() != "iceberg":
        foreign.append(f"the existing object is a {live.provider} table, not Iceberg: h2mi did not create it")
    if live.table_type and live.table_type.upper() in ("VIEW", "MATERIALIZED_VIEW"):
        foreign.append(f"the existing object is a {live.table_type.lower()}")
    if foreign:
        plan.action, plan.reasons = DRIFT, foreign
        return plan
    if live.provider is None:
        plan.notes.append("live Provider not reported by DESCRIBE; assumed Iceberg")
    if live.spec.format_version is None:
        plan.notes.append("live format-version not reported by SHOW TBLPROPERTIES / DESCRIBE; not compared")
    drift = spec_guard(exp.spec, live.spec)
    exp_cols = {c.name.lower(): c for c in exp.columns}
    live_cols = {n.lower(): t for n, t in live.columns}
    drift += [f"column {n} exists on the target but not in the source (drop or rename; INC-12)"
              for n in live_cols if n not in exp_cols]
    for n, c in exp_cols.items():
        if n in live_cols and canon_type(live_cols[n]) != canon_type(c.target_type):
            drift.append(f"column {n}: target {live_cols[n]} != expected {c.target_type} (type change; §8.9)")
    if drift:
        plan.action, plan.reasons = DRIFT, drift
        return plan
    added = [c for n, c in exp_cols.items() if n not in live_cols]
    if added:
        cols = ", ".join(f"{quote(c.name)} {c.target_type}" + (f" COMMENT '{_esc(c.comment)}'" if c.comment else "")
                         for c in added)
        plan.statements.append(Statement("ALTER", exp.fq, f"ALTER TABLE {exp.fq} ADD COLUMNS ({cols})"))
        plan.reasons.append(f"new nullable columns: {[c.name for c in added]}")
    props = {k: v for k, v in exp.props.items() if k != "format-version" and live.props.get(k) != v}
    if props:
        plan.statements.append(Statement("ALTER", exp.fq, f"ALTER TABLE {exp.fq} SET TBLPROPERTIES ("
                                         + ", ".join(f"'{k}'='{v}'" for k, v in sorted(props.items())) + ")"))
        plan.reasons.append(f"table properties to set: {sorted(props)}")
    if plan.statements:
        plan.action = ALTER
    return plan


def plan_tables(stmts, expected: list[ExpectedTable]) -> list[DdlPlan]:
    return [diff(x, fetch_live(stmts, x.fq)) for x in expected]


def plan_offline(expected: list[ExpectedTable]) -> list[DdlPlan]:
    """No Statement API access: every object as if absent (the reviewable CREATE files, DDL-01)."""
    return [diff(x, None) for x in expected]
