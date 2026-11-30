"""Column classification PASS / AUTO_MAP / REDESIGN / BLOCK (design §8.2) on top of typemap, plus the table verdict."""
from __future__ import annotations

from dataclasses import dataclass

from .typemap import ColumnPlan, parse_type, plan_column, quote, table_action

CLASS_OF = {"pass": "PASS", "convert": "AUTO_MAP", "bridge": "REDESIGN", "block": "BLOCK"}


@dataclass
class Finding:
    column: str
    hive_type: str
    target_type: str | None
    klass: str
    message: str


def _bridged_ltz(name: str, typ: str, comment: str | None) -> ColumnPlan | None:
    """A column of a bridge copy that was Hive LTZ (DT-03): the bridge wrote the UTC instant as Hive TIMESTAMP, so it
    lands as TIMESTAMP (timestamptz), not the TIMESTAMP_NTZ every other Hive TIMESTAMP gets (DT-01)."""
    n = parse_type(typ).name
    if n == "timestamp":
        return ColumnPlan(name, typ, "TIMESTAMP", quote(name), "convert",
                          ["bridge copy of a Hive LTZ column: lands as TIMESTAMP (instant), not NTZ (DT-03)"], comment)
    if n in ("timestamp with local time zone", "timestamplocaltz"):
        return None                                   # still the original: the bridge has not been run yet
    return ColumnPlan(name, typ, None, None, "block",
                      [f"bridged_from=ltz but the column is {typ}, not timestamp: fix column_decisions (TYP-09)"], comment)


def classify_columns(columns: list[tuple[str, str]], source: str = "hive", char_policy: str = "preserve_padded",
                     string_only: bool = False, comments: dict[str, str] | None = None,
                     decisions: dict | None = None) -> list[ColumnPlan]:
    """`decisions` is TableConfig.column_decisions (ColumnDecision models or dicts)."""
    out = []
    for n, t in columns:
        comment, d = (comments or {}).get(n), (decisions or {}).get(n)
        bridged = d.get("bridged_from") if isinstance(d, dict) else getattr(d, "bridged_from", None)
        plan = _bridged_ltz(n, t, comment) if bridged == "ltz" and not string_only else None
        out.append(plan or plan_column(n, t, source, char_policy, string_only, comment))
    return out


def findings(plans: list[ColumnPlan]) -> list[Finding]:
    out = []
    for p in plans:
        for note in p.notes or ([] if p.action == "pass" else [p.action]):
            out.append(Finding(p.name, p.source_type, p.target_type, CLASS_OF[p.action], note))
    return out


def loadable(plans: list[ColumnPlan]) -> bool:
    """A table with any open REDESIGN / BLOCK column is not loadable (exit 4)."""
    return table_action(plans) in ("pass", "convert")


@dataclass
class ScanResult:
    table_id: str
    plans: list[ColumnPlan]
    findings: list[Finding]
    blockers: list[str]                     # table-level reasons the table cannot load (view, ACID, SerDe, ...)

    @property
    def loadable(self) -> bool:
        return not self.blockers and loadable(self.plans)


def scan_record(rec, table_cfg=None, char_policy: str = "preserve_padded") -> ScanResult:
    """One inventory record (+ its table config, for column decisions) -> column plans, findings, verdict (TYP-01).

    Table-level fail-closed rules: inventory error, views, Hive ACID (Q-11), refused or untested SerDes / formats
    (SRC-02). String-only SerDes keep every column STRING (SRC-03)."""
    blockers = []
    if rec.error:
        blockers.append(f"inventory failed: {rec.error}")
    if rec.table_type == "VIEW":
        blockers.append("a view is not migrated (migrate its base tables; recreate the view on Databricks)")
    if rec.table_type == "ACID":
        blockers.append("Hive ACID table: Spark has no native full-ACID read (Q-11)")
    if rec.source_kind == "hive" and rec.table_type not in ("VIEW", "UNKNOWN"):
        if rec.storage_family == "refuse":
            blockers.append(f"SerDe {rec.serde or '<none>'} is not supported (SRC-02)")
        elif not rec.storage_tested:
            blockers.append(f"storage {rec.storage_label} is recognized but not lab-tested (SRC-02, Q-12)")
    decisions = getattr(table_cfg, "column_decisions", None) or {}
    plans = classify_columns(rec.columns(), rec.source_kind, char_policy, rec.storage_family == "string_only",
                             rec.comments(), decisions) if not rec.error else []
    if not plans and not blockers:
        blockers.append("no columns")
    return ScanResult(rec.table_id, plans, findings(plans), blockers)
