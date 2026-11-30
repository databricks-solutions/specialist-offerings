"""Fingerprints for the three validation tiers (design §8.8, VAL-01, VAL-02, VAL-03, VAL-12, VAL-13).

Source side, one pass (VAL-13): `observe(df, columns)` attaches an Observation to the projected DataFrame that is
about to be written, so the write's own action computes it (lab 2026-10-30: fires on Iceberg V2 appends):
    rows, hash_sum (sum of the canonical row hash as DECIMAL(38,0)), and per column: null count, min / max (orderable
    types: numbers, decimals, dates, timestamps), max length (strings: the CHAR check, VAL-03)
Min / max are rendered as STRING inside Spark (session zone pinned to UTC, DT-02), on both sides, so a timestamp is
never shifted by a Python conversion.

Target side:
  tier M      `commit_metrics`: the commit's added data files from `<tgt>.all_entries` (snapshot_id = S, status ADDED):
              sum(record_count), per-column sum(null_value_count), min(lower_bound) / max(upper_bound), plus the snapshot
              summary's added-records. Metadata only, no scan (VAL-12). Metrics Iceberg did not keep (metrics mode none
              beyond the first 100 columns, truncated string bounds) are reported as unchecked, never as a match
  L2-scoped   `scoped_sql`: count + hash_sum on the warehouse over the files the commit added (`_metadata.file_path`
              on DBSQL, `_file` on Iceberg Spark), the batch's changed keys within the locality range, or a scope
  L2-full     `partition_fingerprints_sql`: count + hash_sum per partition, both sides (VAL-02 localizes a mismatch)
"""
from __future__ import annotations

from dataclasses import dataclass, field

from ..scanner.typemap import quote
from .canonical import row_hash_sql

ORDERABLE = ("tinyint", "smallint", "int", "bigint", "date", "timestamp", "timestamp_ntz")
NO_BOUNDS = ("string", "binary", "float", "double", "boolean")


def _orderable(t: str) -> bool:
    t = t.lower()
    return t in ORDERABLE or t.startswith("decimal")


@dataclass
class Metrics:
    rows: int
    hash_sum: str | None = None
    nulls: dict[str, int] = field(default_factory=dict)
    mins: dict[str, str | None] = field(default_factory=dict)
    maxs: dict[str, str | None] = field(default_factory=dict)
    maxlen: dict[str, int | None] = field(default_factory=dict)

    def flat(self) -> dict[str, str]:
        """validation_events.metrics (MAP<STRING,STRING>)."""
        out = {"rows": str(self.rows)}
        if self.hash_sum is not None:
            out["hash_sum"] = self.hash_sum
        for prefix, d in (("null", self.nulls), ("min", self.mins), ("max", self.maxs), ("maxlen", self.maxlen)):
            out.update({f"{prefix}:{k}": "" if v is None else str(v) for k, v in d.items()})
        return out


def observation_exprs(columns: list[tuple[str, str]], with_hash: bool = True) -> list:
    from pyspark.sql import functions as F

    exprs = [F.count(F.lit(1)).alias("rows")]
    if with_hash:
        h = F.expr(row_hash_sql([(quote(c), t) for c, t in columns]))
        exprs.append(F.coalesce(F.sum(h.cast("decimal(38,0)")), F.lit(0).cast("decimal(38,0)")).cast("string")
                     .alias("hash_sum"))
    for c, t in columns:
        col = F.col(quote(c))
        exprs.append(F.sum(col.isNull().cast("long")).alias(f"null:{c}"))
        if _orderable(t):
            exprs += [F.min(col).cast("string").alias(f"min:{c}"), F.max(col).cast("string").alias(f"max:{c}")]
        elif t.lower() == "string":
            exprs.append(F.max(F.length(col)).alias(f"maxlen:{c}"))
    return exprs


def observe(df, columns: list[tuple[str, str]], name: str | None = None):
    """-> (observed DataFrame, Observation). Read `metrics_from(obs.get)` after the write's action. The name is unique
    per call: PySpark matches observation results by name, so two observed writes in one session would otherwise
    read each other's metrics. Not for targets with a sort order / range distribution: Spark's sampling job runs the
    observed plan too and the metrics double (use `aggregate` on a persisted frame, see engines.onprem_push)."""
    import uuid

    from pyspark.sql.observation import Observation

    obs = Observation(name or f"h2mi_fp_{uuid.uuid4().hex}")
    return df.observe(obs, *observation_exprs(columns)), obs


def observed(obs, timeout_s: float = 60.0) -> Metrics | None:
    """The Observation's metrics, or None if they never arrive (Spark skips executing an empty plan: `Observation.get`
    would block forever, with the lease keeper still heartbeating). The caller recomputes on None."""
    import threading

    box: dict = {}

    def get():
        try:
            box["v"] = obs.get
        except Exception as e:  # noqa: BLE001
            box["e"] = e

    t = threading.Thread(target=get, daemon=True)
    t.start()
    t.join(timeout_s)
    return metrics_from(box["v"]) if "v" in box else None


def metrics_from(values: dict) -> Metrics:
    m = Metrics(int(values.get("rows") or 0), values.get("hash_sum"))
    for k, v in values.items():
        if ":" not in k:
            continue
        kind, col = k.split(":", 1)
        if kind == "null":
            m.nulls[col] = int(v or 0)
        elif kind == "min":
            m.mins[col] = v
        elif kind == "max":
            m.maxs[col] = v
        elif kind == "maxlen":
            m.maxlen[col] = None if v is None else int(v)
    return m


def aggregate(df, columns: list[tuple[str, str]]) -> Metrics:
    """The same metrics by a separate aggregation (L2 on a local view, tests, the fallback of VAL-13)."""
    r = df.agg(*observation_exprs(columns)).first()
    return metrics_from(r.asDict())


# ------------------------------------------------------------------------------------------------ tier M
@dataclass
class CommitMetrics:
    snapshot_id: int
    added_records: int | None
    files: list[str]
    file_records: int
    nulls: dict[str, int | None]                  # None: Iceberg kept no null count for that column
    mins: dict[str, str | None]
    maxs: dict[str, str | None]


def commit_metrics(spark, target_fq: str, snapshot_id: int, columns: list[tuple[str, str]]) -> CommitMetrics:
    """Tier M target side from metadata only: the data files the commit added and their column metrics, aggregated
    in their own types by Spark (then rendered as strings, like the source side)."""
    sid = int(snapshot_id)
    summ = spark.sql(f"SELECT summary FROM {target_fq}.snapshots WHERE snapshot_id = {sid}").collect()
    added = None
    if summ:
        try:
            added = int((summ[0]["summary"] or {}).get("added-records"))
        except (TypeError, ValueError):
            added = None
    where = f"FROM {target_fq}.all_entries WHERE snapshot_id = {sid} AND status = 1 AND data_file.content = 0"
    files = sorted(r["p"] for r in spark.sql(f"SELECT DISTINCT data_file.file_path AS p {where}").collect())
    # readable_metrics has one field per LEAF column (a map is `m.key` / `m.value`): top-level primitives only
    rm = spark.table(f"{target_fq}.all_entries").schema["readable_metrics"].dataType
    have = set(rm.fieldNames())
    aggs = ["coalesce(sum(data_file.record_count), 0) AS n", "count(*) AS f"]
    measured = [(c, t) for c, t in columns if c in have]
    for c, t in measured:
        q = c.replace("`", "``")
        m = f"readable_metrics.`{q}`"
        aggs += [f"sum({m}.null_value_count) AS `null:{q}`", f"count({m}.null_value_count) AS `nullc:{q}`"]
        if _orderable(t):
            aggs += [f"CAST(min({m}.lower_bound) AS STRING) AS `min:{q}`",
                     f"CAST(max({m}.upper_bound) AS STRING) AS `max:{q}`"]
    r = spark.sql(f"SELECT {', '.join(aggs)} {where}").first()
    nulls: dict[str, int | None] = {}
    mins: dict[str, str | None] = {}
    maxs: dict[str, str | None] = {}
    for c, t in columns:
        if (c, t) not in measured:
            nulls[c] = None                                           # no metric kept: unchecked
            continue
        complete = int(r[f"nullc:{c}"] or 0) == int(r["f"] or 0)
        nulls[c] = int(r[f"null:{c}"] or 0) if complete else None     # a file without the metric: unchecked
        if _orderable(t):
            mins[c], maxs[c] = r[f"min:{c}"], r[f"max:{c}"]
    return CommitMetrics(sid, added, files, int(r["n"]), nulls, mins, maxs)


# ------------------------------------------------------------------------------------------------ L2
def scoped_sql(fq: str, columns: list[tuple[str, str]], where: str | None, alias: str = "t",
               at: str | None = None) -> str:
    """count + hash_sum over a scope on `fq` aliased `alias` (same text on DBSQL and Spark). `at` pins the version
    the cycle committed (`VERSION AS OF <delta version>` on DBSQL, `<snapshot id>` on Iceberg Spark): an
    asynchronous L2 must not see later compaction (Predictive Optimization) or later cycles' rewrites."""
    h = row_hash_sql([(f"{alias}.{quote(c)}", t) for c, t in columns])
    w = f" WHERE {where}" if where else ""
    return (f"SELECT count(*) AS n, CAST(coalesce(sum(CAST({h} AS DECIMAL(38,0))), 0) AS STRING) AS s "
            f"FROM {fq}{' ' + at if at else ''} {alias}{w}")


def file_scope(files: list[str], file_col: str = "_metadata.file_path", alias: str = "t") -> str:
    """The files a commit added: `_metadata.file_path` on DBSQL (✅ MI, lab 2026-10-30), `_file` on Iceberg Spark."""
    if not files:
        return "FALSE"
    lits = ", ".join("'" + f.replace("'", "\\'") + "'" for f in files)
    return f"{alias}.{file_col} IN ({lits})"


def key_scope(staging_fq: str, batch_id: str, keys: list[str], locality_pred: str | None, alias: str = "t") -> str:
    """The batch's changed keys (upsert / mor MERGE targets), pruned by the locality range (INC-17). Run it right
    after the MERGE, pinned to the MERGE's version, while the batch is still staged: staging is cleared before the
    next batch (one batch staged at a time), and a later MERGE of the same key changes the row again."""
    on = " AND ".join(f"s.{quote(k)} <=> {alias}.{quote(k)}" for k in keys)
    p = (f"EXISTS (SELECT 1 FROM {staging_fq} s WHERE s.`_h2mi_batch_id` = '{batch_id}' AND {on})")
    return f"({locality_pred}) AND {p}" if locality_pred else p


def partition_fingerprints_sql(fq: str, columns: list[tuple[str, str]], partition_cols: list[str],
                               where: str | None = None, alias: str = "t", at: str | None = None) -> str:
    """Per-partition count + hash_sum. The partition key text is the canonical encoding of each value (NULL kept
    distinct, timestamps as an instant), so it is the same on both engines whatever the session zone."""
    from .canonical import canonical_sql

    types = {c.lower(): t for c, t in columns}
    h = row_hash_sql([(f"{alias}.{quote(c)}", t) for c, t in columns])
    keys = ", ".join(canonical_sql(f"{alias}.{quote(p)}", types.get(p.lower(), "string")) for p in partition_cols) \
        or "'__all__'"
    w = f" WHERE {where}" if where else ""
    return (f"SELECT concat_ws('/', {keys}) AS p, count(*) AS n, "
            f"CAST(coalesce(sum(CAST({h} AS DECIMAL(38,0))), 0) AS STRING) AS s "
            f"FROM {fq}{' ' + at if at else ''} {alias}{w} GROUP BY 1")


def scope_records(spark, target_fq: str, snapshot_id: int, partitions: list[dict[str, str | None]] | None) -> tuple[int, int]:
    """Tier M for partition / table replaces (metadata only): (data records, delete files) live in the replaced
    scope at the commit's snapshot. A wrong overwrite predicate leaves old files next to the new ones: the records
    then exceed the observed rows. `partitions` None = the whole table; values compare as strings on the identity
    partition struct of `<tgt>.files`."""
    from ..sync.staging import sql_literal

    def one(p: dict) -> str:
        return "(" + " AND ".join(f"partition.{quote(k)} IS NULL" if v is None else
                                  f"CAST(partition.{quote(k)} AS STRING) = {sql_literal(str(v))}"
                                  for k, v in p.items()) + ")"
    where = "" if partitions is None else (" WHERE " + (" OR ".join(one(p) for p in partitions) or "FALSE"))
    r = spark.sql(f"SELECT coalesce(sum(CASE WHEN content = 0 THEN record_count END), 0) AS n, "
                  f"count(CASE WHEN content <> 0 THEN 1 END) AS d FROM {target_fq}.files VERSION AS OF "
                  f"{int(snapshot_id)}{where}").first()
    return int(r["n"]), int(r["d"])
