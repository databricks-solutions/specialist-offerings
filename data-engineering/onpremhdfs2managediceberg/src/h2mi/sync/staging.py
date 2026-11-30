"""Staging + the MERGE-family statements (INC-08, INC-16, INC-17, INC-18, D11, ARC-08, §8.6).

Every MERGE-mode batch has the same shape:
    1. stage    the change rows, projected to target types + `_h2mi_change` + `_h2mi_row_hash` + `_h2mi_batch_id`,
                appended to `__h2mi_stg_<table>` over IRC with the batch's snapshot tags (upload only, atomic). The
                staging commit carries the tag: MERGE commits carry none (lab), so this commit is the batch's proof
    2. route    planner.executor: Databricks (Statement API, default) unless an on-prem MERGE is under the download
                budget estimated from `<tgt>.files` metadata (D11); the numbers are recorded (NFR-11)
    3. apply    one SQL statement, the same text on DBSQL and on OSS Spark + Iceberg, with each engine's table names:
       upsert             MERGE ON keys (null-safe) [AND locality range] : D -> DELETE, U -> UPDATE / INSERT
       row_value_replace  MERGE ON row_hash(t) = s.hash AND s.change = 'DEL' AND <touched partitions>:
                          delete every target row whose value-count changed, insert the current copies (`INS`). Handles
                          duplicate rows and MAP columns (the hash is canonical), and re-running it gives the same table
       slice_replace      MERGE ON FALSE ... WHEN NOT MATCHED BY SOURCE AND <slice> THEN DELETE, inserting the staged
                          slice (lab 2026-10-30: works on MI v3 CLUSTER BY targets; also on OSS Spark, unlike REPLACE WHERE)
    4. record   the generated statement is kept with the cycle (cycle_events.details): reconcile re-runs exactly that
                statement after a crash between stage and MERGE (re-MERGE is idempotent, §8.7)
    5. clear    `DELETE FROM stg WHERE _h2mi_batch_id = b` after VALIDATED: a metadata-only partition drop
Invariant: one batch staged at a time per table (`assert_single_batch`).
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Protocol

from ..ddl.generate import staging_name
from ..scanner.typemap import quote
from ..util.errors import BlockedError

CHANGE, BATCH, ROW_HASH = "_h2mi_change", "_h2mi_batch_id", "_h2mi_row_hash"
UPSERT, DELETE, INS, DEL = "U", "D", "INS", "DEL"


class SqlRunner(Protocol):
    def execute(self, sql: str) -> list: ...


class SparkRunner:
    """On-prem executor: the same SQL through the local session over IRC (only under budget, D11)."""

    def __init__(self, spark):
        self.spark = spark

    def execute(self, sql: str) -> list:
        return [list(r) for r in self.spark.sql(sql).collect()]


@dataclass(frozen=True)
class Names:
    """One table's identifiers as seen by one engine: on-prem `uc.<schema>.<t>` vs DBSQL `<uc_catalog>.<schema>.<t>`."""
    target: str

    @property
    def staging(self) -> str:
        return staging_name(self.target)

    def on(self, catalog: str) -> Names:
        _, schema, table = self.target.split(".")
        return Names(f"{catalog}.{schema}.{table}")


# ------------------------------------------------------------------------------------------------ literals / predicates
def sql_literal(v, spark_type: str | None = None) -> str:
    """A SQL literal valid on OSS Spark and DBSQL. Timestamps must arrive as text or as timezone-AWARE datetimes:
    PySpark returns naive datetimes in the driver's local zone, which would shift the literal (rendered in Spark by
    `locality_of` instead)."""
    import math

    t = (spark_type or "").lower()
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (bytes, bytearray)):
        return f"X'{bytes(v).hex()}'"
    if isinstance(v, float):
        return f"CAST('{'NaN' if math.isnan(v) else ('Infinity' if v > 0 else '-Infinity')}' AS DOUBLE)" \
            if math.isnan(v) or math.isinf(v) else repr(v)
    if isinstance(v, Decimal):
        return format(v, "f")
    if isinstance(v, int) and not t.startswith(("string", "date", "timestamp")):
        return str(v)
    if isinstance(v, datetime):
        if v.tzinfo is None:
            raise ValueError("naive datetime: render timestamps in Spark (unix_micros / CAST AS STRING), not in Python")
        if t == "timestamp_ntz":
            raise ValueError("an aware datetime for a timestamp_ntz column is ambiguous")
        from datetime import timezone as _tz

        return f"TIMESTAMP '{v.astimezone(_tz.utc).strftime('%Y-%m-%d %H:%M:%S.%f')}+00:00'"
    if t.startswith("timestamp"):
        return f"TIMESTAMP_NTZ '{v}'" if t == "timestamp_ntz" else f"TIMESTAMP '{v}'"
    if isinstance(v, date) or t == "date":
        return f"DATE '{v.isoformat() if isinstance(v, date) else v}'"
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


@dataclass
class Locality:
    """INC-17: the batch's range of the change-locality column over BOTH images (old and new values), so a row whose
    locality value changed is still matched; `has_null` adds `OR t.loc IS NULL` (BETWEEN never matches NULL).
    `lo` / `hi` are SQL literal text when `rendered` (what locality_of produces), else Python values."""
    column: str
    spark_type: str
    lo: object = None
    hi: object = None
    has_null: bool = False
    rendered: bool = False

    def _lit(self, v) -> str:
        return v if self.rendered else sql_literal(v, self.spark_type)

    def predicate(self, alias: str = "t") -> str | None:
        c = f"{alias}.{quote(self.column)}"
        if self.lo is None and self.hi is None:
            return f"{c} IS NULL" if self.has_null else None
        p = f"{c} BETWEEN {self._lit(self.lo)} AND {self._lit(self.hi)}"
        return f"({p} OR {c} IS NULL)" if self.has_null else p


def locality_of(df, column: str, spark_type: str) -> Locality:
    """min / max rendered as SQL literals inside Spark: no Python datetime ever carries the value (see sql_literal)."""
    from pyspark.sql import functions as F

    t, c = spark_type.lower(), F.col(column)
    if t == "timestamp":
        render = lambda x: F.concat(F.lit("timestamp_micros("), F.unix_micros(x).cast("string"), F.lit(")"))  # noqa: E731
    elif t == "timestamp_ntz":
        render = lambda x: F.concat(F.lit("TIMESTAMP_NTZ '"), x.cast("string"), F.lit("'"))  # noqa: E731
    elif t == "date":
        render = lambda x: F.concat(F.lit("DATE '"), x.cast("string"), F.lit("'"))  # noqa: E731
    elif t.startswith(("decimal", "int", "bigint", "smallint", "tinyint", "float", "double")):
        render = lambda x: F.concat(F.lit("CAST('"), x.cast("string"), F.lit(f"' AS {spark_type.upper()})"))  # noqa: E731
    else:
        # Java regex: one backslash -> two, then ' -> \' (the SQL string-literal escapes)
        render = lambda x: F.concat(F.lit("'"), F.regexp_replace(F.regexp_replace(x.cast("string"), r"\\", r"\\\\"),  # noqa: E731
                                                                 "'", r"\\'"), F.lit("'"))
    r = df.agg(render(F.min(c)).alias("lo"), render(F.max(c)).alias("hi"),
               F.max(c.isNull().cast("int")).alias("n")).first()
    return Locality(column, spark_type, r["lo"], r["hi"], bool(r["n"]), rendered=True)


def _cols(columns: list[str], alias: str) -> str:
    return ", ".join(f"{alias}.{quote(c)}" for c in columns)


def _batch_source(names: Names, batch_id: str, where: str | None = None) -> str:
    w = f"{quote(BATCH)} = {sql_literal(batch_id)}" + (f" AND {where}" if where else "")
    return f"(SELECT * FROM {names.staging} WHERE {w})"


# ------------------------------------------------------------------------------------------------ statements
def upsert_merge_sql(names: Names, batch_id: str, columns: list[str], keys: list[str],
                     locality: Locality | None = None) -> str:
    on = " AND ".join(f"t.{quote(k)} <=> s.{quote(k)}" for k in keys)
    lp = locality.predicate("t") if locality else None
    if lp:
        on += f" AND {lp}"
    sets = ", ".join(f"t.{quote(c)} = s.{quote(c)}" for c in columns if c not in keys)
    ins = ", ".join(quote(c) for c in columns)
    return (f"MERGE INTO {names.target} t USING {_batch_source(names, batch_id)} s ON {on}\n"
            f"WHEN MATCHED AND s.{quote(CHANGE)} = '{DELETE}' THEN DELETE\n"
            + (f"WHEN MATCHED THEN UPDATE SET {sets}\n" if sets else "")
            + f"WHEN NOT MATCHED AND s.{quote(CHANGE)} <> '{DELETE}' THEN INSERT ({ins}) VALUES ({_cols(columns, 's')})")


def row_value_replace_sql(names: Names, batch_id: str, columns: list[str], hash_expr_t: str,
                          scope: str | None) -> str:
    """`hash_expr_t` = validate.canonical.row_hash_sql over the target alias `t` columns; `scope` = the touched
    partitions' predicate on `t` (prunes the target scan; also keeps the delete inside the slice)."""
    on = f"s.{quote(CHANGE)} = '{DEL}' AND {hash_expr_t} = s.{quote(ROW_HASH)}" + (f" AND ({scope})" if scope else "")
    ins = ", ".join(quote(c) for c in columns)
    return (f"MERGE INTO {names.target} t USING {_batch_source(names, batch_id)} s ON {on}\n"
            "WHEN MATCHED THEN DELETE\n"
            f"WHEN NOT MATCHED AND s.{quote(CHANGE)} = '{INS}' THEN INSERT ({ins}) VALUES ({_cols(columns, 's')})")


def slice_replace_sql(names: Names, batch_id: str, columns: list[str], scope: str) -> str:
    if not scope:
        raise BlockedError("slice_replace needs a slice predicate (an empty one would delete the whole target)")
    ins = ", ".join(quote(c) for c in columns)
    src = _batch_source(names, batch_id, f"{quote(CHANGE)} = '{INS}'")
    return (f"MERGE INTO {names.target} t USING {src} s ON FALSE\n"
            f"WHEN NOT MATCHED THEN INSERT ({ins}) VALUES ({_cols(columns, 's')})\n"
            f"WHEN NOT MATCHED BY SOURCE AND ({scope}) THEN DELETE")


def clear_sql(names: Names, batch_id: str) -> str:
    return f"DELETE FROM {names.staging} WHERE {quote(BATCH)} = {sql_literal(batch_id)}"


# ------------------------------------------------------------------------------------------------ staging I/O
def stage(df, names: Names, batch_id: str, tags: dict[str, str], observe_columns: list[tuple[str, str]] | None = None):
    """Append change rows (already carrying CHANGE and ROW_HASH) to staging, tagged (upload only, atomic). With
    `observe_columns` the staged rows' fingerprint is observed in the same action (VAL-06 / VAL-13) and returned."""
    from pyspark.sql import functions as F

    out = df.withColumn(BATCH, F.lit(batch_id))
    metrics = None
    if observe_columns is not None:
        # change sets are small: fingerprint a persisted frame instead of an Observation, which never fires (and
        # blocks) when Spark skips an empty write, and doubles under a range-distributed write
        from ..validate.fingerprints import aggregate

        out = out.persist()
        metrics = aggregate(out, observe_columns)
    try:
        out.writeTo(names.staging).options(**{k: v for k, v in tags.items()
                                              if k.startswith("snapshot-property.")}).append()
    finally:
        if observe_columns is not None:
            out.unpersist()
    return metrics


def staged_batches(spark, names: Names) -> set[str]:
    """Batch ids present in staging, from partition metadata (staging is PARTITIONED BY _h2mi_batch_id)."""
    rows = spark.sql(f"SELECT partition FROM {names.staging}.partitions WHERE record_count > 0").collect()
    return {r["partition"][BATCH] for r in rows if r["partition"] is not None}


def assert_single_batch(spark, names: Names, batch_id: str) -> None:
    other = staged_batches(spark, names) - {batch_id}
    if other:
        raise BlockedError(f"{names.staging}: batches {sorted(other)} are still staged; reconcile (re-MERGE, validate, "
                           "clear) before staging a new one (one batch staged at a time, §8.6)")


def current_snapshot(spark, fq: str) -> int | None:
    rows = spark.sql(f"SELECT snapshot_id FROM {fq}.history WHERE is_current_ancestor "
                     "ORDER BY made_current_at DESC LIMIT 1").collect()
    return int(rows[0]["snapshot_id"]) if rows else None


@dataclass
class MergeResult:
    batch_id: str
    method: str
    executor: str
    statement: str
    staged_snapshot_id: int | None
    target_snapshot_id: int | None
    staged_rows: int
    estimate: dict = field(default_factory=dict)     # candidate_files / candidate_bytes / expected_download_bytes
    pre_snapshot_id: int | None = None
    observed: object = None                          # Metrics of the staged rows (tier M input), when observed
    staged_bytes: int = 0                            # what was uploaded (NFR-10 throughput)

    def details(self) -> str:
        """What cycle_events.details keeps. Written BEFORE the statement runs (`record` hook of apply_batch), so
        reconcile can re-run `statement` on `executor` after a kill between staging and MERGE."""
        return json.dumps({"batch_id": self.batch_id, "method": self.method, "executor": self.executor,
                           "statement": self.statement, "staged_snapshot_id": self.staged_snapshot_id,
                           "staged_rows": self.staged_rows, "pre_snapshot_id": self.pre_snapshot_id,
                           "target_snapshot_id": self.target_snapshot_id, **self.estimate},
                          sort_keys=True, default=str)


def remerge(details: str, runners: dict[str, SqlRunner]) -> str:
    """Reconcile (§8.7): re-run the recorded statement on its executor. Idempotent by construction."""
    d = json.loads(details)
    runners[d["executor"]].execute(d["statement"])
    return d["statement"]


def table_props(spark, fq: str) -> dict[str, str]:
    return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {fq}").collect()}


def merge_on_read(spark, fq: str) -> bool:
    return table_props(spark, fq).get("write.merge.mode", "copy-on-write") == "merge-on-read"


def verify_hashes(runner: SqlRunner, target_fq: str, columns: list[tuple[str, str]], scope: str | None,
                  expected: dict[int, int], chunk: int = 2000) -> dict[int, tuple[int, int]]:
    """After a row-value replace: the target's count of every changed hash must equal the source's. Catches a hash
    that the two engines encode differently (the MERGE would insert the new copies and delete nothing).
    -> {hash: (expected, found)} for the mismatches (empty = verified)."""
    from ..validate.canonical import row_hash_sql

    h = row_hash_sql([(f"t.{quote(c)}", t) for c, t in columns])      # alias t: the same scope as the MERGE
    found: dict[int, int] = {}
    keys = sorted(expected)
    for i in range(0, len(keys), chunk):
        ids = ", ".join(str(int(x)) for x in keys[i:i + chunk])
        where = (f"({scope}) AND " if scope else "") + f"{h} IN ({ids})"
        for r in runner.execute(f"SELECT {h} AS h, count(*) AS n FROM {target_fq} t WHERE {where} GROUP BY 1"):
            found[int(r[0])] = int(r[1])
    return {k: (v, found.get(k, 0)) for k, v in expected.items() if found.get(k, 0) != v}


def apply_batch(spark, *, names: Names, uc_catalog: str, batch_id: str, tags: dict[str, str], rows,
                method: str, columns: list[tuple[str, str]], keys: list[str] = (), locality: Locality | None = None,
                scope_t: str | None = None, executor: str, runners: dict[str, SqlRunner],
                estimate: dict | None = None, record=None, expected_counts: dict[int, int] | None = None,
                verify_scope: str | None = None, observe: bool = True, fence=None) -> MergeResult:
    """Stage (once: a re-run after a crash finds the staging tag and skips it), record the statement, run it on
    `executor`, verify. `names` are the on-prem identifiers (`uc.<schema>.<t>`); DBSQL gets them under `uc_catalog`.

    record(details_json)  called after staging and BEFORE the statement runs (persist it: cycle_events.details)
    expected_counts       row_value_replace: hash -> source count; checked on the target afterwards (ValidationMismatch)
    scope_t               the slice / touched-partition predicate on alias `t`; slice_replace requires it ('TRUE' =
                          whole table, explicitly) and a merge-on-read target (on copy-on-write the NOT MATCHED BY
                          SOURCE scan rewrites every file: replace partitioned targets with overwrite(<partition>))
    """
    from ..engines.onprem_push import find_tagged
    from ..util.errors import ValidationMismatch
    from ..validate.canonical import row_hash_sql

    if method == "slice_replace":
        if not scope_t:
            raise BlockedError("slice_replace needs an explicit scope ('TRUE' for the whole table)")
        if not merge_on_read(spark, names.target):
            raise BlockedError(f"{names.target}: slice_replace on a copy-on-write target rewrites every file; use "
                               "partition_replace (overwrite by partition) on PARTITIONED BY targets")
    assert_single_batch(spark, names, batch_id)
    observed = None
    fence = fence or (lambda: None)                   # OPS-03: the lease is checked before every write
    if find_tagged(spark, names.staging, batch_id) is None:
        staged_cols = list(columns) + [(CHANGE, "string"), (ROW_HASH, "bigint")]
        fence()
        observed = stage(rows, names, batch_id, tags, staged_cols if observe else None)
        spark.sql(f"REFRESH TABLE {names.staging}")
    hit = find_tagged(spark, names.staging, batch_id)
    if hit is None:
        raise BlockedError(f"{names.staging}: staging commit for batch {batch_id} not found after the append")
    if observe and observed is None and rows is not None:   # re-run after a crash: fingerprint the same rows
        from ..validate.fingerprints import aggregate

        observed = aggregate(rows, list(columns) + [(CHANGE, "string"), (ROW_HASH, "bigint")])
    run_names = names if executor == "onprem" else names.on(uc_catalog)
    cols = [c for c, _ in columns]
    if method == "upsert":
        sql = upsert_merge_sql(run_names, batch_id, cols, list(keys), locality)
    elif method == "row_value_replace":
        sql = row_value_replace_sql(run_names, batch_id, cols, row_hash_sql([(f"t.{quote(c)}", t) for c, t in columns]),
                                    scope_t)
    elif method == "slice_replace":
        sql = slice_replace_sql(run_names, batch_id, cols, scope_t)
    else:
        raise BlockedError(f"unknown MERGE method {method}")
    try:
        staged_rows = int(hit["summary"].get("added-records", 0))
        staged_bytes = int(hit["summary"].get("added-files-size", 0))
    except (TypeError, ValueError):
        staged_rows = staged_bytes = 0
    pre = current_snapshot(spark, names.target)
    res = MergeResult(batch_id, method, executor, sql, hit["snapshot_id"], None, staged_rows, estimate or {}, pre,
                      observed, staged_bytes)
    if record is not None:
        record(res.details())
    fence()
    runners[executor].execute(sql)
    spark.sql(f"REFRESH TABLE {names.target}")
    post = current_snapshot(spark, names.target)
    res.target_snapshot_id = post if post is not None else pre
    if expected_counts:
        bad = verify_hashes(runners[executor], run_names.target, columns, verify_scope, expected_counts)
        if bad:
            raise ValidationMismatch(f"{names.target}: {len(bad)} changed hash(es) have the wrong count after the "
                                     f"{method} (e.g. {next(iter(bad.items()))}); engines disagree on the canonical "
                                     "encoding or the target changed concurrently")
    return res
