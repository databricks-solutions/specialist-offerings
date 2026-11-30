"""Bucketed hash-diff restate for a keyless Hive partition rewritten in place (INC-18, §8.6, L-18).

The rows are unknown but mostly unchanged. Instead of uploading the whole partition:
    1. digests   both sides: GROUP BY pmod(row_hash, B) -> count, sum(row_hash) over the scope; the source on on-prem
                 Spark, the target on DBSQL (pruned to the partition). Only B digests cross the network
    2. compare   mismatched buckets: two changed rows touch at most two of them
    3. exchange  for those buckets only: (row_hash, count) on both sides -> the hashes whose count changed
    4. apply     stage INS = every current source row with a changed hash, DEL = one marker per changed hash ->
                 staging.row_value_replace_sql (one atomic MERGE on Databricks). Upload = changed rows only.
The digests double as the partition's scoped L2 (§8.8). `row_hash` is validate.canonical.row_hash_sql, the same SQL
text on both engines (VAL-09); every column must be hashable (canonical JSON for MAP / ARRAY / STRUCT).
If the change turns out dense (changed / rows >= replace_density_threshold) the caller replaces the partition instead.
"""
from __future__ import annotations

from dataclasses import dataclass

from ..scanner.typemap import quote
from ..validate.canonical import row_hash_sql
from .staging import CHANGE, DEL, INS, ROW_HASH, SqlRunner

BUCKETS = 4096


def digest_sql(fq: str, columns: list[tuple[str, str]], scope: str | None, buckets: int = BUCKETS,
               at: str | None = None) -> str:
    """Bucket digests over `fq` aliased `t` (so the L2 scopes of validate.fingerprints apply); `at` pins a version
    (`VERSION AS OF n`)."""
    h = row_hash_sql([(f"t.{quote(c)}", t) for c, t in columns])
    where = f" WHERE {scope}" if scope else ""
    return (f"SELECT pmod({h}, {buckets}) AS b, count(*) AS n, CAST(sum(CAST({h} AS DECIMAL(38,0))) AS STRING) AS s "
            f"FROM {fq}{' ' + at if at else ''} t{where} GROUP BY 1")


def hashes_sql(fq: str, columns: list[tuple[str, str]], scope: str | None, bucket_ids: list[int],
               buckets: int = BUCKETS, at: str | None = None) -> str:
    h = row_hash_sql([(f"t.{quote(c)}", t) for c, t in columns])
    ids = ", ".join(str(int(b)) for b in sorted(bucket_ids))
    where = (f"({scope}) AND " if scope else "") + f"pmod({h}, {buckets}) IN ({ids})"
    return f"SELECT {h} AS h, count(*) AS n FROM {fq}{' ' + at if at else ''} t WHERE {where} GROUP BY 1"


def _digests(rows) -> dict[int, tuple[int, str]]:
    return {int(r[0]): (int(r[1]), str(r[2])) for r in rows}


def mismatched(src: dict[int, tuple[int, str]], tgt: dict[int, tuple[int, str]]) -> list[int]:
    return sorted(b for b in set(src) | set(tgt) if src.get(b) != tgt.get(b))


def changed_hashes(src_counts: dict[int, int], tgt_counts: dict[int, int]) -> dict[int, tuple[int, int]]:
    """hash -> (target count, source count) for every hash whose multiplicity differs."""
    return {h: (tgt_counts.get(h, 0), src_counts.get(h, 0)) for h in set(src_counts) | set(tgt_counts)
            if src_counts.get(h, 0) != tgt_counts.get(h, 0)}


@dataclass
class HashDiff:
    buckets_compared: int
    buckets_mismatched: int
    changed: dict[int, tuple[int, int]]           # hash -> (target count, source count)
    source_rows: int
    dense: bool = False                           # too many buckets differ: replace the partition instead

    @property
    def expected_counts(self) -> dict[int, int]:
        """apply_batch's post-MERGE check: every changed hash must end with the source count."""
        return {h: s for h, (_, s) in self.changed.items()}

    @property
    def changed_rows(self) -> int:
        return sum(abs(s - t) for t, s in self.changed.values())


def diff(spark, source_view: str, target_fq: str, columns: list[tuple[str, str]], target: SqlRunner, *,
         source_scope: str | None, target_scope: str | None, buckets: int = BUCKETS,
         max_mismatched_fraction: float = 0.05) -> HashDiff:
    """`source_view` = a temp view of the projected source partition(s) on-prem; `target` runs on Databricks.
    More than `max_mismatched_fraction` of the buckets differing means a dense change (or an encoding divergence):
    no hash exchange, `dense=True`, the caller replaces the partition."""
    src = _digests(r for r in spark.sql(digest_sql(source_view, columns, source_scope, buckets)).collect())
    tgt = _digests(target.execute(digest_sql(target_fq, columns, target_scope, buckets)))
    bad = mismatched(src, tgt)
    rows = sum(n for n, _ in src.values())
    if not bad:
        return HashDiff(len(set(src) | set(tgt)), 0, {}, rows)
    if len(bad) > max(1, int(buckets * max_mismatched_fraction)):
        return HashDiff(len(set(src) | set(tgt)), len(bad), {}, rows, dense=True)
    s_counts = {int(r[0]): int(r[1]) for r in spark.sql(hashes_sql(source_view, columns, source_scope, bad, buckets))
                .collect()}
    t_counts = {int(r[0]): int(r[1]) for r in target.execute(hashes_sql(target_fq, columns, target_scope, bad, buckets))}
    return HashDiff(len(set(src) | set(tgt)), len(bad), changed_hashes(s_counts, t_counts), rows)


def staging_rows(spark, source_df, columns: list[tuple[str, str]], hd: HashDiff):
    """INS = every current source row whose hash changed; DEL = one marker per changed hash."""
    from pyspark.sql import functions as F

    from ..util.errors import BlockedError

    if hd.dense:
        raise BlockedError("dense change: replace the partition instead of a hash-diff restate")

    names, types = [c for c, _ in columns], dict(columns)
    h = F.expr(row_hash_sql([(quote(c), t) for c, t in columns]))
    keys = spark.createDataFrame([(int(x),) for x in hd.changed], f"{ROW_HASH} BIGINT")
    ins = (source_df.withColumn(ROW_HASH, h).join(F.broadcast(keys), ROW_HASH, "left_semi")
           .select(*[F.col(quote(c)) for c in names], F.lit(INS).alias(CHANGE), F.col(ROW_HASH)))
    dels = keys.select(*[F.lit(None).cast(types[c]).alias(c) for c in names], F.lit(DEL).alias(CHANGE),
                       F.col(ROW_HASH))
    return ins.unionByName(dels)
