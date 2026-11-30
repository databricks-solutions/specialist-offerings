"""iceberg-upsert (INC-03, INC-08, INC-16, INC-17, §8.6): keyed range without live delete files.

    CALL <cat>.system.create_changelog_view(table, options => (start, end], identifier_columns => keys,
                                            compute_updates => true)      -- carry-over rows removed by Iceberg
    net   = one row per key: the change with the highest _change_ordinal; UPDATE_BEFORE never wins; within one ordinal
            an INSERT / UPDATE_AFTER beats a DELETE (INC-03: else MERGE hits a cardinality error)
            D (key deleted at the end of the range) | U (key present: update or insert)
    range = min / max of the locality column over EVERY changelog row, before-images included (INC-17), so a key
            whose locality value changed is still matched on the target
Materialized into staging (lab 2026-10-22: a MERGE whose source lazily references the changelog view fails to plan),
then staging.upsert_merge_sql.
"""
from __future__ import annotations

from ..scanner.typemap import quote
from ..util.errors import BlockedError
from .staging import CHANGE, DELETE, ROW_HASH, UPSERT, locality_of


def changelog_sql(catalog: str, table: str, view: str, keys: list[str], start: int, end: int) -> str:
    """`table` is `<db>.<t>` in `catalog` (the `hms` Iceberg catalog)."""
    if not keys:
        raise BlockedError("iceberg-upsert needs keys")
    ids = ", ".join(f"'{k}'" for k in keys)
    return (f"CALL {catalog}.system.create_changelog_view(table => '{table}', "
            f"options => map('start-snapshot-id', '{int(start)}', 'end-snapshot-id', '{int(end)}'), "
            f"identifier_columns => array({ids}), compute_updates => true, changelog_view => '{view}')")


def net_changes(changelog_df, keys: list[str]):
    """Changelog rows -> one row per key with _h2mi_change in (U, D); change metadata columns dropped."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    rank = (F.when(F.col("_change_type").isin("INSERT", "UPDATE_AFTER"), 2)
            .when(F.col("_change_type") == "DELETE", 1).otherwise(0))
    w = Window.partitionBy(*[F.col(quote(k)) for k in keys]).orderBy(F.col("_change_ordinal").desc(), rank.desc())
    picked = (changelog_df.where(F.col("_change_type") != "UPDATE_BEFORE")
              .withColumn("_h2mi_rn", F.row_number().over(w)).where("_h2mi_rn = 1"))
    out = picked.withColumn(CHANGE, F.when(F.col("_change_type") == "DELETE", F.lit(DELETE)).otherwise(F.lit(UPSERT)))
    return out.drop("_h2mi_rn", "_change_type", "_change_ordinal", "_commit_snapshot_id")


def prepare(spark, *, catalog: str, table: str, keys: list[str], start: int, end: int, projection: list[str],
            locality: tuple[str, str] | None = None, view: str = "h2mi_chg"):
    """-> (staging-shaped DataFrame [projected columns + CHANGE + ROW_HASH], Locality | None).

    `projection` = sync.projection expressions over the source columns; `locality` = (column, target type)."""
    from pyspark.sql import functions as F

    spark.sql(changelog_sql(catalog, table, view, keys, start, end))
    chg = spark.table(view)
    loc = None
    if locality:
        projected_all = chg.selectExpr(*projection)          # both images, in target types
        loc = locality_of(projected_all, *locality)
    net = net_changes(chg, keys).cache()
    rows = net.selectExpr(*projection, quote(CHANGE)).withColumn(ROW_HASH, F.lit(None).cast("bigint"))
    return rows, loc


def check_unique(df, keys: list[str]) -> None:
    """A MERGE source must have one row per key; refuses otherwise (the configured keys are not a key)."""
    from pyspark.sql import functions as F

    # struct(...) keeps a NULL key value distinct (countDistinct over bare columns skips rows with any NULL)
    r = df.agg(F.count(F.lit(1)).alias("n"),
               F.countDistinct(F.struct(*[F.col(quote(k)) for k in keys])).alias("k")).first()
    if r["n"] != r["k"]:
        raise BlockedError(f"keys {keys} are not unique in the change set ({r['n']} rows, {r['k']} keys): MERGE would "
                           "fail with a cardinality violation; fix `keys` in the table config (Q-13)")

