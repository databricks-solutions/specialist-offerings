"""iceberg-mor (INC-04, INC-18 Iceberg rungs, §8.6): ranges with overwrites / deletes where the changelog cannot be used
(live delete files, or no keys). Snapshot-diff over the touched partitions only:

    touched = distinct (spec_id, partition) of <src>.all_entries for the range's snapshots (parent walk, `replace`
              compactions skipped), status ADDED or DELETED, every content type (data, position and equality deletes)
    scope   = OR over touched partitions of AND over that spec's fields:
                identity              col = v  (NULL -> IS NULL)
                year / month / day / hour   [start, end) range on the source column (UTC for timestamptz)
                bucket / truncate / void    dropped: the scope widens (a superset is still exact for a diff and a
                                            replace, just costlier)
              an unpartitioned spec in range (e.g. an equality delete) = the whole table (scope None)
              the same text works on OSS Spark and DBSQL, on the source and on the target alias
    old/new = src AT wm / AT cur, WHERE scope, projected to target types (sync.projection) and canonically hashed
    keyed   = full outer join on keys: new hash != old hash -> U (new image), key gone -> D (old image)
    keyless = multiset by hash: every hash whose count changed -> DEL marker + INS for each current copy
              (row-value replace), or the planner's partition / slice replace when the change is dense
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta

from ..scanner.typemap import quote
from ..util.errors import BlockedError
from ..validate.canonical import row_hash_sql
from .staging import CHANGE, DEL, DELETE, INS, ROW_HASH, UPSERT, locality_of

EPOCH = datetime(1970, 1, 1)


@dataclass(frozen=True)
class SpecField:
    name: str                   # partition field name in the partition struct
    transform: str              # identity | year | month | day | hour | bucket[N] | truncate[W] | void
    source: str | None          # source column (None: dropped from the current schema)


def specs(spark, fq: str) -> dict[int, list[SpecField]]:
    """Every partition spec of an Iceberg table, through the JVM Table API."""
    jvm = spark._jvm
    t = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, fq)
    schema, out = t.schema(), {}
    for sid in t.specs().keySet():
        spec = t.specs().get(sid)
        out[int(sid)] = [SpecField(str(f.name()), str(f.transform().toString()),
                                   (str(schema.findColumnName(f.sourceId())) if schema.findColumnName(f.sourceId())
                                    else None)) for f in spec.fields()]
    return out


# ------------------------------------------------------------------------------------------------ predicates
def _ts(dt: datetime, col_type: str) -> str:
    s = dt.strftime("%Y-%m-%d %H:%M:%S")
    return f"TIMESTAMP_NTZ '{s}'" if col_type == "timestamp_ntz" else f"TIMESTAMP '{s}+00:00'"


def _range(col: str, col_type: str, lo: datetime, hi: datetime) -> str:
    if col_type == "date":
        return f"{col} >= DATE '{lo.date().isoformat()}' AND {col} < DATE '{hi.date().isoformat()}'"
    return f"{col} >= {_ts(lo, col_type)} AND {col} < {_ts(hi, col_type)}"


def _add_months(d: datetime, n: int) -> datetime:
    y, m = divmod(d.month - 1 + n, 12)
    return d.replace(year=d.year + y, month=m + 1, day=1)


def field_predicate(f: SpecField, value, col_type: str, alias: str | None = None) -> str | None:
    """One partition field's value -> a predicate on its source column, or None when it cannot be inverted."""
    from .staging import sql_literal

    if f.source is None:
        return None
    col = (f"{alias}." if alias else "") + quote(f.source)
    t, ct = f.transform, col_type.lower()
    if t == "identity":
        return f"{col} IS NULL" if value is None else f"{col} = {sql_literal(value, ct)}"
    if t not in ("year", "month", "day", "hour"):
        return None                                           # bucket / truncate / void: widen
    if value is None:
        return f"{col} IS NULL"
    if t == "day":
        if isinstance(value, str):
            d = date.fromisoformat(value[:10])
        else:
            d = value if isinstance(value, date) else EPOCH.date() + timedelta(days=int(value))
        lo = datetime(d.year, d.month, d.day)
        return f"{col} = DATE '{d.isoformat()}'" if ct == "date" else _range(col, ct, lo, lo + timedelta(days=1))
    if t == "hour":
        lo = EPOCH + timedelta(hours=int(value))
        return _range(col, ct, lo, lo + timedelta(hours=1))
    if t == "month":
        lo = _add_months(EPOCH, int(value))
        return _range(col, ct, lo, _add_months(lo, 1))
    lo = EPOCH.replace(year=1970 + int(value))
    return _range(col, ct, lo, lo.replace(year=lo.year + 1))


def partition_scope(fields: list[SpecField], partition: dict, types: dict[str, str], alias: str | None = None) -> str:
    """AND of the invertible field predicates of one partition; 'TRUE' if none (the whole table). A field absent
    from the partition struct (renamed later: the metadata struct carries the current names) widens; only a present
    NULL means IS NULL."""
    partition = partition or {}
    preds = [p for f in fields if f.name in partition
             and (p := field_predicate(f, partition[f.name], types.get((f.source or "").lower(), "string"), alias))]
    return " AND ".join(f"({p})" for p in preds) if preds else "TRUE"


def scope_of(touched: list[tuple[int, dict]], spec_map: dict[int, list[SpecField]], types: dict[str, str],
             alias: str | None = None) -> str | None:
    """OR over touched partitions; None means the whole table."""
    parts = set()
    for sid, part in touched:
        fields = spec_map.get(sid)
        if fields is None:
            raise BlockedError(f"partition spec {sid} not found on the source")
        p = partition_scope(fields, part, types, alias)
        if p == "TRUE":
            return None
        parts.add(p)
    return " OR ".join(f"({p})" for p in sorted(parts)) if parts else "FALSE"


JSON_OPTS = ("map('timeZone', 'UTC', 'timestampFormat', 'yyyy-MM-dd\\'T\\'HH:mm:ss.SSSSSSXXX', "
             "'timestampNTZFormat', 'yyyy-MM-dd\\'T\\'HH:mm:ss.SSSSSS', 'dateFormat', 'yyyy-MM-dd', "
             "'ignoreNullFields', 'false')")


def touched_partitions(sql, fq: str, snapshot_ids: list[int]) -> list[tuple[int, dict]]:
    """Distinct (spec_id, partition) of every file added or deleted by the range's snapshots. Partition values come
    back as JSON text rendered in Spark with an explicit UTC zone (never as Python datetimes, which PySpark shifts to
    the driver's zone). An unpartitioned table has no `data_file.partition`: every touched file maps to {}."""
    import json

    if not snapshot_ids:
        return []
    ids = ", ".join(str(int(i)) for i in snapshot_ids)
    where = f"FROM {fq}.all_entries WHERE snapshot_id IN ({ids}) AND status IN (1, 2)"
    try:
        rows = sql(f"SELECT DISTINCT data_file.spec_id AS spec_id, to_json(data_file.partition, {JSON_OPTS}) AS p "
                   f"{where}")
    except Exception as e:  # noqa: BLE001
        if "partition" not in str(e) or not any(m in str(e) for m in ("FIELD_NOT_FOUND", "No such struct field",
                                                                      "cannot resolve", "UNRESOLVED")):
            raise
        return [(int(r["spec_id"]), {}) for r in sql(f"SELECT DISTINCT data_file.spec_id AS spec_id {where}")]
    return [(int(r["spec_id"]), json.loads(r["p"]) if r["p"] else {}) for r in rows]


# ------------------------------------------------------------------------------------------------ diffs
def hashed(df, columns: list[tuple[str, str]]):
    """Add ROW_HASH over the projected (target-typed) columns, with the canonical encoding of validate.canonical."""
    from pyspark.sql import functions as F

    return df.withColumn(ROW_HASH, F.expr(row_hash_sql([(quote(c), t) for c, t in columns])))


def keyed_diff(old, new, keys: list[str], columns: list[tuple[str, str]], locality: tuple[str, str] | None = None):
    """-> (staging rows [columns + CHANGE + ROW_HASH], Locality | None, changed_rows)."""
    from functools import reduce

    from pyspark.sql import functions as F

    from .iceberg_upsert import check_unique

    check_unique(new, keys)
    check_unique(old, keys)
    names = [c for c, _ in columns]
    o, n = hashed(old, columns).alias("o"), hashed(new, columns).alias("n")
    cond = reduce(lambda a, b: a & b, [F.col(f"n.{quote(k)}").eqNullSafe(F.col(f"o.{quote(k)}")) for k in keys])
    j = n.join(o, cond, "full_outer")
    # presence by the hash column (never NULL for a real row), not by key values, which may themselves be NULL
    n_absent, o_absent = F.col(f"n.{ROW_HASH}").isNull(), F.col(f"o.{ROW_HASH}").isNull()
    ups = j.where(~n_absent & (o_absent | (F.col(f"n.{ROW_HASH}") != F.col(f"o.{ROW_HASH}"))))
    dels = j.where(n_absent & ~o_absent)
    up_rows = ups.select(*[F.col(f"n.{quote(c)}").alias(c) for c in names], F.lit(UPSERT).alias(CHANGE),
                         F.col(f"n.{ROW_HASH}").alias(ROW_HASH))
    del_rows = dels.select(*[F.col(f"o.{quote(c)}").alias(c) for c in names], F.lit(DELETE).alias(CHANGE),
                           F.col(f"o.{ROW_HASH}").alias(ROW_HASH))
    rows = up_rows.unionByName(del_rows).cache()
    loc = None
    if locality:
        old_images = ups.where(~o_absent).select(F.col(f"o.{quote(locality[0])}").alias(locality[0]))
        loc = locality_of(rows.select(locality[0]).unionByName(old_images), *locality)
    return rows, loc, rows.count()


def keyless_diff(old, new, columns: list[tuple[str, str]], with_counts: bool = False):
    """-> (staging rows for row-value replace, changed_rows = sum |count_new - count_old|, rows_in_scope
    [, {hash: new count} of every changed hash: apply_batch's expected_counts])."""
    from pyspark.sql import functions as F

    names = [c for c, _ in columns]
    o, n = hashed(old, columns), hashed(new, columns).cache()
    oc = o.groupBy(ROW_HASH).agg(F.count(F.lit(1)).alias("co"))
    nc = n.groupBy(ROW_HASH).agg(F.count(F.lit(1)).alias("cn"))
    changed = (oc.join(nc, ROW_HASH, "full_outer").select(ROW_HASH, F.coalesce("co", F.lit(0)).alias("co"),
                                                          F.coalesce("cn", F.lit(0)).alias("cn"))
               .where("co <> cn").cache())
    delta = changed.agg(F.coalesce(F.sum(F.abs(F.col("cn") - F.col("co"))), F.lit(0)).alias("d")).first()["d"]
    ins = (n.join(changed.select(ROW_HASH), ROW_HASH, "left_semi")
           .select(*[F.col(quote(c)) for c in names], F.lit(INS).alias(CHANGE), F.col(ROW_HASH)))
    types = dict(columns)
    dels = changed.select(*[F.lit(None).cast(types[c]).alias(c) for c in names], F.lit(DEL).alias(CHANGE),
                          F.col(ROW_HASH))
    out = (ins.unionByName(dels), int(delta), n.count())
    if with_counts:
        out += ({int(r[ROW_HASH]): int(r["cn"]) for r in changed.collect()},)
    return out


def full_rows(new, columns: list[tuple[str, str]]):
    """Every current row of the scope, for a partition / slice replace."""
    from pyspark.sql import functions as F

    return hashed(new, columns).select(*[F.col(quote(c)) for c, _ in columns], F.lit(INS).alias(CHANGE),
                                       F.col(ROW_HASH))
