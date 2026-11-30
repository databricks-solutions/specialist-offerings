"""Mirror the control tables into `<uc_catalog>.<mirror_schema>` over IRC (§7.4, ARC-07, AUD-05).

ddl-admin creates the mirror tables once (`mirror_statements`, Statement API, D9). At the end of each run and on
`h2mi mirror`, the sync SP appends what the mirror does not have yet. Progress is tracked by the SOURCE table's
commits, not by event_ts: events reach h2mi_ctl at flush or replay time, hours after their event_ts, so an event_ts
window would skip them forever.

    last = h2mi.mirror_src_snapshot on the newest mirror commit      (the source snapshot the mirror has reached)
    rows = incremental read of the source (last, current]           when `last` is still a current ancestor and the
                                                                    range is append / replace only
         | the whole source                                         otherwise (first run, expired, or maintenance
                                                                    rewrote history) -- or event_ts >= --since
    new  = rows (deduplicated by event_id) LEFT ANTI JOIN mirror event_ids  -> append, tagged with `current`

The anti-join (bounded by the batch's minimum event_ts: an event_id always keeps its event_ts) makes every path
idempotent. A mirror failure is logged and reported, never raised: it must not fail a cycle and is caught up next run.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone

from . import events as ev
from .store import VIEWS, view_sql

log = logging.getLogger("h2mi.mirror")


@dataclass
class MirrorResult:
    appended: dict[str, int] = field(default_factory=dict)
    errors: dict[str, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.errors


def mirror_statements(uc_catalog: str, schema: str = "h2mi_ctl", sync_sps: list[str] = (),
                      readers: list[str] = ()) -> list[str]:
    """CREATE for every mirror table + the state views, and the sync SPs' grants to append (AUD-08) -- run as
    ddl-admin (D9)."""
    from ..ddl.generate import _principal

    out = [ev.mirror_ddl(t, uc_catalog, schema) for t in ev.TABLES]
    ctl = f"{uc_catalog}.{schema}"
    out += [f"CREATE OR REPLACE VIEW {ctl}.{name} AS {view_sql(name, ctl)}" for name in VIEWS]
    for sp in sync_sps:
        p = _principal(sp)
        out.append(f"GRANT USE CATALOG ON CATALOG {uc_catalog} TO {p}")
        out.append(f"GRANT USE SCHEMA, EXTERNAL USE SCHEMA ON SCHEMA {ctl} TO {p}")
        out += [f"GRANT SELECT, MODIFY ON TABLE {ctl}.{t} TO {p}" for t in ev.TABLES]
    for r in readers:                                  # dashboard / alert owners: read the mirror and its views
        p = _principal(r)
        out += [f"GRANT USE CATALOG ON CATALOG {uc_catalog} TO {p}", f"GRANT USE SCHEMA ON SCHEMA {ctl} TO {p}",
                f"GRANT SELECT ON SCHEMA {ctl} TO {p}"]
    return out


TAG = "h2mi.mirror_src_snapshot"
_TS = "yyyy-MM-dd HH:mm:ss.SSSSSS"


def _ancestors(spark, fq: str) -> list[int]:
    rows = spark.sql(f"SELECT snapshot_id FROM {fq}.history WHERE is_current_ancestor ORDER BY made_current_at").collect()
    return [int(r["snapshot_id"]) for r in rows]


def _mirrored_upto(spark, dst: str) -> int | None:
    rows = spark.sql(f"SELECT s.summary FROM {dst}.snapshots s JOIN {dst}.history h ON s.snapshot_id = h.snapshot_id "
                     "WHERE h.is_current_ancestor ORDER BY s.committed_at DESC").collect()
    for r in rows:
        v = (r["summary"] or {}).get(TAG)
        if v:
            return int(v)
    return None


def _utc_literal(dt: datetime) -> str:
    dt = dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")


def mirror_table(spark, src: str, dst: str, columns: list[str], since: datetime | None = None) -> int:
    from pyspark.sql import functions as F

    spark.table(dst)                                    # a missing mirror table is an error even with nothing to send
    chain = _ancestors(spark, src)
    if not chain:
        return 0
    cur = chain[-1]
    last = _mirrored_upto(spark, dst) if since is None else None
    if last == cur:
        return 0
    rows = None
    if last is not None and last in chain:
        try:
            rows = (spark.read.option("start-snapshot-id", str(last)).option("end-snapshot-id", str(cur)).table(src))
            rows.limit(1).collect()                     # an overwrite / delete in range fails here -> full path
        except Exception:  # noqa: BLE001
            rows = None
    if rows is None:
        rows = spark.table(src)
        if since is not None:
            rows = rows.where(F.col("event_ts") >= F.to_timestamp(F.lit(_utc_literal(since))))
    rows = rows.dropDuplicates(["event_id"]).select(*columns).cache()
    try:
        lo = rows.agg(F.date_format(F.min("event_ts"), _TS).alias("m")).collect()[0]["m"]
        if lo is None:
            return 0
        have = spark.table(dst).where(F.col("event_ts") >= F.to_timestamp(F.lit(lo))).select("event_id")
        new = rows.join(have, "event_id", "left_anti").select(*columns)
        n = new.count()
        if n:
            new.writeTo(dst).option(f"snapshot-property.{TAG}", str(cur)).append()
        return n
    finally:
        rows.unpersist()


def mirror(spark, *, ctl: str = "hms.h2mi_ctl", mirror_ctl: str, tables=ev.TABLES,
           since: datetime | None = None) -> MirrorResult:
    res = MirrorResult()
    for t in tables:
        try:
            res.appended[t] = mirror_table(spark, f"{ctl}.{t}", f"{mirror_ctl}.{t}", ev.columns(t), since)
        except Exception as e:  # noqa: BLE001  never fails the cycle (§7.4)
            res.errors[t] = f"{type(e).__name__}: {str(e).splitlines()[0][:300] if str(e) else ''}"
            log.warning("mirror %s failed (retried next run): %s", t, res.errors[t])
    return res
