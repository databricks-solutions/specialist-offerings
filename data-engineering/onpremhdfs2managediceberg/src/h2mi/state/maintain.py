"""`h2mi state maintain`: compaction and expiry of the on-prem control tables (§7.2). These are OSS Iceberg tables in
the customer's HMS, so external maintenance is allowed (unlike managed Iceberg, where `gc.enabled=false`).

Per table, in this order: rewrite_data_files (the spool appends are small) -> rewrite_manifests ->
expire_snapshots (keep `retain_last` and everything newer than `older_than_days`; the spool replay looks up its tag
in the snapshots, so expiry must stay well behind the spool staleness window) -> remove_orphan_files (older than
`orphan_days`, never younger than 3 days: an in-flight write's files look orphaned).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from ..util.errors import ConfigError
from . import events as ev


def statements(catalog: str = "hms", database: str = "h2mi_ctl", *, older_than_days: int = 7, retain_last: int = 50,
               orphan_days: int = 7, now: datetime | None = None, tables=ev.TABLES) -> list[str]:
    if orphan_days < 3:
        raise ConfigError("orphan_days < 3 can delete files of in-flight writes")
    now = now or datetime.now(timezone.utc)
    exp = (now - timedelta(days=older_than_days)).strftime("%Y-%m-%d %H:%M:%S")
    orph = (now - timedelta(days=orphan_days)).strftime("%Y-%m-%d %H:%M:%S")
    out = []
    for t in tables:
        fq = f"{database}.{t}"
        out += [f"CALL {catalog}.system.rewrite_data_files(table => '{fq}')",
                f"CALL {catalog}.system.rewrite_manifests(table => '{fq}')",
                f"CALL {catalog}.system.expire_snapshots(table => '{fq}', older_than => TIMESTAMP '{exp}', "
                f"retain_last => {int(retain_last)})",
                f"CALL {catalog}.system.remove_orphan_files(table => '{fq}', older_than => TIMESTAMP '{orph}')"]
    return out


def run(spark, stmts: list[str], dry_run: bool = False) -> list[tuple[str, str]]:
    """-> [(statement, OK | DRY_RUN | error)]; one table's failure does not stop the others."""
    out = []
    for s in stmts:
        if dry_run:
            out.append((s, "DRY_RUN"))
            continue
        try:
            spark.sql(s).collect()
            out.append((s, "OK"))
        except Exception as e:  # noqa: BLE001
            out.append((s, f"{type(e).__name__}: {str(e).splitlines()[0][:200] if str(e) else ''}"))
    return out
