"""`h2mi restore` (§8.10, VAL-05, VAL-11, R8): roll the target back to the last good version, then re-plan.

    point   = the highest VERIFIED cycle BELOW the lowest post-commit FAILED cycle (state.store.verified), or with
              --to-cycle that cycle (VALIDATED is enough when chosen explicitly; never at or above a FAILED one)
    version = point.target_version, recorded at COMMITTED from `<tgt>.metadata_log_entries` (the metadata file of
              the commit's snapshot; its leading number is the table version: a lab-observed naming convention, so)
    check   = DESCRIBE HISTORY through the Statement API, required: the version must still be there (retention,
              DDL-07 / VAL-11); mapping the version back to the snapshot from history is 🔵 (see check_version)
    RESTORE TABLE <tgt> TO VERSION AS OF <version>     -- ddl-admin, Statement API; ddl_events (action RESTORE)
    RESTORED on the first cycle after the point: the store then voids it and every later cycle (state.store), so
              the next plan starts from the point's watermark
RESTORE is metadata-only and non-destructive, visible over IRC immediately. `IcebergRollback` is the stand-in for
tests (and for OSS Iceberg targets): `CALL <cat>.system.rollback_to_snapshot`.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from ..util.errors import BlockedError

_VERSION = re.compile(r"(?:^|/)(\d+)-[0-9a-fA-F-]+\.metadata\.json$")


def version_from_metadata_log(rows: list[dict], snapshot_id: int) -> int | None:
    """rows of `<tgt>.metadata_log_entries` (file, latest_snapshot_id): the version of the first metadata file that
    made `snapshot_id` current."""
    hits = [r for r in rows if r.get("latest_snapshot_id") is not None and int(r["latest_snapshot_id"]) == int(snapshot_id)]
    for r in sorted(hits, key=lambda r: str(r.get("timestamp"))):
        m = _VERSION.search(str(r["file"]))
        if m:
            return int(m.group(1))
    return None


@dataclass
class HistoryRow:
    version: int
    timestamp: str
    operation: str


def parse_history(rows: list) -> list[HistoryRow]:
    """DESCRIBE HISTORY rows via the Statement API: version, timestamp, ..., operation (by header names when dicts,
    else the Delta column order: version, timestamp, userId, userName, operation, ...)."""
    out = []
    for r in rows:
        if isinstance(r, dict):
            out.append(HistoryRow(int(r["version"]), str(r["timestamp"]), str(r.get("operation", ""))))
        else:
            out.append(HistoryRow(int(r[0]), str(r[1]), str(r[4]) if len(r) > 4 else ""))
    return out


def check_version(history: list[HistoryRow], version: int) -> HistoryRow:
    """The version must still be in DESCRIBE HISTORY (retention, VAL-11 / DDL-07). A time cross-check against the
    restore point is 🔵: DESCRIBE HISTORY timestamps come back in the warehouse session's zone, which the Statement
    API cannot pin, so comparing them with UTC event times would be wrong."""
    by_v = {h.version: h for h in history}
    if version not in by_v:
        oldest = min(by_v) if by_v else None
        raise BlockedError(f"version {version} is no longer in DESCRIBE HISTORY (oldest kept: {oldest}); the retention "
                           "class is shorter than the validation lag (VAL-11, DDL-07): restore by re-sync instead")
    return by_v[version]


def commit_version(spark, target_fq: str, snapshot_id: int) -> int | None:
    """target_version for cycle_events at COMMITTED (R8): from `<tgt>.metadata_log_entries` over IRC. None when the
    metadata file names carry no version (e.g. a Hadoop catalog's v<N>.metadata.json is not the Delta version)."""
    rows = [r.asDict() for r in spark.sql(f"SELECT timestamp, file, latest_snapshot_id FROM "
                                          f"{target_fq}.metadata_log_entries").collect()]
    return version_from_metadata_log(rows, snapshot_id)


def restore_sql(target_fq: str, version: int) -> str:
    return f"RESTORE TABLE {target_fq} TO VERSION AS OF {int(version)}"


class IcebergRollback:
    """Test / OSS-Iceberg stand-in for RESTORE: rollback to the restore point's snapshot."""

    def __init__(self, runner, catalog: str):
        self.runner, self.catalog = runner, catalog

    def sql(self, target_fq: str, snapshot_id: int) -> str:
        table = target_fq.split(".", 1)[1]
        return f"CALL {self.catalog}.system.rollback_to_snapshot('{table}', {int(snapshot_id)})"


@dataclass
class RestorePlan:
    table_id: str
    target_fq: str
    to_cycle: int
    version: int | None
    snapshot_id: int | None
    statement: str
    first_bad_cycle: int | None


def plan_restore(store, table_id: str, target_fq: str, *, to_cycle: int | None = None, history=None,
                 rollback: IcebergRollback | None = None) -> RestorePlan:
    from ..state.store import lowest_failed

    states = store.cycles(table_id)
    cap = lowest_failed(states)
    if to_cycle is None:
        point = store.restore_point(table_id)
        if point is None:
            raise BlockedError(f"{table_id}: no VERIFIED cycle to restore to; re-sync from the historical load")
    else:
        point = states.get(int(to_cycle))
        if point is None or point.status not in ("VALIDATED", "VERIFIED") or point.voided:
            raise BlockedError(f"{table_id}: cycle {to_cycle} is not a valid restore point")
        if cap is not None and point.cycle_id >= cap:
            raise BlockedError(f"{table_id}: cycle {to_cycle} is above the FAILED cycle {cap}; restore below it")
    later = sorted(c for c, s in states.items() if c > point.cycle_id and not s.voided)
    if rollback is not None:
        if point.target_snapshot_id is None:
            raise BlockedError(f"{table_id}: cycle {point.cycle_id} has no target_snapshot_id")
        stmt = rollback.sql(target_fq, point.target_snapshot_id)
    else:
        if point.target_version is None:
            raise BlockedError(f"{table_id}: cycle {point.cycle_id} has no target_version (R8): record it at "
                               "COMMITTED with commit_version()")
        if history is None:
            raise BlockedError("RESTORE needs DESCRIBE HISTORY of the target first (§8.7): pass history")
        check_version(parse_history(history), point.target_version)
        stmt = restore_sql(target_fq, point.target_version)
    return RestorePlan(table_id, target_fq, point.cycle_id, point.target_version, point.target_snapshot_id, stmt,
                       later[0] if later else None)


def execute_restore(plan: RestorePlan, runner, store, *, dry_run: bool = False, ddl_log=None,
                    actor_sp: str | None = None) -> None:
    """Run the RESTORE (ddl-admin), record it in ddl_events (DDL-12), then mark the first later cycle RESTORED
    (the store voids it and every cycle after it)."""
    if dry_run:
        return
    runner.execute(plan.statement)
    if ddl_log is not None:
        import uuid
        from datetime import datetime, timezone

        from ..ddl.apply import DdlEvent, sha256

        ddl_log.append(DdlEvent(str(uuid.uuid4()), datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                                store.run_id, plan.table_id, plan.target_fq, "RESTORE", sha256(plan.statement),
                                "APPLIED", actor_sp, sql=plan.statement))
    if plan.first_bad_cycle is not None:
        store.cycle_event(plan.table_id, plan.first_bad_cycle, "RESTORED",
                          details=f"restored to cycle {plan.to_cycle}: {plan.statement}")
