"""Dashboard, alert and audit SQL over the UC mirror of h2mi_ctl (design §7.4, §9.4; OPS-08, OPS-09, AUD-05, AUD-09,
NFR-01, NFR-10, NFR-11). Plain Databricks SQL over the mirror tables and the state views (state.store.VIEWS), created
by ddl-admin with `h2mi mirror --create`; `h2mi mirror --print-sql` prints these queries with the configured SLA.

Alerts are STATE conditions (true while the problem lasts), never "events in the last day": events reach the mirror at
flush / replay / mirror time, possibly days after their event_ts, so a time window would miss them.

Freshness (NFR-01) = time since the table's last SUCCEEDED `sync` / `load` run: a run succeeds when it reconciled,
planned and validated everything it found, including "nothing to do", so a quiet table stays fresh; a table that
never succeeded is listed from `table_registry` with no last_ok_at and is over SLA.
"""
from __future__ import annotations

VOIDED = """EXISTS (SELECT 1 FROM {ctl}.v_cycle_state r WHERE r.table_id = c.table_id AND r.status = 'RESTORED'
                   AND c.cycle_id >= r.cycle_id AND c.first_event_ts < r.last_event_ts)"""

DASHBOARD = {
    "freshness": """
WITH reg AS (SELECT DISTINCT table_id FROM {ctl}.table_registry),
ok AS (SELECT table_id, max(at) AS last_ok_at FROM {ctl}.v_table_runs
       WHERE status = 'SUCCEEDED' AND command IN ('sync', 'load', 'backfill') GROUP BY table_id)
SELECT reg.table_id, ok.last_ok_at,
       round((unix_timestamp(current_timestamp()) - unix_timestamp(ok.last_ok_at)) / 3600, 1) AS lag_hours,
       {sla} AS sla_hours,
       coalesce((unix_timestamp(current_timestamp()) - unix_timestamp(ok.last_ok_at)) / 3600 > {sla}, true) AS over_sla
FROM reg LEFT JOIN ok ON reg.table_id = ok.table_id""",
    "open_failures": """
SELECT c.table_id, c.cycle_id, c.target_snapshot_id IS NOT NULL AS after_commit, c.last_event_ts AS at
FROM {ctl}.v_cycle_state c WHERE c.status = 'FAILED' AND NOT """ + VOIDED,
    "backlog": """
SELECT c.table_id, count_if(c.status IN ('PLANNED', 'STARTED', 'COMMITTED')) AS unfinished_cycles,
       count_if(c.status = 'VALIDATED') AS awaiting_l2
FROM {ctl}.v_cycle_state c WHERE NOT """ + VOIDED + """ GROUP BY c.table_id""",
    "throughput_daily": """
SELECT date_trunc('DAY', event_ts) AS day, table_id, count(*) AS commits, sum(rows_written) AS rows_written,
       sum(bytes_written) AS bytes_uploaded
FROM {ctl}.cycle_events WHERE status = 'COMMITTED' AND target_snapshot_id IS NOT NULL GROUP BY 1, 2""",
    "download_estimates_daily": """
SELECT date_trunc('DAY', event_ts) AS day, table_id, coalesce(merge_executor, 'n/a') AS executor,
       sum(coalesce(candidate_bytes, 0)) AS candidate_bytes,
       sum(coalesce(expected_download_bytes, 0)) AS expected_download_bytes
FROM {ctl}.cycle_events WHERE status = 'COMMITTED' AND merge_executor IS NOT NULL GROUP BY 1, 2, 3""",
    "newest_events": """
SELECT 'cycle_events' AS control_table, max(event_ts) AS newest_event FROM {ctl}.cycle_events
UNION ALL SELECT 'run_events', max(event_ts) FROM {ctl}.run_events""",
    "runs_7d": """
SELECT run_id, command, status, started_at, finished_at, kerberos_principal, host, yarn_app_id, scheduler_run_id
FROM {ctl}.v_runs WHERE started_at >= current_timestamp() - INTERVAL 7 DAYS""",
}

ALERTS = {
    # a cycle stays FAILED until restored or superseded: alert while it is the table's open problem
    "cycle_failed": """
SELECT c.table_id, c.cycle_id, c.after_commit FROM ({open_failures}) c
WHERE c.after_commit OR c.cycle_id = (SELECT max(x.cycle_id) FROM {ctl}.v_cycle_state x WHERE x.table_id = c.table_id)""",
    "blocked": """
SELECT table_id, run_id, details FROM (
  SELECT *, row_number() OVER (PARTITION BY table_id ORDER BY at DESC) AS rn FROM {ctl}.v_table_runs)
WHERE rn = 1 AND status = 'FAILED' AND details LIKE 'BLOCKED:%'""",
    "source_snapshot_expired": """
SELECT table_id, run_id, details FROM (
  SELECT *, row_number() OVER (PARTITION BY table_id ORDER BY at DESC) AS rn FROM {ctl}.v_table_runs)
WHERE rn = 1 AND status = 'FAILED' AND details LIKE 'SourceSnapshotExpired:%'""",
    "lag_over_sla": """
SELECT table_id, lag_hours FROM ({freshness}) WHERE over_sla""",
}

# AUD-05 / AUD-09: UC-side actions joined to the run that made them, as the sync SP or ddl-admin. `exact` when the
# request carried the run id (L-4 decides which tags reach system.access.audit), else `time+ip`; one row per audit
# event, preferring exact. A crashed run (no finished_at) is matched for at most `max_run_hours`.
AUDIT_ATTRIBUTION = """
SELECT * EXCEPT (rn) FROM (
  SELECT a.event_time, a.service_name, a.action_name, a.source_ip_address, a.user_agent, a.user_identity.email AS sp,
         r.run_id, r.kerberos_principal, r.os_user, r.host, r.yarn_app_id, r.scheduler_run_id,
         CASE WHEN a.user_agent LIKE concat('%', r.run_id, '%') THEN 'exact' ELSE 'time+ip' END AS match_quality,
         row_number() OVER (PARTITION BY a.event_id
                            ORDER BY CASE WHEN a.user_agent LIKE concat('%', r.run_id, '%') THEN 0 ELSE 1 END,
                                     r.started_at DESC) AS rn
  FROM system.access.audit a
  JOIN {ctl}.v_runs r
    ON a.event_date BETWEEN to_date(r.started_at)
                        AND to_date(coalesce(r.finished_at, r.started_at + INTERVAL {max_run_hours} HOURS))
   AND a.event_time BETWEEN r.started_at AND coalesce(r.finished_at, r.started_at + INTERVAL {max_run_hours} HOURS)
   AND a.user_identity.email IN (r.sync_sp, r.ddl_sp)
   AND (a.user_agent LIKE concat('%', r.run_id, '%') OR a.source_ip_address = r.egress_ip))
WHERE rn = 1"""


def dashboard_sql(ctl: str, sla_hours: float = 24) -> dict[str, str]:
    return {k: v.format(ctl=ctl, sla=float(sla_hours)).strip() for k, v in DASHBOARD.items()}


def alert_sql(ctl: str, sla_hours: float = 24) -> dict[str, str]:
    d = dashboard_sql(ctl, sla_hours)
    return {k: v.format(ctl=ctl, freshness=d["freshness"], open_failures=d["open_failures"]).strip()
            for k, v in ALERTS.items()}


def audit_view_statements(ctl: str, max_run_hours: int = 24) -> list[str]:
    """`v_audit_attribution` (the creating principal needs SELECT on system.access.audit; 🔵 L-4)."""
    return [f"CREATE OR REPLACE VIEW {ctl}.v_audit_attribution AS "
            f"{AUDIT_ATTRIBUTION.format(ctl=ctl, max_run_hours=int(max_run_hours)).strip()}"]
