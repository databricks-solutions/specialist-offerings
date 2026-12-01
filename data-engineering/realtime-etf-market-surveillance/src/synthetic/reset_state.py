"""Start each session from a clean hot-path state, so offline recomputes (etf_reconcile, corrections_impact) start
from the same state: clears rolling feature state, alert/suppression state and the outbox. Facts are kept
(insert-only history; the as-of rule picks the right versions regardless). Records the session start, and schedules
the test hot-path gap (fault injection) at --gap_at_min for --gap_s seconds (0 = none)."""
import argparse
import json

import psycopg
from databricks.sdk import WorkspaceClient

ap = argparse.ArgumentParser()
ap.add_argument("--lakebase_endpoint", required=True)
ap.add_argument("--lakebase_database", default="databricks_postgres")
ap.add_argument("--gap_at_min", type=float, default=0)
ap.add_argument("--gap_s", type=float, default=0)
a = ap.parse_args()
w = WorkspaceClient()
host = w.postgres.get_endpoint(name=a.lakebase_endpoint).status.hosts.host
tok = w.postgres.generate_database_credential(endpoint=a.lakebase_endpoint).token
with psycopg.connect(host=host, dbname=a.lakebase_database, user=w.current_user.me().user_name, password=tok,
                     sslmode="require") as c:
    pending = c.execute("SELECT count(*) FROM etf.etf_alert_outbox WHERE status = 'pending'").fetchone()[0]
    if pending:
        raise SystemExit(f"{pending} alert events still pending in the outbox; let etf_hot publish them first")
    c.execute("TRUNCATE etf.etf_feature_state, etf.etf_alert_state, etf.etf_alert_outbox")
    start = c.execute("INSERT INTO etf_ops.etf_session_marker (note) VALUES ('etf_session') RETURNING started_at").fetchone()[0]
    c.execute("DELETE FROM etf_ops.etf_fault_injection")
    if a.gap_s > 0:
        c.execute("INSERT INTO etf_ops.etf_fault_injection (kind, start_ts, end_ts, note) VALUES ('skip_evaluation', "
                  "%s + make_interval(secs => %s), %s + make_interval(secs => %s), 'test hot-path gap')",
                  (start, a.gap_at_min * 60, start, a.gap_at_min * 60 + a.gap_s))
print(json.dumps({"task": "reset_state", "session_start": start.isoformat(), "gap_at_min": a.gap_at_min, "gap_s": a.gap_s,
                  "outbox_pending_before": pending}))
