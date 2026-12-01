"""Synthetic test harness: run the framework's etf_reconcile for the current benchmark session.

The harness resets hot-path state at each session start (synthetic/reset_state.py writes etf_ops.etf_session_marker), so
reconcile must not look before it, and it warms rolling state from the session start (as the hot path did), which is
what the benchmark measured. This wrapper reads the marker and runs pipeline/reconcile.py with --since=<start> and a lookback that
reaches back to it; every other argument is passed through unchanged.
"""
import runpy
import sys
from pathlib import Path

import psycopg
from databricks.sdk import WorkspaceClient

args = dict(x.split("=", 1) for x in sys.argv[1:] if x.startswith("--") and "=" in x)
w = WorkspaceClient()
ep = args["--lakebase_endpoint"]
host = w.postgres.get_endpoint(name=ep).status.hosts.host
tok = w.postgres.generate_database_credential(endpoint=ep).token
with psycopg.connect(host=host, dbname=args.get("--lakebase_database", "databricks_postgres"),
                     user=w.current_user.me().user_name, password=tok, sslmode="require") as c:
    since = c.execute("SELECT max(started_at) FROM etf_ops.etf_session_marker").fetchone()[0]
print(f"session start {since}")
root = args.get("--code_root") or str(Path(__file__).resolve().parents[1])
sys.argv = [f"{root}/jobs/reconcile.py"] + [x for x in sys.argv[1:] if not x.startswith("--since=")] + [f"--since={since.isoformat()}", "--lookback_min=1440"]
runpy.run_path(sys.argv[0], run_name="__main__")
