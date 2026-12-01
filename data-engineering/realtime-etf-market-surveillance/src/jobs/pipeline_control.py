"""Start or stop the two continuous pipelines from etf_session. A job's pipeline task can't be used:
in a triggered job it runs a single update and stops, and both pipelines must run for the whole session.

  start  make sure the tables the pipelines and reports read exist (the ground-truth tables are written by the producer
         only at the end of its first run), (re)create the etf_sessions view, then start etf_hot and etf_history and
         wait until both updates are RUNNING, plus --settle_s
  stop   wait --drain_s (so etf_history ingests the last replay events), then stop both pipelines
Prints a JSON summary.
"""
import argparse
import json
import time

from databricks.sdk import WorkspaceClient

GROUND_TRUTH_DDL = {
    "etf_producer_stats": "run_id string, started_at timestamp, ended_at timestamp, category string, n long",
    "etf_injected_anomalies": "anomaly_id string, kind string, etf_id string, venue string, start_time timestamp, "
                              "end_time timestamp, magnitude double, event_id string, run_id string",
    "etf_injected_fact_faults": "fault string, etf_id string, effective_time timestamp, fact_event_id string, "
                                "restated_by string, delay_s double, bad_value double, good_value double, run_id string",
}


TERMINAL = {"COMPLETED", "FAILED", "CANCELED"}


def update_state(w, pid):
    p = w.pipelines.get(pid)
    u = (p.latest_updates or [None])[0]
    return (p.state.value if p.state else None), (u.state.value if u and u.state else None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--action", choices=["start", "stop"], required=True)
    ap.add_argument("--hot_id", required=True)
    ap.add_argument("--history_id", required=True)
    ap.add_argument("--ns", required=True)
    ap.add_argument("--settle_s", type=float, default=30)
    ap.add_argument("--drain_s", type=float, default=150)
    ap.add_argument("--timeout_s", type=float, default=1200)
    a = ap.parse_args()
    w = WorkspaceClient()
    out = {"task": f"pipelines_{a.action}"}

    if a.action == "start":
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()
        for t, cols in GROUND_TRUTH_DDL.items():
            spark.sql(f"CREATE TABLE IF NOT EXISTS {a.ns}.{t} ({cols})")
        spark.sql(f"CREATE OR REPLACE VIEW {a.ns}.etf_sessions COMMENT 'One row per producer run (session window)' AS "
                  f"SELECT run_id, min(started_at) AS started_at, max(ended_at) AS ended_at "
                  f"FROM {a.ns}.etf_producer_stats GROUP BY run_id")
        out["tables_ensured"] = sorted(GROUND_TRUTH_DDL) + ["etf_sessions (view)"]
        for name, pid in (("etf_hot", a.hot_id), ("etf_history", a.history_id)):   # hot path first: etf_history reads its Bronze
            # Start only if no update is in progress: a continuous pipeline may already be starting (e.g. right after
            # its first deploy), and starting it again is rejected.
            p = w.pipelines.get(pid)
            u = (p.latest_updates or [None])[0]
            uid = u.update_id if u is not None else None
            if u is None or u.state is None or u.state.value in TERMINAL:
                uid = w.pipelines.start_update(pid).update_id
            t0 = time.time()
            while True:
                st = w.pipelines.get_update(pid, uid).update.state.value
                if st == "RUNNING":
                    break
                if st in TERMINAL or time.time() - t0 > a.timeout_s:
                    raise RuntimeError(f"{name} did not reach RUNNING: update {uid} is {st}")
                time.sleep(10)
            out[name] = {"pipeline_state": update_state(w, pid)[0], "update_state": "RUNNING",
                         "seconds_to_running": round(time.time() - t0)}
        time.sleep(a.settle_s)
    else:
        time.sleep(a.drain_s)
        for name, pid in (("etf_hot", a.hot_id), ("etf_history", a.history_id)):
            w.pipelines.stop_and_wait(pid)
            out[name] = {"pipeline_state": update_state(w, pid)[0]}
    print(json.dumps(out))


if __name__ == "__main__":
    main()
