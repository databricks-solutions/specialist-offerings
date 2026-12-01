"""Refresh etf_gold, catching up automatically after a gap.

Each Gold table is a REPLACE WHERE table that replaces only prices that landed within its rolling window. If etf_gold
hasn't been refreshed for longer than a window, prices that landed in the gap would age out before any refresh saw
them. So this job keeps a coverage log (`etf_gold_refresh_log`): after each successful refresh it records, per table,
the time up to which every landed price is known to be in the table (the time the refresh started). Before the next
refresh it reads that time and, where the gap is longer than the window, adds a one-time predicate override for that
update covering everything that landed since then (minus a margin). A table with no coverage record gets an override
covering all of Silver (first load).

Coverage advances only through this job, so an etf_gold update started some other way (for example from the UI) never
moves it forward: the next run here still covers everything since the last recorded coverage. Overrides apply to that
update only; the pipeline definition is unchanged. Prints a JSON summary.
"""
import argparse
import json
import time

from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

TERMINAL = {"COMPLETED", "FAILED", "CANCELED"}

ap = argparse.ArgumentParser()
ap.add_argument("--pipeline_id", required=True)
ap.add_argument("--ns", required=True, help="catalog.schema of the Gold tables")
ap.add_argument("--known_window_min", type=float, required=True)
ap.add_argument("--corrected_window_min", type=float, required=True)
ap.add_argument("--margin_min", type=float, default=10)
ap.add_argument("--timeout_s", type=float, default=7200)
a = ap.parse_args()

spark = SparkSession.builder.getOrCreate()
w = WorkspaceClient()
TABLES = {"gold_enriched_events": a.known_window_min, "gold_enriched_events_corrected": a.corrected_window_min}
LOG = f"{a.ns}.etf_gold_refresh_log"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {LOG} (
  table_name STRING COMMENT 'Gold table refreshed',
  covered_through TIMESTAMP COMMENT 'Every price that landed before this time is in the table (the refresh start time)',
  update_id STRING COMMENT 'etf_gold pipeline update',
  override STRING COMMENT 'Predicate override used for this update, NULL for the rolling window',
  logged_at TIMESTAMP)
COMMENT 'Coverage log of etf_gold refreshes run by gold_refresh.py; the catch-up starts from the latest covered_through'""")


def covered_through(table):
    if not spark.catalog.tableExists(f"{a.ns}.{table}"):
        return None                                                          # never built (or dropped): first load
    return spark.sql(f"SELECT max(covered_through) FROM {LOG} WHERE table_name = '{table}'").first()[0]


now = spark.sql("SELECT current_timestamp()").first()[0]
overrides, plan = [], {}
for table, window_min in TABLES.items():
    cov = covered_through(table)
    if cov is None:
        pred = "_ingested_at IS NOT NULL"                                    # first load: everything in Silver
    elif (now - cov).total_seconds() / 60 > window_min - a.margin_min:      # a gap longer than the window: catch up
        pred = f"_ingested_at >= timestamp'{cov.isoformat()}' - INTERVAL {int(a.margin_min)} MINUTES"
    else:
        pred = None                                                          # normal refresh: the rolling window
    plan[table] = {"covered_through": None if cov is None else cov.isoformat(), "override": pred}
    if pred:
        overrides.append({"flow_name": table, "predicate_override": pred})

body = {"replace_where_overrides": overrides} if overrides else {}
t0 = time.time()
while True:                                     # an update may already be running (e.g. a scheduled one): wait for it
    try:
        uid = w.api_client.do("POST", f"/api/2.0/pipelines/{a.pipeline_id}/updates", body=body)["update_id"]
        break
    except Exception as e:  # noqa: BLE001
        if "active update" not in str(e).lower() or time.time() - t0 > a.timeout_s:
            raise
        time.sleep(30)
start = spark.sql("SELECT current_timestamp()").first()[0]   # the update reads Silver after this point
while True:
    state = w.pipelines.get_update(a.pipeline_id, uid).update.state.value
    if state in TERMINAL:
        break
    if time.time() - t0 > a.timeout_s:
        raise TimeoutError(f"etf_gold update {uid} still {state}")
    time.sleep(15)
if state == "COMPLETED":
    rows = [(t, start, uid, plan[t]["override"]) for t in TABLES]
    (spark.createDataFrame(rows, "table_name string, covered_through timestamp, update_id string, override string")
     .selectExpr("*", "current_timestamp() AS logged_at").write.mode("append").saveAsTable(LOG))
summary = {"task": "gold_refresh", "update_id": uid, "state": state, "seconds": round(time.time() - t0), "plan": plan}
print(json.dumps(summary, default=str))
if state != "COMPLETED":
    raise RuntimeError(f"etf_gold update {uid} {state}")
