# Databricks notebook source
# MAGIC %md
# MAGIC # Trace one ETF price through every table, including its correction
# MAGIC
# MAGIC This notebook follows **one price event** end to end (catalog `etf_surveillance`):
# MAGIC 1. the raw Kafka record
# MAGIC 2. the facts in effect when it arrived
# MAGIC 3. what the hot path computed (telemetry in Lakebase and its Delta copy)
# MAGIC 4. the alert it raised and every event for that alert
# MAGIC 5. the **labeled replay event that `etf_reconcile` published** once the facts were corrected
# MAGIC
# MAGIC By default it picks an alert that the hot path raised on a bad iNAV and that `etf_reconcile` later
# MAGIC **retracted** (a `data_correction` replay, reason `restatement`). To trace another alert, set the `alert_id`
# MAGIC widget. A recovery replay (an alert missed during the injected hot-path gap) can be traced the same way.
# MAGIC
# MAGIC | Step | What it shows | Tables |
# MAGIC |---|---|---|
# MAGIC | 1 | The price as received, validated and deduped | `bronze_etf_prices`, `etf_prices_dlq`, `silver_etf_prices` |
# MAGIC | 2 | Every version of the facts around the price, on both timelines | `bronze_etf_facts`, `silver_etf_facts`, Lakebase `etf.etf_facts`, `etf_injected_fact_faults` |
# MAGIC | 3 | The price joined to facts as known vs as corrected | `gold_enriched_events`, `gold_enriched_events_corrected` |
# MAGIC | 4 | What the hot path computed and logged | Lakebase `etf_telemetry.etf_inference_log` / `etf_batch_log` and their Delta copies (Lakebase CDF) |
# MAGIC | 5 | The alert and every event for it | Lakebase `etf.etf_alert_state` (incl. explain-pending), `etf.etf_alert_outbox`; `bronze_etf_alerts`, `gold_alert_history`, `gold_alert_current` |
# MAGIC | 6 | The correction: replay manifest and replay event | `etf_replay_runs`, replay events in `gold_alert_history`, `etf_corrections_impact` (cross-check) |
# MAGIC | 7 | One timeline | (all) |
# MAGIC
# MAGIC **Lakebase cells** need the `etf-surveillance` endpoint enabled; they are skipped otherwise. Delta cells always run.

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]==3.2.3" "databricks-sdk>=0.81"
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("ns", "etf_surveillance.etf", "Catalog.schema")
dbutils.widgets.text("lakebase_endpoint", "projects/etf-surveillance/branches/production/endpoints/primary", "Lakebase endpoint")
dbutils.widgets.text("alert_id", "", "Alert ID (blank = auto-pick a retracted alert)")
NS = dbutils.widgets.get("ns")
EP = dbutils.widgets.get("lakebase_endpoint")
spark.sql(f"USE {NS}")


def q(sql, **args):
    """Run Spark SQL with named parameters (:name) and display the result."""
    df = spark.sql(sql, args=args)
    display(df)
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Pick the alert and its triggering price
# MAGIC
# MAGIC Auto-pick: a hot-path alert that has a `retracted` replay event, preferring one that also has its SHAP
# MAGIC `updated` event, so every event type shows up.

# COMMAND ----------

ALERT_ID = dbutils.widgets.get("alert_id").strip()
if not ALERT_ID:
    pick = spark.sql("""
        SELECT alert_id,
               max(CASE WHEN event_type = 'retracted' AND replay_type IS NOT NULL THEN 1 ELSE 0 END) AS has_retraction,
               max(CASE WHEN event_type = 'raised' AND replay_type IS NULL THEN 1 ELSE 0 END) AS has_raised,
               max(CASE WHEN size(shap_reason_codes) > 0 THEN 1 ELSE 0 END) AS has_shap,
               max(publish_kafka_ts) AS last_event
        FROM gold_alert_history
        GROUP BY alert_id
        HAVING has_retraction = 1 AND has_raised = 1
        ORDER BY has_shap DESC, last_event DESC
        LIMIT 1""").first()
    assert pick is not None, "no retracted alert yet: run etf_reconcile or set alert_id"
    ALERT_ID = pick["alert_id"]

raised = spark.sql("SELECT * FROM gold_alert_history WHERE alert_id = :a AND event_type = 'raised' "
                   "ORDER BY replay_type NULLS FIRST LIMIT 1", args={"a": ALERT_ID}).first()
price = spark.sql("""
    SELECT * FROM silver_etf_prices
    WHERE array_contains(:linked, event_id) AND kafka_ts = :trig
    ORDER BY kafka_offset LIMIT 1""", args={"linked": list(raised["linked_event_ids"]), "trig": raised["trigger_kafka_ts"]}).first()
assert price is not None, "triggering price not found in silver_etf_prices"

EVENT_ID, ETF, VENUE = price["event_id"], price["etf_id"], price["venue"]
EVENT_TIME, PRICE_TS = price["event_time"], price["kafka_ts"]
print(f"alert_id      {ALERT_ID}\nalert type    {raised['alert_type']}  priority {raised['priority']}\n"
      f"price event   {EVENT_ID}  ({ETF} @ {VENUE}, {price['msg_type']})\n"
      f"event time    {EVENT_TIME}\nKafka arrival {PRICE_TS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The price: raw, validated, deduped
# MAGIC
# MAGIC Bronze is written by `etf_hot` (reset-guarded, the replay source). The DLQ is now written by `etf_history`
# MAGIC from Bronze, in the same validation pass as Silver; it should have no row for this price.

# COMMAND ----------

q("""SELECT kafka_partition, kafka_offset, kafka_ts, raw_value, _ingested_at FROM bronze_etf_prices
     WHERE kafka_date = to_date(:ts) AND get_json_object(raw_value, '$.event_id') = :e""", ts=PRICE_TS, e=EVENT_ID)
q("SELECT * FROM etf_prices_dlq WHERE get_json_object(raw_value, '$.event_id') = :e", e=EVENT_ID)
q("SELECT * FROM silver_etf_prices WHERE event_id = :e", e=EVENT_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The facts around this price, every version
# MAGIC
# MAGIC `silver_etf_facts` is bitemporal: `__START_AT`/`__END_AT` = business validity, `__SYSTEM_START_AT`/
# MAGIC `__SYSTEM_END_AT` = when that belief was held. A restatement has the same effective time, a later arrival and
# MAGIC `restates` pointing to the replaced fact. Each fact appears twice because AUTO CDC re-versions the open-ended
# MAGIC belief when the next fact arrives; the fact's own arrival is `arrival_time` (its Kafka timestamp).

# COMMAND ----------

q("""SELECT fact_type, value, fact_event_id, restates, __START_AT, __END_AT, kafka_ts AS arrival_time,
            source_publish_time, __SYSTEM_START_AT, __SYSTEM_END_AT,
            (__START_AT <= :t AND (__END_AT IS NULL OR __END_AT > :t)) AS in_effect_at_event_time,
            (__SYSTEM_START_AT <= :pts AND (__SYSTEM_END_AT IS NULL OR __SYSTEM_END_AT > :pts)) AS believed_when_price_arrived,
            __SYSTEM_END_AT IS NULL AS believed_now
     FROM silver_etf_facts
     WHERE etf_id = :etf AND fact_type IN ('INAV', 'NAV')
       AND __START_AT BETWEEN :t - INTERVAL 1 MINUTE AND :t + INTERVAL 30 SECONDS
     ORDER BY fact_type, __START_AT, __SYSTEM_START_AT""", t=EVENT_TIME, pts=PRICE_TS, etf=ETF)
q("""SELECT * FROM etf_injected_fact_faults
     WHERE etf_id = :etf AND effective_time BETWEEN :t - INTERVAL 2 MINUTES AND :t + INTERVAL 1 MINUTE""",
  t=EVENT_TIME, etf=ETF)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lakebase helpers

# COMMAND ----------

import pandas as pd
import psycopg
from databricks.sdk import WorkspaceClient
from psycopg.rows import dict_row

w = WorkspaceClient()
_ep = w.postgres.get_endpoint(name=EP)
LB = None
if getattr(_ep.status, "disabled", False) or getattr(_ep.spec, "disabled", False):
    print(f"Lakebase endpoint {EP} is disabled; Lakebase cells will be skipped.\n"
          f"Enable it with: databricks postgres update-endpoint {EP} spec.disabled --json '{{\"spec\": {{\"disabled\": false}}}}'")
else:
    LB = psycopg.connect(host=_ep.status.hosts.host, dbname="databricks_postgres", user=w.current_user.me().user_name,
                         password=w.postgres.generate_database_credential(endpoint=EP).token, sslmode="require",
                         row_factory=dict_row, autocommit=True)
    LB.execute("SET TIME ZONE 'UTC'")


def lb(sql, params=None):
    if LB is None:
        print("(skipped: Lakebase endpoint disabled)")
        return None
    pdf = pd.DataFrame(LB.execute(sql, params or {}).fetchall())
    display(pdf if len(pdf) else pd.DataFrame({"rows": [0]}))
    return pdf

# COMMAND ----------

lb("""SELECT fact_type, effective_time, arrival_time, value, fact_event_id, is_restatement, batch_id,
             arrival_time <= %(pts)s AS visible_to_this_price
      FROM etf.etf_facts WHERE etf_id = %(etf)s AND fact_type IN ('INAV', 'NAV')
        AND effective_time BETWEEN %(t)s - interval '1 minute' AND %(t)s + interval '30 seconds'
      ORDER BY fact_type, effective_time, arrival_time""", {"etf": ETF, "t": EVENT_TIME, "pts": PRICE_TS})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. As known vs as corrected

# COMMAND ----------

q("""SELECT 'as known' AS view, inav_value, inav_effective_time, inav_arrival_time, inav_fact_event_id, nav_value
     FROM gold_enriched_events WHERE event_id = :e
     UNION ALL
     SELECT 'corrected', inav_value, inav_effective_time, inav_arrival_time, inav_fact_event_id, nav_value
     FROM gold_enriched_events_corrected WHERE event_id = :e""", e=EVENT_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. What the hot path computed: telemetry in Lakebase, synced to Delta
# MAGIC
# MAGIC The hot path inserts one inference row per scored price into Lakebase `etf_telemetry.etf_inference_log`
# MAGIC (keyed on `event_id`, so a retried batch adds nothing) and one batch-log row per attempt. Lakebase CDF copies
# MAGIC both to Delta (`lb_*_history`); `etf_history` exposes the inserts as `etf_inference_log` / `etf_batch_log`.
# MAGIC `synced_at - inserted_at` is the sync lag. No Kafka topic is involved.

# COMMAND ----------

lb("SELECT * FROM etf_telemetry.etf_inference_log WHERE event_id = %(e)s", {"e": EVENT_ID})
inf = q("""SELECT *, (unix_millis(synced_at) - unix_millis(inserted_at)) / 1000.0 AS sync_lag_s
           FROM etf_inference_log WHERE event_id = :e""", e=EVENT_ID).first()
BATCH_ID = inf["batch_id"] if inf else raised["batch_id"]
q("""SELECT batch_id, n_prices, n_facts, n_candidates, n_events, n_raised, n_explained, n_skipped, sink_entry, sink_start,
            ms_to_pandas, ms_facts, ms_features, ms_score, ms_decide, ms_publish, ms_shap, ms_log, published_at
     FROM etf_batch_log WHERE batch_id = :b AND sink_start BETWEEN :pts - INTERVAL 1 MINUTE AND :pts + INTERVAL 5 MINUTES""",
  b=BATCH_ID, pts=PRICE_TS)
q("""SELECT i.inav_value AS hot_path_inav, g.inav_value AS as_known_inav, c.inav_value AS corrected_inav,
            i.inav_value <=> g.inav_value AS hot_path_matches_as_known, i.premium_bps, i.expected_premium_bps,
            i.residual_z, i.anomaly_score, i.candidates, i.scoring_mode, i.model_version
     FROM etf_inference_log i JOIN gold_enriched_events g USING (event_id) JOIN gold_enriched_events_corrected c USING (event_id)
     WHERE i.event_id = :e""", e=EVENT_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The alert and every event for it
# MAGIC
# MAGIC Events for one alert share `alert_id`:
# MAGIC * `raised`: the hot path's first event (rule reason codes)
# MAGIC * `updated`: the SHAP event from the same Model Serving endpoint (`explain=true`). The alert was marked
# MAGIC   explain-pending in the decision transaction and cleared when this event was written.
# MAGIC * replay events from `etf_reconcile`: `event_id = alert_id:replay_id:1`, with `replay_type` and `replay_reason`
# MAGIC
# MAGIC All of them go through the same Lakebase outbox (pending → published).

# COMMAND ----------

lb("SELECT * FROM etf.etf_alert_state WHERE alert_id = %(a)s", {"a": ALERT_ID})
lb("""SELECT event_id, event_type, status, batch_id, payload->>'replay_type' AS replay_type, trigger_kafka_ts,
             created_at, published_at FROM etf.etf_alert_outbox WHERE alert_id = %(a)s ORDER BY created_at""", {"a": ALERT_ID})
q("""SELECT kafka_ts, get_json_object(raw_value, '$.event_id') AS event_id, get_json_object(raw_value, '$.event_type') AS event_type,
            get_json_object(raw_value, '$.replay_type') AS replay_type
     FROM bronze_etf_alerts WHERE get_json_object(raw_value, '$.alert_id') = :a ORDER BY kafka_ts""", a=ALERT_ID)
q("""SELECT event_id, event_type, replay_type, replay_reason, priority, reason_codes, shap_reason_codes,
            facts_version.INAV.value AS inav_used, facts_version_old.INAV.value AS inav_before_correction,
            original_event_id, replay_window_start, replay_window_end, replay_trigger_arrival,
            trigger_kafka_ts, publish_kafka_ts
     FROM gold_alert_history WHERE alert_id = :a ORDER BY publish_kafka_ts""", a=ALERT_ID)
q("SELECT * FROM gold_alert_current WHERE alert_id = :a", a=ALERT_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The correction: replay manifest and cross-check
# MAGIC
# MAGIC `etf_replay_runs` has one row per reconciled window: type, reason, ETF, window, the facts versions that
# MAGIC triggered it, the input cutoff, model and rule versions, and the outcome counts. Replay latency is the
# MAGIC triggering fact's arrival → the replay event on Kafka. `etf_corrections_impact` (if run) is an independent
# MAGIC recompute of the same question and should agree.

# COMMAND ----------

rep = spark.sql("SELECT replay_id FROM gold_alert_history WHERE alert_id = :a AND replay_id IS NOT NULL",
                args={"a": ALERT_ID}).collect()
q("SELECT * FROM etf_replay_runs WHERE array_contains(:ids, replay_id)", ids=[r["replay_id"] for r in rep] or [""])
q("""SELECT event_type, replay_reason, (unix_millis(publish_kafka_ts) - unix_millis(replay_trigger_arrival)) / 1000.0 AS replay_latency_s
     FROM gold_alert_history WHERE alert_id = :a AND replay_type IS NOT NULL""", a=ALERT_ID)
if spark.catalog.tableExists(f"{NS}.etf_corrections_impact"):
    q("SELECT * FROM etf_corrections_impact WHERE alert_id = :a", a=ALERT_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. One timeline

# COMMAND ----------

q("""
WITH facts AS (
  SELECT kafka_ts AS ts, concat(fact_type, ' version arrives: ', round(value, 4), ' effective ', __START_AT,
         CASE WHEN restates IS NOT NULL THEN ' (restates ' || restates || ')' ELSE '' END) AS what, 'silver_etf_facts' AS source
  FROM silver_etf_facts WHERE etf_id = :etf AND fact_type = 'INAV'
    AND __START_AT BETWEEN :t - INTERVAL 30 SECONDS AND :t + INTERVAL 20 SECONDS
  QUALIFY row_number() OVER (PARTITION BY fact_event_id ORDER BY __SYSTEM_START_AT) = 1),
px AS (
  SELECT kafka_ts AS ts, concat('price arrives: ', msg_type, ' ', venue) AS what, 'silver_etf_prices' AS source
  FROM silver_etf_prices WHERE event_id = :e),
tel AS (
  SELECT inserted_at AS ts, 'inference row inserted in Lakebase' AS what, 'etf_inference_log' AS source
  FROM etf_inference_log WHERE event_id = :e
  UNION ALL
  SELECT synced_at, 'inference row synced to Delta', 'etf_inference_log' FROM etf_inference_log WHERE event_id = :e),
al AS (
  SELECT publish_kafka_ts AS ts, concat('alert ', event_type, coalesce(' [' || replay_type || ' / ' || replay_reason || ']', ''),
         ' priority ', priority) AS what, 'gold_alert_history' AS source
  FROM gold_alert_history WHERE alert_id = :a)
SELECT * FROM (SELECT * FROM facts UNION ALL SELECT * FROM px UNION ALL SELECT * FROM tel UNION ALL SELECT * FROM al)
ORDER BY ts""", etf=ETF, t=EVENT_TIME, e=EVENT_ID, a=ALERT_ID)
