"""etf_history: durable path (not on the 10 s SLA).

  inputs     bronze_etf_prices / bronze_etf_facts (Delta, written by etf_hot); Kafka etf-alerts;
             12 months of facts history as JSON-lines files in a UC volume (Auto Loader);
             Lakebase CDF history tables of Lakebase telemetry (lb_etf_inference_log_history, lb_etf_batch_log_history)
  bronze     bronze_etf_alerts (raw, reset-guarded)
  checked    prices_checked / facts_checked: shared validation of Bronze, with expectations
  silver     silver_etf_prices (validated, deduped)   silver_etf_facts (bitemporal AUTO CDC, live)
             silver_fact_versions_history (MV: the 12-month history's versions with believed_from / believed_until,
             built in batch from the export)
  dlq        etf_prices_dlq / etf_facts_dlq (rows that fail validation, with reason codes; facts: live + history)
  checks     etf_completeness (control totals vs landed vs rejected, per live run and per history file)
  gold       gold_alert_history (ST, original + replay events)  gold_alert_current              [Iceberg-readable]
             (the price/fact enrichment MVs are in the separate, scheduled etf_gold pipeline)
  telemetry  etf_inference_log, etf_batch_log (Delta copies of the Lakebase telemetry, inserts only)
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from framework import validate as v
from framework.config import ICEBERG_PROPS, TOPIC_ALERTS

SCOPE = spark.conf.get("etf.secret_scope")
BOOT = spark.conf.get("etf.eh_bootstrap")
NS = spark.conf.get("etf.namespace")                     # catalog.schema of the etf_hot Bronze tables
HIST = spark.conf.get("etf.history_path")                # UC volume folder with the facts history files
OPTS = v.kafka_options(BOOT, dbutils.secrets.get(SCOPE, "eh-etf-pipeline"))
NO_RESET = {"pipelines.reset.allowed": "false"}


def _ddl(fields):
    return ", ".join(f"{n} {t}" for n, t in fields)


ALERT_SCHEMA = _ddl([
    ("event_id", "string"), ("alert_id", "string"), ("event_type", "string"), ("event_seq", "int"),
    ("replay_id", "string"), ("etf_id", "string"), ("venue", "string"), ("alert_type", "string"),
    ("priority", "int"),
    ("scores", "struct<premium_bps:double,expected_premium_bps:double,residual_z:double,anomaly_score:double>"),
    ("reason_codes", "array<string>"), ("shap_reason_codes", "array<string>"), ("model_version", "string"),
    ("rules_version", "int"), ("scoring_mode", "string"), ("model_unavailable", "boolean"),
    ("facts_version", "struct<INAV:struct<effective_time:timestamp,arrival_time:timestamp,value:double>,"
                      "NAV:struct<effective_time:timestamp,arrival_time:timestamp,value:double>>"),
    ("linked_event_ids", "array<string>"), ("occurrences_in_batch", "int"), ("bucket_start", "timestamp"),
    ("event_time", "timestamp"), ("trigger_kafka_ts", "timestamp"), ("batch_id", "bigint"),
    # replay events from etf_reconcile (null on hot-path events)
    ("replay_type", "string"), ("replay_reason", "string"), ("original_event_id", "string"),
    ("replay_window_start", "timestamp"), ("replay_window_end", "timestamp"), ("replay_trigger_arrival", "timestamp"),
    ("facts_version_old", "struct<INAV:struct<effective_time:timestamp,arrival_time:timestamp,value:double>,"
                          "NAV:struct<effective_time:timestamp,arrival_time:timestamp,value:double>>")])
# ---------------------------------------------------------------- Bronze for the topic this pipeline reads
def _bronze(topic):
    return v.raw_contract(v.read_kafka(spark, OPTS, topic)).withColumn("_ingested_at", F.current_timestamp())


@dp.table(name="bronze_etf_alerts", table_properties=NO_RESET, comment="Raw etf-alerts records (no retention limit).")
def bronze_etf_alerts():
    return _bronze(TOPIC_ALERTS)


# ---------------------------------------------------------------- Silver
DLQ_COLS = ["errors", "raw_value", "kafka_partition", "kafka_offset", "kafka_ts"]


@dp.temporary_view(name="prices_checked")
@dp.expect_all(v.PRICE_EXPECTATIONS)
def prices_checked():
    # _ingested_at = when etf_hot landed the record in Bronze; carried into Silver as the landing time that the Gold
    # refresh window uses (a price that lands late after an outage is still picked up).
    return v.validate_prices(spark.readStream.table(f"{NS}.bronze_etf_prices"), keep=("_ingested_at",))


@dp.temporary_view(name="facts_checked")
@dp.expect_all(v.FACT_EXPECTATIONS)
def facts_checked():
    return v.validate_facts(spark.readStream.table(f"{NS}.bronze_etf_facts"))


@dp.temporary_view(name="prices_validated")
def prices_validated():
    return spark.readStream.table("prices_checked").filter(F.size("errors") == 0)


@dp.temporary_view(name="facts_validated")
def facts_validated():
    return (spark.readStream.table("facts_checked").filter(F.size("errors") == 0)
            .select("etf_id", "fact_type", "effective_time", "value", "ca_type", "source_publish_time",
                    "fact_event_id", "restates", "kafka_ts", "kafka_partition", "kafka_offset"))


# ---------------------------------------------------------------- DLQs (from Bronze, same validation pass as Silver)
@dp.table(name="etf_prices_dlq", comment="Price records that fail validation, with reason codes and Kafka coordinates.")
def etf_prices_dlq():
    return (spark.readStream.table("prices_checked").filter(F.size("errors") > 0)
            .select(*DLQ_COLS, F.current_timestamp().alias("_ingested_at")))


dp.create_streaming_table(name="etf_facts_dlq",
                          comment="Facts records that fail validation, with reason codes; source = kafka (live, with "
                                  "Kafka coordinates) or history_file (with the file name).")


@dp.append_flow(target="etf_facts_dlq", name="facts_dlq_live")
def facts_dlq_live():
    return (spark.readStream.table("facts_checked").filter(F.size("errors") > 0)
            .select(*DLQ_COLS, F.lit("kafka").alias("source"), F.lit(None).cast("string").alias("_source_file"),
                    F.current_timestamp().alias("_ingested_at")))


@dp.append_flow(target="etf_facts_dlq", name="facts_dlq_history")
def facts_dlq_history():
    return (spark.readStream.table("facts_history_checked").filter(F.size("errors") > 0)
            .select(*DLQ_COLS, F.lit("history_file").alias("source"), "_source_file",
                    F.current_timestamp().alias("_ingested_at")))


@dp.table(name="silver_etf_prices", cluster_by=["etf_id"],
          comment="Validated prices, deduped on event_id. _ingested_at = when the record landed in Bronze.")
def silver_etf_prices():
    return (spark.readStream.table("prices_validated").drop("errors", "raw_value")
            .withWatermark("kafka_ts", "10 minutes").dropDuplicatesWithinWatermark(["event_id"]))


# silver_etf_facts is the bitemporal record of the reference data. Rule: only datasets that need the bitemporal data
# (both timelines, or "as known at time T") read it: the enrichment MVs in etf_gold, the reconcile job, the corrections
# cross-check, the governed fact_versions view and the audit reports. Anything that only needs current values or
# prices reads elsewhere (the hot path keeps its own fact versions in Lakebase). Clustered by the keys every reader
# filters on.
dp.create_streaming_table(name="silver_etf_facts", table_properties=ICEBERG_PROPS, cluster_by=["etf_id", "fact_type"],
                          comment="Every facts version on two timelines: business time = effective time, "
                                  "system time = Kafka arrival. Bitemporal AUTO CDC.")
dp.create_auto_cdc_flow(target="silver_etf_facts", source="facts_validated", keys=["etf_id", "fact_type"],
                        sequence_by="effective_time", system_sequence_by="kafka_ts", stored_as_scd_type="bitemporal")


# ---------------------------------------------------------------- Facts history (files in a UC volume)
@dp.table(name="bronze_etf_facts_history", table_properties=NO_RESET,
          comment="Raw facts-history records as landed from the export files (one line = one record), with the file "
                  "name and load time.")
def bronze_etf_facts_history():
    return (spark.readStream.format("cloudFiles").option("cloudFiles.format", "text")
            .option("pathGlobFilter", "*.jsonl").load(HIST)
            .select(F.col("value").alias("raw_value"), F.col("_metadata.file_name").alias("_source_file"),
                    F.current_timestamp().alias("_ingested_at")))


def _history_checked(bronze):
    """Validate history records like the live ones. The export's received_at plays the role of the Kafka arrival time:
    it is the record's system time."""
    raw = bronze.select(
        F.lit("facts_history").alias("topic"), F.lit(None).cast("int").alias("kafka_partition"),
        F.lit(None).cast("bigint").alias("kafka_offset"),
        F.to_timestamp(F.get_json_object("raw_value", "$.received_at")).alias("kafka_ts"), "raw_value", "_source_file")
    c = v.validate_facts(raw, keep=("_source_file",))
    missing_arrival = F.col("kafka_ts").isNull() & ~F.array_contains("errors", "MALFORMED_JSON")
    return c.withColumn("errors", F.when(missing_arrival, F.array_union("errors", F.array(F.lit("MISSING_ARRIVAL_TIME"))))
                        .otherwise(F.col("errors")))


@dp.temporary_view(name="facts_history_checked")
@dp.expect_all(v.HISTORY_FACT_EXPECTATIONS)
def facts_history_checked():
    return _history_checked(spark.readStream.table("bronze_etf_facts_history"))


@dp.materialized_view(name="silver_fact_versions_history", table_properties=ICEBERG_PROPS,
                      comment="12 months of facts history, one row per valid version, on two timelines: business time "
                              "= effective_time; system time = believed_from (received_at) until believed_until (when "
                              "its restatement was received; null = still believed). As of business time B and system "
                              "time S, the believed value is the latest version with effective_time <= B, "
                              "believed_from <= S and (believed_until IS NULL OR believed_until > S). Built in batch "
                              "from the export, not with AUTO CDC.")
def silver_fact_versions_history():
    ok = _history_checked(spark.read.table("bronze_etf_facts_history")).filter(F.size("errors") == 0)
    restatements = ok.filter(F.col("restates").isNotNull()).select(
        F.col("restates").alias("fact_event_id"), F.col("kafka_ts").alias("believed_until"),
        F.col("fact_event_id").alias("restated_by"))
    return (ok.join(restatements, "fact_event_id", "left")
            .select("etf_id", "fact_type", "effective_time", "value", "ca_type", "fact_event_id", "restates",
                    "source_publish_time", F.col("kafka_ts").alias("believed_from"), "believed_until", "restated_by",
                    "_source_file"))


# ---------------------------------------------------------------- Completeness
@dp.materialized_view(name="etf_completeness",
                      comment="Control totals vs landed vs rejected: per live producer run (etf_producer_stats vs "
                              "Bronze and DLQs in the run's window) and per history file (manifest vs Bronze and DLQ). "
                              "RECONCILED, BREAK, or PENDING (a live run that ended under 3 minutes ago).")
@dp.expect("not_a_break", "status <> 'BREAK'")
def etf_completeness():
    st = spark.read.table(f"{NS}.etf_producer_stats")
    is_sent = F.col("category").rlike(r"^etf-(prices|facts):(valid|invalid):")
    runs = st.groupBy("run_id").agg(
        F.min("started_at").alias("window_start"), F.max("ended_at").alias("window_end"),
        F.sum(F.when(is_sent, F.col("n")).otherwise(0)).alias("expected_rows"),
        F.sum(F.when(F.col("category").rlike(r"^etf-(prices|facts):invalid:"), F.col("n")).otherwise(0)).alias("expected_rejected"),
        F.sum(F.when(F.col("category").startswith("delivery_error:"), F.col("n")).otherwise(0)).alias("delivery_errors"))
    bronze = (spark.read.table(f"{NS}.bronze_etf_prices").select("kafka_ts")
              .unionByName(spark.read.table(f"{NS}.bronze_etf_facts").select("kafka_ts")))
    dlq = (spark.read.table("etf_prices_dlq").select("kafka_ts")
           .unionByName(spark.read.table("etf_facts_dlq").filter("source = 'kafka'").select("kafka_ts")))
    in_window = (F.col("kafka_ts") >= F.col("window_start")) & (F.col("kafka_ts") <= F.col("window_end"))
    landed = runs.join(bronze, in_window, "left").groupBy("run_id").agg(F.count("kafka_ts").alias("landed_rows"))
    rejected = runs.join(dlq, in_window, "left").groupBy("run_id").agg(F.count("kafka_ts").alias("rejected_rows"))
    live = (runs.join(landed, "run_id").join(rejected, "run_id")
            .select(F.lit("live_run").alias("scope"), F.col("run_id").alias("unit"), "window_start", "window_end",
                    "expected_rows", "landed_rows", "expected_rejected", "rejected_rows", "delivery_errors"))
    man = (spark.read.json(f"{HIST}/*.manifest.json")
           .select(F.col("file").alias("unit"), F.col("rows").alias("expected_rows"),
                   F.col("invalid").alias("expected_rejected")))
    hl = spark.read.table("bronze_etf_facts_history").groupBy(F.col("_source_file").alias("unit")).agg(F.count("*").alias("landed_rows"))
    hr = (spark.read.table("etf_facts_dlq").filter("source = 'history_file'")
          .groupBy(F.col("_source_file").alias("unit")).agg(F.count("*").alias("rejected_rows")))
    hist = (man.join(hl, "unit", "left").join(hr, "unit", "left")
            .select(F.lit("history_file").alias("scope"), "unit", F.lit(None).cast("timestamp").alias("window_start"),
                    F.lit(None).cast("timestamp").alias("window_end"), "expected_rows",
                    F.coalesce("landed_rows", F.lit(0)).alias("landed_rows"), "expected_rejected",
                    F.coalesce("rejected_rows", F.lit(0)).alias("rejected_rows"), F.lit(0).cast("bigint").alias("delivery_errors")))
    out = live.unionByName(hist)
    ok = ((F.col("landed_rows") == F.col("expected_rows") - F.col("delivery_errors"))
          & (F.col("rejected_rows") == F.col("expected_rejected")))
    pending = (F.col("scope") == "live_run") & (F.col("window_end") > F.current_timestamp() - F.expr("INTERVAL 3 MINUTES"))
    return out.withColumn("status", F.when(ok, "RECONCILED").when(pending, "PENDING").otherwise("BREAK"))


# ---------------------------------------------------------------- Gold: alert history
@dp.table(name="gold_alert_history", table_properties=ICEBERG_PROPS,
          comment="Every alert event published to etf-alerts, deduped on event_id.")
def gold_alert_history():
    a = spark.readStream.table("bronze_etf_alerts")
    p = a.select(F.from_json("raw_value", ALERT_SCHEMA).alias("e"), F.col("kafka_ts").alias("publish_kafka_ts"),
                 "kafka_partition", "kafka_offset", "raw_value")
    return (p.select("e.*", "publish_kafka_ts", "kafka_partition", "kafka_offset", "raw_value")
            .filter(F.col("event_id").isNotNull())
            .withWatermark("publish_kafka_ts", "1 hour").dropDuplicatesWithinWatermark(["event_id"]))


@dp.materialized_view(name="gold_alert_current", table_properties=ICEBERG_PROPS,
                      comment="Latest event per alert_id (by publish time; replay events carry their own event_seq).")
def gold_alert_current():
    from pyspark.sql import Window
    h = spark.read.table("gold_alert_history")
    w = Window.partitionBy("alert_id").orderBy(F.col("publish_kafka_ts").desc(), F.col("kafka_offset").desc())
    agg = h.groupBy("alert_id").agg(F.min("publish_kafka_ts").alias("first_published"), F.count("*").alias("n_events"),
                                    F.sum(F.when(F.col("replay_type").isNotNull(), 1).otherwise(0)).alias("n_replay_events"))
    latest = h.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn", "raw_value")
    return latest.join(agg, "alert_id")


# ---------------------------------------------------------------- Telemetry: Delta copies of the Lakebase tables
# Lakebase CDF writes lb_<table>_history (CDC rows). Both tables are insert-only, so the inserts are the log.
# Lakebase CDF only appends to lb_*_history: Postgres updates/deletes arrive as new rows (_pg_change_type), filtered
# below. skipChangeCommits is a guard so that a future retention DELETE on the sync table doesn't stop this stream;
# such deletes are ignored here and the Delta copy keeps its rows.
def _synced(table):
    return (spark.readStream.option("skipChangeCommits", "true").table(f"{NS}.lb_{table}_history")
            .filter(F.col("_pg_change_type") == "insert")
            .drop("_pg_change_type", "_pg_lsn", "_pg_xid", "_sort_by")
            .withColumn("synced_at", F.col("_timestamp").cast("timestamp")).drop("_timestamp"))   # NTZ (UTC) -> timestamp


@dp.table(name="etf_inference_log", comment="One row per scored price event (features, scores, facts version used), "
                                              "from Lakebase etf_telemetry via Lakebase CDF.")
def etf_inference_log():
    return _synced("etf_inference_log")


@dp.table(name="etf_batch_log", comment="One row per etf_hot micro-batch attempt (per-step timings, ms), from Lakebase.")
def etf_batch_log():
    return _synced("etf_batch_log").filter(F.col("pipeline") == "etf_hot")
