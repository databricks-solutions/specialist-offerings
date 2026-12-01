"""etf_hot: Kafka (Event Hubs) -> per-topic validated views -> ForEachBatch alerting sink -> etf-alerts, + Bronze.

  etf_prices_validated / etf_facts_validated   temporary views, one Kafka reader each (own maxOffsetsPerTrigger) with
                                               expectations on that topic's validation codes
  to_alerting        ONE flow (one streaming query, one checkpoint) over both views, valid rows only, in one envelope
                     -> sink etf_alerting (facts handled before prices in each batch)
  bronze_etf_prices / bronze_etf_facts   raw records + Kafka coordinates, separate queries, reset-guarded
DLQs are written by etf_history from Bronze (same validation pass as Silver). Telemetry goes to Lakebase.
"""
import threading
import time
from datetime import datetime, timezone

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from framework import validate as v
from framework.config import TOPIC_FACTS, TOPIC_PRICES

CFG = {k: spark.conf.get(f"etf.{k}") for k in
       ("secret_scope", "eh_bootstrap", "lakebase_endpoint", "lakebase_database", "serving_endpoint", "model_name",
        "master_table")}
CONN = dbutils.secrets.get(CFG["secret_scope"], "eh-etf-pipeline")
OPTS = v.kafka_options(CFG["eh_bootstrap"], CONN)
NO_RESET = {"pipelines.reset.allowed": "false"}
# Per-source batch caps, so catch-up after an outage proceeds in bounded batches. Facts are insert-only, so a facts
# batch running ahead of its prices during catch-up is harmless (later prices pick them up through the as-of join).
MAX_PRICES = int(spark.conf.get("etf.max_offsets_prices", "16000"))
MAX_FACTS = int(spark.conf.get("etf.max_offsets_facts", "4000"))
HARNESS_FAULT_INJECTION = spark.conf.get("etf.harness.fault_injection", "false").lower() == "true"

_sink = {"obj": None}
_lock = threading.Lock()


def _get_sink(session):
    with _lock:
        if _sink["obj"] is None:
            from framework.hot_sink import HotSink
            from framework.scoring import Scorer
            master = {r["etf_id"]: r.asDict() for r in session.read.table(CFG["master_table"]).collect()}
            scorer = Scorer(CFG["model_name"], CFG["serving_endpoint"])
            price_filter = None
            if HARNESS_FAULT_INJECTION:                          # synthetic harness only (synthetic/fault_injection.py)
                from synthetic.fault_injection import SkipWindows
                price_filter = SkipWindows()
            sink = HotSink(CFG, CONN, scorer, master, price_filter=price_filter)
            sink.lb.conn()                                   # open the Lakebase connection now
            _sink["obj"] = sink
        return _sink["obj"]


def _warm_up():
    """Open connections and resolve the served model version when the pipeline starts, not on the first batch."""
    try:
        _get_sink(spark)
    except Exception as e:  # noqa: BLE001 - the first batch will retry and surface the error
        print(f"etf_hot warm-up failed: {e!r}")


threading.Thread(target=_warm_up, daemon=True).start()


# ---------------------------------------------------------------- per-topic validated views (expectation metrics)
@dp.temporary_view(name="etf_prices_validated")
@dp.expect_all(v.PRICE_EXPECTATIONS)
def etf_prices_validated():
    return v.validate_prices(v.raw_contract(v.read_kafka(spark, OPTS, TOPIC_PRICES, max_offsets=MAX_PRICES)))


@dp.temporary_view(name="etf_facts_validated")
@dp.expect_all(v.FACT_EXPECTATIONS)
def etf_facts_validated():
    return v.validate_facts(v.raw_contract(v.read_kafka(spark, OPTS, TOPIC_FACTS, max_offsets=MAX_FACTS)))


# ---------------------------------------------------------------- alerting (the latency path)
@dp.foreach_batch_sink(name="etf_alerting")
def etf_alerting(df, batch_id):
    sink_entry = datetime.now(timezone.utc)
    t = time.perf_counter()
    pdf = df.toPandas()
    ms_to_pandas = (time.perf_counter() - t) * 1000
    if pdf.empty:
        return
    _get_sink(df.sparkSession).process(pdf, batch_id, sink_entry, ms_to_pandas)


@dp.append_flow(target="etf_alerting", name="to_alerting")
def to_alerting():
    prices = spark.readStream.table("etf_prices_validated").filter(F.size("errors") == 0)
    facts = spark.readStream.table("etf_facts_validated").filter(F.size("errors") == 0)
    return v.envelope(prices, facts)


# ---------------------------------------------------------------- Bronze (raw, replayable; read by etf_history)
def _bronze(topic):
    return (v.raw_contract(v.read_kafka(spark, OPTS, topic))
            .withColumn("kafka_date", F.to_date("kafka_ts")).withColumn("_ingested_at", F.current_timestamp()))


@dp.table(name="bronze_etf_prices", cluster_by=["kafka_date"], table_properties=NO_RESET,
          comment="Bronze: raw etf-prices records + Kafka coordinates. No retention limit; reset-guarded.")
def bronze_etf_prices():
    return _bronze(TOPIC_PRICES)


@dp.table(name="bronze_etf_facts", cluster_by=["kafka_date"], table_properties=NO_RESET,
          comment="Bronze: raw etf-facts records + Kafka coordinates. No retention limit; reset-guarded.")
def bronze_etf_facts():
    return _bronze(TOPIC_FACTS)
