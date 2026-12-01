"""Shared Spark validation for prices and facts (one implementation for etf_hot and etf_history).
Input contract: topic, kafka_partition, kafka_offset, kafka_ts, raw_value (string). Output: parsed columns + errors[]."""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from framework.config import FACT_TYPES, INDEX_ID, MSG_TYPES, VENUES

PRICE_SCHEMA = T.StructType([T.StructField(n, t) for n, t in [
    ("event_id", T.StringType()), ("etf_id", T.StringType()), ("venue", T.StringType()), ("msg_type", T.StringType()),
    ("bid", T.DoubleType()), ("ask", T.DoubleType()), ("bid_size", T.LongType()), ("ask_size", T.LongType()),
    ("trade_price", T.DoubleType()), ("trade_size", T.LongType()), ("event_time", T.StringType())]])
FACT_SCHEMA = T.StructType([T.StructField(n, t) for n, t in [
    ("fact_event_id", T.StringType()), ("etf_id", T.StringType()), ("fact_type", T.StringType()),
    ("effective_time", T.StringType()), ("value", T.DoubleType()), ("ca_type", T.StringType()),
    ("source_publish_time", T.StringType()), ("restates", T.StringType())]])

KAFKA_COLS = ["kafka_partition", "kafka_offset", "kafka_ts"]
PRICE_COLS = ["event_id", "etf_id", "venue", "msg_type", "bid", "ask", "bid_size", "ask_size", "trade_price",
              "trade_size", "event_time"] + KAFKA_COLS
FACT_COLS = ["fact_event_id", "etf_id", "fact_type", "effective_time", "value", "ca_type", "source_publish_time",
             "restates"] + KAFKA_COLS
# One expectation per validation code: every DLQ reason is counted in the pipeline's expectation metrics.
# All are warn-only; failing rows are routed to the DLQs with their codes, so nothing disappears silently.
PRICE_CODES = ["MALFORMED_JSON", "MISSING_FIELD", "UNKNOWN_MSG_TYPE", "UNKNOWN_VENUE", "BAD_INDEX_ID", "BAD_EVENT_TIME",
               "FUTURE_EVENT_TIME", "BAD_QUOTE", "BAD_TRADE_PRICE"]
FACT_CODES = ["MALFORMED_JSON", "MISSING_FIELD", "UNKNOWN_FACT_TYPE", "BAD_EFFECTIVE_TIME", "FUTURE_EFFECTIVE_TIME",
              "BAD_VALUE"]
HISTORY_FACT_CODES = FACT_CODES + ["MISSING_ARRIVAL_TIME"]


def expectations(codes: list[str]) -> dict:
    return {f"no_{c.lower()}": f"NOT array_contains(errors, '{c}')" for c in codes}


PRICE_EXPECTATIONS = expectations(PRICE_CODES)
FACT_EXPECTATIONS = expectations(FACT_CODES)
HISTORY_FACT_EXPECTATIONS = expectations(HISTORY_FACT_CODES)


def kafka_options(bootstrap: str, connection_string: str) -> dict:
    jaas = ('kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
            f'username="$ConnectionString" password="{connection_string}";')
    # Azure Event Hubs closes connections idle for 240 s. Clients must retire idle connections and refresh metadata
    # sooner (Microsoft's recommended 180 s), or a cached consumer can fetch on a closed connection and wait for the
    # request timeout. The timeout (30 s; Event Hubs requires > 20 s) is then only a safety net.
    return {"kafka.bootstrap.servers": bootstrap, "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "PLAIN", "kafka.sasl.jaas.config": jaas,
            "kafka.connections.max.idle.ms": "180000", "kafka.metadata.max.age.ms": "180000",
            "kafka.request.timeout.ms": "30000", "kafka.session.timeout.ms": "30000",
            "startingOffsets": "earliest", "failOnDataLoss": "true"}


def read_kafka(spark, opts: dict, topics: str, max_offsets: int | None = None) -> DataFrame:
    r = spark.readStream.format("kafka").options(**opts).option("subscribe", topics)
    if max_offsets:
        r = r.option("maxOffsetsPerTrigger", str(max_offsets))
    return r.load()


def raw_contract(df: DataFrame) -> DataFrame:
    return df.select("topic", F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                     F.col("timestamp").alias("kafka_ts"), F.col("value").cast("string").alias("raw_value"))


def _errors(*checks: tuple[Column, str]) -> Column:
    return F.filter(F.array(*[F.when(c, F.lit(code)) for c, code in checks]), lambda x: x.isNotNull())


def _malformed(parsed: str) -> Column:
    # from_json is permissive: unparseable text gives a struct of nulls, not null, so test the text itself.
    return (F.col(parsed).isNull() | F.get_json_object("raw_value", "$").isNull()
            | ~F.trim(F.col("raw_value")).startswith("{"))


def validate_prices(raw: DataFrame, keep: tuple = ()) -> DataFrame:
    """keep: extra input columns passed through unchanged (e.g. Bronze's _ingested_at on the durable path)."""
    p = raw.withColumn("p", F.from_json("raw_value", PRICE_SCHEMA))
    et = F.to_timestamp("p.event_time")
    malformed = _malformed("p")
    missing = F.col("p.event_id").isNull() | F.col("p.etf_id").isNull() | F.col("p.venue").isNull() | \
        F.col("p.msg_type").isNull() | F.col("p.event_time").isNull()
    is_q, is_px = F.col("p.msg_type") == "QUOTE", F.col("p.msg_type").isin("TRADE", "INDEX")
    out = p.select(
        *[F.col(f"p.{c}").alias(c) for c in PRICE_SCHEMA.fieldNames() if c != "event_time"],
        et.alias("event_time"), *KAFKA_COLS, *keep, "raw_value",
        _errors(
            (malformed, "MALFORMED_JSON"),
            (~malformed & missing, "MISSING_FIELD"),
            (~F.col("p.msg_type").isin(*MSG_TYPES), "UNKNOWN_MSG_TYPE"),
            ((F.col("p.msg_type") != "INDEX") & ~F.col("p.venue").isin(*VENUES), "UNKNOWN_VENUE"),
            ((F.col("p.msg_type") == "INDEX") & (F.col("p.etf_id") != INDEX_ID), "BAD_INDEX_ID"),
            (F.col("p.event_time").isNotNull() & et.isNull(), "BAD_EVENT_TIME"),
            (et > F.col("kafka_ts") + F.expr("INTERVAL 5 SECONDS"), "FUTURE_EVENT_TIME"),
            (is_q & (F.col("p.bid").isNull() | F.col("p.ask").isNull() | (F.col("p.bid") <= 0) | (F.col("p.ask") <= 0)),
             "BAD_QUOTE"),
            (is_px & (F.col("p.trade_price").isNull() | (F.col("p.trade_price") <= 0)), "BAD_TRADE_PRICE"),
        ).alias("errors"))
    return out


def validate_facts(raw: DataFrame, keep: tuple = ()) -> DataFrame:
    """keep: extra input columns passed through unchanged (e.g. _source_file for file-based history)."""
    f = raw.withColumn("f", F.from_json("raw_value", FACT_SCHEMA))
    eff, pub = F.to_timestamp("f.effective_time"), F.to_timestamp("f.source_publish_time")
    malformed = _malformed("f")
    missing = F.col("f.fact_event_id").isNull() | F.col("f.etf_id").isNull() | F.col("f.fact_type").isNull() | \
        F.col("f.effective_time").isNull()
    is_val = F.col("f.fact_type").isin("INAV", "NAV")
    out = f.select(
        *[F.col(f"f.{c}").alias(c) for c in FACT_SCHEMA.fieldNames() if c not in ("effective_time", "source_publish_time")],
        eff.alias("effective_time"), pub.alias("source_publish_time"), *KAFKA_COLS, "raw_value", *keep,
        _errors(
            (malformed, "MALFORMED_JSON"),
            (~malformed & missing, "MISSING_FIELD"),
            (~F.col("f.fact_type").isin(*FACT_TYPES), "UNKNOWN_FACT_TYPE"),
            (F.col("f.effective_time").isNotNull() & eff.isNull(), "BAD_EFFECTIVE_TIME"),
            (eff > F.col("kafka_ts") + F.expr("INTERVAL 60 SECONDS"), "FUTURE_EFFECTIVE_TIME"),
            (is_val & (F.col("f.value").isNull() | (F.col("f.value") <= 0) | (F.col("f.value") > 100000)), "BAD_VALUE"),
        ).alias("errors"))
    return out


def envelope(prices: DataFrame, facts: DataFrame) -> DataFrame:
    """One stream for the alerting sink (one query, facts handled first in each batch)."""
    p = prices.select(F.lit("price").alias("record_type"), *[F.col(c) for c in PRICE_COLS])
    f = facts.select(F.lit("fact").alias("record_type"), *[F.col(c) for c in FACT_COLS])
    return p.unionByName(f, allowMissingColumns=True)
