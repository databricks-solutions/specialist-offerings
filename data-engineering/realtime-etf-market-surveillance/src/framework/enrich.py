"""Prices joined to the bitemporal facts (iNAV, NAV, corporate actions): one definition, two uses.

  as known   the facts believed when each price ARRIVED: business-valid at the price's event time, and believed at the
             price's Kafka arrival time (fact arrival <= price arrival). This is what the hot path used.
  corrected  the facts believed NOW: business-valid at the price's event time, current system version
             (restatements and late facts applied).

`enriched` is used unbounded by the etf_gold pipeline (gold_enriched_events, gold_enriched_events_corrected) and
bounded by the reconcile job through `enriched_silver`, which reads Silver directly so corrections never wait for a
Gold refresh.
"""
from datetime import timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from framework.config import INDEX_ID

FACT_TYPES_JOINED = ("INAV", "NAV", "CA")
PRICE_COLS = ("event_id", "etf_id", "venue", "msg_type", "bid", "ask", "trade_price", "trade_size", "event_time",
              "kafka_ts", "kafka_partition", "kafka_offset")


def enriched(prices: DataFrame, facts: DataFrame, as_known: bool) -> DataFrame:
    """One row per price with the iNAV, NAV and CA versions that applied to it (as known, or as corrected)."""
    p = prices.alias("p")
    out = p
    for ft in FACT_TYPES_JOINED:
        x = facts.filter(F.col("fact_type") == ft).alias(ft)
        cond = ((F.col(f"{ft}.etf_id") == F.col("p.etf_id")) & (F.col(f"{ft}.__START_AT") <= F.col("p.event_time"))
                & (F.col(f"{ft}.__END_AT").isNull() | (F.col(f"{ft}.__END_AT") > F.col("p.event_time"))))
        if as_known:   # what we knew when the price arrived: fact arrival <= price arrival (Kafka timestamps)
            cond = cond & (F.col(f"{ft}.__SYSTEM_START_AT") <= F.col("p.kafka_ts")) & (
                F.col(f"{ft}.__SYSTEM_END_AT").isNull() | (F.col(f"{ft}.__SYSTEM_END_AT") > F.col("p.kafka_ts")))
        else:          # current beliefs
            cond = cond & F.col(f"{ft}.__SYSTEM_END_AT").isNull()
        out = out.join(x, cond, "left")
    cols = [F.col(f"p.{c}") for c in (*PRICE_COLS, *[c for c in ("_ingested_at",) if c in prices.columns])]
    for ft in FACT_TYPES_JOINED:
        lo = ft.lower()
        cols += [F.col(f"{ft}.value").alias(f"{lo}_value"), F.col(f"{ft}.__START_AT").alias(f"{lo}_effective_time"),
                 F.col(f"{ft}.kafka_ts").alias(f"{lo}_arrival_time"),          # the fact's own arrival
                 F.col(f"{ft}.__SYSTEM_START_AT").alias(f"{lo}_believed_since"),  # version row start
                 F.col(f"{ft}.fact_event_id").alias(f"{lo}_fact_event_id"),
                 F.col(f"{ft}.kafka_partition").alias(f"{lo}_kafka_partition"),
                 F.col(f"{ft}.kafka_offset").alias(f"{lo}_kafka_offset")]
    return out.select(*cols)


def enriched_silver(spark, ns: str, etfs, lo, hi, as_known: bool, event_slack=timedelta(hours=1)) -> DataFrame:
    """`enriched` over Silver, bounded to the given ETFs (None = all) and to prices that arrived in [lo, hi].

    Facts are bounded by business validity, not by start time, so a long-lived fact (e.g. a corporate action) that is
    still in effect is kept: a fact can apply to a price in the range only if it is open-ended or ends after the
    earliest event time in the range (lo minus `event_slack`, which covers prices whose event time is earlier than their
    arrival).
    """
    prices = (spark.read.table(f"{ns}.silver_etf_prices")
              .filter((F.col("etf_id") != INDEX_ID) & (F.col("kafka_ts") >= F.lit(lo)) & (F.col("kafka_ts") <= F.lit(hi))))
    facts = (spark.read.table(f"{ns}.silver_etf_facts")
             .filter(F.col("__END_AT").isNull() | (F.col("__END_AT") > F.lit(lo - event_slack))))
    if etfs is not None:                      # None = every ETF
        prices, facts = prices.filter(F.col("etf_id").isin(list(etfs))), facts.filter(F.col("etf_id").isin(list(etfs)))
    return enriched(prices, facts, as_known)
