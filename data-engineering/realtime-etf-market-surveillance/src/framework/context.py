"""Slow-moving context features per ETF, computed from a bounded read of Silver prices.

The hot path reads these from Lakebase (etf.etf_context_features); the publish_context job computes them here and
upserts them every few minutes. The window is the 30 minutes up to the LATEST price that has arrived (not wall-clock
time), so a stalled feed keeps the last known context instead of an empty window.

  vol_30m_bps   standard deviation of per-minute mid returns (bps) over the window
  volume_ratio  traded volume in the last 5 minutes vs the 30-minute average per 5 minutes
  as_of         the window end (latest price arrival)
"""
from datetime import timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from framework.config import INDEX_ID

WINDOW = timedelta(minutes=30)
RECENT = timedelta(minutes=5)


def window_end(prices: DataFrame, lookback=timedelta(hours=2)):
    """Latest price arrival, found in a bounded recent range first (falls back to the whole table when it's empty)."""
    recent = prices.filter(F.col("kafka_ts") >= F.current_timestamp() - F.expr(f"INTERVAL {int(lookback.total_seconds())} SECONDS"))
    end = recent.agg(F.max("kafka_ts")).first()[0]
    return end if end is not None else prices.agg(F.max("kafka_ts")).first()[0]


def context_features(prices: DataFrame, end) -> DataFrame:
    """Per-ETF context over (end - 30 min, end]. `prices` = Silver prices; only that window is read."""
    w = prices.filter((F.col("etf_id") != INDEX_ID) & (F.col("kafka_ts") > F.lit(end - WINDOW))
                      & (F.col("kafka_ts") <= F.lit(end)))
    q = (w.filter("msg_type = 'QUOTE'").withColumn("minute", F.date_trunc("minute", "event_time"))
         .groupBy("etf_id", "minute").agg(F.max_by((F.col("bid") + F.col("ask")) / 2, "event_time").alias("mid")))
    r = q.withColumn("ret_bps", F.log(F.col("mid") / F.lag("mid").over(Window.partitionBy("etf_id").orderBy("minute"))) * 1e4)
    vol = r.groupBy("etf_id").agg(F.stddev("ret_bps").alias("vol_30m_bps"))
    volu = (w.filter("msg_type = 'TRADE'").groupBy("etf_id").agg(
        F.sum(F.when(F.col("kafka_ts") > F.lit(end - RECENT), F.col("trade_size")).otherwise(0)).alias("v5"),
        F.sum("trade_size").alias("v30")))
    return (vol.join(volu, "etf_id", "left")
            .select("etf_id", "vol_30m_bps", (F.col("v5") / F.greatest(F.col("v30") / 6.0, F.lit(1.0))).alias("volume_ratio"),
                    F.lit(end).cast("timestamp").alias("as_of")))
