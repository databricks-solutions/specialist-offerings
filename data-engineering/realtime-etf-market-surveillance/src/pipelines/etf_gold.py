"""etf_gold: the price/fact enrichment Gold tables, refreshed on a schedule (not on the alerting or corrections path).

  gold_enriched_events            every price joined to the iNAV / NAV / CA versions believed when it ARRIVED
                                  (what the hot path used)
  gold_enriched_events_corrected  every price joined to the versions believed NOW (restatements and late facts
                                  applied)

Both read etf_history's Silver tables (silver_etf_prices, bitemporal silver_etf_facts) by full name and are
Iceberg-readable. Nothing that raises or corrects alerts reads them: the reconcile job joins Silver directly
(framework.enrich.enriched_silver), so these tables refresh on their own schedule (job etf_gold_refresh, default
every 30 minutes) for analytics, Iceberg readers, audits and the correctness report.

Both are REPLACE WHERE tables: each refresh replaces only the rows whose price LANDED (Silver's _ingested_at, the
time etf_hot wrote it to Bronze) within a rolling window, and leaves older rows untouched (incrementally within the
window when the cost model favors it, otherwise by recomputing the window), so a refresh costs at most one window
however much history the table holds. Using landing time rather than the Kafka timestamp means prices that land late
(after a Kafka or pipeline outage) are still picked up by the next refresh.
  as known   window etf.gold_known_window_min (default 120): a price's as-known enrichment can only change while the
             facts that arrived before it may still be landing in Silver (minutes); after that the row is final.
  corrected  window etf.gold_corrected_window_min (default 2880): covers the reconcile horizon (REPLAY_HORIZON_H,
             24 h) with margin. Corrections to older data are a retrospective review; backfill a range with a
             one-time predicate override (docs/OPERATIONS.md).
If etf_gold itself doesn't run for longer than a window, src/jobs/gold_refresh.py (the refresh job) catches up with
a one-time override from each table's last landed price. pipelines.reset.allowed is false on both, because a full
refresh would keep only the rows inside the window.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from framework.config import ICEBERG_PROPS, INDEX_ID
from framework.enrich import enriched

NS = spark.conf.get("etf.namespace")                     # catalog.schema of etf_history's Silver tables
KNOWN_MIN = int(spark.conf.get("etf.gold_known_window_min", "120"))
CORRECTED_MIN = int(spark.conf.get("etf.gold_corrected_window_min", "2880"))
PROPS = {**ICEBERG_PROPS, "pipelines.reset.allowed": "false"}


def _window(minutes: int):
    """Rows whose price landed in the last `minutes` (_ingested_at is a base column of Silver, so it is pushed down)."""
    return F.col("_ingested_at") >= F.current_timestamp() - F.expr(f"INTERVAL {minutes} MINUTES")


def _prices():
    return spark.read.table(f"{NS}.silver_etf_prices").filter(F.col("etf_id") != INDEX_ID)


def _facts():
    return spark.read.table(f"{NS}.silver_etf_facts")


@dp.table(name="gold_enriched_events", table_properties=PROPS, cluster_by=["etf_id"], replace_where=_window(KNOWN_MIN),
          comment="Prices joined to facts AS KNOWN when each price arrived (fact arrival <= price arrival).")
def gold_enriched_events():
    return enriched(_prices(), _facts(), as_known=True)


@dp.table(name="gold_enriched_events_corrected", table_properties=PROPS, cluster_by=["etf_id"],
          replace_where=_window(CORRECTED_MIN),
          comment="Prices joined to facts as currently believed (restatements and late facts applied).")
def gold_enriched_events_corrected():
    return enriched(_prices(), _facts(), as_known=False)
