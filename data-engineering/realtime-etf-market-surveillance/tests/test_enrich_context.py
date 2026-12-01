"""Local Spark tests for framework.enrich (as known vs corrected) and framework.context (bounded context features).
Run: python3 -m pytest tests/  (needs pyspark and a local Java; skipped otherwise)."""
from datetime import datetime, timedelta

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from framework.context import context_features  # noqa: E402
from framework.enrich import enriched, enriched_silver  # noqa: E402

T0 = datetime(2026, 1, 5, 15, 0, 0)


def t(s):
    return T0 + timedelta(seconds=s)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("etf-tests").config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


PRICE_SCHEMA = ("event_id string, etf_id string, venue string, msg_type string, bid double, ask double, "
                "trade_price double, trade_size double, event_time timestamp, kafka_ts timestamp, kafka_partition int, "
                "kafka_offset long")
FACT_SCHEMA = ("etf_id string, fact_type string, value double, fact_event_id string, kafka_ts timestamp, "
               "kafka_partition int, kafka_offset long, __START_AT timestamp, __END_AT timestamp, "
               "__SYSTEM_START_AT timestamp, __SYSTEM_END_AT timestamp")


def facts_df(spark):
    # iNAV v1 effective 0 s = 100.0, wrong; restated at 30 s (arrives 30 s) to 101.0; iNAV v2 effective 60 s = 102.0
    rows = [
        ("E1", "INAV", 100.0, "f1", t(1), 0, 1, t(0), t(60), t(1), t(30)),     # bad value, believed until 30 s
        ("E1", "INAV", 101.0, "f1r", t(30), 0, 2, t(0), t(60), t(30), None),   # restatement, current belief
        ("E1", "INAV", 102.0, "f2", t(61), 0, 3, t(60), None, t(61), None),    # next version
        ("E1", "CA", 1.0, "ca", t(-86400), 0, 0, t(-86400), None, t(-86400), None),  # long-lived corporate action
    ]
    return spark.createDataFrame(rows, FACT_SCHEMA)


def prices_df(spark):
    rows = [("p10", "E1", "XNAS", "QUOTE", 99.9, 100.1, None, None, t(10), t(10), 0, 10),   # before the restatement
            ("p40", "E1", "XNAS", "QUOTE", 100.9, 101.1, None, None, t(40), t(40), 0, 11),  # after it
            ("p70", "E1", "XNAS", "QUOTE", 101.9, 102.1, None, None, t(70), t(70), 0, 12)]
    return spark.createDataFrame(rows, PRICE_SCHEMA)


def test_enriched_as_known_vs_corrected(spark):
    k = {r.event_id: r for r in enriched(prices_df(spark), facts_df(spark), as_known=True).collect()}
    c = {r.event_id: r for r in enriched(prices_df(spark), facts_df(spark), as_known=False).collect()}
    assert k["p10"].inav_value == 100.0 and c["p10"].inav_value == 101.0     # as known: the bad value; now: restated
    assert k["p40"].inav_value == 101.0 and c["p40"].inav_value == 101.0
    assert k["p70"].inav_value == 102.0 and c["p70"].inav_value == 102.0
    assert all(r.ca_value == 1.0 for r in list(k.values()) + list(c.values()))  # the old CA still applies


def test_enriched_passes_landing_time_through(spark):
    p = prices_df(spark).withColumn("_ingested_at", F.lit(t(500)))
    out = enriched(p, facts_df(spark), as_known=True)
    assert "_ingested_at" in out.columns and out.filter(F.col("_ingested_at") == F.lit(t(500))).count() == 3
    assert "_ingested_at" not in enriched(prices_df(spark), facts_df(spark), True).columns   # optional column


def test_enriched_silver_bounded_keeps_long_lived_facts(spark, tmp_path):
    prices_df(spark).createOrReplaceTempView("silver_etf_prices")
    facts_df(spark).createOrReplaceTempView("silver_etf_facts")

    class _S:                                   # spark.read.table(f"{ns}.x") -> temp view x
        read = type("R", (), {"table": staticmethod(lambda n: spark.table(n.split(".")[-1]))})()

    rows = {r.event_id: r for r in enriched_silver(_S, "cat.sch", ["E1"], t(35), t(80), as_known=True).collect()}
    assert set(rows) == {"p40", "p70"}                                        # bounded to [lo, hi]
    assert rows["p40"].ca_value == 1.0                                        # a CA from a day earlier is kept
    full = {r.event_id: r.inav_value for r in enriched(prices_df(spark), facts_df(spark), True).collect()}
    assert all(rows[e].inav_value == full[e] for e in rows)                   # same answer as the unbounded join


def test_context_features_match_the_mv_definition(spark):
    rows = []
    for i in range(0, 40 * 60, 20):                         # 40 minutes of quotes and trades for two ETFs
        for e, base in (("E1", 100.0), ("E2", 50.0)):
            mid = base * (1 + 0.0005 * ((i // 60) % 7 - 3))
            rows.append((f"q{e}{i}", e, "XNAS", "QUOTE", mid - 0.01, mid + 0.01, None, None, t(i), t(i), 0, i))
            rows.append((f"t{e}{i}", e, "XNAS", "TRADE", None, None, mid, float(100 + i % 300), t(i), t(i), 0, i))
    rows.append(("idx", "IDX", None, "INDEX", None, None, None, None, t(10), t(10), 0, 1))
    p = spark.createDataFrame(rows, PRICE_SCHEMA)
    end = p.agg(F.max("kafka_ts")).first()[0]
    new = {r.etf_id: r for r in context_features(p, end).collect()}

    # the original materialized-view definition, verbatim
    q0 = p.filter(F.col("etf_id") != "IDX")
    e0 = q0.agg(F.max("kafka_ts").alias("end"))
    w = q0.crossJoin(e0).filter(F.col("kafka_ts") > F.col("end") - F.expr("INTERVAL 30 MINUTES"))
    q = (w.filter("msg_type = 'QUOTE'").withColumn("minute", F.date_trunc("minute", "event_time"))
         .groupBy("etf_id", "minute").agg(F.max_by((F.col("bid") + F.col("ask")) / 2, "event_time").alias("mid")))
    r = q.withColumn("ret_bps", (F.log(F.col("mid") / F.lag("mid").over(Window.partitionBy("etf_id").orderBy("minute")))) * 1e4)
    vol = r.groupBy("etf_id").agg(F.stddev("ret_bps").alias("vol_30m_bps"))
    tr = w.filter("msg_type = 'TRADE'")
    volu = tr.groupBy("etf_id").agg(
        F.sum(F.when(F.col("kafka_ts") > F.col("end") - F.expr("INTERVAL 5 MINUTES"), F.col("trade_size")).otherwise(0)).alias("v5"),
        F.sum("trade_size").alias("v30"))
    old = {x.etf_id: x for x in vol.join(volu, "etf_id", "left").crossJoin(e0).select(
        "etf_id", "vol_30m_bps", (F.col("v5") / F.greatest(F.col("v30") / 6.0, F.lit(1.0))).alias("volume_ratio"),
        F.col("end").alias("as_of")).collect()}
    assert set(new) == set(old) == {"E1", "E2"}
    for e in old:
        assert new[e].vol_30m_bps == pytest.approx(old[e].vol_30m_bps)
        assert new[e].volume_ratio == pytest.approx(old[e].volume_ratio)
        assert new[e].as_of == old[e].as_of
