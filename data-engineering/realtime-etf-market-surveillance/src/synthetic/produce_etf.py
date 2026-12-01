"""Synthetic ETF feed -> Event Hubs (Kafka endpoint): etf-prices (quotes, trades, index ticks) and etf-facts.

~200 price events/s steady with periodic bursts, iNAV every 15 s, NAV every 5 min, injected market anomalies,
bad iNAV + restatement, late-ingested iNAV, and a small share of invalid records (DLQ).
Ground truth goes to Delta: <ns>.etf_injected_anomalies, <ns>.etf_injected_fact_faults, <ns>.etf_producer_stats.
"""
import argparse
import json
import random
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

from pathlib import Path

def _code_root():
    for x in sys.argv:
        if x.startswith("--code_root="):
            return x.split("=", 1)[1]
    return str(Path(__file__).resolve().parents[1])


sys.path.insert(0, _code_root())

from confluent_kafka import Producer  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from synthetic.simulator import Market, Scenario, now_utc  # noqa: E402

INVALID_RATE = 0.003


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration_min", type=float, default=30)
    ap.add_argument("--burst_multiplier", type=float, default=4)
    ap.add_argument("--burst_secs", type=float, default=60)
    ap.add_argument("--burst_every_secs", type=float, default=600)
    ap.add_argument("--n_etfs", type=int, default=50)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--secret_scope", required=True)
    ap.add_argument("--bootstrap", required=True)
    ap.add_argument("--namespace", required=True)
    ap.add_argument("--code_root", default="")
    a = ap.parse_args()

    spark = SparkSession.builder.getOrCreate()
    from databricks.sdk.runtime import dbutils
    conn = dbutils.secrets.get(a.secret_scope, "eh-etf-producer")
    p = Producer({"bootstrap.servers": a.bootstrap, "security.protocol": "SASL_SSL", "sasl.mechanism": "PLAIN",
                  "sasl.username": "$ConnectionString", "sasl.password": conn, "acks": "all", "linger.ms": 5,
                  "socket.keepalive.enable": True, "metadata.max.age.ms": 180000, "request.timeout.ms": 30000,
                  "queue.buffering.max.messages": 200000})
    run_id = uuid.uuid4().hex[:8]
    seed = a.seed or int(time.time())
    start = now_utc()
    burst0 = start + timedelta(seconds=120)          # first burst after 2 min

    def rate_mult(t):
        el = (t - burst0).total_seconds()
        return a.burst_multiplier if el >= 0 and (el % a.burst_every_secs) < a.burst_secs else 1.0

    sc = Scenario(Market(a.n_etfs, seed=seed), start, inject=True, rate_mult=rate_mult)
    rnd = random.Random(seed)
    stats, errs = Counter(), Counter()

    def cb(err, _m):
        if err:
            errs[str(err)] += 1

    def corrupt(topic, payload):
        r = rnd.random()
        if r < 0.4:
            return "{not json " + json.dumps(payload)[:40], "MALFORMED_JSON"
        bad = dict(payload)
        if topic == "etf-prices":
            # index ticks have no venue (the validator ignores it), so a bad venue would not make them invalid: blank a
            # required field instead. Same random draw, so the planted market is unchanged.
            if r < 0.7 or payload.get("msg_type") == "INDEX":
                bad["etf_id"] = None
                return json.dumps(bad), "MISSING_FIELD"
            bad["venue"] = "XXXX"
            return json.dumps(bad), "UNKNOWN_VENUE"
        bad["value"] = -1.0 if bad.get("fact_type") in ("INAV", "NAV") else bad.get("value")
        bad["fact_type"] = bad.get("fact_type") if bad.get("fact_type") in ("INAV", "NAV") else "BOGUS"
        return json.dumps(bad), "BAD_VALUE_OR_TYPE"

    end = start + timedelta(minutes=a.duration_min)
    dt = 0.05
    while True:
        wall = now_utc()
        if wall >= end and not sc.queue:
            break
        while sc.t < wall and sc.t < end:
            sc.step(dt)
        for item in sc.due(wall):
            if rnd.random() < INVALID_RATE:
                val, code = corrupt(item.topic, item.payload)
                stats[f"{item.topic}:invalid:{code}"] += 1
            else:
                val = json.dumps(item.payload)
                stats[f"{item.topic}:valid:{item.payload.get('msg_type') or item.payload.get('fact_type')}"] += 1
            while True:
                try:
                    p.produce(item.topic, key=item.key, value=val, on_delivery=cb)
                    break
                except BufferError:
                    p.poll(0.05)
        p.poll(0)
        time.sleep(0.01)
    p.flush(60)

    ns = a.namespace
    anomalies = [{**x, "run_id": run_id} for x in sc.anomalies]
    faults = [{**x, "run_id": run_id} for x in sc.fact_faults]
    if anomalies:
        spark.createDataFrame(anomalies, "anomaly_id string, kind string, etf_id string, venue string, "
                              "start_time timestamp, end_time timestamp, magnitude double, event_id string, run_id string"
                              ).write.mode("append").saveAsTable(f"{ns}.etf_injected_anomalies")
    if faults:
        spark.createDataFrame(faults, "fault string, etf_id string, effective_time timestamp, fact_event_id string, "
                              "restated_by string, delay_s double, bad_value double, good_value double, run_id string"
                              ).write.mode("append").saveAsTable(f"{ns}.etf_injected_fact_faults")
    rows = [(run_id, start, now_utc(), k, int(v)) for k, v in stats.items()] + \
           [(run_id, start, now_utc(), f"delivery_error:{k}", int(v)) for k, v in errs.items()]
    spark.createDataFrame(rows, "run_id string, started_at timestamp, ended_at timestamp, category string, n long") \
        .write.mode("append").saveAsTable(f"{ns}.etf_producer_stats")
    print(f"run {run_id}: sent {sum(stats.values())} records, {len(anomalies)} anomalies, {len(faults)} fact faults,"
          f" delivery errors {sum(errs.values())}")
    for k, v in sorted(stats.items()):
        print(f"  {k}: {v}")
    print(json.dumps({"task": "produce", "run_id": run_id, "seed": seed, "started_at": start.isoformat(),
                      "records_sent": sum(stats.values()), "delivery_errors": sum(errs.values()),
                      "anomalies": dict(Counter(x["kind"] for x in anomalies)),
                      "fact_faults": dict(Counter(x["fault"] for x in faults)), "by_category": dict(sorted(stats.items()))}))


if __name__ == "__main__":
    main()
