"""Corrections impact (read-only; publishes nothing).

For one session window, recompute every decision twice with the hot path's own code (features, model, rules):
  as known   facts from bitemporal Silver, as known when each price arrived (fact arrival <= price arrival)
  corrected  facts from bitemporal Silver, current beliefs (restatements and late facts applied)
Then:
  reproducibility  as-known alert IDs vs the alerts the hot path actually raised (gold_alert_history)
  impact           per alert: unchanged / would_update / would_retract / would_raise, with the reason
                   (RESTATEMENT, LATE_FACT, or DOWNSTREAM_STATE when only rolling state carried the change)
Writes <ns>.etf_corrections_impact (overwrite) and appends a summary to <ns>.etf_reproducibility.
"""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

def _code_root():
    for x in sys.argv:
        if x.startswith("--code_root="):
            return x.split("=", 1)[1]
    return str(Path(__file__).resolve().parents[1])


sys.path.insert(0, _code_root())

import pandas as pd  # noqa: E402
import psycopg  # noqa: E402
from databricks.sdk import WorkspaceClient  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from framework.asof import Fact  # noqa: E402
from framework.config import INDEX_ID  # noqa: E402
from framework.decision import Rules, group  # noqa: E402
from framework.engine_run import evaluate  # noqa: E402
from framework.enrich import enriched_silver  # noqa: E402
from framework.features import FeatureEngine  # noqa: E402
from framework.reconcile_core import chunked_score  # noqa: E402
from framework.scoring import Scorer  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--from_ts", default="")
ap.add_argument("--to_ts", default="")
ap.add_argument("--ns", required=True)
ap.add_argument("--model_name", required=True)
ap.add_argument("--serving_endpoint", required=True)
ap.add_argument("--lakebase_endpoint", required=True)
ap.add_argument("--lakebase_database", default="databricks_postgres")
ap.add_argument("--code_root", default="")
a = ap.parse_args()
spark = SparkSession.builder.getOrCreate()
ns = a.ns

# ---------------------------------------------------------------- window = the latest producer session by default
if a.from_ts and a.to_ts:
    t0, t1 = pd.Timestamp(a.from_ts, tz="UTC"), pd.Timestamp(a.to_ts, tz="UTC")
else:
    r = spark.sql(f"SELECT run_id, min(started_at) s, max(ended_at) e FROM {ns}.etf_producer_stats "
                  f"GROUP BY run_id ORDER BY s DESC LIMIT 1").first()
    t0, t1 = pd.Timestamp(r["s"], tz="UTC"), pd.Timestamp(r["e"], tz="UTC") + pd.Timedelta(minutes=2)
print(f"window {t0} .. {t1}")


def in_window(df, col="kafka_ts"):
    return df.filter((F.col(col) >= F.lit(t0.to_pydatetime())) & (F.col(col) <= F.lit(t1.to_pydatetime())))


ms = lambda ts: None if ts is None or pd.isna(ts) else int(pd.Timestamp(ts).timestamp() * 1000)  # noqa: E731

lo_, hi_ = t0.to_pydatetime(), t1.to_pydatetime()
known = enriched_silver(spark, ns, None, lo_, hi_, as_known=True).toPandas()     # read from Silver, not Gold
corr = enriched_silver(spark, ns, None, lo_, hi_, as_known=False).toPandas()
idx = in_window(spark.read.table(f"{ns}.silver_etf_prices").filter(F.col("etf_id") == INDEX_ID)).toPandas()
inf = in_window(spark.read.table(f"{ns}.etf_inference_log")).select(
    "event_id", "vol_30m_bps", "volume_ratio", "model_version", "rules_version").toPandas()
hot = in_window(spark.read.table(f"{ns}.gold_alert_history").filter(F.col("replay_type").isNull()), "trigger_kafka_ts") \
    .groupBy("alert_id").agg(F.min("priority").alias("priority"),
                             F.max(F.when(F.col("event_type") == "raised", 1).otherwise(0)).alias("raised")).toPandas()
print(f"prices {len(known)} index {len(idx)} inference {len(inf)} hot alerts {len(hot)}")


def facts_of(df):
    out = {}
    for r in df.itertuples(index=False):
        d = {}
        for ft in ("inav", "nav", "ca"):
            eff = getattr(r, f"{ft}_effective_time")
            if eff is None or pd.isna(eff):
                d[ft.upper()] = None
                continue
            d[ft.upper()] = Fact(ft.upper(), ms(eff), ms(getattr(r, f"{ft}_arrival_time")),
                                 int(getattr(r, f"{ft}_kafka_partition")), int(getattr(r, f"{ft}_kafka_offset")),
                                 None if pd.isna(getattr(r, f"{ft}_value")) else float(getattr(r, f"{ft}_value")))
            d[ft.upper() + "_id"] = getattr(r, f"{ft}_fact_event_id")
        out[r.event_id] = d
    return out


F_known, F_corr = facts_of(known), facts_of(corr)


def to_events(df):
    ev = []
    for r in df.itertuples(index=False):
        ev.append({"event_id": r.event_id, "etf_id": r.etf_id, "venue": r.venue, "msg_type": r.msg_type,
                   "bid": None if pd.isna(r.bid) else float(r.bid), "ask": None if pd.isna(r.ask) else float(r.ask),
                   "trade_price": None if pd.isna(r.trade_price) else float(r.trade_price),
                   "event_ms": ms(r.event_time), "kafka_ms": ms(r.kafka_ts), "partition": int(r.kafka_partition),
                   "offset": int(r.kafka_offset)})
    return ev


events = to_events(known) + to_events(idx)
events.sort(key=lambda e: (e["kafka_ms"], e["partition"], e["offset"]))
ctx_by_event = {r.event_id: {"vol_30m_bps": None if pd.isna(r.vol_30m_bps) else r.vol_30m_bps,
                             "volume_ratio": None if pd.isna(r.volume_ratio) else r.volume_ratio}
                for r in inf.itertuples(index=False)}
model_version = inf["model_version"].mode().iat[0] if len(inf) else None
rules_version = int(inf["rules_version"].mode().iat[0]) if len(inf) else 1

# ---------------------------------------------------------------- the hot path's model (Model Serving) + rules
scorer = Scorer(a.model_name, a.serving_endpoint, timeout_s=60)
if model_version and scorer.model_version != model_version:
    raise SystemExit(f"endpoint serves {scorer.model_version}; the session was scored with {model_version}")
w = WorkspaceClient()
host = w.postgres.get_endpoint(name=a.lakebase_endpoint).status.hosts.host
tok = w.postgres.generate_database_credential(endpoint=a.lakebase_endpoint).token
with psycopg.connect(host=host, dbname=a.lakebase_database, user=w.current_user.me().user_name, password=tok,
                     sslmode="require") as c:
    cur = c.execute("SELECT version, rule, param, value FROM etf_ops.etf_rules_config WHERE version = %s",
                    (rules_version,))
    cols = [d.name for d in cur.description]
    rules = Rules([dict(zip(cols, x)) for x in cur.fetchall()])
master = {r["etf_id"]: r.asDict() for r in spark.read.table(f"{ns}.etf_master").collect()}


score = chunked_score(scorer)


def run(facts_map):
    eng = FeatureEngine(master, stale_max_age_s=rules["STALE_QUOTE", "max_age_s"])
    override = lambda ev: facts_map.get(ev["event_id"], {})  # noqa: E731
    ctx = lambda ev: ctx_by_event.get(ev["event_id"])        # noqa: E731
    rows, cands, _ = evaluate(eng, events, {}, ctx, score, rules, facts_override=override)
    return group([(r, c) for r, c in cands if c], rules["SUPPRESSION", "bucket_minutes"])


A, B = run(F_known), run(F_corr)
print(f"as-known alerts {len(A)}  corrected alerts {len(B)}")

# ---------------------------------------------------------------- reasons: which events saw different facts
bucket_ms = int(rules["SUPPRESSION", "bucket_minutes"] * 60_000)
reason_by_bucket: dict = {}
ev_meta = {e["event_id"]: e for e in events}
for eid, k in F_known.items():
    c = F_corr.get(eid, {})
    rs = set()
    for ft in ("INAV", "NAV"):
        fk, fc = k.get(ft), c.get(ft)
        if fk == fc:
            continue
        if fk is not None and fc is not None and fk.eff_ms == fc.eff_ms:
            rs.add("RESTATEMENT")
        else:
            rs.add("LATE_FACT")
    if rs:
        e = ev_meta[eid]
        key = (e["etf_id"], e["event_ms"] - e["event_ms"] % bucket_ms)
        reason_by_bucket.setdefault(key, set()).update(rs)
n_changed_events = sum(1 for eid in F_known if F_known[eid] != F_corr.get(eid, {}))


def iso(ms_):
    return datetime.fromtimestamp(ms_ / 1000, tz=timezone.utc)


hot_ids = set(hot.loc[hot["raised"] == 1, "alert_id"])
rows = []
for aid in sorted(set(A) | set(B)):
    ga, gb = A.get(aid), B.get(aid)
    g = ga or gb
    if ga and gb:
        cls = "unchanged" if ga["priority"] == gb["priority"] else "would_update"
    elif ga:
        cls = "would_retract"
    else:
        cls = "would_raise"
    rs = reason_by_bucket.get((g["etf_id"], g["bucket_start_ms"]), set())
    reason = ",".join(sorted(rs)) if rs else ("DOWNSTREAM_STATE" if cls != "unchanged" else None)
    ra, rb = (ga or {}).get("rep"), (gb or {}).get("rep")
    rows.append({
        "alert_id": aid, "etf_id": g["etf_id"], "alert_type": g["alert_type"], "venue": g["venue"],
        "bucket_start": iso(g["bucket_start_ms"]), "classification": cls, "reason": reason,
        "as_known_priority": ga["priority"] if ga else None, "corrected_priority": gb["priority"] if gb else None,
        "as_known_premium_bps": ra["premium_bps"] if ra else None,
        "corrected_premium_bps": rb["premium_bps"] if rb else None,
        "as_known_inav": (ra["inav"].value if ra and ra.get("inav") else None),
        "corrected_inav": (rb["inav"].value if rb and rb.get("inav") else None),
        "as_known_reasons": " | ".join(ga["cand"]["reasons"]) if ga else None,
        "corrected_reasons": " | ".join(gb["cand"]["reasons"]) if gb else None,
        "raised_by_hot_path": aid in hot_ids, "window_start": t0.to_pydatetime(), "window_end": t1.to_pydatetime(),
    })
out = pd.DataFrame(rows)
spark.createDataFrame(out).write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{ns}.etf_corrections_impact")

a_ids = set(A)
summary = pd.DataFrame([{
    "run_at": datetime.now(timezone.utc), "window_start": t0.to_pydatetime(), "window_end": t1.to_pydatetime(),
    "hot_raised": len(hot_ids), "recomputed_as_known": len(a_ids), "matched": len(a_ids & hot_ids),
    "only_hot": len(hot_ids - a_ids), "only_recompute": len(a_ids - hot_ids),
    "price_events": len(known), "events_with_changed_facts": n_changed_events,
    "would_retract": int((out["classification"] == "would_retract").sum()) if len(out) else 0,
    "would_raise": int((out["classification"] == "would_raise").sum()) if len(out) else 0,
    "would_update": int((out["classification"] == "would_update").sum()) if len(out) else 0,
    "model_version": model_version, "rules_version": rules_version}])
spark.createDataFrame(summary).write.mode("append").option("mergeSchema", "true").saveAsTable(f"{ns}.etf_reproducibility")
print(summary.T.to_string())
print(out.groupby(["classification", "reason"], dropna=False).size().to_string() if len(out) else "no alerts")
print(json.dumps({"task": "corrections_impact", **{k: (v if not hasattr(v, "isoformat") else v.isoformat()) for k, v in summary.iloc[0].to_dict().items()}}, default=str))
