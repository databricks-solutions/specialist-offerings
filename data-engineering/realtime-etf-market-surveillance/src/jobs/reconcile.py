"""etf_reconcile: labeled replay events for corrections and hot-path gaps.

Each pass (every --every_s for --duration_min, then a final pass) covers windows whose data is complete in Silver
(window end <= now - RECONCILE_COMPLETE_LAG_S) and that haven't been reconciled yet (etf_replay_runs):
  data_correction  restatement: a fact (ETF, fact type, effective time) with more than one version
                   ingestion_late: fact arrival - source publish time > INGESTION_LATE_TOLERANCE_S
                   window = [effective time, next version's effective time); prices in it are re-scored on the
                   corrected fact (current beliefs), everything else as known
  recovery         hot_path_gap: prices in Silver with no inference-log row (never evaluated); window = the alert
                   bucket; scored now, on current beliefs (a correction that has already arrived applies to them)
Prices and facts are read from Silver (framework.enrich.enriched_silver), not from Gold, bounded to the affected ETFs.
For each affected ETF the hot path's own code (features, Model Serving scoring, rules, suppression) is re-run from
RECONCILE_LOOKBACK_MIN before its earliest window (to warm rolling state, never before --since), once as known (A) and
once with the corrections and the gap prices on current beliefs (B); model and rule versions are those of the
original. --since bounds what is reconciled (default: now - REPLAY_HORIZON_H). Per alert in an affected window, against gold_alert_history (H):
  raised     B alerts and nothing was published
  updated    published, but the corrected priority differs
  retracted  published, and the corrected run no longer alerts (the original, and any action on it, stand)
  unchanged  nothing published, recorded in the manifest only
Events keep the original alert_id, carry a deterministic replay_id (event_id = alert_id:replay_id:1), the replay type
and reason, the original event and the old/new facts versions, and go through the Lakebase outbox
(pending -> published) to etf-alerts, so a rerun can at worst re-send an event with the same event_id.
One row per window goes to etf_replay_runs (Delta, MERGE on replay_id).
"""
import argparse
import json
import sys
import time
from datetime import datetime, timedelta, timezone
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
from psycopg.rows import dict_row  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from framework.config import (INDEX_ID, INGESTION_LATE_TOLERANCE_S, RECONCILE_COMPLETE_LAG_S,  # noqa: E402
                                  RECONCILE_LOOKBACK_MIN, REPLAY_HORIZON_H, TOPIC_ALERTS)
from framework.decision import Rules, payload  # noqa: E402
from framework.enrich import enriched_silver  # noqa: E402
from framework.publish import Publisher  # noqa: E402
from framework.reconcile_core import chunked_score, facts_of, ms, replay_id, run, to_events  # noqa: E402
from framework.scoring import Scorer  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--ns", required=True)
ap.add_argument("--model_name", required=True)
ap.add_argument("--serving_endpoint", required=True)
ap.add_argument("--lakebase_endpoint", required=True)
ap.add_argument("--lakebase_database", default="databricks_postgres")
ap.add_argument("--secret_scope", required=True)
ap.add_argument("--eh_bootstrap", required=True)
ap.add_argument("--duration_min", type=float, default=0)
ap.add_argument("--every_s", type=float, default=60)
ap.add_argument("--final_wait_s", type=float, default=RECONCILE_COMPLETE_LAG_S + 60)
ap.add_argument("--since", default="", help="ISO timestamp: reconcile data from here (default now - REPLAY_HORIZON_H)")
ap.add_argument("--lookback_min", type=float, default=RECONCILE_LOOKBACK_MIN,
                help="minutes of prices replayed before an ETF's earliest window to warm rolling state")
ap.add_argument("--recheck_unchanged", default="false",
                help="re-evaluate windows previously recorded with no change (e.g. after a freshness miss)")
ap.add_argument("--code_root", default="")
a = ap.parse_args()
spark = SparkSession.builder.getOrCreate()
ns = a.ns
BUCKET_MS = None      # set from the rules (SUPPRESSION.bucket_minutes)
FACTS_LOOKBACK = timedelta(days=2)
INSERT_OUTBOX = """
INSERT INTO etf.etf_alert_outbox (event_id, alert_id, event_seq, event_type, payload, trigger_kafka_ts, status, batch_id)
VALUES (%(event_id)s, %(alert_id)s, 1, %(event_type)s, %(payload)s, %(trigger)s, 'pending', NULL)
ON CONFLICT (event_id) DO NOTHING
"""
MANIFEST_SCHEMA = ("replay_id string, replay_type string, reason string, etf_id string, fact_type string, "
                   "window_start timestamp, window_end timestamp, trigger_arrival timestamp, fact_event_ids string, "
                   "n_gap_events long, input_cutoff timestamp, run_at timestamp, model_version string, "
                   "rules_version long, n_raised long, n_updated long, n_retracted long, n_unchanged long, "
                   "n_asknown_mismatch long")
MARK_PUBLISHED = """
UPDATE etf.etf_alert_outbox o SET status = 'published', published_at = v.ts
FROM (SELECT unnest(%(ids)s::text[]) AS id, unnest(%(ts)s::timestamptz[]) AS ts) v
WHERE o.event_id = v.id AND o.status = 'pending'
"""


def utc(ms_):
    return None if ms_ is None else datetime.fromtimestamp(ms_ / 1000, tz=timezone.utc)


def iso(ms_):
    d = utc(ms_)
    return None if d is None else d.isoformat()


def lakebase():
    w = WorkspaceClient()
    host = w.postgres.get_endpoint(name=a.lakebase_endpoint).status.hosts.host
    tok = w.postgres.generate_database_credential(endpoint=a.lakebase_endpoint).token
    return psycopg.connect(host=host, dbname=a.lakebase_database, user=w.current_user.me().user_name, password=tok,
                           sslmode="require", row_factory=dict_row)


def table_exists(name):
    return spark.catalog.tableExists(name)


# ---------------------------------------------------------------- candidate windows
def candidate_windows(since_ts, cutoff):
    # Bounded read: versions effective from FACTS_LOOKBACK before the range (a window needs its own versions and the
    # next effective time; for iNAV / NAV those are at most a trading day apart), or that arrived within it.
    lo_read = max(since_ts, cutoff - timedelta(hours=REPLAY_HORIZON_H)) - FACTS_LOOKBACK
    f = (spark.read.table(f"{ns}.silver_etf_facts")
         .filter((F.col("__START_AT") >= F.lit(lo_read)) | (F.col("kafka_ts") >= F.lit(since_ts)))
         .select("etf_id", "fact_type", F.col("__START_AT").alias("eff"), F.col("kafka_ts").alias("arr"),
                 "fact_event_id", "value", "source_publish_time", "restates", "kafka_partition", "kafka_offset")
         .dropDuplicates(["fact_event_id"]).toPandas())
    if f.empty:
        return []
    f["eff_ms"], f["arr_ms"] = f["eff"].map(ms), f["arr"].map(ms)
    f["pub_ms"] = f["source_publish_time"].map(ms)
    s_ms, c_ms = ms(since_ts), ms(cutoff)
    lo_ms = max(s_ms, c_ms - REPLAY_HORIZON_H * 3600 * 1000)
    # next distinct effective time per (ETF, fact type) closes each window
    nxt = {}
    for (etf, ft), g in f.groupby(["etf_id", "fact_type"]):
        effs = sorted(set(g["eff_ms"]))
        nxt.update({(etf, ft, e): effs[i + 1] if i + 1 < len(effs) else None for i, e in enumerate(effs)})
    out = []
    vv = f[f["fact_type"].isin(["INAV", "NAV"])]
    for (etf, ft, eff), g in vv.groupby(["etf_id", "fact_type", "eff_ms"]):
        we = nxt.get((etf, ft, eff))
        trig = int(g["arr_ms"].max())
        ids = sorted(g["fact_event_id"])
        complete = we is not None and we <= c_ms and trig <= c_ms and trig >= s_ms and we >= lo_ms
        if not complete:
            continue
        if len(ids) > 1:                                              # restatement
            out.append({"replay_type": "data_correction", "reason": "restatement", "etf_id": etf, "fact_type": ft,
                        "ws": int(eff), "we": int(we), "trigger_ms": trig, "fact_ids": ids,
                        "trigger_id": g.sort_values("arr_ms")["fact_event_id"].iat[-1],
                        "replay_id": replay_id("data_correction", "restatement", etf, ft, eff, *ids)})
        for r in g.itertuples(index=False):                           # our ingestion was late
            if r.pub_ms is not None and (r.arr_ms - r.pub_ms) / 1000.0 > INGESTION_LATE_TOLERANCE_S and len(ids) == 1:
                out.append({"replay_type": "data_correction", "reason": "ingestion_late", "etf_id": etf,
                            "fact_type": ft, "ws": int(eff), "we": int(we), "trigger_ms": int(r.arr_ms),
                            "fact_ids": ids, "trigger_id": r.fact_event_id, "replay_id": replay_id("data_correction", "ingestion_late", etf, ft, eff,
                                                                    *ids)})
    # hot-path gaps: prices in Silver that were never evaluated (no inference-log row)
    if table_exists(f"{ns}.etf_inference_log"):
        p = (spark.read.table(f"{ns}.silver_etf_prices")
             .filter((F.col("etf_id") != INDEX_ID) & (F.col("kafka_ts") >= F.lit(since_ts))
                     & (F.col("kafka_ts") <= F.lit(cutoff)))
             .select("event_id", "etf_id", "event_time", "kafka_ts"))
        inf = (spark.read.table(f"{ns}.etf_inference_log")          # inference rows carry the price's arrival time
               .filter((F.col("kafka_ts") >= F.lit(since_ts)) & (F.col("kafka_ts") <= F.lit(cutoff))).select("event_id"))
        gaps = p.join(inf, "event_id", "left_anti").toPandas()
        if gaps.empty:
            return out
        for (etf, b), g in gaps.assign(b=gaps["event_time"].map(ms).astype("int64") // BUCKET_MS * BUCKET_MS).groupby(["etf_id", "b"]):
            we = int(b) + BUCKET_MS
            if we > c_ms:
                continue
            out.append({"replay_type": "recovery", "reason": "hot_path_gap", "etf_id": etf, "fact_type": None,
                        "ws": int(b), "we": we, "trigger_ms": int(g["kafka_ts"].map(ms).max()),
                        "fact_ids": [], "gap_events": set(g["event_id"]), "n_gap_events": len(g),
                        "replay_id": replay_id("recovery", "hot_path_gap", etf, int(b))})
    return out


# ---------------------------------------------------------------- one pass
def fv(row):
    if not row:
        return None
    out = {}
    for ft in ("INAV", "NAV"):
        f = row.get(ft.lower())
        out[ft] = None if not f else {"effective_time": iso(f.eff_ms), "arrival_time": iso(f.arr_ms), "value": f.value}
    return out


def overlaps(g, w):
    lo, hi = min(w["ws"], w.get("aff_lo", w["ws"])), max(w["we"], w.get("aff_hi", w["we"]) + 1)
    return g["bucket_start_ms"] < hi and g["bucket_start_ms"] + BUCKET_MS > lo


def reconcile_once(scorer, publisher):
    global BUCKET_MS
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(seconds=RECONCILE_COMPLETE_LAG_S)
    since_ts = (pd.Timestamp(a.since).to_pydatetime() if a.since
                     else now - timedelta(hours=REPLAY_HORIZON_H))   # earliest data reconciled
    inf_all = (spark.read.table(f"{ns}.etf_inference_log")
               .filter(F.col("kafka_ts") >= F.lit(since_ts))
               .select("event_id", "etf_id", "kafka_ts", "vol_30m_bps", "volume_ratio", "model_version", "rules_version")
               .toPandas()) if table_exists(f"{ns}.etf_inference_log") else pd.DataFrame()
    if inf_all.empty:
        print("no inference rows yet")
        return
    model_version = inf_all["model_version"].mode().iat[0]
    rules_version = int(inf_all["rules_version"].mode().iat[0])
    with lakebase() as c:
        rules = Rules(c.execute("SELECT version, rule, param, value FROM etf_ops.etf_rules_config WHERE version = %s",
                                (rules_version,)).fetchall())
    BUCKET_MS = int(rules["SUPPRESSION", "bucket_minutes"] * 60_000)

    done = set()
    if table_exists(f"{ns}.etf_replay_runs"):
        rr = spark.read.table(f"{ns}.etf_replay_runs")
        if a.recheck_unchanged.lower() == "true":
            rr = rr.filter("n_raised + n_updated + n_retracted > 0")
        done = {r[0] for r in rr.select("replay_id").collect()}
    windows = [w for w in candidate_windows(since_ts, cutoff) if w["replay_id"] not in done]
    print(f"{now:%H:%M:%S} cutoff {cutoff:%H:%M:%S}: {len(windows)} new windows "
          f"({sum(w['replay_type'] == 'recovery' for w in windows)} recovery)")
    if not windows:
        return
    if scorer.model_version != model_version:
        print(f"endpoint serves {scorer.model_version}, originals used {model_version}: skipping (logic must be constant)")
        return

    hist = (spark.read.table(f"{ns}.gold_alert_history")
            .filter(F.col("trigger_kafka_ts") >= F.lit(since_ts)).toPandas())
    hot = hist[hist["replay_type"].isna()]
    H = {aid: {"priority": int(g["priority"].min()),
               "event_id": g.sort_values("publish_kafka_ts")["event_id"].iat[-1]} for aid, g in hot.groupby("alert_id")}
    replayed = {(r.alert_id, r.event_type) for r in hist[hist["replay_type"].notna()].itertuples(index=False)}

    master = {r["etf_id"]: r.asDict() for r in spark.read.table(f"{ns}.etf_master").collect()}
    ctx_by_event = {r.event_id: {"vol_30m_bps": None if pd.isna(r.vol_30m_bps) else r.vol_30m_bps,
                                 "volume_ratio": None if pd.isna(r.volume_ratio) else r.volume_ratio}
                    for r in inf_all.itertuples(index=False)}
    score = chunked_score(scorer)
    meta = {"model_version": model_version, "rules_version": rules_version, "scoring_mode": scorer.mode,
            "score_fallback": False, "batch_id": None}

    rng = lambda df: df.filter((F.col("kafka_ts") >= F.lit(since_ts)) & (F.col("kafka_ts") <= F.lit(cutoff)))  # noqa: E731
    idx = to_events(rng(spark.read.table(f"{ns}.silver_etf_prices").filter(F.col("etf_id") == INDEX_ID)).toPandas())
    events_out, manifest, deferred = [], [], []
    etfs = sorted({w["etf_id"] for w in windows})
    # Prices joined to the bitemporal facts straight from Silver (as known, and as currently believed), bounded to the
    # affected ETFs and [since, cutoff]: corrections never wait for a Gold refresh.
    known_all = enriched_silver(spark, ns, etfs, since_ts, cutoff, as_known=True).toPandas()
    corr_all = enriched_silver(spark, ns, etfs, since_ts, cutoff, as_known=False).toPandas()
    for etf in etfs:
        ws_etf = [w for w in windows if w["etf_id"] == etf]
        known = known_all[known_all["etf_id"] == etf]
        corr = corr_all[corr_all["etf_id"] == etf]
        F_known, F_corr = facts_of(known), facts_of(corr)
        warm_ms = min(w["ws"] for w in ws_etf) - int(a.lookback_min * 60_000)   # warm rolling state from here
        evs = sorted([e for e in to_events(known) + idx if e["kafka_ms"] >= warm_ms],
                     key=lambda e: (e["kafka_ms"], e["partition"], e["offset"]))
        ev_ms = {e["event_id"]: e["event_ms"] for e in evs}
        F_mix = {k: dict(v) for k, v in F_known.items()}
        for w in ws_etf:
            if w["replay_type"] != "data_correction":
                continue
            # Affected prices are chosen by the facts version they used, not by effective-time range: as known, a bad
            # value stays in use until the next version ARRIVES, which can be after the next version's effective time.
            ft, idk = w["fact_type"], w["fact_type"] + "_id"
            stale = set(w["fact_ids"]) - {w["trigger_id"]}
            aff = []
            for eid, kf in F_known.items():
                cf = F_corr.get(eid)
                if cf is None:
                    continue
                if w["reason"] == "restatement":
                    hit = kf.get(idk) in stale
                else:                                    # ingestion_late: corrected uses the late fact, as known didn't
                    hit = cf.get(idk) == w["trigger_id"] and kf.get(idk) != w["trigger_id"]
                if hit:
                    aff.append(eid)
            w["affected"] = aff
            w["fresh"] = (not aff) or any(F_corr[e].get(idk) not in stale for e in aff) if w["reason"] == "restatement" \
                else True
            if aff:
                ts = [ev_ms[e] for e in aff if e in ev_ms]
                w["aff_lo"], w["aff_hi"] = min(ts), max(ts)
            for eid in aff:
                F_mix[eid][ft] = F_corr[eid].get(ft)
                F_mix[eid][idk] = F_corr[eid].get(idk)
        # Prices the hot path never evaluated are evaluated now, on what is believed now: a correction that has already
        # arrived applies to them (an alert raised on facts known to be wrong could never be retracted, since nothing
        # was published for these prices before).
        for w in ws_etf:
            if w["replay_type"] == "recovery":
                for eid in w["gap_events"]:
                    if eid in F_corr:
                        F_mix[eid] = dict(F_corr[eid])
        last_ctx = {}

        def ctx(ev):
            c = ctx_by_event.get(ev["event_id"])
            if c is not None:
                last_ctx[ev["etf_id"]] = c
                return c
            return last_ctx.get(ev["etf_id"])      # never evaluated (gap): last context the hot path had

        A, rows_a = run(master, rules, evs, F_known, ctx, score)
        last_ctx.clear()
        B, rows_b = run(master, rules, evs, F_mix, ctx, score) if F_mix != F_known else (A, rows_a)
        for w in ws_etf:
            if w["replay_type"] == "data_correction" and not w["fresh"]:
                # Freshness gate: Silver's current beliefs must already show the correction for the affected prices;
                # wall-clock lag alone doesn't prove the durable path has caught up. Defer to a later pass.
                deferred.append(w["replay_id"])
                continue
            rid, counts, mismatch = w["replay_id"], {"raised": 0, "updated": 0, "retracted": 0, "unchanged": 0}, 0
            ga = {k: g for k, g in A.items() if g["etf_id"] == etf and overlaps(g, w)}
            gb = {k: g for k, g in B.items() if g["etf_id"] == etf and overlaps(g, w)}
            if w["replay_type"] == "recovery":         # decided on current beliefs (B), see F_mix above
                gb = {k: g for k, g in gb.items() if set(g["linked"]) & w["gap_events"]}
            for aid in sorted(set(ga) | set(gb)):
                in_a, in_b, h = aid in ga, aid in gb, H.get(aid)
                mismatch += int(in_a != (h is not None)) if w["replay_type"] == "data_correction" else 0
                etype, g = None, None
                if w["replay_type"] == "recovery":
                    if in_b and h is None:
                        etype, g = "raised", gb[aid]                       # missed while not evaluated
                    elif in_b and gb[aid]["priority"] < h["priority"]:
                        etype, g = "updated", gb[aid]                      # would have escalated
                else:   # data_correction: only changes caused by the corrected facts (B differs from A)
                    if in_b and not in_a and h is None:
                        etype, g = "raised", gb[aid]
                    elif in_b and in_a and h is not None and gb[aid]["priority"] != ga[aid]["priority"]:
                        etype, g = "updated", gb[aid]
                    elif in_a and not in_b and h is not None:
                        etype, g = "retracted", ga[aid]
                if etype is None or (aid, etype) in replayed:
                    counts["unchanged"] += 1
                    continue
                counts[etype] += 1
                replayed.add((aid, etype))
                p = payload(g, etype, 1, meta)
                old = rows_a.get(g["rep"]["event_id"])
                new = rows_b.get(g["rep"]["event_id"])
                p.update(event_id=f"{aid}:{rid}:1", replay_id=rid, replay_type=w["replay_type"],
                         replay_reason=w["reason"], original_event_id=(h or {}).get("event_id"),
                         replay_window_start=iso(w["ws"]), replay_window_end=iso(w["we"]),
                         replay_trigger_arrival=iso(w["trigger_ms"]),
                         facts_version_old=fv(old) if w["replay_type"] == "data_correction" else None,
                         facts_version=fv(new) if new else p["facts_version"])
                events_out.append(p)
            manifest.append({"replay_id": rid, "replay_type": w["replay_type"], "reason": w["reason"], "etf_id": etf,
                             "fact_type": w["fact_type"], "window_start": utc(w["ws"]), "window_end": utc(w["we"]),
                             "trigger_arrival": utc(w["trigger_ms"]), "fact_event_ids": ",".join(w["fact_ids"]),
                             "n_gap_events": w.get("n_gap_events", 0), "input_cutoff": cutoff, "run_at": now,
                             "model_version": model_version, "rules_version": rules_version,
                             "n_raised": counts["raised"], "n_updated": counts["updated"],
                             "n_retracted": counts["retracted"], "n_unchanged": counts["unchanged"],
                             "n_asknown_mismatch": mismatch})

    # publish through the Lakebase outbox (pending -> published), then the manifest
    if events_out:
        with lakebase() as c:
            with c.cursor() as cur:
                cur.executemany(INSERT_OUTBOX, [{"event_id": p["event_id"], "alert_id": p["alert_id"],
                                                 "event_type": p["event_type"], "payload": json.dumps(p, default=str),
                                                 "trigger": p["trigger_kafka_ts"]} for p in events_out])
                cur.execute("SELECT payload FROM etf.etf_alert_outbox WHERE status = 'pending' AND event_id = ANY(%s)",
                            ([p["event_id"] for p in events_out],))
                pend = [r["payload"] for r in cur.fetchall()]
            c.commit()
            if pend:
                ts = publisher.publish(TOPIC_ALERTS, [(e["alert_id"], json.dumps(e, default=str)) for e in pend])
                c.execute(MARK_PUBLISHED, {"ids": [e["event_id"] for e in pend], "ts": ts})
                c.commit()
    if not manifest:
        print(f"published {len(events_out)} replay events; deferred {len(deferred)} windows")
        return
    m = spark.createDataFrame(pd.DataFrame(manifest), MANIFEST_SCHEMA)
    if table_exists(f"{ns}.etf_replay_runs"):
        m.createOrReplaceTempView("_m")
        spark.sql(f"MERGE INTO {ns}.etf_replay_runs t USING _m s ON t.replay_id = s.replay_id "
                  "WHEN MATCHED AND t.n_raised + t.n_updated + t.n_retracted = 0 THEN UPDATE SET * "
                  "WHEN NOT MATCHED THEN INSERT *")
    else:
        m.write.saveAsTable(f"{ns}.etf_replay_runs")
    by = pd.DataFrame(manifest).groupby(["replay_type", "reason"])[["n_raised", "n_updated", "n_retracted", "n_unchanged"]].sum()
    print(f"published {len(events_out)} replay events; deferred {len(deferred)} windows (corrected view not fresh)\n"
          f"{by.to_string()}")


def main():
    from databricks.sdk.runtime import dbutils
    conn = dbutils.secrets.get(a.secret_scope, "eh-etf-pipeline")
    publisher = Publisher(a.eh_bootstrap, conn)
    scorer = Scorer(a.model_name, a.serving_endpoint, timeout_s=60)
    end = time.time() + a.duration_min * 60
    passes = 0
    while True:
        t0 = time.time()
        reconcile_once(scorer, publisher)
        passes += 1
        if time.time() >= end:
            break
        time.sleep(max(5.0, min(a.every_s - (time.time() - t0), end - time.time())))
    time.sleep(a.final_wait_s)                    # final pass once the last windows are complete in Silver
    reconcile_once(scorer, publisher)
    summary = {"task": "reconcile", "passes": passes + 1, "since": a.since}
    if table_exists(f"{ns}.etf_replay_runs"):
        m = spark.read.table(f"{ns}.etf_replay_runs")
        if a.since:
            m = m.filter(F.col("trigger_arrival") >= F.lit(a.since).cast("timestamp"))
        agg = m.groupBy("replay_type").agg(F.count("*").alias("windows"), F.sum("n_raised").alias("raised"),
                                           F.sum("n_updated").alias("updated"), F.sum("n_retracted").alias("retracted"))
        summary["windows"] = {x["replay_type"]: {k: int(x[k] or 0) for k in ("windows", "raised", "updated", "retracted")}
                              for x in agg.collect()}
    print(json.dumps(summary, default=str))


main()
