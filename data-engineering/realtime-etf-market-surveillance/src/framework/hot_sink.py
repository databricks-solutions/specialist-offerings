"""etf_hot ForEachBatch: one micro-batch of validated prices + facts (one query, facts handled first).

  0  re-publish alert events left pending by an earlier failed batch
  1  insert fact versions (insert-only), then fetch the facts slice + feature state + context features
  2  features (as-of facts, fact arrival <= price arrival)          3  score on Model Serving (explain=false); rules-only fallback
  4  decision + suppression: alert state (raised alerts marked explain-pending), pending outbox events and feature
     state in ONE transaction
  5  publish to etf-alerts, mark published
  6  SHAP for every explain-pending alert (this batch or earlier) via the same endpoint (explain=true) -> 'updated'
     events; the flag is cleared in the transaction that writes them, so a retried batch still produces them
  then telemetry: inference rows + a batch-log row into Lakebase etf_telemetry (keyed, idempotent); Lakebase CDF
  copies them to Delta. A telemetry failure is recorded and never stops alerting.

Optional hook `price_filter` (an object with refresh(cursor) and skip_mask(prices) -> boolean Series): prices it masks
are consumed but not evaluated. The framework passes None; test harnesses use it to inject a hot-path gap.
"""
import json
import time
from datetime import datetime, timezone

import pandas as pd

from framework.config import INDEX_ID, INFERENCE_FIELDS, INPUT_COLUMNS, TOPIC_ALERTS
from framework.decision import Rules, group, payload
from framework.engine_run import evaluate, model_frame
from framework.features import fact_from_row
from framework.features import FeatureEngine
from framework.lakebase import Lakebase
from framework.publish import Publisher

FACT_COLS = ["etf_id", "fact_type", "effective_time", "arrival_time", "kafka_partition", "kafka_offset", "value",
             "ca_type", "source_publish_time", "fact_event_id", "batch_id"]
INSERT_FACTS = f"""
INSERT INTO etf.etf_facts ({', '.join(FACT_COLS)}, is_restatement)
SELECT {', '.join('s.' + c for c in FACT_COLS)},
       EXISTS (SELECT 1 FROM etf.etf_facts f WHERE f.etf_id = s.etf_id AND f.fact_type = s.fact_type
               AND f.effective_time = s.effective_time)
FROM _facts_stage s
ON CONFLICT DO NOTHING
"""
SLICE = """
WITH k AS (SELECT unnest(%(etfs)s::text[]) AS etf_id),
ft AS (SELECT unnest(ARRAY['INAV','NAV','CA']) AS fact_type),
anc AS (
  SELECT k.etf_id, ft.fact_type,
         (SELECT f.effective_time FROM etf.etf_facts f
           WHERE f.etf_id = k.etf_id AND f.fact_type = ft.fact_type
             AND f.effective_time <= %(tmin)s AND f.arrival_time <= %(amin)s
           ORDER BY f.effective_time DESC LIMIT 1) AS anchor
  FROM k CROSS JOIN ft)
SELECT f.etf_id, f.fact_type, f.effective_time, f.arrival_time, f.kafka_partition, f.kafka_offset, f.value, f.ca_type
FROM anc JOIN etf.etf_facts f ON f.etf_id = anc.etf_id AND f.fact_type = anc.fact_type
WHERE f.effective_time >= COALESCE(anc.anchor, '-infinity'::timestamptz)
  AND f.effective_time <= %(tmax)s AND f.arrival_time <= %(amax)s
"""
UPSERT_ALERT = """
INSERT INTO etf.etf_alert_state (alert_id, etf_id, alert_type, venue, bucket_start, first_fired, last_fired,
                                 occurrence_count, max_priority, cooldown_until, last_event_seq, last_batch_id)
VALUES (%(alert_id)s, %(etf_id)s, %(alert_type)s, %(venue)s, %(bucket_start)s, %(first)s, %(last)s, %(count)s,
        %(priority)s, %(cooldown)s, %(seq)s, %(batch_id)s)
ON CONFLICT (alert_id) DO UPDATE SET
  last_fired = GREATEST(etf_alert_state.last_fired, EXCLUDED.last_fired),
  occurrence_count = etf_alert_state.occurrence_count + EXCLUDED.occurrence_count,
  max_priority = LEAST(etf_alert_state.max_priority, EXCLUDED.max_priority),
  cooldown_until = GREATEST(etf_alert_state.cooldown_until, EXCLUDED.cooldown_until),
  last_event_seq = EXCLUDED.last_event_seq, last_batch_id = EXCLUDED.last_batch_id, updated_at = clock_timestamp()
WHERE EXCLUDED.last_batch_id > etf_alert_state.last_batch_id
"""
INSERT_OUTBOX = """
INSERT INTO etf.etf_alert_outbox (event_id, alert_id, event_seq, event_type, payload, trigger_kafka_ts, status, batch_id)
VALUES (%(event_id)s, %(alert_id)s, %(event_seq)s, %(event_type)s, %(payload)s, %(trigger)s, 'pending', %(batch_id)s)
ON CONFLICT (event_id) DO NOTHING
"""
UPSERT_STATE = """
INSERT INTO etf.etf_feature_state (etf_id, venue, last_bid, last_ask, last_quote_time, observed_since, ewma_spread_bps,
  ewma_premium_bps, ewma_var_resid, n_obs, n_resid, idx_hist, last_partition, last_offset, updated_at)
VALUES (%(etf_id)s, %(venue)s, %(last_bid)s, %(last_ask)s, %(last_quote_time)s, %(observed_since)s, %(ewma_spread_bps)s,
  %(ewma_premium_bps)s, %(ewma_var_resid)s, %(n_obs)s, %(n_resid)s, %(idx_hist)s, %(last_partition)s,
  %(last_offset)s, clock_timestamp())
ON CONFLICT (etf_id, venue) DO UPDATE SET last_bid = EXCLUDED.last_bid, last_ask = EXCLUDED.last_ask,
  last_quote_time = EXCLUDED.last_quote_time, observed_since = EXCLUDED.observed_since,
  ewma_spread_bps = EXCLUDED.ewma_spread_bps,
  ewma_premium_bps = EXCLUDED.ewma_premium_bps, ewma_var_resid = EXCLUDED.ewma_var_resid, n_obs = EXCLUDED.n_obs,
  n_resid = EXCLUDED.n_resid, idx_hist = EXCLUDED.idx_hist, last_partition = EXCLUDED.last_partition,
  last_offset = EXCLUDED.last_offset, updated_at = clock_timestamp()
"""
MARK_PUBLISHED = """
UPDATE etf.etf_alert_outbox o SET status = 'published', published_at = v.ts
FROM (SELECT unnest(%(ids)s::text[]) AS id, unnest(%(ts)s::timestamptz[]) AS ts) v
WHERE o.event_id = v.id AND o.status = 'pending'
"""
INFER_COLS = [n for n, _ in INFERENCE_FIELDS]
INSERT_INFER = f"""
INSERT INTO etf_telemetry.etf_inference_log ({', '.join(INFER_COLS)})
SELECT {', '.join(INFER_COLS)} FROM _infer_stage
ON CONFLICT (event_id) DO NOTHING
"""
BATCH_LOG_COLS = ["pipeline", "batch_id", "scoring_mode", "n_prices", "n_facts", "n_candidates", "n_events", "n_raised",
                  "n_explained", "n_retried", "n_skipped", "min_kafka_ts", "max_kafka_ts", "sink_entry", "sink_start",
                  "ms_to_pandas", "ms_retry", "ms_facts", "ms_features", "ms_score", "ms_decide", "ms_publish", "ms_shap",
                  "ms_log", "score_fallback", "score_error", "explain_error", "published_at", "log_error"]
BATCH_LOG = (f"INSERT INTO etf_telemetry.etf_batch_log ({', '.join(BATCH_LOG_COLS)}) VALUES "
             f"({', '.join('%(' + c + ')s' for c in BATCH_LOG_COLS)})")
MARK_EXPLAIN = """
UPDATE etf.etf_alert_state SET explain_pending = true, explain_attempts = 0, explain_input = %(input)s,
       raised_payload = %(payload)s
WHERE alert_id = %(alert_id)s
"""
SELECT_EXPLAIN = """
SELECT alert_id, last_event_seq, explain_input, raised_payload FROM etf.etf_alert_state
WHERE explain_pending AND explain_attempts < %(max_attempts)s ORDER BY updated_at LIMIT %(limit)s FOR UPDATE
"""
RULES_REFRESH_S = 60
EXPLAIN_MAX_ATTEMPTS = 5
EXPLAIN_BATCH_LIMIT = 50


def _nn(x):
    """NaN / NaT -> None (pandas missing values aren't valid Postgres parameters)."""
    try:
        return None if pd.isna(x) else x
    except (TypeError, ValueError):
        return x


def _dt(ms):
    return None if ms is None else datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def _iso(ms):
    d = _dt(ms)
    return None if d is None else d.isoformat()


def _f(x):
    return None if x is None or (isinstance(x, float) and x != x) else float(x)


def _py(x):
    """numpy scalars -> Python, NaN -> None (COPY can't adapt numpy types)."""
    if x is None or isinstance(x, (str, bool)):
        return x
    if hasattr(x, "item"):
        x = x.item()
    if isinstance(x, float) and x != x:
        return None
    return x


class HotSink:
    def __init__(self, cfg: dict, connection_string: str, scorer, master: dict, price_filter=None):
        self.cfg, self.scorer, self.master, self.price_filter = cfg, scorer, master, price_filter
        self.lb = Lakebase(cfg["lakebase_endpoint"], cfg["lakebase_database"], "etf_hot")
        self.pub = Publisher(cfg["eh_bootstrap"], connection_string)                       # alerts: uncompressed, no linger
        self.log_failures = 0
        self._rules, self._rules_at, self._stage_conn = None, 0.0, None

    # ------------------------------------------------------------------ helpers
    def _rules_now(self, cur):
        if self._rules is None or time.time() - self._rules_at > RULES_REFRESH_S:
            cur.execute("SELECT version, rule, param, value FROM etf_ops.etf_rules_config WHERE active")
            self._rules = Rules(cur.fetchall())
            if self.price_filter is not None:
                self.price_filter.refresh(cur)
            self._rules_at = time.time()
        return self._rules

    def _ensure_stage(self, conn):
        if self._stage_conn is not conn:
            with conn.cursor() as cur:
                cur.execute("CREATE TEMP TABLE IF NOT EXISTS _facts_stage (LIKE etf.etf_facts INCLUDING DEFAULTS) "
                            "ON COMMIT DELETE ROWS")
                cur.execute("CREATE TEMP TABLE IF NOT EXISTS _infer_stage "
                            "(LIKE etf_telemetry.etf_inference_log INCLUDING DEFAULTS) ON COMMIT DELETE ROWS")
            conn.commit()
            self._stage_conn = conn

    def _publish_and_mark(self, conn, events: list[dict]) -> list[datetime]:
        if not events:
            return []
        ts = self.pub.publish(TOPIC_ALERTS, [(e["alert_id"], json.dumps(e, default=str)) for e in events])
        with conn.cursor() as cur:
            cur.execute(MARK_PUBLISHED, {"ids": [e["event_id"] for e in events], "ts": ts})
        conn.commit()
        return ts

    # ------------------------------------------------------------------ the batch
    def process(self, pdf, batch_id: int, sink_entry: datetime | None = None, ms_to_pandas: float | None = None):
        try:
            return self._process(pdf, batch_id, sink_entry, ms_to_pandas)
        except Exception:
            self.lb.reset()
            raise

    def _process(self, pdf, batch_id: int, sink_entry, ms_to_pandas):
        sink_start = datetime.now(timezone.utc)
        T = {}
        conn = self.lb.conn()
        self._ensure_stage(conn)

        # 0 retry pending events from an earlier failed batch
        t = time.perf_counter()
        with conn.cursor() as cur:
            cur.execute("SELECT payload FROM etf.etf_alert_outbox WHERE status = 'pending' ORDER BY created_at")
            pending = [r["payload"] for r in cur.fetchall()]
        conn.commit()
        self._publish_and_mark(conn, pending)
        T["ms_retry"] = (time.perf_counter() - t) * 1000

        prices_all = pdf[pdf["record_type"] == "price"]
        facts = pdf[pdf["record_type"] == "fact"]

        # 1 facts insert + slice fetch + state + context (one round of queries)
        t = time.perf_counter()
        with conn.cursor() as cur:
            rules = self._rules_now(cur)
            skip = (self.price_filter.skip_mask(prices_all) if self.price_filter is not None and len(prices_all)
                    else pd.Series(False, index=prices_all.index))
            prices = prices_all[~skip]
            etfs = sorted(set(prices["etf_id"]) - {INDEX_ID})
            if len(facts):
                with cur.copy(f"COPY _facts_stage ({', '.join(FACT_COLS)}) FROM STDIN") as cp:
                    for r in facts.itertuples(index=False):
                        cp.write_row(tuple(_nn(x) for x in (
                            r.etf_id, r.fact_type, r.effective_time, r.kafka_ts, int(r.kafka_partition),
                            int(r.kafka_offset), r.value, r.ca_type, r.source_publish_time, r.fact_event_id, batch_id)))
                cur.execute(INSERT_FACTS)
            rows_f, state_rows, ctx = [], [], {}
            if len(prices):
                px = prices[prices["etf_id"] != INDEX_ID]
                if len(px):
                    cur.execute(SLICE, {"etfs": etfs, "tmin": px["event_time"].min(), "tmax": px["event_time"].max(),
                                        "amin": px["kafka_ts"].min(), "amax": px["kafka_ts"].max()})
                    rows_f = cur.fetchall()
                cur.execute("SELECT * FROM etf.etf_feature_state WHERE etf_id = ANY(%s)", (etfs + [INDEX_ID],))
                state_rows = cur.fetchall()
                cur.execute("SELECT etf_id, vol_30m_bps, volume_ratio FROM etf.etf_context_features "
                            "WHERE etf_id = ANY(%s)", (etfs,))
                ctx = {r["etf_id"]: r for r in cur.fetchall()}
        conn.commit()
        facts_idx: dict = {}
        for r in rows_f:
            facts_idx.setdefault((r["etf_id"], r["fact_type"]), []).append(fact_from_row(r))
        T["ms_facts"] = (time.perf_counter() - t) * 1000

        # 2-3 features + score on Model Serving (+ residual z and candidates)
        engine = FeatureEngine(self.master, stale_max_age_s=rules["STALE_QUOTE", "max_age_s"])
        engine.load(state_rows)
        events = self._events(prices)
        rows, cands, info = evaluate(engine, events, facts_idx, ctx, self.scorer.score, rules)
        T["ms_features"], T["ms_score"] = info["ms_features"], info["ms_score"]
        meta = {"model_version": self.scorer.model_version, "rules_version": rules.version,
                "scoring_mode": self.scorer.mode, "score_fallback": info["score_fallback"], "batch_id": batch_id}

        # 4 decision + suppression: alert state (+ explain-pending) + pending outbox + feature state, one transaction
        t = time.perf_counter()
        groups = group([(r, c) for r, c in cands if c], rules["SUPPRESSION", "bucket_minutes"])
        cooldown_ms = int(rules["SUPPRESSION", "cooldown_s"] * 1000)
        new_events, raised = [], []
        with conn.cursor() as cur:
            existing = {}
            if groups:
                cur.execute("SELECT alert_id, max_priority, last_event_seq, last_batch_id FROM etf.etf_alert_state "
                            "WHERE alert_id = ANY(%s) FOR UPDATE", (list(groups),))
                existing = {r["alert_id"]: r for r in cur.fetchall()}
            upserts = []
            for aid, g in groups.items():
                e = existing.get(aid)
                if e is not None and e["last_batch_id"] >= batch_id:
                    continue                                   # retried batch: already applied
                if e is None:
                    seq, etype = 1, "raised"
                elif g["priority"] < e["max_priority"]:
                    seq, etype = e["last_event_seq"] + 1, "updated"   # escalation
                else:
                    seq, etype = e["last_event_seq"], None            # suppressed (same bucket, no escalation)
                upserts.append({"alert_id": aid, "etf_id": g["etf_id"], "alert_type": g["alert_type"],
                                "venue": g["venue"], "bucket_start": _dt(g["bucket_start_ms"]),
                                "first": _dt(g["first_ms"]), "last": _dt(g["last_ms"]), "count": g["count"],
                                "priority": g["priority"], "cooldown": _dt(g["last_ms"] + cooldown_ms),
                                "seq": seq, "batch_id": batch_id})
                if etype:
                    p = payload(g, etype, seq, meta)
                    new_events.append(p)
                    if etype == "raised":
                        raised.append((g, p))
            if upserts:
                cur.executemany(UPSERT_ALERT, upserts)
            if raised and not info["score_fallback"]:
                X = model_frame([g["rep"] for g, _ in raised])
                cur.executemany(MARK_EXPLAIN, [{"alert_id": g["alert_id"], "payload": json.dumps(p, default=str),
                                                "input": json.dumps({c: _f(X[c].iat[i]) for c in INPUT_COLUMNS})}
                                               for i, (g, p) in enumerate(raised)])
            if new_events:
                cur.executemany(INSERT_OUTBOX, [{"event_id": p["event_id"], "alert_id": p["alert_id"],
                                                 "event_seq": p["event_seq"], "event_type": p["event_type"],
                                                 "payload": json.dumps(p, default=str),
                                                 "trigger": p["trigger_kafka_ts"], "batch_id": batch_id}
                                                for p in new_events])
            st = engine.dump()
            if st:
                cur.executemany(UPSERT_STATE, [{
                    "etf_id": s["etf_id"], "venue": s["venue"], "last_bid": s.get("last_bid"),
                    "last_ask": s.get("last_ask"), "last_quote_time": _dt(s.get("last_quote_ms")),
                    "observed_since": _dt(s.get("observed_since_ms")),
                    "ewma_spread_bps": s.get("ewma_spread_bps"), "ewma_premium_bps": s.get("ewma_premium_bps"),
                    "ewma_var_resid": s.get("ewma_var_resid"), "n_obs": s.get("n_obs", 0),
                    "n_resid": s.get("n_resid", 0), "idx_hist": s.get("idx_hist"),
                    "last_partition": s.get("last_partition"), "last_offset": s.get("last_offset")} for s in st])
        conn.commit()
        T["ms_decide"] = (time.perf_counter() - t) * 1000

        # 5 publish + mark published
        t = time.perf_counter()
        ts = self._publish_and_mark(conn, new_events)
        published_at = max(ts) if ts else None
        T["ms_publish"] = (time.perf_counter() - t) * 1000

        # 6 SHAP for every explain-pending alert (explain=true on the same endpoint) -> 'updated' events
        t = time.perf_counter()
        n_explained, explain_error = self._explain(conn, batch_id)
        T["ms_shap"] = (time.perf_counter() - t) * 1000

        # telemetry into Lakebase (after the alert path); a failure is recorded, never raised
        t = time.perf_counter()
        log_error = None
        recs = [self._infer_rec(r, c, meta) for r, c in cands]
        try:
            if recs:
                with conn.cursor() as cur:
                    with cur.copy(f"COPY _infer_stage ({', '.join(INFER_COLS)}) FROM STDIN") as cp:
                        for rec in recs:
                            cp.write_row(tuple(_py(rec.get(c)) for c in INFER_COLS))
                    cur.execute(INSERT_INFER)
                conn.commit()
        except Exception as e:  # noqa: BLE001
            conn.rollback()
            self.log_failures += 1
            log_error = repr(e)[:500]
        T["ms_log"] = (time.perf_counter() - t) * 1000
        row = {"pipeline": "etf_hot", "batch_id": batch_id, "scoring_mode": self.scorer.mode,
               "n_prices": int(len(prices_all)), "n_facts": int(len(facts)),
               "n_candidates": int(sum(len(c) for _, c in cands)), "n_events": len(new_events), "n_raised": len(raised),
               "n_explained": n_explained, "n_retried": len(pending), "n_skipped": int(len(prices_all) - len(prices)),
               "min_kafka_ts": None if prices_all.empty else prices_all["kafka_ts"].min(),
               "max_kafka_ts": None if prices_all.empty else prices_all["kafka_ts"].max(),
               "sink_entry": sink_entry, "sink_start": sink_start, "ms_to_pandas": ms_to_pandas,
               "score_fallback": info["score_fallback"], "score_error": info["score_error"],
               "explain_error": explain_error, "published_at": published_at, "log_error": log_error,
               **{k: T.get(k) for k in ("ms_retry", "ms_facts", "ms_features", "ms_score", "ms_decide", "ms_publish",
                                        "ms_shap", "ms_log")}}
        try:
            with conn.cursor() as cur:
                cur.execute(BATCH_LOG, row)
            conn.commit()
        except Exception:  # noqa: BLE001 - telemetry must never stop alerting
            conn.rollback()
            self.log_failures += 1

    def _explain(self, conn, batch_id: int) -> tuple[int, str | None]:
        """SHAP for all explain-pending alerts. The updated outbox rows and the cleared flag commit together, so an
        alert keeps its flag until its SHAP event is written; a failed call is retried by the next batch."""
        with conn.cursor() as cur:
            cur.execute(SELECT_EXPLAIN, {"max_attempts": EXPLAIN_MAX_ATTEMPTS, "limit": EXPLAIN_BATCH_LIMIT})
            todo = cur.fetchall()
            if not todo:
                conn.commit()
                return 0, None
            try:
                reasons = self.scorer.explain(pd.DataFrame([r["explain_input"] for r in todo])[INPUT_COLUMNS])
            except Exception as e:  # noqa: BLE001
                cur.execute("UPDATE etf.etf_alert_state SET explain_attempts = explain_attempts + 1 "
                            "WHERE alert_id = ANY(%s)", ([r["alert_id"] for r in todo],))
                conn.commit()
                return 0, repr(e)[:300]
            events = []
            for r, rs in zip(todo, reasons):
                seq = r["last_event_seq"] + 1
                p = dict(r["raised_payload"])
                p.update(event_type="updated", event_seq=seq, event_id=f"{r['alert_id']}:-:{seq}",
                         shap_reason_codes=rs, batch_id=batch_id)
                events.append(p)
                cur.execute("UPDATE etf.etf_alert_state SET last_event_seq = %s, explain_pending = false, "
                            "explain_input = NULL, raised_payload = NULL, updated_at = clock_timestamp() "
                            "WHERE alert_id = %s", (seq, r["alert_id"]))
            cur.executemany(INSERT_OUTBOX, [{"event_id": p["event_id"], "alert_id": p["alert_id"],
                                             "event_seq": p["event_seq"], "event_type": "updated",
                                             "payload": json.dumps(p, default=str),
                                             "trigger": p["trigger_kafka_ts"], "batch_id": batch_id} for p in events])
        conn.commit()
        self._publish_and_mark(conn, events)
        return len(events), None

    @staticmethod
    def _events(prices):
        p = prices.sort_values(["kafka_ts", "kafka_partition", "kafka_offset"])
        out = []
        for r in p.itertuples(index=False):
            out.append({"event_id": r.event_id, "etf_id": r.etf_id, "venue": r.venue, "msg_type": r.msg_type,
                        "bid": None if r.bid != r.bid else r.bid, "ask": None if r.ask != r.ask else r.ask,
                        "trade_price": None if r.trade_price != r.trade_price else r.trade_price,
                        "event_ms": int(r.event_time.timestamp() * 1000), "kafka_ms": int(r.kafka_ts.timestamp() * 1000),
                        "partition": int(r.kafka_partition), "offset": int(r.kafka_offset)})
        return out

    @staticmethod
    def _infer_rec(r: dict, cands: list[dict], meta: dict) -> dict:
        inav, nav = r.get("inav"), r.get("nav")
        rec = {k: r.get(k) for k, _ in INFERENCE_FIELDS}
        rec.update(event_time=_iso(r["event_ms"]), kafka_ts=_iso(r["kafka_ms"]),
                   inav_value=inav.value if inav else None, inav_effective_time=_iso(inav.eff_ms) if inav else None,
                   inav_arrival_time=_iso(inav.arr_ms) if inav else None,
                   nav_value=nav.value if nav else None, nav_effective_time=_iso(nav.eff_ms) if nav else None,
                   nav_arrival_time=_iso(nav.arr_ms) if nav else None,
                   candidates=",".join(sorted({c["alert_type"] for c in cands})) or None,
                   batch_id=meta["batch_id"], scoring_mode=meta["scoring_mode"],
                   model_version=meta["model_version"], rules_version=meta["rules_version"])
        return rec
