"""Shared pieces for offline recomputes (etf_reconcile, corrections_impact): turn Gold enrichment rows into the hot
path's event and facts structures, and score in chunks on the Model Serving endpoint (Model Serving only)."""
import hashlib

import pandas as pd

from framework.asof import Fact
from framework.decision import group
from framework.engine_run import evaluate
from framework.features import FeatureEngine


def ms(ts):
    return None if ts is None or pd.isna(ts) else int(pd.Timestamp(ts).timestamp() * 1000)


def facts_of(df: pd.DataFrame) -> dict:
    """{event_id: {"INAV": Fact|None, "NAV": ..., "CA": ..., "<FT>_id": fact_event_id}} from enriched rows."""
    out = {}
    for r in df.itertuples(index=False):
        d = {}
        for ft in ("inav", "nav", "ca"):
            eff = getattr(r, f"{ft}_effective_time")
            if eff is None or pd.isna(eff):
                d[ft.upper()] = None
                d[ft.upper() + "_id"] = None
                continue
            val = getattr(r, f"{ft}_value")
            d[ft.upper()] = Fact(ft.upper(), ms(eff), ms(getattr(r, f"{ft}_arrival_time")),
                                 int(getattr(r, f"{ft}_kafka_partition")), int(getattr(r, f"{ft}_kafka_offset")),
                                 None if pd.isna(val) else float(val))
            d[ft.upper() + "_id"] = getattr(r, f"{ft}_fact_event_id")
        out[r.event_id] = d
    return out


def to_events(df: pd.DataFrame) -> list[dict]:
    ev = []
    for r in df.itertuples(index=False):
        ev.append({"event_id": r.event_id, "etf_id": r.etf_id, "venue": r.venue, "msg_type": r.msg_type,
                   "bid": None if pd.isna(r.bid) else float(r.bid), "ask": None if pd.isna(r.ask) else float(r.ask),
                   "trade_price": None if pd.isna(r.trade_price) else float(r.trade_price),
                   "event_ms": ms(r.event_time), "kafka_ms": ms(r.kafka_ts), "partition": int(r.kafka_partition),
                   "offset": int(r.kafka_offset)})
    ev.sort(key=lambda e: (e["kafka_ms"], e["partition"], e["offset"]))
    return ev


def chunked_score(scorer, chunk: int = 5000):
    """score_fn for evaluate(): sequential explain=false requests (one at a time, so the hot path keeps capacity).
    Raises on failure: a recompute must never fall back to rules only."""
    def score(X: pd.DataFrame):
        parts, total_ms = [], 0.0
        for i in range(0, len(X), chunk):
            p, fb, err, t = scorer.score(X.iloc[i:i + chunk])
            if fb:
                raise RuntimeError(f"scoring failed during recompute: {err}")
            parts.append(p)
            total_ms += t
        return pd.concat(parts, ignore_index=True), False, None, total_ms
    return score


def run(master: dict, rules, events: list[dict], facts_map: dict, ctx_fn, score_fn):
    """One pass of the hot path's code over ordered events with explicit facts per event.
    Returns (groups {alert_id: g}, rows by event_id)."""
    eng = FeatureEngine(master, stale_max_age_s=rules["STALE_QUOTE", "max_age_s"])
    rows, cands, _ = evaluate(eng, events, {}, ctx_fn, score_fn, rules,
                              facts_override=lambda ev: facts_map.get(ev["event_id"], {}))
    return group([(r, c) for r, c in cands if c], rules["SUPPRESSION", "bucket_minutes"]), {r["event_id"]: r for r in rows}


def replay_id(*parts) -> str:
    """Deterministic replay_id: a rerun over the same window and facts versions reproduces the same IDs."""
    return hashlib.sha1("|".join(str(p) for p in parts).encode()).hexdigest()[:16]
