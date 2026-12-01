"""One evaluation pass over ordered events: as-of facts -> features -> score -> residual z -> candidates.
Shared by the hot sink and the offline recompute so both make decisions with the same code."""
import time

import pandas as pd

from framework.asof import pick
from framework.config import FACT_TYPES, INPUT_COLUMNS
from framework.decision import candidates
from framework.features import model_frame_columns


def model_frame(rows: list[dict]) -> pd.DataFrame:
    m = model_frame_columns()
    return pd.DataFrame({c: [r[m[c]] for r in rows] for c in INPUT_COLUMNS})


def evaluate(engine, events: list[dict], facts_idx: dict, ctx: dict, score_fn, rules, facts_override=None):
    """events: dicts sorted by (kafka_ms, partition, offset). facts_idx: {(etf, fact_type): [Fact]}.
    facts_override(ev) -> {fact_type: Fact|None} replaces the as-of pick (used for 'corrected' recomputes).
    score_fn(X) -> (preds|None, fallback, error, ms). Returns rows, candidates, info."""
    t0 = time.perf_counter()
    rows = []
    for ev in events:
        if facts_override is not None:
            facts = facts_override(ev)
        else:
            facts = {ft: pick(facts_idx.get((ev["etf_id"], ft)), ev["event_ms"], ev["kafka_ms"]) for ft in FACT_TYPES}
        r = engine.phase1(ev, facts, ctx(ev) if callable(ctx) else ctx.get(ev["etf_id"]))
        if r is not None:
            rows.append(r)
    t1 = time.perf_counter()
    preds, fallback, err, ms_score = (None, False, None, 0.0)
    if rows:
        preds, fallback, err, ms_score = score_fn(model_frame(rows))
    t2 = time.perf_counter()
    for i, r in enumerate(rows):
        if preds is not None:
            exp, resid, an = (float(preds["expected_premium_bps"].iat[i]), float(preds["residual_bps"].iat[i]),
                              float(preds["anomaly_score"].iat[i]))
        else:
            exp = resid = an = None
        r.update(expected_premium_bps=exp, residual_bps=resid if r["premium_bps"] is not None else None,
                 anomaly_score=an, score_fallback=fallback)
        engine.phase2(r, exp, resid)
    cands = [(r, candidates(r, rules, fallback)) for r in rows]
    t3 = time.perf_counter()
    return rows, cands, {"ms_features": (t1 - t0) * 1000 + (t3 - t2) * 1000, "ms_score": (t2 - t1) * 1000,
                         "score_fallback": fallback, "score_error": err, "ms_score_call": ms_score}
