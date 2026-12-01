"""Decision layer: rule and model candidates per event, deterministic alert IDs, alert grouping, event payloads.
Pure Python, shared by etf_hot and the offline recompute (corrections_impact)."""
import hashlib
from datetime import datetime, timezone

VENUE_LEVEL = {"CROSSED_MARKET", "SPREAD_BLOWOUT", "STALE_QUOTE", "FAT_FINGER"}
RULE_TYPES = {"CROSSED_MARKET", "SPREAD_BLOWOUT", "STALE_QUOTE", "FAT_FINGER", "PREMIUM_DISLOCATION"}
MODEL_TYPES = {"MODEL_ANOMALY"}


class Rules:
    def __init__(self, rows: list[dict]):
        self.version = max((r["version"] for r in rows), default=0)
        self.p = {(r["rule"], r["param"]): float(r["value"]) for r in rows if r["version"] == self.version}

    def __getitem__(self, k):
        return self.p[k]


def candidates(row: dict, rules: Rules, score_fallback: bool) -> list[dict]:
    out = []
    if row["msg_type"] == "QUOTE":
        if row["crossed"] or row["locked"]:
            out.append({"alert_type": "CROSSED_MARKET", "venue": row["venue"], "priority": 2 if row["crossed"] else 3,
                        "reasons": [f"{'crossed' if row['crossed'] else 'locked'} quote bid={row['bid']} ask={row['ask']}"]})
        ew = row["ewma_spread_prev"]
        if (ew and row["n_obs_prev"] >= 20 and row["spread_bps"] is not None
                and row["spread_bps"] > max(rules["SPREAD_BLOWOUT", "min_spread_bps"], rules["SPREAD_BLOWOUT", "ratio_to_ewma"] * ew)):
            out.append({"alert_type": "SPREAD_BLOWOUT", "venue": row["venue"], "priority": 3,
                        "reasons": [f"spread {row['spread_bps']:.1f} bps vs typical {ew:.1f} bps"]})
    if row["msg_type"] == "TRADE" and row["trade_dev_bps"] is not None \
            and abs(row["trade_dev_bps"]) > rules["FAT_FINGER", "abs_dev_from_mid_bps"]:
        out.append({"alert_type": "FAT_FINGER", "venue": row["venue"], "priority": 2,
                    "reasons": [f"trade {row['trade_dev_bps']:+.0f} bps from venue mid"]})
    for v, age in row["stale_venues"]:
        if age > rules["STALE_QUOTE", "max_age_s"]:
            out.append({"alert_type": "STALE_QUOTE", "venue": v, "priority": 4,
                        "reasons": [f"no quote from {v} for {age:.0f} s while {row['venue']} is quoting"]})
    prem = row["premium_bps"]
    if prem is not None and abs(prem) > rules["PREMIUM_DISLOCATION", "abs_premium_bps"]:
        out.append({"alert_type": "PREMIUM_DISLOCATION", "venue": None, "priority": 2,
                    "reasons": [f"premium {prem:+.0f} bps vs iNAV (age {row['inav_age_s']:.0f} s)"]})
    if not score_fallback and prem is not None and row.get("warm") and row.get("residual_z") is not None:
        z_hit = abs(row["residual_z"]) > rules["MODEL_ANOMALY", "residual_z"]
        a_hit = (row.get("anomaly_score") or 0) > rules["MODEL_ANOMALY", "anomaly_score"]
        if z_hit or a_hit:
            reasons = []
            if z_hit:
                reasons.append(f"premium {prem:+.0f} bps vs expected {row['expected_premium_bps']:+.0f} bps "
                               f"(z={row['residual_z']:+.1f})")
            if a_hit:
                reasons.append(f"anomaly score {row['anomaly_score']:.2f}")
            out.append({"alert_type": "MODEL_ANOMALY", "venue": None, "priority": 1 if (z_hit and a_hit) else 2,
                        "reasons": reasons})
    return out


def alert_key(etf_id: str, alert_type: str, venue: str | None, event_ms: int, bucket_minutes: float):
    bucket_ms = int(bucket_minutes * 60_000)
    start = event_ms - event_ms % bucket_ms
    raw = f"{etf_id}|{alert_type}|{venue or ''}|{start}"
    return hashlib.sha1(raw.encode()).hexdigest()[:20], start


def group(rows_with_cands: list[tuple[dict, list[dict]]], bucket_minutes: float) -> dict:
    """{alert_id: {etf_id, alert_type, venue, bucket_start_ms, priority, rep (row), cand, count, linked[]}}.
    rep = the most severe triggering event (lowest priority, then largest |z|, then earliest)."""
    out: dict = {}
    for row, cands in rows_with_cands:
        for c in cands:
            aid, start = alert_key(row["etf_id"], c["alert_type"], c["venue"], row["event_ms"], bucket_minutes)
            g = out.get(aid)
            sev = (c["priority"], -abs(row.get("residual_z") or 0.0), row["kafka_ms"])
            if g is None:
                out[aid] = {"alert_id": aid, "etf_id": row["etf_id"], "alert_type": c["alert_type"], "venue": c["venue"],
                            "bucket_start_ms": start, "priority": c["priority"], "rep": row, "cand": c, "count": 1,
                            "linked": [row["event_id"]], "sev": sev, "first_ms": row["event_ms"], "last_ms": row["event_ms"]}
            else:
                g["count"] += 1
                g["last_ms"] = max(g["last_ms"], row["event_ms"])
                if len(g["linked"]) < 20:
                    g["linked"].append(row["event_id"])
                if sev < g["sev"]:
                    g.update(priority=c["priority"], rep=row, cand=c, sev=sev)
    return out


def _iso_ms(ms: int | None):
    return None if ms is None else datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


def payload(g: dict, event_type: str, event_seq: int, meta: dict, shap_reasons: list[str] | None = None) -> dict:
    r = g["rep"]
    inav, nav = r.get("inav"), r.get("nav")
    return {
        "event_id": f"{g['alert_id']}:-:{event_seq}", "alert_id": g["alert_id"], "event_type": event_type,
        "event_seq": event_seq, "replay_id": None,
        "etf_id": g["etf_id"], "venue": g["venue"], "alert_type": g["alert_type"],
        "priority": g["priority"],
        "scores": {"premium_bps": r.get("premium_bps"), "expected_premium_bps": r.get("expected_premium_bps"),
                   "residual_z": r.get("residual_z"), "anomaly_score": r.get("anomaly_score")},
        "reason_codes": g["cand"]["reasons"], "shap_reason_codes": shap_reasons,
        "model_version": meta["model_version"], "rules_version": meta["rules_version"],
        "scoring_mode": meta["scoring_mode"], "model_unavailable": meta["score_fallback"],
        "facts_version": {
            "INAV": None if not inav else {"effective_time": _iso_ms(inav.eff_ms), "arrival_time": _iso_ms(inav.arr_ms),
                                           "value": inav.value},
            "NAV": None if not nav else {"effective_time": _iso_ms(nav.eff_ms), "arrival_time": _iso_ms(nav.arr_ms),
                                         "value": nav.value}},
        "linked_event_ids": g["linked"], "occurrences_in_batch": g["count"],
        "bucket_start": _iso_ms(g["bucket_start_ms"]),
        "event_time": _iso_ms(r["event_ms"]), "trigger_kafka_ts": _iso_ms(r["kafka_ms"]),
        "batch_id": meta["batch_id"],
    }
