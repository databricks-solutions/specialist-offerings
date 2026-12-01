"""Hot-path feature engine (pure Python; shared by etf_hot and the offline recompute / training).

State per (ETF, venue): last quote, EWMA spread, EWMA premium, EWMA residual variance, counters, and the
last applied (partition, offset) so a retried batch doesn't apply the same events twice. One extra row
(IDX, IDX) holds recent index ticks. Events must be fed in (kafka_ts, partition, offset) order.

phase1(event) computes features and updates the price-side state; after the batch is scored, phase2(row, expected)
computes the residual z-score against the per-(ETF, venue) residual variance and updates it.
"""
import bisect
import json
import math

from framework.asof import Fact
from framework.config import (EWMA_PREMIUM_ALPHA, EWMA_RESID_ALPHA, EWMA_SPREAD_ALPHA, IDX_HIST_SECS, INAV_MAX_AGE_S,
                               INDEX_ID, RESID_VAR_FLOOR, RESID_VAR_INIT, WARMUP_OBS)

DISPERSION_MAX_AGE_MS = 30_000
SPREAD_WARMUP_OBS = 20
CA_WINDOW_MS = 24 * 3600 * 1000


def _new_state():
    return {"last_bid": None, "last_ask": None, "last_quote_ms": None, "observed_since_ms": None, "ewma_spread_bps": None,
            "ewma_premium_bps": None, "ewma_var_resid": RESID_VAR_INIT, "n_obs": 0, "n_resid": 0,
            "last_partition": None, "last_offset": -1}


class FeatureEngine:
    def __init__(self, master: dict, stale_max_age_s: float = 30.0):
        self.master = master                       # etf_id -> {"beta": ...}
        self.vs: dict = {}                         # (etf, venue) -> state dict
        self.by_etf: dict = {}                     # etf -> {venue: state dict} (same objects)
        self.idx: list = []                        # [[kafka_ms, event_ms, level], ...] ascending kafka_ms
        self.idx_meta = {"last_partition": None, "last_offset": -1}
        self._ik, self._ie = [], []
        self.dirty: set = set()
        self.stale_ms = int(stale_max_age_s * 1000)

    # ------------------------------------------------------------- state I/O (Lakebase rows)
    def load(self, rows: list[dict]):
        for r in rows:
            if r["etf_id"] == INDEX_ID:
                self.idx = json.loads(r["idx_hist"]) if isinstance(r.get("idx_hist"), str) else (r.get("idx_hist") or [])
                self.idx_meta = {"last_partition": r.get("last_partition"), "last_offset": r.get("last_offset") or -1}
                self._reindex()
                continue
            s = _new_state()
            for k in s:
                if k in ("last_quote_ms", "observed_since_ms"):
                    q = r.get("last_quote_time" if k == "last_quote_ms" else "observed_since")
                    s[k] = int(q.timestamp() * 1000) if q is not None else None
                elif r.get(k) is not None:
                    s[k] = r[k]
            self.vs[(r["etf_id"], r["venue"])] = s
            self.by_etf.setdefault(r["etf_id"], {})[r["venue"]] = s

    def dump(self) -> list[dict]:
        out = []
        for key in sorted(self.dirty):
            if key == (INDEX_ID, INDEX_ID):
                out.append({"etf_id": INDEX_ID, "venue": INDEX_ID, "idx_hist": json.dumps(self.idx), **self.idx_meta})
                continue
            s = self.vs[key]
            out.append({"etf_id": key[0], "venue": key[1], **s})
        return out

    # ------------------------------------------------------------- helpers
    def _idx_at(self, kafka_ms: int, event_ms: int | None = None):
        """Latest index level that arrived by kafka_ms (and, if given, with event time <= event_ms).
        Index ticks come from one partition, so kafka and event times are both ascending in self.idx."""
        hi = bisect.bisect_right(self._ik, kafka_ms)
        if event_ms is not None:
            hi = bisect.bisect_right(self._ie, event_ms, 0, hi)
        return self.idx[hi - 1][2] if hi else None

    def _reindex(self):
        self._ik = [x[0] for x in self.idx]
        self._ie = [x[1] for x in self.idx]

    @staticmethod
    def _applies(s, partition, offset):
        return not (s["last_partition"] == partition and offset <= s["last_offset"])

    # ------------------------------------------------------------- phase 1
    def phase1(self, ev: dict, facts: dict, ctx: dict | None) -> dict | None:
        """ev: event_id, etf_id, venue, msg_type, bid, ask, trade_price, event_ms, kafka_ms, partition, offset.
        facts: {"INAV": Fact|None, "NAV": Fact|None, "CA": Fact|None} chosen by asof.pick."""
        if ev["msg_type"] == "INDEX":
            if self._applies(self.idx_meta, ev["partition"], ev["offset"]):
                self.idx.append([ev["kafka_ms"], ev["event_ms"], ev["trade_price"]])
                cutoff = ev["kafka_ms"] - IDX_HIST_SECS * 1000
                if self.idx[0][0] < cutoff:
                    self.idx = [x for x in self.idx if x[0] >= cutoff]
                self._reindex()
                self.idx_meta = {"last_partition": ev["partition"], "last_offset": ev["offset"]}
                self.dirty.add((INDEX_ID, INDEX_ID))
            return None

        etf, venue = ev["etf_id"], ev["venue"]
        key = (etf, venue)
        s = self.vs.get(key)
        if s is None:
            s = self.vs[key] = _new_state()
            self.by_etf.setdefault(etf, {})[venue] = s
        apply = self._applies(s, ev["partition"], ev["offset"])
        inav, nav, ca = facts.get("INAV"), facts.get("NAV"), facts.get("CA")
        t = ev["event_ms"]

        bid = ask = spread_bps = trade_dev_bps = None
        crossed = locked = False
        if ev["msg_type"] == "QUOTE":
            bid, ask = ev["bid"], ev["ask"]
            px = (bid + ask) / 2.0
            spread_bps = (ask - bid) / px * 1e4
            crossed, locked = bid > ask, bid == ask
        else:  # TRADE
            px = ev["trade_price"]
            if s["last_bid"] is not None:
                qmid = (s["last_bid"] + s["last_ask"]) / 2.0
                trade_dev_bps = (px / qmid - 1.0) * 1e4

        inav_age_s = (t - inav.eff_ms) / 1000.0 if inav else None
        inav_fresh = inav is not None and inav.value and inav_age_s <= INAV_MAX_AGE_S
        premium = (px / inav.value - 1.0) * 1e4 if inav_fresh else None     # stale iNAV: no premium
        nav_premium = (px / nav.value - 1.0) * 1e4 if nav and nav.value else None
        idx_now = self._idx_at(ev["kafka_ms"])
        idx_then = self._idx_at(ev["kafka_ms"], inav.eff_ms) if inav_fresh else None
        index_move = (idx_now / idx_then - 1.0) * 1e4 if idx_now and idx_then else None

        dispersion = None
        stale_venues = []
        # A venue is stale only if another venue has been observed without a break since before its last quote: after
        # a gap in our own observation (a hot-path outage or restart) every streak restarts, so silence we did not watch
        # is never called stale.
        streak = {v: (x["observed_since_ms"] if x["last_quote_ms"] is not None and x["observed_since_ms"] is not None
                      and t - x["last_quote_ms"] <= self.stale_ms else None)
                  for v, x in self.by_etf.get(etf, {}).items()}
        for v2, s2 in self.by_etf.get(etf, {}).items():
            if v2 == venue or s2["last_quote_ms"] is None:
                continue
            age = t - s2["last_quote_ms"]
            # watched: another venue has been seen without a break since before v2's last quote, or for longer than the
            # window (so v2 stayed silent for a whole window we were watching)
            watched = any(since is not None and (since <= s2["last_quote_ms"] or t - since > self.stale_ms)
                          for v, since in streak.items() if v != v2)
            if age > self.stale_ms and watched:
                stale_venues.append((v2, age / 1000.0))
            elif age <= DISPERSION_MAX_AGE_MS and s2["last_bid"] is not None:
                m2 = (s2["last_bid"] + s2["last_ask"]) / 2.0
                d = abs(px / m2 - 1.0) * 1e4
                dispersion = d if dispersion is None else max(dispersion, d)
        stale_venues.sort()

        ewma_spread_prev, ewma_prem_prev, n_obs_prev = s["ewma_spread_bps"], s["ewma_premium_bps"], s["n_obs"]
        spread_ratio = spread_bps / ewma_spread_prev if spread_bps is not None and ewma_spread_prev else None
        beta = float(self.master.get(etf, {}).get("beta", 1.0))
        ctx = ctx or {}

        if apply:
            if ev["msg_type"] == "QUOTE":
                if s["last_quote_ms"] is None or t - s["last_quote_ms"] > self.stale_ms:
                    s["observed_since_ms"] = t                       # a new unbroken run of observed quotes starts
                s["last_bid"], s["last_ask"], s["last_quote_ms"] = bid, ask, t
                if not crossed and not locked:
                    s["ewma_spread_bps"] = spread_bps if ewma_spread_prev is None else \
                        (1 - EWMA_SPREAD_ALPHA) * ewma_spread_prev + EWMA_SPREAD_ALPHA * spread_bps
                if premium is not None:
                    s["ewma_premium_bps"] = premium if ewma_prem_prev is None else \
                        (1 - EWMA_PREMIUM_ALPHA) * ewma_prem_prev + EWMA_PREMIUM_ALPHA * premium
                s["n_obs"] += 1
            s["last_partition"], s["last_offset"] = ev["partition"], ev["offset"]
            self.dirty.add(key)

        im = index_move if index_move is not None else 0.0
        return {
            "event_id": ev["event_id"], "etf_id": etf, "venue": venue, "msg_type": ev["msg_type"],
            "event_ms": t, "kafka_ms": ev["kafka_ms"], "kafka_partition": ev["partition"], "kafka_offset": ev["offset"],
            "bid": bid, "ask": ask, "px": px, "premium_bps": premium, "nav_premium_bps": nav_premium,
            "spread_bps": spread_bps, "spread_ratio": spread_ratio, "dispersion_bps": dispersion,
            "inav_age_s": inav_age_s, "index_move_bps": index_move, "ewma_premium_bps": ewma_prem_prev,
            "ewma_spread_prev": ewma_spread_prev, "n_obs_prev": n_obs_prev,
            "trade_dev_bps": trade_dev_bps, "crossed": crossed, "locked": locked, "stale_venues": stale_venues,
            "beta": beta, "vol_30m_bps": ctx.get("vol_30m_bps"), "volume_ratio": ctx.get("volume_ratio"),
            "ca_flag": bool(ca and ca.eff_ms >= t - CA_WINDOW_MS),
            "inav": inav, "nav": nav, "inav_stale": inav is not None and not inav_fresh, "_apply": apply,
            # model inputs (filled)
            "beta_x_index_bps": beta * im, "index_move_bps_f": im,
            "ewma_premium_bps_f": ewma_prem_prev if ewma_prem_prev is not None else 0.0,
            "inav_age_s_f": inav_age_s if inav_age_s is not None else 0.0,
            "spread_bps_f": spread_bps if spread_bps is not None else (ewma_spread_prev or 0.0),
            "vol_30m_bps_f": ctx.get("vol_30m_bps") or 0.0,
            "premium_bps_f": premium if premium is not None else 0.0,
            "spread_ratio_f": spread_ratio if spread_ratio is not None else 1.0,
            "dispersion_bps_f": dispersion if dispersion is not None else 0.0,
            "abs_trade_dev_bps": abs(trade_dev_bps) if trade_dev_bps is not None else 0.0,
        }

    # ------------------------------------------------------------- phase 2
    def phase2(self, row: dict, expected: float | None, residual: float | None):
        s = self.vs[(row["etf_id"], row["venue"])]
        row["warm"] = s["n_resid"] >= WARMUP_OBS
        if expected is None or residual is None or row["premium_bps"] is None:
            row["residual_z"] = None
            return row
        var_prev = s["ewma_var_resid"]
        row["residual_z"] = residual / math.sqrt(max(var_prev, RESID_VAR_FLOOR))
        if row["_apply"]:
            clipped = min(residual * residual, 25.0 * var_prev)   # anomalies don't inflate the threshold
            s["ewma_var_resid"] = (1 - EWMA_RESID_ALPHA) * var_prev + EWMA_RESID_ALPHA * clipped
            s["n_resid"] += 1
        return row


def model_frame_columns():
    """Column mapping from engine rows to the model input frame."""
    return {"index_move_bps": "index_move_bps_f", "beta": "beta", "beta_x_index_bps": "beta_x_index_bps",
            "ewma_premium_bps": "ewma_premium_bps_f", "inav_age_s": "inav_age_s_f", "spread_bps_f": "spread_bps_f",
            "vol_30m_bps": "vol_30m_bps_f", "premium_bps_f": "premium_bps_f", "spread_ratio_f": "spread_ratio_f",
            "dispersion_bps_f": "dispersion_bps_f", "abs_trade_dev_bps": "abs_trade_dev_bps"}


def fact_from_row(r: dict) -> Fact:
    return Fact(r["fact_type"], int(r["effective_time"].timestamp() * 1000), int(r["arrival_time"].timestamp() * 1000),
                int(r["kafka_partition"]), int(r["kafka_offset"]), r.get("value"), r.get("ca_type"))
