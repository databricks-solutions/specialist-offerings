"""Synthetic ETF market: fair values, a market index, multi-venue quotes and trades, iNAV/NAV/CA facts,
injected market anomalies (ground truth) and facts faults (bad iNAV + restatement, late iNAV).

Used by the producer (real time) and by model training (offline, simulated time), so both see one process.

Model of the market:
  index I(t): random walk, sigma_idx bps per sqrt(s)
  fair value V_i(t): dV/V = beta_i * dI/I + sigma_i dW        (per-ETF beta and idiosyncratic vol)
  quoted mid at venue v: V_i * (1 + prem_i + ou_i + venue noise)  (structural premium + mean-reverting noise)
  iNAV_i published every 15 s = V_i(t_eff) * (1 + calc noise); NAV every 5 min; CA occasionally
So the premium vs iNAV is mostly beta_i * index move since the iNAV was struck + prem_i + noise:
the expected-premium model can learn that, and residuals expose genuine dislocations.
"""
import heapq
import math
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import numpy as np

from framework.config import INDEX_ID, VENUES

INAV_EVERY_S = 15.0
NAV_EVERY_S = 300.0
QUOTE_RATE_PER_VENUE = 1.2     # quotes / s per (ETF, venue)
TRADE_RATE_PER_VENUE = 0.13    # trades / s per (ETF, venue)
INDEX_TICK_S = 1.0


def iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


@dataclass
class Overlay:
    anomaly_id: str
    kind: str              # DISLOCATION | CROSSED | STALE_VENUE | SPREAD_BLOWOUT | FAT_FINGER
    etf: int
    venue: str | None      # None = all venues
    start: datetime
    end: datetime
    magnitude: float


@dataclass(order=True)
class Pending:
    send_at: datetime
    seq: int
    topic: str = field(compare=False)
    key: str = field(compare=False)
    payload: dict = field(compare=False)


class Market:
    def __init__(self, n_etfs: int = 50, seed: int = 7):
        self.rng = np.random.default_rng(seed)
        r = np.random.default_rng(1000 + n_etfs)            # static master, independent of the run seed
        self.etfs = [f"ETF{i:03d}" for i in range(1, n_etfs + 1)]
        volatile = set(r.choice(n_etfs, size=max(1, n_etfs // 10), replace=False).tolist())
        self.master = []
        for i, e in enumerate(self.etfs):
            self.master.append({
                "etf_id": e,
                "beta": float(r.uniform(0.3, 1.6)),
                "sigma_bps": float(r.uniform(0.3, 1.5) * (3.0 if i in volatile else 1.0)),
                "prem_bps": float(r.normal(0, 8)),
                "spread_bps": float(r.uniform(2, 15)),
                "px0": float(r.uniform(20, 400)),
                "volatile": i in volatile,
            })
        self.sigma_idx = 1.5
        self.idx = 5000.0
        self.V = np.array([m["px0"] for m in self.master])
        self.ou = np.zeros(n_etfs)
        self.overlays: list[Overlay] = []
        self.seq = 0

    # ------------------------------------------------------------------ dynamics
    def advance(self, dt: float):
        z = self.rng.standard_normal()
        d_idx = self.sigma_idx * 1e-4 * math.sqrt(dt) * z
        self.idx *= math.exp(d_idx)
        for i, m in enumerate(self.master):
            dv = m["beta"] * d_idx + m["sigma_bps"] * 1e-4 * math.sqrt(dt) * self.rng.standard_normal()
            self.V[i] *= math.exp(dv)
        # OU premium noise (bps), mean reversion ~ 30 s, stationary sd ~ 3 bps
        theta, sd = 1 / 30.0, 3.0
        self.ou += -theta * self.ou * dt + sd * math.sqrt(2 * theta * dt) * self.rng.standard_normal(len(self.ou))

    def _active(self, i: int, venue: str, t: datetime, kind: str):
        for o in self.overlays:
            if o.etf == i and o.kind == kind and (o.venue is None or o.venue == venue) and o.start <= t <= o.end:
                return o
        return None

    def mid(self, i: int, venue: str, t: datetime) -> float:
        m = self.master[i]
        bps = m["prem_bps"] + self.ou[i] + self.rng.normal(0, 1.0)
        o = self._active(i, venue, t, "DISLOCATION")
        if o:
            bps += o.magnitude
        return float(self.V[i] * (1 + bps * 1e-4))

    def _next_id(self, prefix: str) -> str:
        self.seq += 1
        return f"{prefix}-{self.seq}-{uuid.uuid4().hex[:8]}"

    def quote(self, i: int, venue: str, t: datetime) -> dict | None:
        if self._active(i, venue, t, "STALE_VENUE"):
            return None                                     # venue stopped quoting
        m = self.master[i]
        mid = self.mid(i, venue, t)
        spread = m["spread_bps"] * float(self.rng.lognormal(0, 0.2))
        o = self._active(i, venue, t, "SPREAD_BLOWOUT")
        if o:
            spread *= o.magnitude
        bid, ask = mid * (1 - spread * 5e-5), mid * (1 + spread * 5e-5)
        if self._active(i, venue, t, "CROSSED"):
            bid, ask = mid * (1 + 2e-4), mid * (1 - 2e-4)   # crossed by ~4 bps
        return {"event_id": self._next_id("q"), "etf_id": m["etf_id"], "venue": venue, "msg_type": "QUOTE",
                "bid": round(bid, 4), "ask": round(ask, 4), "bid_size": int(self.rng.integers(1, 50)) * 100,
                "ask_size": int(self.rng.integers(1, 50)) * 100, "trade_price": None, "trade_size": None,
                "event_time": iso(t)}

    def trade(self, i: int, venue: str, t: datetime, fat_finger: float | None = None) -> dict | None:
        if self._active(i, venue, t, "STALE_VENUE"):
            return None
        m = self.master[i]
        mid = self.mid(i, venue, t)
        side = 1 if self.rng.random() < 0.5 else -1
        px = mid * (1 + side * m["spread_bps"] * 5e-5)
        if fat_finger is not None:
            px = mid * (1 + fat_finger * 1e-4)
        return {"event_id": self._next_id("t"), "etf_id": m["etf_id"], "venue": venue, "msg_type": "TRADE",
                "bid": None, "ask": None, "bid_size": None, "ask_size": None,
                "trade_price": round(px, 4), "trade_size": int(self.rng.integers(1, 20)) * 100, "event_time": iso(t)}

    def index_tick(self, t: datetime) -> dict:
        return {"event_id": self._next_id("i"), "etf_id": INDEX_ID, "venue": INDEX_ID, "msg_type": "INDEX",
                "bid": None, "ask": None, "bid_size": None, "ask_size": None,
                "trade_price": round(self.idx, 4), "trade_size": None, "event_time": iso(t)}

    def fact(self, i: int, fact_type: str, t: datetime, value: float | None = None, ca_type: str | None = None,
             restates: str | None = None) -> dict:
        if value is None and fact_type in ("INAV", "NAV"):
            value = float(self.V[i] * (1 + self.rng.normal(0, 0.5) * 1e-4))
        return {"fact_event_id": self._next_id("f"), "etf_id": self.master[i]["etf_id"], "fact_type": fact_type,
                "effective_time": iso(t), "value": None if value is None else round(value, 6), "ca_type": ca_type,
                "source_publish_time": iso(t + timedelta(milliseconds=200)), "restates": restates}


class Scenario:
    """Drives a Market over time and yields (topic, key, payload, send_at) in send order.

    inject=True adds market anomalies (ground truth in self.anomalies) and facts faults (self.fact_faults).
    rate_mult(t) scales the price event rate (bursts).
    """

    def __init__(self, market: Market, start: datetime, inject: bool = True, rate_mult=None,
                 anomaly_every_s: float = 20.0, bad_inav_every_s: float = 90.0, late_inav_every_s: float = 60.0):
        self.m, self.t, self.inject = market, start, inject
        self.rate_mult = rate_mult or (lambda t: 1.0)
        self.anomaly_every_s, self.bad_every, self.late_every = anomaly_every_s, bad_inav_every_s, late_inav_every_s
        n = len(market.etfs)
        self.next_inav = [start + timedelta(seconds=INAV_EVERY_S * k / n) for k in range(n)]
        self.next_nav = [start + timedelta(seconds=NAV_EVERY_S * k / n) for k in range(n)]
        self.next_idx = start
        self.next_ca = start + timedelta(seconds=float(market.rng.uniform(120, 600)))
        self.queue: list[Pending] = []
        self.qseq = 0
        self.anomalies: list[dict] = []
        self.fact_faults: list[dict] = []
        r = market.rng
        self.next_anom = start + timedelta(seconds=float(r.exponential(anomaly_every_s)) + 60)  # 60 s warm-up
        self.next_bad = start + timedelta(seconds=float(r.exponential(bad_inav_every_s)) + 90)
        self.next_late = start + timedelta(seconds=float(r.exponential(late_inav_every_s)) + 90)

    def _push(self, topic, key, payload, send_at):
        self.qseq += 1
        heapq.heappush(self.queue, Pending(send_at, self.qseq, topic, key, payload))

    def _schedule_anomaly(self):
        m, r, t = self.m, self.m.rng, self.t
        kind = r.choice(["DISLOCATION", "CROSSED", "STALE_VENUE", "SPREAD_BLOWOUT", "FAT_FINGER"],
                        p=[0.3, 0.15, 0.15, 0.2, 0.2])
        i = int(r.integers(len(m.etfs)))
        venue = None if kind == "DISLOCATION" else str(r.choice(VENUES))
        aid = f"A-{uuid.uuid4().hex[:10]}"
        if kind == "FAT_FINGER":
            mag = float(r.choice([-1, 1]) * r.uniform(300, 600))
            tr = m.trade(i, venue, t, fat_finger=mag)
            if tr:
                self._push("etf-prices", tr["etf_id"], tr, t)
                self.anomalies.append({"anomaly_id": aid, "kind": kind, "etf_id": m.etfs[i], "venue": venue,
                                       "start_time": t, "end_time": t, "magnitude": mag, "event_id": tr["event_id"]})
            return
        dur = {"DISLOCATION": (30, 90), "CROSSED": (5, 15), "STALE_VENUE": (60, 60), "SPREAD_BLOWOUT": (20, 40)}[kind]
        mag = {"DISLOCATION": float(r.choice([-1, 1]) * r.uniform(40, 150)), "CROSSED": 0.0,
               "STALE_VENUE": 0.0, "SPREAD_BLOWOUT": float(r.uniform(6, 10))}[kind]
        end = t + timedelta(seconds=float(r.uniform(*dur)))
        m.overlays.append(Overlay(aid, kind, i, venue, t, end, mag))
        self.anomalies.append({"anomaly_id": aid, "kind": kind, "etf_id": m.etfs[i], "venue": venue,
                               "start_time": t, "end_time": end, "magnitude": mag, "event_id": None})

    def step(self, dt: float):
        """Advance by dt seconds and enqueue everything generated in the interval."""
        m, r = self.m, self.m.rng
        self.t += timedelta(seconds=dt)
        t = self.t
        m.advance(dt)
        m.overlays = [o for o in m.overlays if o.end >= t - timedelta(seconds=5)]
        mult = self.rate_mult(t)
        for i in range(len(m.etfs)):
            for v in VENUES:
                for _ in range(r.poisson(QUOTE_RATE_PER_VENUE * dt * mult)):
                    q = m.quote(i, v, t)
                    if q:
                        self._push("etf-prices", q["etf_id"], q, t)
                for _ in range(r.poisson(TRADE_RATE_PER_VENUE * dt * mult)):
                    tr = m.trade(i, v, t)
                    if tr:
                        self._push("etf-prices", tr["etf_id"], tr, t)
            if t >= self.next_inav[i]:
                self.next_inav[i] += timedelta(seconds=INAV_EVERY_S)
                self._emit_inav(i, t)
            if t >= self.next_nav[i]:
                self.next_nav[i] += timedelta(seconds=NAV_EVERY_S)
                f = m.fact(i, "NAV", t)
                self._push("etf-facts", f["etf_id"], f, t)
        if t >= self.next_idx:
            self.next_idx += timedelta(seconds=INDEX_TICK_S)
            x = m.index_tick(t)
            self._push("etf-prices", INDEX_ID, x, t)
        if t >= self.next_ca:
            self.next_ca = t + timedelta(seconds=float(r.uniform(300, 900)))
            i = int(r.integers(len(m.etfs)))
            f = m.fact(i, "CA", t, ca_type="DIVIDEND")
            self._push("etf-facts", f["etf_id"], f, t)
        if self.inject and t >= self.next_anom:
            self.next_anom = t + timedelta(seconds=float(r.exponential(self.anomaly_every_s)))
            self._schedule_anomaly()

    def _emit_inav(self, i: int, t: datetime):
        m, r = self.m, self.m.rng
        if self.inject and t >= self.next_bad:
            # Bad iNAV (1-2% off), restated with the correct value 20-60 s later. Not a market anomaly.
            self.next_bad = t + timedelta(seconds=float(r.exponential(self.bad_every)))
            good = float(m.V[i] * (1 + r.normal(0, 0.5) * 1e-4))
            bad = good * (1 + float(r.choice([-1, 1]) * r.uniform(0.01, 0.02)))
            f_bad = m.fact(i, "INAV", t, value=bad)
            self._push("etf-facts", f_bad["etf_id"], f_bad, t)
            delay = float(r.uniform(20, 60))
            f_fix = m.fact(i, "INAV", t, value=good, restates=f_bad["fact_event_id"])
            f_fix["source_publish_time"] = iso(t + timedelta(seconds=delay))
            self._push("etf-facts", f_fix["etf_id"], f_fix, t + timedelta(seconds=delay))
            self.fact_faults.append({"fault": "BAD_INAV_RESTATED", "etf_id": m.etfs[i], "effective_time": t,
                                     "fact_event_id": f_bad["fact_event_id"], "restated_by": f_fix["fact_event_id"],
                                     "delay_s": delay, "bad_value": bad, "good_value": good})
            return
        f = m.fact(i, "INAV", t)
        if self.inject and t >= self.next_late:
            # Published on time by the source, ingested late by us (held back 20-60 s).
            self.next_late = t + timedelta(seconds=float(r.exponential(self.late_every)))
            delay = float(r.uniform(20, 60))
            self._push("etf-facts", f["etf_id"], f, t + timedelta(seconds=delay))
            self.fact_faults.append({"fault": "LATE_INAV", "etf_id": m.etfs[i], "effective_time": t,
                                     "fact_event_id": f["fact_event_id"], "restated_by": None, "delay_s": delay,
                                     "bad_value": None, "good_value": f["value"]})
            return
        self._push("etf-facts", f["etf_id"], f, t)

    def due(self, now: datetime):
        """Pop everything whose send time has come."""
        out = []
        while self.queue and self.queue[0].send_at <= now:
            out.append(heapq.heappop(self.queue))
        return out


def now_utc() -> datetime:
    return datetime.now(timezone.utc)
