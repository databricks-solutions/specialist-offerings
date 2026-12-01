"""Offline replay of the simulator through the same as-of / feature / decision code as the hot path.
Used for model training (clean data). Kafka coordinates are synthesized: arrival = send time + 5 ms,
partition = crc32(key) mod partitions, per-partition offsets."""
import math
import zlib
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from framework.asof import Fact
from synthetic.simulator import Market, Scenario

PARTITIONS = {"etf-prices": 8, "etf-facts": 4}


def _ms(iso_s: str) -> int:
    return int(datetime.fromisoformat(iso_s.replace("Z", "+00:00")).timestamp() * 1000)


def simulate(n_etfs: int, seed: int, minutes: float, inject: bool = False, dt: float = 0.05):
    start = datetime(2026, 1, 5, 14, 30, tzinfo=timezone.utc)
    sc = Scenario(Market(n_etfs, seed=seed), start, inject=inject)
    end = start + timedelta(minutes=minutes)
    offs = defaultdict(int)
    events, facts = [], []
    while sc.t < end:
        sc.step(dt)
        for it in sc.due(sc.t):
            part = zlib.crc32(it.key.encode()) % PARTITIONS[it.topic]
            off = offs[(it.topic, part)]
            offs[(it.topic, part)] += 1
            kafka_ms = int(it.send_at.timestamp() * 1000) + 5
            pl = it.payload
            if it.topic == "etf-prices":
                events.append({"event_id": pl["event_id"], "etf_id": pl["etf_id"], "venue": pl["venue"],
                               "msg_type": pl["msg_type"], "bid": pl["bid"], "ask": pl["ask"],
                               "trade_price": pl["trade_price"], "trade_size": pl["trade_size"],
                               "event_ms": _ms(pl["event_time"]), "kafka_ms": kafka_ms, "partition": part, "offset": off})
            else:
                facts.append((pl["etf_id"], Fact(pl["fact_type"], _ms(pl["effective_time"]), kafka_ms, part, off,
                                                 pl["value"], pl["ca_type"])))
    events.sort(key=lambda e: (e["kafka_ms"], e["partition"], e["offset"]))
    return sc, events, facts


def facts_index(facts) -> dict:
    idx: dict = {}
    for etf_id, f in facts:
        idx.setdefault((etf_id, f.fact_type), []).append(f)
    return idx


def context_at(minute_mids: dict, minute_vol: dict, t_ms: int) -> dict:
    """vol_30m_bps (stddev of 1-minute mid log returns, bps) and volume_ratio over the 30 min before t_ms.
    Same definitions as framework.context (published by the publish_context job)."""
    out = {}
    m_end = t_ms // 60000
    for etf, mids in minute_mids.items():
        ks = [k for k in sorted(mids) if m_end - 30 < k <= m_end]
        rets = [math.log(mids[b] / mids[a]) * 1e4 for a, b in zip(ks, ks[1:])]
        vol = None
        if len(rets) >= 2:
            mu = sum(rets) / len(rets)
            vol = math.sqrt(sum((r - mu) ** 2 for r in rets) / (len(rets) - 1))
        vv = minute_vol.get(etf, {})
        v30 = sum(v for k, v in vv.items() if m_end - 30 < k <= m_end)
        v5 = sum(v for k, v in vv.items() if m_end - 5 < k <= m_end)
        out[etf] = {"vol_30m_bps": vol, "volume_ratio": v5 / max(v30 / 6.0, 1.0)}
    return out


def chunks_with_context(events: list[dict], every_ms: int = 300_000):
    """Yield (chunk_events, ctx) where ctx is recomputed every 5 minutes from the data seen so far,
    mimicking the publish_context job (context is up to 5 minutes stale)."""
    minute_mids: dict = defaultdict(dict)
    minute_vol: dict = defaultdict(lambda: defaultdict(int))
    if not events:
        return
    t0 = events[0]["kafka_ms"]
    ctx, boundary, cur = {}, t0 + every_ms, []
    for e in events:
        if e["kafka_ms"] >= boundary:
            yield cur, ctx
            ctx = context_at(minute_mids, minute_vol, boundary)
            boundary += every_ms
            cur = []
        cur.append(e)
        if e["msg_type"] == "QUOTE":
            minute_mids[e["etf_id"]][e["event_ms"] // 60000] = (e["bid"] + e["ask"]) / 2
        elif e["msg_type"] == "TRADE":
            minute_vol[e["etf_id"]][e["event_ms"] // 60000] += e["trade_size"] or 0
    if cur:
        yield cur, ctx
