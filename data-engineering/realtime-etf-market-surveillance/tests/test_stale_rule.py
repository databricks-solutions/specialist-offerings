"""Unit test of the stale-quote rule. Run: PYTHONPATH=src python3 -m pytest tests/  (or PYTHONPATH=src python3 tests/test_stale_rule.py)
1. a hot-path gap (nobody observed for 60 s) must not make any venue look stale;
2. a venue that goes quiet while the others keep quoting is flagged once it has been silent for the 30 s window;
3. a venue that went quiet during the gap and stays quiet is flagged once we have watched it stay silent for 30 s."""
from framework.features import FeatureEngine

V = ["XNAS", "ARCX", "BATS"]


def flags(schedule):
    e, out = FeatureEngine({"ETF001": {"beta": 1.0}}), []
    for off, (t, v) in enumerate(sorted(schedule), 1):
        ev = {"event_id": f"q{off}", "etf_id": "ETF001", "venue": v, "msg_type": "QUOTE", "bid": 99.99, "ask": 100.01,
              "trade_price": None, "event_ms": int(t * 1000), "kafka_ms": int(t * 1000), "partition": 0, "offset": off}
        r = e.phase1(ev, {"INAV": None, "NAV": None, "CA": None}, None)
        if r and r["stale_venues"]:
            out.append((t, [x[0] for x in r["stale_venues"]]))
    return out


def quotes(t0, t1, venues):
    return [(t + i * 0.3, v) for t in range(t0, t1) for i, v in enumerate(V) if v in venues]


def test_stale_rule():
    gap = flags(quotes(0, 60, V) + quotes(120, 180, V))
    quiet = flags(quotes(0, 40, V) + quotes(40, 120, ["XNAS", "ARCX"]))
    across = flags(quotes(0, 60, V) + quotes(120, 200, ["XNAS", "ARCX"]))
    assert gap == [], gap
    assert quiet and quiet[0][1] == ["BATS"] and 69 <= quiet[0][0] <= 71, quiet[:1]
    assert across and across[0][1] == ["BATS"] and 149 <= across[0][0] <= 152, across[:1]
    return {"test": "stale_rule", "gap_flags": len(gap), "quiet_first_flag_s": quiet[0][0],
            "across_gap_first_flag_s": across[0][0], "result": "PASS"}


if __name__ == "__main__":
    print(test_stale_rule())
