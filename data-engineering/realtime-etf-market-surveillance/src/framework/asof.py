"""As-of facts selection (shared by etf_hot and the offline recompute).

Rule: for a price with event time t and arrival a (both epoch ms; arrival = Kafka broker timestamp), use per
fact type the version with effective time <= t AND arrival time <= a, latest by (effective, arrival, offset).
That is "facts as known when the price arrived"; restatements are just later-arriving versions.
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class Fact:
    fact_type: str
    eff_ms: int
    arr_ms: int
    partition: int
    offset: int
    value: float | None
    ca_type: str | None = None


def pick(versions: list[Fact] | None, t_ms: int, a_ms: int) -> Fact | None:
    best = None
    for v in versions or ():
        if v.eff_ms <= t_ms and v.arr_ms <= a_ms:
            if best is None or (v.eff_ms, v.arr_ms, v.offset) > (best.eff_ms, best.arr_ms, best.offset):
                best = v
    return best


def index_facts(facts: list[Fact], etf_ids: list[str]) -> dict:
    """{(etf_id, fact_type): [Fact, ...]} from a flat list of (etf_id, Fact)."""
    out: dict = {}
    for etf_id, f in zip(etf_ids, facts):
        out.setdefault((etf_id, f.fact_type), []).append(f)
    return out
