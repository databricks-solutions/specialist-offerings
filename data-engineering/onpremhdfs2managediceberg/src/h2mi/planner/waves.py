"""Waves: group tables by an explicit `wave` (table config) or by domain, order by priority then size, and report
bytes, partitions, commits and ETA at a given throughput (INI-05, INI-09, §8.4). Pure: inputs are inventory records
and effective table configs.

ETA = bytes / throughput, the DX link being the critical path (INI-09). Commits = ceil(bytes / batch cap) per table,
with the cap already reduced to throughput x 40 min (R11) by planner.batches.cap_batch_bytes.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field

from .batches import cap_batch_bytes


@dataclass
class WaveTable:
    table_id: str
    target: str
    bytes: int
    partitions: int
    commits: int


@dataclass
class Wave:
    name: str
    tables: list[WaveTable] = field(default_factory=list)

    @property
    def bytes(self) -> int:
        return sum(t.bytes for t in self.tables)

    @property
    def partitions(self) -> int:
        return sum(t.partitions for t in self.tables)

    @property
    def commits(self) -> int:
        return sum(t.commits for t in self.tables)

    def eta_s(self, throughput_bytes_per_s: float | None) -> float | None:
        return self.bytes / throughput_bytes_per_s if throughput_bytes_per_s else None


def plan_waves(items: list[tuple], *, batch_target_bytes: int, throughput_bytes_per_s: float | None = None,
               max_wave_bytes: int | None = None, priority: dict[str, int] | None = None) -> list[Wave]:
    """`items` = [(EffectiveTable, InventoryRecord)]. A wave without an explicit name is `domain:<domain>`; a wave
    over `max_wave_bytes` is split into `<name>#2`, `#3`, ... keeping the largest tables first."""
    cap = cap_batch_bytes(batch_target_bytes, throughput_bytes_per_s)
    groups: dict[str, list[WaveTable]] = {}
    for e, rec in items:
        name = e.table.wave or f"domain:{e.table.domain}"
        commits = max(1, math.ceil(rec.bytes / cap)) if rec.bytes else 1
        groups.setdefault(name, []).append(WaveTable(rec.table_id, e.target_fq, rec.bytes, rec.partitions, commits))
    prio = priority or {}
    waves: list[Wave] = []
    for name in sorted(groups, key=lambda n: (prio.get(n, 100), n)):
        tables = sorted(groups[name], key=lambda t: (-t.bytes, t.table_id))
        if not max_wave_bytes:
            waves.append(Wave(name, tables))
            continue
        cur, n = Wave(name), 1
        for t in tables:
            if cur.tables and cur.bytes + t.bytes > max_wave_bytes:
                waves.append(cur)
                n += 1
                cur = Wave(f"{name}#{n}")
            cur.tables.append(t)
        waves.append(cur)
    return waves


def report(waves: list[Wave], throughput_bytes_per_s: float | None = None) -> list[dict]:
    out = []
    for w in waves:
        eta = w.eta_s(throughput_bytes_per_s)
        out.append({"wave": w.name, "tables": len(w.tables), "bytes": w.bytes, "partitions": w.partitions,
                    "commits": w.commits, "eta_hours": round(eta / 3600, 2) if eta is not None else None,
                    "members": [t.table_id for t in w.tables]})
    return out
