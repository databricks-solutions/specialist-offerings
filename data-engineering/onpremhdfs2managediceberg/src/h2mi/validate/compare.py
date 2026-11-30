"""Compare source and target fingerprints; set VALIDATED / VERIFIED / FAILED (VAL-04, VAL-07, VAL-10, VAL-12).

Tier M (gates the watermark, VAL-04): source Observation vs the commit's metadata.
    rows        observed rows == snapshot added-records (appends / overwrites) == sum(record_count) of added files
    nulls       per column, where Iceberg kept a null count
    min / max   per orderable column, where Iceberg kept bounds (strings, floats, binary are not compared: bounds are
                truncated or NaN-ordered)
  MATCH -> VALIDATED; any difference -> FAILED with the list; columns without metrics are `unchecked` and listed
  (row counts are always checked: added files' record_count, and for replaces the replaced scope's records)
L2 (asynchronous, VAL-12): (count, hash_sum) equal -> VERIFIED, else FAILED (-> drill-down + RESTORE, §8.10).

Both sides are written to validation_events (side SRC / TGT, level M / L2S / L2F, metrics map, MATCH / MISMATCH) and
the decision to cycle_events; `pending_l2` lists VALIDATED cycles still waiting for their L2.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .fingerprints import CommitMetrics, Metrics

M, L2S, L2F = "M", "L2S", "L2F"


@dataclass
class Outcome:
    level: str
    match: bool
    mismatches: list[str] = field(default_factory=list)
    unchecked: list[str] = field(default_factory=list)

    @property
    def result(self) -> str:
        return "MATCH" if self.match else "MISMATCH"


def compare_m(src: Metrics | None, tgt: CommitMetrics, *, expect_added_records: bool = True,
              scope: tuple[int, int] | None = None) -> Outcome:
    """`expect_added_records`: True for append / overwrite commits; a MERGE commit's summary counts rewritten rows
    too, so it is checked through its staging commit instead (pass the staging commit's CommitMetrics).
    `scope` = fingerprints.scope_records for partition / table replaces: the replaced scope must hold exactly the
    observed rows and no delete files (old files left next to the new ones fail here, not only in L2-full)."""
    from ..util.errors import BlockedError

    if src is None:
        raise BlockedError("no source fingerprint for a committed batch: recompute it (fingerprints.aggregate on the "
                           "pinned source read) before tier M; never validate without one")
    bad, unchecked = [], []
    if expect_added_records and tgt.added_records is None:
        unchecked.append("added-records")
    if expect_added_records and tgt.added_records is not None and tgt.added_records != src.rows:
        bad.append(f"added-records {tgt.added_records} != source rows {src.rows}")
    if scope is not None:
        n, d = scope
        if n != src.rows:
            bad.append(f"replaced scope holds {n} records at the commit != source rows {src.rows} (old files left?)")
        if d:
            bad.append(f"replaced scope has {d} delete files at the commit")
    if tgt.file_records != src.rows:
        bad.append(f"sum(record_count) of added files {tgt.file_records} != source rows {src.rows}")
    if src.rows and not tgt.files:
        bad.append("no data files were added for a non-empty batch")
    for c, n in src.nulls.items():
        t = tgt.nulls.get(c)
        if t is None:
            unchecked.append(f"null:{c}")
        elif t != n:
            bad.append(f"null count {c}: target {t} != source {n}")
    for c, v in src.mins.items():
        if c not in tgt.mins:
            if src.rows - src.nulls.get(c, 0) > 0:
                unchecked.append(f"bounds:{c}")
            continue
        if tgt.mins[c] is None or tgt.maxs.get(c) is None:
            if src.rows - src.nulls.get(c, 0) > 0:
                unchecked.append(f"bounds:{c}")
            continue
        if tgt.mins[c] != v or tgt.maxs[c] != src.maxs.get(c):
            bad.append(f"bounds {c}: target [{tgt.mins[c]}, {tgt.maxs[c]}] != source [{v}, {src.maxs.get(c)}]")
    return Outcome(M, not bad, bad, unchecked)


def compare_l2(level: str, src: tuple[int, str], tgt: tuple[int, str]) -> Outcome:
    bad = []
    if int(src[0]) != int(tgt[0]):
        bad.append(f"rows: target {tgt[0]} != source {src[0]}")
    if str(src[1]) != str(tgt[1]):
        bad.append(f"hash_sum: target {tgt[1]} != source {src[1]}")
    return Outcome(level, not bad, bad)


def compare_partitions(src: dict[str, tuple[int, str]], tgt: dict[str, tuple[int, str]]) -> Outcome:
    """L2-full per partition (VAL-02): the mismatching partitions are named."""
    bad = [f"partition {p}: source {src.get(p)} target {tgt.get(p)}" for p in sorted(set(src) | set(tgt))
           if src.get(p) != tgt.get(p)]
    return Outcome(L2F, not bad, bad)


def record(store, table_id: str, cycle_id: int, level: str, src_metrics: dict[str, str], tgt_metrics: dict[str, str],
           outcome: Outcome, partition_key: str | None = None, sample: str | None = None) -> None:
    """Both sides + the result into validation_events (VAL-07, VAL-10)."""
    from ..state import events as ev

    rows = []
    for side, m in (("SRC", src_metrics), ("TGT", tgt_metrics)):
        rows.append(ev.event("validation_events", store.run_id, table_id=table_id, cycle_id=cycle_id,
                             partition_key=partition_key, level=level, side=side,
                             metrics={k: str(v) for k, v in m.items()}, result=outcome.result,
                             sample=sample if side == "TGT" else None))
    store.append_rows("validation_events", rows)


def conclude(store, table_id: str, cycle_id: int, level: str, src_metrics: dict[str, str],
             tgt_metrics: dict[str, str], outcome: Outcome, partition_key: str | None = None,
             sample: str | None = None) -> str:
    """decide, THEN record: a crash in between leaves the cycle's status changed (and the L2 re-runnable from the
    status-based queue), never a MISMATCH event with the cycle still VALIDATED."""
    status = decide(store, table_id, cycle_id, outcome)
    record(store, table_id, cycle_id, level, src_metrics, tgt_metrics, outcome, partition_key, sample)
    return status


def decide(store, table_id: str, cycle_id: int, outcome: Outcome) -> str:
    """M: VALIDATED / FAILED; L2: VERIFIED / FAILED -> cycle_events (the state machine's ranks keep it monotone)."""
    status = ("VALIDATED" if outcome.level == M else "VERIFIED") if outcome.match else "FAILED"
    store.cycle_event(table_id, cycle_id, status,
                      error=None if outcome.match else "; ".join(outcome.mismatches)[:2000],
                      details=None if not outcome.unchecked else "unchecked: " + ", ".join(outcome.unchecked))
    return status


def pending_l2(store, table_id: str) -> list[int]:
    """The asynchronous queue: cycles still VALIDATED (by status alone: an L2 whose decision was lost is simply run
    again, it is read-only and pinned to the cycle's version)."""
    states = store.cycles(table_id)
    return sorted(c for c, s in states.items() if s.status == "VALIDATED" and not s.voided)


def sample_partitions(partitions: list[str], n: int, cycle_id: int) -> list[str]:
    """`standard` tier: a rotating sample of `l2_sample_partitions_per_cycle` (deterministic per cycle, covers every
    partition over successive cycles); `financial` passes n <= 0 = all."""
    if n <= 0 or len(partitions) <= n:
        return list(partitions)
    ps = sorted(partitions)
    start = (cycle_id * n) % len(ps)
    return [ps[(start + i) % len(ps)] for i in range(n)]
