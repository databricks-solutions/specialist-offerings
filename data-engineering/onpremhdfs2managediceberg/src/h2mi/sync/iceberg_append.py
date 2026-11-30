"""iceberg-append (INC-02) and the Iceberg historical load (§8.4).

Incremental: the range (wm, current] is resolved by parent walk (inventory.iceberg_meta.ancestry_range), guarded by
planner.modes.resolve_mode (every operation must be append / replace, else the cycle re-resolves to a MERGE mode), then
split into consecutive sub-ranges of about `batch_target_bytes` from the snapshot summaries' `added-files-size`. Each
sub-range is one commit; its `to_wm` is the watermark the tag carries. `replace` snapshots (compaction) add no rows and
are skipped by Iceberg's incremental read, but still advance the watermark.

Historical: one read pinned at S0 (`snapshot-id`), batched by identity partition values from `<src>.partitions` when
the table is identity-partitioned; otherwise one batch (a finding when it exceeds the batch cap: R11).

Writers: DataFrameWriterV2 only (D12); the engine does the write.
"""
from __future__ import annotations

from dataclasses import dataclass

from ..inventory.iceberg_meta import Snapshot, Sql, ancestry_range
from ..planner.batches import pack
from ..planner.modes import resolve_mode
from ..util.errors import BlockedError


@dataclass
class SubRange:
    from_id: int | None
    to_id: int
    snapshots: list[int]
    est_bytes: int


def added_bytes(s: Snapshot) -> int:
    """Bytes a snapshot contributes to an append read: a `replace` (compaction) adds no rows."""
    if s.operation == "replace":
        return 0
    try:
        return int(s.summary.get("added-files-size", "0"))
    except ValueError:
        return 0


def split_range(chain: list[Snapshot], from_id: int | None, target_bytes: int) -> list[SubRange]:
    """Consecutive sub-ranges of `chain` (oldest first, all after `from_id`), each <= target_bytes unless a single
    snapshot is larger. Order is preserved: watermarks must advance monotonically."""
    out: list[SubRange] = []
    cur: list[Snapshot] = []
    size, start = 0, from_id
    for s in chain:
        b = added_bytes(s)
        if cur and size + b > target_bytes:
            out.append(SubRange(start, cur[-1].snapshot_id, [x.snapshot_id for x in cur], size))
            start, cur, size = cur[-1].snapshot_id, [], 0
        cur.append(s)
        size += b
    if cur:
        out.append(SubRange(start, cur[-1].snapshot_id, [x.snapshot_id for x in cur], size))
    return out


def plan_incremental(snapshots: list[Snapshot], wm: int | None, current: int, *, has_live_delete_files: bool,
                     keys: list[str], configured_mode: str, target_bytes: int) -> tuple[str, list[SubRange]]:
    """-> (resolved mode, sub-ranges). Only iceberg-append is executed here; other modes are returned for the
    MERGE path (WP5) and must not be applied by append."""
    if wm is None:
        raise BlockedError("no watermark: run the historical load first")
    chain = ancestry_range(snapshots, wm, current)
    if not chain:
        return "iceberg-append", []
    mode = resolve_mode("iceberg", [s.operation for s in chain], has_live_delete_files, keys, configured_mode)
    if mode != "iceberg-append":
        return mode, []
    return mode, split_range(chain, wm, target_bytes)


@dataclass
class HistoricalSlice:
    predicate: str | None           # Spark SQL over the source's identity partition columns; None = whole table
    est_bytes: int
    values: list[dict]


def _lit(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(v)
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def slice_predicate(cols: list[str], values: list[dict]) -> str:
    from ..scanner.typemap import quote

    def one(v: dict) -> str:
        return "(" + " AND ".join(f"{quote(c)} IS NULL" if v.get(c) is None else f"{quote(c)} = {_lit(v[c])}"
                                  for c in cols) + ")"
    return " OR ".join(one(v) for v in values)


def plan_historical(sql: Sql, fq: str, identity_cols: list[str], snapshot_id: int, target_bytes: int,
                    total_bytes: int, spec_ids: list[int] | None = None) -> list[HistoricalSlice]:
    """Slices of the S0 snapshot, packed from `<src>.partitions` (as of S0) by file size, grouped by the values of
    the identity columns (a spec like (dt, bucket(4, id)) has several rows per dt: they are one slice, never four).

    Slicing needs every data file written under ONE spec whose identity fields are these columns: with an evolved
    spec, an old file's partition value for a newer field is NULL although its rows carry real values, so a
    `col IS NULL` slice would drop them. Any other case is one slice (whole table at S0)."""
    whole = [HistoricalSlice(None, total_bytes, [])]
    if not identity_cols or (spec_ids is not None and len(set(spec_ids)) != 1):
        return whole
    rows = sql(f"SELECT partition, total_data_file_size_in_bytes AS b FROM {fq}.partitions "
               f"VERSION AS OF {int(snapshot_id)}")
    if not rows:
        return []
    if spec_ids is None:
        return whole
    groups: dict[tuple, int] = {}
    for r in rows:
        part = r["partition"] or {}
        if any(c not in part for c in identity_cols):        # renamed partition field: cannot map safely
            return whole
        key = tuple(part.get(c) for c in identity_cols)
        groups[key] = groups.get(key, 0) + int(r["b"] or 0)
    # deterministic: sorted by the identity values (metadata rows come in no particular order)
    ordered = sorted(groups.items(), key=lambda kv: tuple((v is None, str(v)) for v in kv[0]))
    keyed = {f"p{i}": (dict(zip(identity_cols, k, strict=True)), b) for i, (k, b) in enumerate(ordered)}
    out = []
    for names in pack([(k, v[1]) for k, v in keyed.items()], target_bytes):
        vals = [keyed[n][0] for n in names]
        out.append(HistoricalSlice(slice_predicate(identity_cols, vals), sum(keyed[n][1] for n in names), vals))
    return out


def read_range(spark, source: str, from_id: int, to_id: int):
    """Rows added in (from_id, to_id]; append-only ranges only (the planner guarantees it)."""
    return (spark.read.option("start-snapshot-id", str(from_id)).option("end-snapshot-id", str(to_id))
            .table(source))


def read_snapshot(spark, source: str, snapshot_id: int, predicate: str | None = None):
    """The source as of a snapshot through SQL time travel: `.option("snapshot-id")` is gone in Spark 4 (VER-05)."""
    df = spark.sql(f"SELECT * FROM {source} VERSION AS OF {int(snapshot_id)}")
    return df.where(predicate) if predicate else df


def batch_plans(*, table_id: str, target_fq: str, source: str, projection: list[str], cycle_id: int, run_id: str,
                subranges: list[SubRange] = (), historical: list[HistoricalSlice] = (), s0: int | None = None,
                principal: str | None = None, new_id=None) -> list:
    """Sub-ranges (incremental) or S0 slices (historical) -> tagged BatchPlans, one commit each. The tag carries the
    source snapshot the batch reaches: `to_id` for a range, S0 for every historical slice."""
    import uuid

    from ..audit.tagging import batch_tags
    from ..engines.base import BatchPlan

    new_id = new_id or (lambda: uuid.uuid4().hex)
    out = []
    for r in subranges:
        bid = new_id()
        out.append(BatchPlan(table_id=table_id, target_fq=target_fq, mode="iceberg-append", batch_id=bid,
                             cycle_id=cycle_id, from_wm=str(r.from_id), to_wm=str(r.to_id),
                             tags=batch_tags(run_id, bid, cycle_id, str(r.to_id), principal), source=source,
                             source_kind="iceberg", method="append", projection=projection, est_bytes=r.est_bytes))
    for sl in historical:
        if s0 is None:
            raise BlockedError("historical slices need the pinned S0 snapshot")
        bid = new_id()
        out.append(BatchPlan(table_id=table_id, target_fq=target_fq, mode="iceberg-append", batch_id=bid,
                             cycle_id=cycle_id, from_wm=None, to_wm=str(s0),
                             tags=batch_tags(run_id, bid, cycle_id, str(s0), principal), source=source,
                             source_kind="iceberg", kind="HISTORICAL", method="append", projection=projection,
                             snapshot_id=s0, predicate=sl.predicate, est_bytes=sl.est_bytes))
    return out
