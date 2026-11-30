"""hive-partition (INC-05, INC-06, INC-07, INC-18 append_files / partition_replace rungs, §8.6).

Per cycle:
    parts   = HMS partitions + HDFS listing per partition (inventory.hdfs)
    pending = {p > HWM}                                                   backlog of N handled like one (INC-05)
            | {p never SYNCED (any position, not only the window)}        a gap never strands a partition
            | {p in the last `lookback` partitions <= HWM : fp(p) != last SYNCED fp}       late data (INC-06)
            | explicit --partitions                                       backfill, HWM untouched (INC-07)
    method  = append_files      only files newer than the SYNCED max mtime, and the old files are exactly the SYNCED
                                count + bytes (so nothing was rewritten): read just those files, append (new rows only)
              partition_replace anything else (rewritten, compacted, shrunk, emptied, never synced):
                                writeTo(t).overwrite(<partition predicate>) -- also clears a partition whose source
                                now has no rows, which overwritePartitions() cannot (it only replaces partitions present
                                in the data); identity-partitioned targets only (guarded)
              table_replace     same, for an unpartitioned table (one pseudo-partition `__all__`)
    batches = contiguous runs in partition order per method, about batch_target_bytes each; one commit per batch
              (INI-02, INC-09). Order matters: committed in order, the watermark only moves forward.
    dropped = SYNCED partitions no longer in the HMS -> DROPPED (alert; delete only with propagate_partition_drops)
    skipped = never-synced partitions with no files (pre-created): nothing to write, and they do not move the HWM
              hash_diff         a partition rewritten in place, >= hash_diff_min_bytes: bucketed hash-diff + row-value
                                replace on Databricks (sync.hash_diff, INC-18); upload = changed rows

Every read is pinned to the files listed at planning time (`read_batch`): the SYNCED fingerprint is exactly what was
written. A file that lands mid-copy is not read; the next cycle sees it as new (append_files). A planned file that
vanished or changed raises SourceChanged before anything is written.

HWM order is the tuple of partition values in natural order: all-digit values compare as integers (`hr=9` < `hr=10`),
others as strings (ISO dates). The state (last SYNCED fingerprints, HWM) is read through `PartitionState`; the
h2mi_ctl implementation is state.store.StorePartitionState, `MemoryPartitionState` backs the tests.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Protocol

from ..inventory.describe import parse_partition_spec
from ..inventory.hdfs import FileStat, Lister, fingerprint
from ..planner.batches import pack_ordered
from ..scanner.typemap import quote
from ..util.errors import BlockedError, SourceChanged

ALL = "__all__"


@dataclass(frozen=True)
class Synced:
    files: int
    bytes: int
    max_mtime_ms: int
    digest: str


@dataclass
class PartitionStatus:
    partition_key: str
    location: str | None
    stats: list[FileStat]
    fp_files: int
    fp_bytes: int
    fp_max_mtime_ms: int
    fp_digest: str
    reason: str = ""                    # new | late | backfill | never_synced
    method: str = ""
    new_files: list[FileStat] = field(default_factory=list)

    @property
    def bytes_to_send(self) -> int:
        return sum(f.size for f in self.new_files) if self.method == "append_files" else self.fp_bytes

    def synced(self) -> Synced:
        return Synced(self.fp_files, self.fp_bytes, self.fp_max_mtime_ms, self.fp_digest)


@dataclass
class HivePlan:
    batches: list[tuple[str, list[PartitionStatus]]]     # (method, partitions) per commit
    dropped: list[str]
    unchanged: int
    new_hwm: str | None                                  # HWM after every pending partition is VALIDATED

    @property
    def pending(self) -> list[PartitionStatus]:
        return [p for _, ps in self.batches for p in ps]


class PartitionState(Protocol):
    def synced(self, table_id: str) -> dict[str, Synced]: ...
    def hwm(self, table_id: str) -> str | None: ...


class MemoryPartitionState:
    def __init__(self):
        self._synced: dict[str, dict[str, Synced]] = {}
        self._hwm: dict[str, str] = {}

    def synced(self, table_id: str) -> dict[str, Synced]:
        return dict(self._synced.get(table_id, {}))

    def hwm(self, table_id: str) -> str | None:
        return self._hwm.get(table_id)

    def mark_synced(self, table_id: str, parts: Iterable[PartitionStatus], advance_hwm: bool = True) -> None:
        d = self._synced.setdefault(table_id, {})
        for p in parts:
            d[p.partition_key] = p.synced()
            if advance_hwm and p.reason != "backfill" and p.partition_key != ALL and (table_id not in self._hwm
                                                            or order_key(p.partition_key) > order_key(self._hwm[table_id])):
                self._hwm[table_id] = p.partition_key


# ------------------------------------------------------------------------------------------------ pure helpers
def _natural(v: str | None) -> tuple:
    if v is None:
        return (0, 0, "")
    t = v.lstrip("-")
    if t.isdigit():
        return (1, int(v), "")
    return (2, 0, v)


def order_key(partition_key: str) -> tuple:
    return tuple(_natural(v) for v in parse_partition_spec(partition_key).values())


def classify_files(stats: list[FileStat], last: Synced | None) -> tuple[str, list[FileStat]]:
    """-> (method, new files). append_files only when the old files are provably untouched."""
    if last is None:
        return "partition_replace", []
    new = [s for s in stats if s.mtime_ms > last.max_mtime_ms]
    old = [s for s in stats if s.mtime_ms <= last.max_mtime_ms]
    if new and len(old) == last.files and sum(s.size for s in old) == last.bytes:
        return "append_files", new
    return "partition_replace", []


def partition_predicate(keys: list[str], partition_keys: list[str], alias: str | None = None) -> str:
    """`k1=v1/k2=v2` names -> Spark SQL predicate; the Hive default partition is IS NULL. `alias` qualifies the
    columns (required inside a MERGE, where the staging side has the same column names)."""
    pre = f"{alias}." if alias else ""

    def one(name: str) -> str:
        spec = parse_partition_spec(name)
        if [k.lower() for k in spec] != [k.lower() for k in keys]:
            raise BlockedError(f"partition {name!r} does not match keys {keys}")
        conds = []
        for k, v in spec.items():
            conds.append(f"{pre}{quote(k)} IS NULL" if v is None else f"{pre}{quote(k)} = '" + v.replace("\\", "\\\\")
                         .replace("'", "\\'") + "'")
        return "(" + " AND ".join(conds) + ")"
    return " OR ".join(one(p) for p in partition_keys)


def plan_cycle(table_id: str, keys: list[str], listing: dict[str, tuple[str | None, list[FileStat]]],
               state: PartitionState, *, lookback: int, target_bytes: int, backfill: Iterable[str] = (),
               target_partitioned_by: list[str] | None = None, hash_diff_min_bytes: int | None = None) -> HivePlan:
    """`listing` = partition_key -> (location, visible files); for an unpartitioned table one key `__all__`.

    `hash_diff_min_bytes`: a partition that was rewritten in place (synced before, still has files) and is at least
    this big goes to the bucketed hash-diff (sync.hash_diff, INC-18) instead of a replace; None disables it. The
    hash-diff falls back to a replace itself when the change turns out dense."""
    if keys and [k.lower() for k in (target_partitioned_by or [])] != [k.lower() for k in keys]:
        raise BlockedError(f"{table_id}: hive-partition mode needs a target PARTITIONED BY the Hive keys {keys} "
                           f"(got {target_partitioned_by}; DDL-15)")
    synced, hwm = state.synced(table_id), state.hwm(table_id)
    backfill = set(backfill)
    unknown = backfill - set(listing)
    if unknown:
        raise BlockedError(f"{table_id}: backfill partitions not in the source: {sorted(unknown)}")
    names = sorted(listing, key=order_key) if keys else [ALL]
    at_or_below = [n for n in names if hwm is not None and order_key(n) <= order_key(hwm)]
    window = set(at_or_below[-lookback:]) if lookback > 0 else set()
    pending, unchanged, top = [], 0, hwm
    for n in names:
        loc, stats = listing[n]
        fp = fingerprint(stats)
        st = PartitionStatus(n, loc, stats, fp.files, fp.bytes, fp.max_mtime_ms, fp.digest)
        last = synced.get(n)
        if n in backfill:
            st.reason = "backfill"
        elif last is None:
            st.reason = "new" if keys and (hwm is None or order_key(n) > order_key(hwm)) else "never_synced"
        elif last.digest != fp.digest and (not keys or n in window):
            st.reason = "late"
        if not st.reason:
            unchanged += 1
            continue
        if last is None and fp.files == 0 and st.reason != "backfill":
            continue                                       # pre-created, empty: nothing to write, HWM untouched
        if st.reason == "backfill" or last is None:
            st.method = "partition_replace"
        else:
            st.method, st.new_files = classify_files(stats, last)
            if (st.method == "partition_replace" and hash_diff_min_bytes is not None and fp.files
                    and fp.bytes >= hash_diff_min_bytes):
                st.method = "hash_diff"
        if not keys and st.method == "partition_replace":
            st.method = "table_replace"
        if st.reason == "new":
            top = n if top is None or order_key(n) > order_key(top) else top
        pending.append(st)
    dropped = sorted(set(synced) - set(names) - {ALL}, key=order_key)
    batches = []
    for method in ("append_files", "hash_diff", "partition_replace", "table_replace"):
        group = sorted((p for p in pending if p.method == method), key=lambda p: order_key(p.partition_key))
        by_key = {p.partition_key: p for p in group}
        for run in pack_ordered([(p.partition_key, max(p.bytes_to_send, 1)) for p in group], target_bytes):
            batches.append((method, [by_key[k] for k in run]))
    return HivePlan(batches, dropped, unchanged, top)


def list_partitions(hms, lister: Lister, db: str, table: str, keys: list[str],
                    table_location: str | None) -> dict[str, tuple[str | None, list[FileStat]]]:
    """HMS partitions (paged, throttled) + a listing per location."""
    if not keys:
        return {ALL: (table_location, _safe_list(lister, table_location))}
    return {p.spec: (p.location, _safe_list(lister, p.location)) for p in hms.partitions(db, table, keys)}


def _safe_list(lister: Lister, loc: str | None) -> list[FileStat]:
    if not loc:
        return []
    try:
        return list(lister.list_files(loc))
    except FileNotFoundError:
        return []


def recheck(lister: Lister, parts: list[PartitionStatus]) -> list[str]:
    """Partitions whose fingerprint moved while they were being copied (source mutated mid-copy)."""
    moved = []
    for p in parts:
        if fingerprint(_safe_list(lister, p.location)).digest != p.fp_digest:
            moved.append(p.partition_key)
    return moved


# ------------------------------------------------------------------------------------------------ reads
def path_forms(name: str) -> set[str]:
    """The URI-path of a file name as Spark or Hadoop may print it: `file:/x`, `file:///x`, `hdfs://nn/x`, URI-encoded
    (`%253A`) or raw (`%3A`). Datasource scans report encoded URIs, Hive SerDe scans the raw Hadoop string."""
    from urllib.parse import unquote, urlparse

    p = urlparse(name).path or name
    return {p, unquote(p)}


def match_files(spark_names: Iterable[str], wanted: list[FileStat]) -> tuple[list[str], list[FileStat]]:
    """-> (the exact strings Spark reports for the wanted files, wanted files with no match)."""
    by_path: dict[str, list[str]] = {}
    for n in spark_names:
        for f in path_forms(n):
            by_path.setdefault(f, []).append(n)
    exact, missing = set(), []
    for w in wanted:
        hits = {n for f in path_forms(w.path) for n in by_path.get(f, [])}
        if hits:
            exact |= hits
        else:
            missing.append(w)
    return sorted(exact), missing


def resolve_names(spark_names: Iterable[str], files: list[FileStat]) -> tuple[dict[str, set[str]], list[str]]:
    """-> (file path -> the Spark names that denote it, Spark names that denote none of `files`)."""
    by_form: dict[str, str] = {}
    for f in files:
        for form in path_forms(f.path):
            by_form.setdefault(form, f.path)
    hits: dict[str, set[str]] = {}
    orphans = []
    for n in spark_names:
        owners = {by_form[x] for x in path_forms(n) if x in by_form}
        if not owners:
            orphans.append(n)
        for o in owners:
            hits.setdefault(o, set()).add(n)
    return hits, orphans


def read_batch(spark, source: str, method: str, parts: list[PartitionStatus], keys: list[str], lister: Lister):
    """Source rows of exactly the planned files: the new files (append_files) or every listed file (replace).

    1. one name-only scan of the batch's partitions -> the file names as Spark reports them
    2. then a fresh listing of the same partitions -> what exists now (a superset of what the scan saw)
    3. every Spark name must denote a file that exists now (else name matching is broken: BlockedError, fail closed);
       a planned file Spark did not report but that still exists unchanged has no rows (an empty Parquet / ORC file);
       a planned file that vanished or changed -> SourceChanged (nothing written, re-plan next cycle)
    4. filter on the planned files' Spark names. Files that arrived after planning are not read.
    Cost: the partitions are scanned twice locally on-prem (names, then rows); only planned rows are uploaded.
    """
    from pyspark.sql import functions as F

    df = spark.table(source)
    if keys:
        df = df.where(partition_predicate(keys, [p.partition_key for p in parts]))
    planned = [f for p in parts for f in (p.new_files if method == "append_files" else p.stats)]
    names = [r[0] for r in df.select(F.input_file_name()).distinct().collect()]
    now = [f for p in parts for f in _safe_list(lister, p.location)]       # after the scan: covers every scanned file
    hits, orphans = resolve_names(names, now)
    if orphans:
        raise BlockedError(f"{source}: {len(orphans)} scanned file name(s) match no listed file (e.g. {orphans[0]}); "
                           "file-name matching is unreliable here, refusing to filter (fail closed)")
    current = {f.path: f for f in now}
    keep: set[str] = set()
    for f in planned:
        c = current.get(f.path)
        if c is None or c.size != f.size or c.mtime_ms != f.mtime_ms:
            raise SourceChanged(f"{source}: {f.path} changed or vanished since planning; re-plan next cycle")
        keep |= hits.get(f.path, set())
    return df.where(F.input_file_name().isin(sorted(keep))) if keep else df.limit(0)


def batch_plans(plan: HivePlan, *, table_id: str, target_fq: str, source: str, keys: list[str], projection: list[str],
                cycle_id: int, run_id: str, principal: str | None = None, kind: str = "INCREMENTAL",
                new_id=None) -> list[tuple]:
    """HivePlan -> [(BatchPlan, [PartitionStatus])], one commit each, tagged (AUD-03). The watermark a batch carries is
    the highest partition it writes; a BACKFILL never moves the HWM (INC-07), so its tag says so."""
    import uuid

    from ..audit.tagging import batch_tags
    from ..engines.base import BatchPlan

    new_id = new_id or (lambda: uuid.uuid4().hex)
    out = []
    for method, parts in plan.batches:
        bid = new_id()
        names = [p.partition_key for p in parts]
        wm = "backfill" if kind == "BACKFILL" else max(names, key=order_key)
        out.append((BatchPlan(table_id=table_id, target_fq=target_fq, mode="hive-partition", batch_id=bid,
                              cycle_id=cycle_id, from_wm=None, to_wm=wm, partitions=names,
                              tags=batch_tags(run_id, bid, cycle_id, wm, principal), source=source, source_kind="hive",
                              kind=kind, method=method, projection=projection, partition_keys=keys,
                              files=[f.path for p in parts for f in p.new_files],
                              est_bytes=sum(p.bytes_to_send for p in parts)), parts))
    return out
