"""Iceberg metadata tables for OSS sources: snapshots, manifests added in a range, live delete files, spec history,
data-file statistics (§8.1, §8.6, SRC-01, SRC-10).

Everything goes through a `sql(query) -> list[dict]` callable so the logic is unit-tested with canned rows; on the
cluster it is `spark_sql(spark)`. Tables are addressed through the `hms` Iceberg catalog: `hms.<db>.<t>.snapshots`.

Snapshot ids are not ordered: ranges are resolved by walking `parent_id` from the newer snapshot back to the older
one (the same rule as the watermark, §7.1). A `from` snapshot that is no longer an ancestor of `to` (expired, or the
table was rolled back past it) raises SourceSnapshotExpired (INC-11).
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from ..scanner.typemap import quote
from ..util.errors import SourceSnapshotExpired
from .hdfs import HIST_BUCKETS

Sql = Callable[[str], list[dict]]
CONTENT = {0: "data", 1: "position_deletes", 2: "equality_deletes"}
WRITE_MODE_KEYS = ("write.delete.mode", "write.update.mode", "write.merge.mode")


def spark_sql(spark) -> Sql:
    return lambda q: [r.asDict(recursive=True) for r in spark.sql(q).collect()]


def ident(catalog: str, db: str, table: str) -> str:
    return ".".join(quote(p) for p in (catalog, db, table))


@dataclass
class Snapshot:
    snapshot_id: int
    parent_id: int | None
    committed_at: str
    operation: str
    summary: dict[str, str] = field(default_factory=dict)
    committed_at_ms: int | None = None


@dataclass
class IcebergMeta:
    format_version: int | None
    current_snapshot_id: int | None
    snapshot_count: int
    write_modes: dict[str, str]                       # write.{delete,update,merge}.mode (default copy-on-write)
    spec_ids: list[int]                               # every spec any live-or-historical manifest was written with
    data_files: int
    data_bytes: int
    file_size_hist: dict[str, int]
    delete_files: dict[str, int]                      # position_deletes / equality_deletes -> live file count
    delete_records: int
    last_commit_at: str | None
    file_formats: list[str] = field(default_factory=list)
    last_commit_ms: int | None = None

    @property
    def has_delete_files(self) -> bool:
        return any(self.delete_files.values())

    @property
    def spec_evolved(self) -> bool:
        return len(self.spec_ids) > 1


def _int(v) -> int | None:
    """None for missing / non-numeric values: SHOW TBLPROPERTIES reports `current-snapshot-id = none` on a table
    without snapshots."""
    try:
        return None if v is None else int(v)
    except (TypeError, ValueError):
        return None


def _ms(v) -> int | None:
    return int(v.timestamp() * 1000) if hasattr(v, "timestamp") else None


def parse_snapshots(rows: list[dict]) -> list[Snapshot]:
    out = [Snapshot(int(r["snapshot_id"]), _int(r.get("parent_id")), str(r.get("committed_at")),
                    str(r.get("operation") or ""), {str(k): str(v) for k, v in (r.get("summary") or {}).items()},
                    _ms(r.get("committed_at")))
           for r in rows]
    return sorted(out, key=lambda s: s.committed_at)


def ancestry_range(snapshots: list[Snapshot], from_id: int | None, to_id: int) -> list[Snapshot]:
    """Snapshots in (from_id, to_id], oldest first, by walking parents from `to_id`. from_id None = from the root."""
    by_id = {s.snapshot_id: s for s in snapshots}
    if to_id not in by_id:
        raise SourceSnapshotExpired(f"snapshot {to_id} not found on the source")
    chain, cur = [], by_id.get(to_id)
    while cur is not None and cur.snapshot_id != from_id:
        chain.append(cur)
        cur = by_id.get(cur.parent_id) if cur.parent_id is not None else None
    if from_id is not None and cur is None:
        raise SourceSnapshotExpired(f"watermark snapshot {from_id} is not an ancestor of {to_id} "
                                    "(expired or rolled back, INC-11)")
    return list(reversed(chain))


def hist_case(col: str = "file_size_in_bytes") -> str:
    """SQL CASE that buckets a size column with the same labels as hdfs.HIST_BUCKETS."""
    arms = [f"WHEN {col} < {upper} THEN '{label}'" for label, upper in HIST_BUCKETS if upper is not None]
    return f"CASE {' '.join(arms)} ELSE '{HIST_BUCKETS[-1][0]}' END"


def properties(sql: Sql, fq: str) -> dict[str, str]:
    rows = sql(f"SHOW TBLPROPERTIES {fq}")
    return {str(r.get("key")): str(r.get("value")) for r in rows}


def snapshots(sql: Sql, fq: str) -> list[Snapshot]:
    return parse_snapshots(sql(f"SELECT snapshot_id, parent_id, committed_at, operation, summary FROM {fq}.snapshots"))


def range_operations(sql: Sql, fq: str, from_id: int | None, to_id: int) -> list[str]:
    """Snapshot operations in (from, to]: the input of planner.modes.resolve_mode."""
    return [s.operation for s in ancestry_range(snapshots(sql, fq), from_id, to_id)]


def manifests_added(sql: Sql, fq: str, snapshot_ids: list[int]) -> list[dict]:
    """Manifests written by the given snapshots (the files a range added / deleted, §8.6 iceberg-mor). DISTINCT:
    all_manifests lists a manifest once per snapshot that references it."""
    if not snapshot_ids:
        return []
    ids = ", ".join(str(int(i)) for i in snapshot_ids)
    return sql(f"SELECT DISTINCT path, content, partition_spec_id, added_snapshot_id, added_data_files_count, "
               f"added_delete_files_count, deleted_data_files_count, deleted_delete_files_count "
               f"FROM {fq}.all_manifests WHERE added_snapshot_id IN ({ids})")


def read_meta(sql: Sql, fq: str) -> IcebergMeta:
    props = properties(sql, fq)
    snaps = snapshots(sql, fq)
    files = sql(f"SELECT {hist_case()} AS bucket, file_format, count(*) AS n, sum(file_size_in_bytes) AS b "
                f"FROM {fq}.data_files GROUP BY 1, 2")
    deletes = sql(f"SELECT content, count(*) AS n, sum(record_count) AS r FROM {fq}.delete_files GROUP BY content")
    specs = sql(f"SELECT DISTINCT partition_spec_id FROM {fq}.all_manifests")
    hist = {label: 0 for label, _ in HIST_BUCKETS}
    for r in files:
        hist[str(r["bucket"])] += int(r["n"])
    del_counts = {"position_deletes": 0, "equality_deletes": 0}
    for r in deletes:
        del_counts[CONTENT.get(int(r["content"]), f"content_{r['content']}")] = int(r["n"])
    current = _int(props.get("current-snapshot-id"))
    if current is None and snaps:
        current = snaps[-1].snapshot_id
    return IcebergMeta(
        format_version=_int(props.get("format-version")), current_snapshot_id=current, snapshot_count=len(snaps),
        write_modes={k: props.get(k, "copy-on-write") for k in WRITE_MODE_KEYS},
        spec_ids=sorted({int(r["partition_spec_id"]) for r in specs}),
        data_files=sum(int(r["n"]) for r in files), data_bytes=sum(int(r["b"] or 0) for r in files),
        file_size_hist=hist, delete_files=del_counts, delete_records=sum(int(r["r"] or 0) for r in deletes),
        last_commit_at=snaps[-1].committed_at if snaps else None,
        file_formats=sorted({str(r["file_format"]).lower() for r in files if r.get("file_format")}),
        last_commit_ms=max((x.committed_at_ms for x in snaps if x.committed_at_ms), default=None))
