"""Engine interface (design §8.5, ARC-03, ARC-04). Everything outside `run_batch` is shared.

A BatchPlan is self-contained: what to read (source, snapshot range or partition list or file list), how to apply it
(`method`), the typed projection, and the snapshot tags. One BatchPlan = one target commit (INC-09, INI-02).

Methods implemented in WP3 (the INC-18 ladder rungs that need no target read):
  append              Iceberg range (start/end snapshot) or historical slice -> writeTo(tgt).append()
  append_files        Hive partition that only gained files -> rows of exactly those files -> append()
  partition_replace   Hive partitions rewritten / emptied / never synced -> overwrite(<partition predicate>)
                      (identity-PARTITIONED BY targets; clears partitions that now have no rows)
  table_replace       unpartitioned Hive table rewritten -> overwrite(lit(True)), never the V1 overwrite (D12)
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol

METHODS = ("append", "append_files", "partition_replace", "table_replace", "hash_diff", "upsert", "row_value_replace",
           "slice_replace")      # the last four run through sync.staging.apply_batch, not onprem-push


@dataclass
class BatchPlan:
    table_id: str
    target_fq: str
    mode: str                                   # iceberg-append | iceberg-upsert | iceberg-mor | hive-partition
    batch_id: str
    cycle_id: int
    from_wm: str | None
    to_wm: str | None
    partitions: list[str] = field(default_factory=list)     # Hive partition names `k=v/...`
    merge_executor: str = "databricks"
    tags: dict[str, str] = field(default_factory=dict)      # h2mi.* snapshot-summary properties (AUD-03)
    source: str = ""                            # read identifier: `db.t` (session catalog) or `hms.db.t` (Iceberg)
    source_kind: str = "hive"                   # hive | iceberg
    kind: str = "INCREMENTAL"                   # HISTORICAL | INCREMENTAL | BACKFILL
    method: str = "append"                      # one of METHODS
    projection: list[str] = field(default_factory=list)     # selectExpr list from sync.projection (TYP-02)
    partition_keys: list[str] = field(default_factory=list)  # Hive partition columns (for the read predicate)
    files: list[str] = field(default_factory=list)          # append_files: the new files, fully qualified
    snapshot_id: int | None = None              # historical Iceberg read pinned at S0
    predicate: str | None = None                # historical Iceberg slice (identity partition values)
    est_bytes: int = 0

    def __post_init__(self):
        if self.method not in METHODS:
            raise ValueError(f"unknown method {self.method!r}; one of {METHODS}")


@dataclass
class CommitResult:
    target_snapshot_id: int | None
    rows_written: int
    bytes_written: int
    tags_found: bool
    source_changed: list[str] = field(default_factory=list)  # partitions whose fingerprint moved during the copy
    observed: object = None                     # validate.fingerprints.Metrics of the written rows (VAL-13)


class RunContext(Protocol):
    run_id: str


class Engine(Protocol):
    def run_batch(self, plan: BatchPlan, ctx: RunContext) -> CommitResult: ...
