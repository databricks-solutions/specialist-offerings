"""MERGE executor routing and the download budget (design §8.4, D11, INC-16, NFR-11).

An on-prem MERGE over IRC must read the target's candidate files down the DX link. Before each MERGE batch the planner
estimates that download from metadata only (`<tgt>.files` bounds vs the batch's key / locality range) and routes the
MERGE to Databricks unless the estimate is under budget.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class DownloadEstimate:
    candidate_files: int
    candidate_bytes: int
    expected_download_bytes: int


def estimate_download(files: Iterable[tuple[int, object, object]], lo, hi, key_fraction: float = 1.0) -> DownloadEstimate:
    """`files` = (file_size_in_bytes, lower_bound, upper_bound) of the routing column per target data file; bounds may be
    None (unknown -> candidate). `key_fraction` = share of a file's bytes an on-prem MoR MERGE has to read (key columns
    + positions), 1.0 for copy-on-write targets."""
    n = total = 0
    for size, lower, upper in files:
        if lower is not None and upper is not None and (upper < lo or lower > hi):
            continue
        n, total = n + 1, total + int(size)
    return DownloadEstimate(n, total, int(total * key_fraction))


def choose_executor(est: DownloadEstimate, configured: str = "auto", budget_bytes: int = 50 * 1024 ** 3) -> str:
    """`databricks` unless the caller allows on-prem AND the estimate is under budget."""
    if configured == "databricks":
        return "databricks"
    return "onprem" if est.expected_download_bytes <= budget_bytes else "databricks"


def file_bounds(spark, target_fq: str, column: str | None) -> list[tuple[int, object, object, int]]:
    """(file_size_in_bytes, lower, upper, null_count) of `column` for every live file of the target -- data AND delete
    files, an on-prem MoR MERGE reads both -- from `<tgt>.files` metadata over IRC (no data read). Delete files and
    `column` None have unknown bounds (always candidates)."""
    if column is None:
        rows = spark.sql(f"SELECT file_size_in_bytes AS size FROM {target_fq}.files").collect()
        return [(int(r["size"]), None, None, 0) for r in rows]
    c = column.replace("`", "``")
    rows = spark.sql(f"SELECT content, file_size_in_bytes AS size, readable_metrics.`{c}`.lower_bound AS lo, "
                     f"readable_metrics.`{c}`.upper_bound AS hi, readable_metrics.`{c}`.null_value_count AS nn "
                     f"FROM {target_fq}.files").collect()
    return [(int(r["size"]), r["lo"] if r["content"] == 0 else None, r["hi"] if r["content"] == 0 else None,
             int(r["nn"] or 0)) for r in rows]


def column_fraction(spark, target_fq: str, columns: list[str]) -> float:
    """Share of the target's data bytes in `columns` (readable_metrics column sizes): what a merge-on-read MERGE reads."""
    if not columns:
        return 1.0
    parts = " + ".join(f"coalesce(readable_metrics.`{c.replace('`', '``')}`.column_size, 0)" for c in columns)
    r = spark.sql(f"SELECT sum({parts}) AS k, sum(file_size_in_bytes) AS t FROM {target_fq}.files "
                  "WHERE content = 0").collect()[0]
    return min(1.0, float(r["k"] or 0) / float(r["t"])) if r["t"] else 1.0


def route(spark, target_fq: str, *, column: str | None, lo, hi, read_columns: list[str] | None, configured: str,
          budget_bytes: int, has_null: bool = False, merge_on_read: bool | None = None,
          full_scan: bool = False) -> tuple[str, DownloadEstimate]:
    """D11 / INC-16: estimate what an on-prem MERGE would download, then pick the executor. The estimate is computed
    even when the executor is forced (NFR-11 records it either way).

    read_columns  None = all columns (row-value replace hashes every column)
    has_null      the batch has NULL locality values: files holding NULLs in `column` are candidates too
    merge_on_read None = read the target's write.merge.mode; copy-on-write reads whole candidate files
    full_scan     the statement cannot prune (slice_replace's NOT MATCHED BY SOURCE): every file is a candidate
    """
    from ..sync.staging import merge_on_read as _mor

    files = file_bounds(spark, target_fq, None if full_scan else column)
    if not full_scan and (lo is not None or hi is not None):
        files = [(sz, None, None, nn) if has_null and nn else (sz, lo_, hi_, nn) for sz, lo_, hi_, nn in files]
    elif not full_scan:
        files = [(sz, None, None, nn) for sz, _, _, nn in files]
    mor = _mor(spark, target_fq) if merge_on_read is None else merge_on_read
    frac = column_fraction(spark, target_fq, read_columns) if mor and read_columns else 1.0
    est = estimate_download([(sz, a, b) for sz, a, b, _ in files], lo, hi, frac)
    return choose_executor(est, configured, budget_bytes), est
