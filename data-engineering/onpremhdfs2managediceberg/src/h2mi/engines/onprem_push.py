"""onprem-push (phase 1, §8.5, ARC-03): read the source on-prem (session catalog for Hive, `hms` for Iceberg) ->
sync.projection -> DataFrameWriterV2 into the target catalog (`uc`; a local Iceberg catalog in tests) with the h2mi
snapshot tags -> look the commit up by its batch tag.

D12: the only writes are `writeTo(t).append()` and `.overwrite(<condition>)`. The V1 `mode("overwrite")` is REPLACE
TABLE over IRC and is rejected by scripts/lint_no_v1_overwrite.py.

The commit is identified by tag among the target's current ancestors, never by "the latest snapshot". When the write
raises, the table is refreshed and the tag looked up: found = COMMITTED (a known outcome, returned normally); not
found after a 5xx / timeout / CommitStateUnknown = UnknownCommitOutcome (reconcile, never re-plan blindly; OPS-04,
§9.2); not found after anything else = a pre-commit failure, re-raised.
The lease is fenced through `fence()` immediately before the write (WP4 supplies it; a no-op until then).
"""
from __future__ import annotations

import logging
from collections.abc import Callable

from ..inventory.hdfs import Lister
from ..sync import hive_partition, iceberg_append
from ..util.errors import BlockedError, UnknownCommitOutcome
from .base import BatchPlan, CommitResult, RunContext

TAG_BATCH = "h2mi.batch_id"
log = logging.getLogger("h2mi.engine")


def find_tagged(spark, target_fq: str, batch_id: str) -> dict | None:
    """The commit carrying h2mi.batch_id = batch_id among the target's *current ancestors* (metadata only, D11). A
    rolled-back snapshot still listed in `.snapshots` does not count: its data is not in the table."""
    rows = spark.sql(f"SELECT s.snapshot_id, s.summary FROM {target_fq}.snapshots s "
                     f"JOIN {target_fq}.history h ON s.snapshot_id = h.snapshot_id "
                     "WHERE h.is_current_ancestor").collect()
    hits = [r for r in rows if (r["summary"] or {}).get(TAG_BATCH) == batch_id]
    if len(hits) > 1:
        raise BlockedError(f"{target_fq}: {len(hits)} commits carry batch {batch_id}; expected one (INC-09)")
    if not hits:
        return None
    return {"snapshot_id": int(hits[0]["snapshot_id"]), "summary": dict(hits[0]["summary"] or {})}


UNKNOWN_MARKERS = ("CommitStateUnknown", "500", "502", "503", "504", "timed out", "Timeout", "SocketTimeout",
                   "Connection reset")


def _int(summary: dict, key: str) -> int:
    try:
        return int(summary.get(key, 0))
    except (TypeError, ValueError):
        return 0


class OnPremPush:
    def __init__(self, spark, *, lister: Lister | None = None, fence: Callable[[], None] = lambda: None,
                 refresh: bool = True, post_fence: Callable[[], None] | None = None, observe_columns=None):
        """`fence` runs right before the write and must raise if the lease is gone; `post_fence` (default: `fence`)
        runs after it, so a lease lost during a write is reported instead of silently ignored."""
        self.spark, self.lister, self.fence, self.refresh = spark, lister, fence, refresh
        self.post_fence = post_fence or fence
        self.observe_columns = observe_columns           # [(name, type)] or plan -> [(name, type)]; None = off
        self.last_observed = None                        # metrics of a batch whose post-write fence raised

    # -------------------------------------------------------------------------------------------- read
    def source_df(self, plan: BatchPlan, parts: list | None = None):
        if plan.source_kind == "iceberg":
            if plan.kind == "HISTORICAL":
                return iceberg_append.read_snapshot(self.spark, plan.source, plan.snapshot_id, plan.predicate)
            if plan.from_wm is None or plan.to_wm is None:
                raise BlockedError(f"{plan.table_id}: incremental Iceberg batch needs from_wm and to_wm")
            return iceberg_append.read_range(self.spark, plan.source, int(plan.from_wm), int(plan.to_wm))
        if parts is None:
            raise BlockedError(f"{plan.table_id}: Hive batch needs its PartitionStatus list")
        if self.lister is None:
            raise BlockedError(f"{plan.table_id}: Hive batches need a lister (reads are pinned to the planned files)")
        return hive_partition.read_batch(self.spark, plan.source, plan.method, parts, plan.partition_keys, self.lister)

    # -------------------------------------------------------------------------------------------- write
    def run_batch(self, plan: BatchPlan, ctx: RunContext, parts: list | None = None) -> CommitResult:
        if find_tagged(self.spark, plan.target_fq, plan.batch_id) is not None:
            raise BlockedError(f"{plan.target_fq}: batch {plan.batch_id} is already committed; reconcile, don't rerun")
        if not plan.projection:
            raise BlockedError(f"{plan.table_id}: empty projection (TYP-02: every batch goes through sync.projection)")
        df = self.source_df(plan, parts).selectExpr(*plan.projection)
        obs = observed_pre = None
        cols = None
        if self.observe_columns is not None:                # VAL-13: the fingerprint rides the write's own action
            from ..validate.fingerprints import aggregate, observe

            cols = self.observe_columns(plan) if callable(self.observe_columns) else self.observe_columns
            if self._sorted(plan.target_fq):
                # a sort order / range distribution makes Spark run a sampling job over the observed plan and the
                # metrics double: one source read into a cache, the fingerprint and the write both from it
                df = df.persist()
                observed_pre = aggregate(df, cols)
            else:
                df, obs = observe(df, cols)
        tags = {k: v for k, v in plan.tags.items() if k.startswith("snapshot-property.")}
        w = df.writeTo(plan.target_fq).options(**tags)
        self.fence()
        try:
            if plan.method in ("append", "append_files"):
                w.append()
            elif plan.method == "partition_replace":
                if plan.source_kind != "hive" or not plan.partition_keys:
                    raise BlockedError(f"{plan.table_id}: partition_replace needs Hive partition keys")
                from pyspark.sql import functions as F

                # overwrite(<partitions>) rather than overwritePartitions(): it also clears a partition whose source
                # now yields no rows (overwritePartitions only replaces partitions present in the data). Identity-
                # partitioned targets only, which plan_cycle guarantees; the tag rides it (lab 2026-10-22).
                w.overwrite(F.expr(hive_partition.partition_predicate(plan.partition_keys, plan.partitions)))
            elif plan.method == "table_replace":
                from pyspark.sql import functions as F

                w.overwrite(F.lit(True))
            else:
                raise BlockedError(f"method {plan.method} is not executed by onprem-push")
        except BlockedError:
            raise
        except Exception as e:  # noqa: BLE001  the commit may or may not have landed: decide by the tag (OPS-04)
            self._refresh(plan.target_fq)
            hit = find_tagged(self.spark, plan.target_fq, plan.batch_id)
            if hit is not None:
                log.warning("%s: write raised %s but batch %s is committed (snapshot %s)", plan.target_fq,
                            type(e).__name__, plan.batch_id, hit["snapshot_id"])
                r = self._result(hit, parts)
                r.observed = observed_pre or self._recompute(plan, parts, cols)
                return r
            if any(m in f"{type(e).__name__} {e}" for m in UNKNOWN_MARKERS):
                raise UnknownCommitOutcome(f"{plan.target_fq}: batch {plan.batch_id} outcome unknown "
                                           f"({type(e).__name__}); reconcile by tag before re-planning") from e
            raise
        self._refresh(plan.target_fq)
        hit = find_tagged(self.spark, plan.target_fq, plan.batch_id)
        observed = observed_pre
        if obs is not None:
            from ..validate.fingerprints import observed as _observed

            observed = _observed(obs)                   # an empty write may not fire it
            if observed is None:
                try:
                    observed = self._recompute(plan, parts, cols)
                except Exception:  # noqa: BLE001  e.g. SourceChanged: tier M then decides (unverifiable)
                    observed = None
        if observed_pre is not None:
            df.unpersist()
        try:
            self.post_fence()                # lease lost mid-write: the commit stands, reconcile records it (OPS-03)
        except Exception:
            self.last_observed = observed
            raise
        if hit is None:
            return CommitResult(None, 0, 0, False, self._moved(parts), observed)   # an empty append, no snapshot
        r = self._result(hit, parts)
        r.observed = observed
        return r

    def _sorted(self, fq: str) -> bool:
        from ..sync.staging import table_props

        try:
            p = table_props(self.spark, fq)
        except Exception:  # noqa: BLE001
            return False
        return bool(p.get("sort-order")) or p.get("write.distribution-mode") == "range"

    def _recompute(self, plan: BatchPlan, parts, cols):
        """The fingerprint of a committed batch whose observation was lost: a second read of the same pinned source
        (planned files / snapshot), so it describes exactly the rows written (VAL-13 fallback)."""
        if cols is None:
            return None
        from ..validate.fingerprints import aggregate

        return aggregate(self.source_df(plan, parts).selectExpr(*plan.projection), cols)

    def _refresh(self, fq: str) -> None:
        if self.refresh:
            try:
                self.spark.sql(f"REFRESH TABLE {fq}")
            except Exception:  # noqa: BLE001  best effort: a stale cache only delays the lookup
                log.warning("REFRESH TABLE %s failed", fq)

    def _moved(self, parts) -> list[str]:
        return hive_partition.recheck(self.lister, parts) if parts and self.lister else []

    def _result(self, hit: dict, parts) -> CommitResult:
        s = hit["summary"]
        return CommitResult(hit["snapshot_id"], _int(s, "added-records"), _int(s, "added-files-size"), True,
                            self._moved(parts))
