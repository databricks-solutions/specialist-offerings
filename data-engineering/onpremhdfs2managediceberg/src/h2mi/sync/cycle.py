"""The cycle engine behind `h2mi load | sync | backfill | reconcile` (design §8.7, OPS-04, OPS-06, NFR-04, NFR-05).

One run per table, under its lease (OPS-03):
    reconcile   every unfinished cycle first, from durable state only (no "was I restarted?" branches, OPS-06):
                  PLANNED   -> FAILED(not started)                          nothing was written
                  STARTED   -> the batch tag in the target (append / replace) or the staging commit (MERGE family):
                               found: MERGE family re-MERGEs (idempotent), then COMMITTED; not found: FAILED(no_commit)
                  COMMITTED -> tier M from the commit metadata against the source fingerprint, recomputed from the
                               batch's pinned read when the run that wrote it died (VAL-13 fallback)
                  FAILED after a commit -> BLOCKED (alert), or RESTORE with auto_restore (§8.10)
    guard       spec guard (DDL-16) and schema drift (§8.9: additive columns -> ALTER as ddl-admin; else BLOCKED)
    plan        hive-partition (sync.hive_partition) or Iceberg (append / upsert / mor), resolved per cycle (§8.4)
    execute     per batch, one cycle each: PLANNED(details = the whole batch, incl. the pinned file list / range)
                -> STARTED -> write (engines.onprem_push) or stage + MERGE (sync.staging) -> COMMITTED -> tier M ->
                VALIDATED (watermark moves) or FAILED (stop: later batches wait for the next run)
The batch details stored with PLANNED are what reconcile rebuilds a batch from: the same pinned read, the same
statement, so a re-run is exact. `hooks[point]()` runs at every transition; the chaos tests kill the run there.
"""
from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass, field

from ..engines.base import BatchPlan
from ..engines.onprem_push import OnPremPush, find_tagged
from ..inventory.hdfs import FileStat
from ..scanner.typemap import quote
from ..state.store import GOOD
from ..util.errors import BlockedError, ValidationMismatch
from ..util.logging import set_context
from ..validate import compare as cmp
from ..validate import fingerprints as fp
from . import hive_partition as hp
from . import iceberg_append as ia
from . import staging as st

log = logging.getLogger("h2mi.cycle")
APPEND_FAMILY = ("append", "append_files", "partition_replace", "table_replace")
MERGE_FAMILY = ("upsert", "row_value_replace", "slice_replace", "hash_diff")


@dataclass
class TableContext:
    table_id: str                                   # source db.table, lower case
    source_kind: str                                # hive | iceberg
    source: str                                     # read identifier: db.t (session catalog) | hms.db.t
    target: str                                     # on-prem identifier over IRC, e.g. uc.<schema>.<t>
    columns: list[tuple[str, str]]                  # target columns (name, spark type)
    projection: list[str]                           # sync.projection expressions, aliased to `columns`
    keys: list[str] = field(default_factory=list)
    partitioned_by: list[str] = field(default_factory=list)
    cluster_by: list[str] = field(default_factory=list)
    locality: tuple[str, str] | None = None         # (column, type), INC-17
    hive_db: str | None = None
    hive_table: str | None = None
    hive_keys: list[str] = field(default_factory=list)
    location: str | None = None
    spec_ids: list[int] | None = None               # Iceberg source specs (historical slicing)
    identity_cols: list[str] = field(default_factory=list)
    configured_mode: str = "auto"
    merge_executor: str = "auto"
    budget_bytes: int = 50 * 1024 ** 3
    batch_target_bytes: int = 256 * 1024 ** 3
    lookback: int = 7
    hash_diff_min_bytes: int | None = None
    replace_density_threshold: float = 0.25
    small_partition_bytes: int = 1024 ** 3

    @property
    def names(self) -> st.Names:
        return st.Names(self.target)


@dataclass
class Services:
    spark: object
    store: object                                   # state.store.StateStore
    partitions: object                              # state.store.StorePartitionState
    runners: dict                                   # {"onprem": SqlRunner, "databricks": SqlRunner}
    uc_catalog: str                                 # the catalog name DBSQL sees
    hms: object = None
    lister: object = None
    fence: Callable[[], None] = lambda: None
    principal: str | None = None
    live_target: Callable | None = None             # fq -> ddl.diff.LiveTable | None (Statement API DESCRIBE)
    expected: object = None                         # ddl.diff.ExpectedTable of the target (guard + drift)
    ddl_execute: Callable[[str], object] | None = None   # ddl-admin statements (additive ALTER)
    ddl_runner: object = None                       # ddl-admin SqlRunner (RESTORE, DESCRIBE HISTORY)
    auto_restore: bool = False
    hooks: dict = field(default_factory=dict)

    def hook(self, point: str) -> None:
        f = self.hooks.get(point)
        if f:
            f()


@dataclass
class RunSummary:
    table_id: str
    reconciled: list[str] = field(default_factory=list)
    cycles: list[tuple[int, str, str]] = field(default_factory=list)      # (cycle_id, method, status)
    blocked: str | None = None


# ------------------------------------------------------------------------------------------------ batch details
def _stat(d) -> FileStat:
    return FileStat(d["path"], int(d["size"]), int(d["mtime_ms"]))


def batch_details(bp: BatchPlan, parts: list | None = None, merge: dict | None = None) -> str:
    d = {"plan": asdict(bp)}
    if parts is not None:
        d["parts"] = [{**{k: v for k, v in asdict(p).items() if k not in ("stats", "new_files")},
                       "stats": [asdict(s) for s in p.stats], "new_files": [asdict(s) for s in p.new_files]}
                      for p in parts]
    if merge is not None:
        d["merge"] = merge
    return json.dumps(d, sort_keys=True, default=str)


def rebuild(details: str) -> tuple[BatchPlan, list | None, dict | None]:
    d = json.loads(details)
    bp = BatchPlan(**d["plan"])
    parts = None
    if "parts" in d:
        parts = [hp.PartitionStatus(**{**p, "stats": [_stat(s) for s in p["stats"]],
                                       "new_files": [_stat(s) for s in p["new_files"]]}) for p in d["parts"]]
    return bp, parts, d.get("merge")


# ------------------------------------------------------------------------------------------------ the run
class TableRun:
    def __init__(self, ctx: TableContext, svc: Services, run_id: str):
        self.ctx, self.svc, self.run_id = ctx, svc, run_id
        self.engine = OnPremPush(svc.spark, lister=svc.lister, fence=svc.fence, observe_columns=ctx.columns)
        set_context(table_id=ctx.table_id)

    # -------------------------------------------------------------------------------------------- reconcile
    def reconcile(self) -> list[str]:
        """Bring every unfinished cycle to a terminal state (OPS-06). Returns what was done, for the run result."""
        store, out = self.svc.store, []
        for cid, c in sorted(store.cycles(self.ctx.table_id).items()):
            if c.voided:
                continue
            details = self._details(cid)
            if c.status == "PLANNED":
                store.cycle_event(self.ctx.table_id, cid, "FAILED", error="not started (planned, then the run ended)")
                out.append(f"{cid}: PLANNED -> FAILED")
            elif c.status == "STARTED":
                out.append(f"{cid}: STARTED -> " + self._reconcile_started(cid, details))
            elif c.status == "COMMITTED":
                out.append(f"{cid}: COMMITTED -> " + self._validate_m(cid, *rebuild(details), observed=None,
                                                                    snapshot=c.target_snapshot_id))
            elif c.status == "FAILED" and c.target_snapshot_id is not None:
                if not self.svc.auto_restore:
                    raise BlockedError(f"{self.ctx.table_id}: cycle {cid} FAILED after its commit ({c.error}); "
                                       "run `h2mi restore` (or enable auto_restore) before syncing again")
                out.append(f"{cid}: FAILED -> restore")
                self._auto_restore()
                break
        out += self._clear_finished_staging()
        return out

    def _details(self, cid: int) -> str | None:
        rows = [r for r in self.svc.store.rows("cycle_events", self.ctx.table_id)
                if int(r["cycle_id"]) == cid and r["status"] == "PLANNED" and r.get("details")]
        return rows[0]["details"] if rows else None

    def _reconcile_started(self, cid: int, details: str | None) -> str:
        store = self.svc.store
        if not details:
            store.cycle_event(self.ctx.table_id, cid, "FAILED", error="no batch details recorded")
            return "FAILED"
        bp, parts, merge = rebuild(details)
        if (merge or {}).get("kind") in ("noop", "historical_done"):
            self._committed(cid, bp, None, 0, 0, parts=parts, extra={"noop": True})
            return "no-op -> " + self._validate_m(cid, bp, parts, merge, observed=None, snapshot=None)
        if bp.method in MERGE_FAMILY:
            if find_tagged(self.svc.spark, self.ctx.names.staging, bp.batch_id) is None:
                store.cycle_event(self.ctx.table_id, cid, "FAILED", error="no_commit: batch never staged")
                return "FAILED(no_commit)"
            try:
                res = self._merge(bp, merge, rows=None)        # finds the staging tag: re-MERGE only (idempotent)
            except ValidationMismatch as e:
                store.cycle_event(self.ctx.table_id, cid, "FAILED", error=str(e)[:2000],
                                  target_snapshot_id=st.current_snapshot(self.svc.spark, self.ctx.target))
                return "FAILED(re-MERGE verification)"
            self._committed(cid, bp, res.target_snapshot_id, res.staged_rows, res.staged_bytes, parts=parts,
                            extra=json.loads(res.details()))
            return "re-MERGE -> " + self._validate_m(cid, bp, parts, merge, observed=res.observed,
                                                     snapshot=res.target_snapshot_id, staged=res.staged_snapshot_id)
        hit = find_tagged(self.svc.spark, self.ctx.target, bp.batch_id)
        if hit is None:
            store.cycle_event(self.ctx.table_id, cid, "FAILED", error="no_commit: no snapshot carries the batch tag")
            return "FAILED(no_commit)"
        summ = hit.get("summary") or {}
        self._committed(cid, bp, hit["snapshot_id"], int(summ.get("added-records", 0) or 0),
                        int(summ.get("added-files-size", 0) or 0), parts=parts)
        return "COMMITTED -> " + self._validate_m(cid, bp, parts, merge, observed=None, snapshot=hit["snapshot_id"])

    def _auto_restore(self) -> None:
        from ..dbx import restore as rs
        from ..state.store import StoreDdlEventLog

        rollback = self.svc.hooks.get("rollback")          # tests: rs.IcebergRollback; production: RESTORE TABLE
        self.svc.fence()
        if rollback is not None:
            plan = rs.plan_restore(self.svc.store, self.ctx.table_id, self.ctx.target, rollback=rollback)
            rs.execute_restore(plan, self.svc.runners["onprem"], self.svc.store)
        else:
            if self.svc.ddl_runner is None:
                raise BlockedError(f"{self.ctx.table_id}: auto_restore needs the ddl-admin runner")
            fq = self.ctx.names.on(self.svc.uc_catalog).target
            history = self.svc.ddl_runner.execute(f"DESCRIBE HISTORY {fq}")
            plan = rs.plan_restore(self.svc.store, self.ctx.table_id, fq, history=history)
            rs.execute_restore(plan, self.svc.ddl_runner, self.svc.store, ddl_log=StoreDdlEventLog(self.svc.store))
        self.svc.spark.sql(f"REFRESH TABLE {self.ctx.target}")

    # -------------------------------------------------------------------------------------------- guard
    def guard(self) -> None:
        """Spec guard (DDL-16) + schema drift (§8.9) against the live target, when the Statement API is wired."""
        if self.svc.live_target is None or self.svc.expected is None:
            return
        from ..ddl.diff import ALTER, DRIFT, assert_spec, diff

        live = self.svc.live_target(self.svc.expected.fq)
        assert_spec(self.svc.expected.fq, self.svc.expected.spec, live)
        p = diff(self.svc.expected, live)
        if p.action == DRIFT:
            raise BlockedError(f"{self.ctx.table_id}: schema drift: {'; '.join(p.reasons)} (§8.9)")
        if p.action == ALTER:
            if self.svc.ddl_execute is None:
                raise BlockedError(f"{self.ctx.table_id}: additive change needs ddl-admin: {'; '.join(p.reasons)}")
            for s_ in p.statements:
                self.svc.fence()
                self.svc.ddl_execute(s_.sql)                       # INC-12: explicit ALTER, never schema merge

    # -------------------------------------------------------------------------------------------- execute
    def _committed(self, cid, bp, snapshot, rows, nbytes, parts=None, extra=None):
        from ..dbx.restore import commit_version

        version = None
        if snapshot is not None:
            try:
                version = commit_version(self.svc.spark, self.ctx.target, snapshot)
            except Exception:  # noqa: BLE001  the mapping is best effort (R8); RESTORE checks before use
                version = None
        self.svc.store.cycle_event(self.ctx.table_id, cid, "COMMITTED", target_snapshot_id=snapshot,
                                   target_version=version, rows_written=rows, bytes_written=nbytes,
                                   merge_executor=(extra or {}).get("executor"),
                                   candidate_files=(extra or {}).get("candidate_files"),
                                   candidate_bytes=(extra or {}).get("candidate_bytes"),
                                   expected_download_bytes=(extra or {}).get("expected_download_bytes"),
                                   details=json.dumps(extra, default=str) if extra else None)
        if parts:
            self.svc.partitions.record(self.ctx.table_id, cid, parts)

    def _validate_m(self, cid, bp, parts, merge, *, observed, snapshot, staged=None, rows=None) -> str:
        """Tier M (gates the watermark). Merge family: on the staging commit; the rest: on the target commit. A
        fingerprint that cannot be recomputed (the pinned source changed or expired since a crash) is a FAILED
        cycle -- unverifiable, so the commit is rolled back by restore -- never a cycle stuck in COMMITTED."""
        from ..util.errors import SourceChanged, SourceSnapshotExpired

        store, spark, ctx = self.svc.store, self.svc.spark, self.ctx
        kind = (merge or {}).get("kind")
        try:
            if kind in ("noop", "historical_done"):
                observed = fp.Metrics(0)
                o = cmp.Outcome(cmp.M, True)
            elif bp.method in MERGE_FAMILY:
                staged = staged or (find_tagged(spark, ctx.names.staging, bp.batch_id) or {}).get("snapshot_id")
                cols = ctx.columns + [(st.CHANGE, "string"), (st.ROW_HASH, "bigint")]
                if observed is None:
                    rows = rows if rows is not None else self._merge_rows(bp, merge)
                    observed = fp.aggregate(rows, cols)
                o = cmp.compare_m(observed, fp.commit_metrics(spark, ctx.names.staging, staged, cols))
            elif snapshot is None:
                if observed is None:
                    observed = self.engine._recompute(bp, parts, ctx.columns)
                o = cmp.Outcome(cmp.M, observed.rows == 0, [] if observed.rows == 0 else
                                [f"no commit for a batch of {observed.rows} rows"])
            else:
                if observed is None:
                    observed = self.engine._recompute(bp, parts, ctx.columns)
                scope = None
                if bp.method == "partition_replace":
                    from ..inventory.describe import parse_partition_spec

                    scope = fp.scope_records(spark, ctx.target, snapshot,
                                             [parse_partition_spec(p) for p in bp.partitions])
                elif bp.method == "table_replace":
                    scope = fp.scope_records(spark, ctx.target, snapshot, None)
                o = cmp.compare_m(observed, fp.commit_metrics(spark, ctx.target, snapshot, ctx.columns), scope=scope)
        except (SourceChanged, SourceSnapshotExpired) as e:
            observed = observed or fp.Metrics(0)
            o = cmp.Outcome(cmp.M, False, [f"unverifiable: {e}"])
        status = cmp.conclude(store, ctx.table_id, cid, cmp.M, observed.flat(), {}, o)
        self.svc.hook("after_validated")
        if status != "VALIDATED":
            return status
        if kind in ("noop", "historical_done") or (bp.method not in MERGE_FAMILY and snapshot is None):
            # nothing was written: verified by construction
            return cmp.conclude(store, ctx.table_id, cid, cmp.L2S, {}, {}, cmp.Outcome(cmp.L2S, True))
        if bp.method in MERGE_FAMILY:
            status = self._l2_after_merge(cid, bp, merge, rows)
            self._clear(bp.batch_id)                     # §8.6: staging is cleared only after VALIDATED
        return status

    def _l2_after_merge(self, cid, bp, merge, rows) -> str:
        """The MERGE family's scoped L2 runs right after the MERGE, while the batch is still staged (VAL-12):
        row-value replace was already verified by hash counts inside apply_batch; upsert over the changed keys within
        the locality range; slice replace over the slice."""
        store, ctx, svc = self.svc.store, self.ctx, self.svc
        method = merge["method"]
        if method == "row_value_replace":
            return cmp.conclude(store, ctx.table_id, cid, cmp.L2S, {}, {"verified_by": "hash counts"},
                                cmp.Outcome(cmp.L2S, True))
        rows = rows if rows is not None else self._merge_rows(bp, merge)
        name = "databricks" if "databricks" in svc.runners else "onprem"
        names = ctx.names.on(svc.uc_catalog) if name == "databricks" else ctx.names
        cols = [c for c, _ in ctx.columns]
        if method == "upsert":
            exp = fp.aggregate(rows.where(f"{st.CHANGE} = '{st.UPSERT}'").select(*[quote(c) for c in cols]), ctx.columns)
            loc = st.Locality(**merge["locality"]) if merge.get("locality") else None
            where = fp.key_scope(names.staging, bp.batch_id, ctx.keys, loc.predicate("t") if loc else None)
        else:
            exp = fp.aggregate(rows.where(f"{st.CHANGE} = '{st.INS}'").select(*[quote(c) for c in cols]), ctx.columns)
            where = merge.get("scope_t")
        n, s_ = svc.runners[name].execute(fp.scoped_sql(names.target, ctx.columns, where))[0]
        o = cmp.compare_l2(cmp.L2S, (exp.rows, exp.hash_sum), (int(n), str(s_)))
        return cmp.conclude(store, ctx.table_id, cid, cmp.L2S, exp.flat(), {"rows": str(n), "hash_sum": str(s_)}, o)

    def _clear(self, batch_id: str) -> None:
        self.svc.fence()
        runner = self.svc.runners.get("databricks") or self.svc.runners["onprem"]
        names = self.ctx.names if "databricks" not in self.svc.runners else self.ctx.names.on(self.svc.uc_catalog)
        runner.execute(st.clear_sql(names, batch_id))
        self.svc.spark.sql(f"REFRESH TABLE {self.ctx.names.staging}")

    def _clear_finished_staging(self) -> list[str]:
        """Batches still staged whose cycle is finished (a crash between VALIDATED and the clear)."""
        try:
            staged = st.staged_batches(self.svc.spark, self.ctx.names)
        except Exception:  # noqa: BLE001  no staging table (offline tests): nothing to clear
            return []
        by_batch = {c.batch_id: c for c in self.svc.store.cycles(self.ctx.table_id).values() if c.batch_id}
        out = []
        for b in sorted(staged):
            c = by_batch.get(b)
            if c is None or c.voided or c.status in (*GOOD, "FAILED", "RESTORED"):
                self._clear(b)
                out.append(f"cleared staged batch {b}")
        return out

    def _run(self, bp: BatchPlan, parts=None, merge: dict | None = None, rows=None) -> str:
        store, ctx = self.svc.store, self.ctx
        cid = bp.cycle_id
        set_context(cycle_id=str(cid))
        store.cycle_event(ctx.table_id, cid, "PLANNED", kind=bp.kind, mode=bp.mode, engine="onprem-push",
                          batch_id=bp.batch_id, from_wm=bp.from_wm, to_wm=bp.to_wm, partitions=bp.partitions,
                          details=batch_details(bp, parts, merge))
        self.svc.hook("after_planned")
        store.cycle_event(ctx.table_id, cid, "STARTED")
        self.svc.hook("after_started")
        try:
            if bp.method in MERGE_FAMILY:
                res = self._merge(bp, merge, rows)
                self.svc.hook("after_commit")
                self._committed(cid, bp, res.target_snapshot_id, res.staged_rows, res.staged_bytes, parts=parts,
                                extra=json.loads(res.details()))
                self.svc.hook("after_committed_event")
                return self._validate_m(cid, bp, parts, merge, observed=res.observed, snapshot=res.target_snapshot_id,
                                        staged=res.staged_snapshot_id, rows=rows)
            res = self.engine.run_batch(bp, type("C", (), {"run_id": self.run_id})(), parts)
            self.svc.hook("after_commit")
            self._committed(cid, bp, res.target_snapshot_id, res.rows_written, res.bytes_written, parts=parts)
            self.svc.hook("after_committed_event")
            return self._validate_m(cid, bp, parts, merge, observed=res.observed, snapshot=res.target_snapshot_id)
        except ValidationMismatch as e:
            store.cycle_event(ctx.table_id, cid, "FAILED", error=str(e)[:2000],
                              target_snapshot_id=st.current_snapshot(self.svc.spark, ctx.target))
            return "FAILED"

    def _noop(self, bp: BatchPlan, parts, why: str = "no changed rows") -> str:
        """A batch whose content is already on the target (a partition rewritten with identical rows, a range whose
        net change is empty): recorded, VALIDATED and VERIFIED without a commit, so new fingerprints become SYNCED.
        Reconcile finishes it from the same details (kind noop)."""
        store, ctx = self.svc.store, self.ctx
        cid = bp.cycle_id
        merge = {"kind": "noop", "why": why}
        store.cycle_event(ctx.table_id, cid, "PLANNED", kind=bp.kind, mode=bp.mode, batch_id=bp.batch_id,
                          from_wm=bp.from_wm, to_wm=bp.to_wm, partitions=bp.partitions,
                          details=batch_details(bp, parts, merge))
        store.cycle_event(ctx.table_id, cid, "STARTED")
        self._committed(cid, bp, None, 0, 0, parts=parts, extra={"noop": why})
        return self._validate_m(cid, bp, parts, merge, observed=None, snapshot=None)

    # -------------------------------------------------------------------------------------------- MERGE family
    def _merge_rows(self, bp: BatchPlan, merge: dict):
        """Rebuild the staged rows from the batch's pinned inputs (deterministic: same snapshots / files)."""
        from . import hash_diff as hd
        from . import iceberg_mor as mor
        from .iceberg_upsert import prepare

        ctx, spark = self.ctx, self.svc.spark
        kind = merge["kind"]
        if kind == "upsert":
            rows, _ = prepare(spark, catalog=merge["catalog"], table=merge["table"], keys=ctx.keys,
                              start=int(bp.from_wm), end=int(bp.to_wm), projection=ctx.projection,
                              locality=ctx.locality)
            return rows
        if kind in ("mor_keyed", "mor_keyless", "mor_slice"):
            old = ia.read_snapshot(spark, ctx.source, int(bp.from_wm), merge.get("scope")).selectExpr(*ctx.projection)
            new = ia.read_snapshot(spark, ctx.source, int(bp.to_wm), merge.get("scope")).selectExpr(*ctx.projection)
            if kind == "mor_keyed":
                return mor.keyed_diff(old, new, ctx.keys, ctx.columns, ctx.locality)[0]
            if kind == "mor_slice":
                return mor.full_rows(new, ctx.columns)
            return mor.keyless_diff(old, new, ctx.columns)[0]
        if kind == "hash_diff":
            parts = rebuild(self._details(bp.cycle_id))[1]
            src = hp.read_batch(spark, ctx.source, "partition_replace", parts, ctx.hive_keys,
                                self.svc.lister).selectExpr(*ctx.projection)
            d = hd.HashDiff(0, 0, {int(k): tuple(v) for k, v in merge["changed"].items()}, 0)
            return hd.staging_rows(spark, src, ctx.columns, d)
        raise BlockedError(f"unknown merge kind {kind}")

    def _merge(self, bp: BatchPlan, merge: dict, rows):
        from ..planner.executor import route

        ctx, svc = self.ctx, self.svc
        loc = st.Locality(**merge["locality"]) if merge.get("locality") else None
        if rows is None and find_tagged(svc.spark, ctx.names.staging, bp.batch_id) is None:
            rows = self._merge_rows(bp, merge)
        method = merge["method"]
        raw = loc is not None and not loc.rendered          # rendered SQL literals are not comparable to file bounds
        executor, est = route(svc.spark, ctx.target, column=loc.column if loc else None,
                              lo=loc.lo if raw else None, hi=loc.hi if raw else None,
                              read_columns=(ctx.keys + ([loc.column] if loc else [])) if method == "upsert" else None,
                              configured=ctx.merge_executor, budget_bytes=ctx.budget_bytes,
                              has_null=bool(loc and loc.has_null), full_scan=method == "slice_replace")
        if executor not in svc.runners:
            executor = "databricks"
        expected = {int(k): int(v) for k, v in (merge.get("expected_counts") or {}).items()} or None
        return st.apply_batch(svc.spark, names=ctx.names, uc_catalog=svc.uc_catalog, batch_id=bp.batch_id,
                              tags=bp.tags, rows=rows, method=method, columns=ctx.columns, keys=ctx.keys,
                              locality=loc, scope_t=merge.get("scope_t"), executor=executor, runners=svc.runners,
                              estimate={"candidate_files": est.candidate_files, "candidate_bytes": est.candidate_bytes,
                                        "expected_download_bytes": est.expected_download_bytes},
                              expected_counts=expected, verify_scope=merge.get("scope_t"), fence=svc.fence,
                              record=lambda _d: svc.hook("after_staged"))

    # -------------------------------------------------------------------------------------------- planning
    def _tags(self, bid: str, cid: int, wm: str | None) -> dict:
        from ..audit.tagging import batch_tags

        return batch_tags(self.run_id, bid, cid, wm, self.svc.principal)

    def _new_id(self) -> str:
        import uuid

        return uuid.uuid4().hex

    def run_hive(self, *, backfill: list[str] = (), kind: str = "INCREMENTAL") -> list[tuple[int, str, str]]:
        ctx, svc = self.ctx, self.svc
        listing = hp.list_partitions(svc.hms, svc.lister, ctx.hive_db, ctx.hive_table, ctx.hive_keys, ctx.location)
        plan = hp.plan_cycle(ctx.table_id, ctx.hive_keys, listing, svc.partitions, lookback=ctx.lookback,
                             target_bytes=ctx.batch_target_bytes, backfill=backfill,
                             target_partitioned_by=ctx.partitioned_by if ctx.hive_keys else None,
                             hash_diff_min_bytes=ctx.hash_diff_min_bytes)
        if plan.dropped:
            log.warning("%s: source partitions dropped: %s (DROPPED, not propagated)", ctx.table_id, plan.dropped)
        out = []
        cid = svc.store.next_cycle_id(ctx.table_id)
        for method, parts in plan.batches:
            one = hp.HivePlan([(method, parts)], [], 0, None)
            [(bp, parts)] = hp.batch_plans(one, table_id=ctx.table_id, target_fq=ctx.target, source=ctx.source,
                                           keys=ctx.hive_keys, projection=ctx.projection, cycle_id=cid,
                                           run_id=self.run_id, principal=svc.principal, kind=kind)
            status = self._run_hive_batch(bp, parts) if method == "hash_diff" else self._run(bp, parts)
            out.append((cid, bp.method, status))
            if status != "VALIDATED":
                break
            cid += 1
        if plan.dropped:
            svc.partitions.record_dropped(ctx.table_id, cid, plan.dropped)
        return out

    def _run_hive_batch(self, bp: BatchPlan, parts) -> str:
        """hash_diff: digests both sides; dense -> partition replace instead; else row-value replace."""
        from . import hash_diff as hd

        ctx, svc = self.ctx, self.svc
        src = hp.read_batch(svc.spark, ctx.source, "partition_replace", parts, ctx.hive_keys,
                            svc.lister).selectExpr(*ctx.projection)
        view = f"h2mi_hd_{bp.batch_id}"
        src.createOrReplaceTempView(view)
        scope = hp.partition_predicate(ctx.hive_keys, bp.partitions) if ctx.hive_keys else None
        scope_t = hp.partition_predicate(ctx.hive_keys, bp.partitions, alias="t") if ctx.hive_keys else None
        replace = "partition_replace" if ctx.hive_keys else "table_replace"
        tgt_names = ctx.names if "databricks" not in svc.runners else ctx.names.on(svc.uc_catalog)
        d = hd.diff(svc.spark, view, tgt_names.target, ctx.columns, svc.runners.get("databricks", svc.runners["onprem"]),
                    source_scope=None, target_scope=scope)
        if d.dense or (d.source_rows and d.changed_rows / d.source_rows >= ctx.replace_density_threshold):
            bp.method = replace
            return self._run(bp, parts)
        if not d.changed:
            return self._noop(bp, parts)                       # rewritten with identical content: nothing to send
        merge = {"kind": "hash_diff", "method": "row_value_replace", "scope_t": f"({scope_t})" if scope_t else None,
                 "changed": {str(h): list(v) for h, v in d.changed.items()},
                 "expected_counts": {str(h): s for h, (_, s) in d.changed.items()}}
        bp.method = "hash_diff"
        return self._run(bp, parts, merge, rows=hd.staging_rows(svc.spark, src, ctx.columns, d))

    def run_iceberg(self) -> list[tuple[int, str, str]]:
        from ..inventory.iceberg_meta import snapshots, spark_sql
        from ..planner.modes import resolve_mode

        ctx, svc = self.ctx, self.svc
        sql = spark_sql(svc.spark)
        snaps = snapshots(sql, ctx.source)
        if not snaps:
            return []
        cur = snaps[-1].snapshot_id
        cid = svc.store.next_cycle_id(ctx.table_id)
        out = []
        s0, done = self._historical_state()
        if s0 is None or done is not True:                      # historical load at the pinned S0 (or its resume)
            s0 = cur if s0 is None else s0
            if s0 not in {x.snapshot_id for x in snaps}:
                from ..util.errors import SourceSnapshotExpired

                raise SourceSnapshotExpired(f"{ctx.table_id}: S0 {s0} expired before the historical load finished "
                                            "(INI-12): restart the historical load")
            total = int(svc.spark.sql(f"SELECT coalesce(sum(file_size_in_bytes), 0) b FROM {ctx.source}.data_files "
                                      f"VERSION AS OF {int(s0)}").first()["b"])
            stored = self._historical_plan()
            if stored is None:
                slices = ia.plan_historical(sql, ctx.source, ctx.identity_cols, s0, ctx.batch_target_bytes, total,
                                            spec_ids=ctx.spec_ids)
            else:                                               # resume exactly the plan the first slice recorded
                slices = [ia.HistoricalSlice(x["predicate"], int(x["est_bytes"]), []) for x in stored]
            plan_doc = [{"predicate": x.predicate, "est_bytes": x.est_bytes} for x in slices]
            finished = done if isinstance(done, set) else set()
            slices = [x for x in slices if (x.predicate or "") not in finished]     # resume per batch (INI-03)
            if not slices:                                      # every slice is in: mark done with an empty cycle
                self._mark_historical_done(cid, s0)
                return out
            for bp in ia.batch_plans(table_id=ctx.table_id, target_fq=ctx.target, source=ctx.source,
                                     projection=ctx.projection, cycle_id=cid, run_id=self.run_id,
                                     historical=slices, s0=s0, principal=svc.principal):
                bp.cycle_id = cid
                bp.tags = self._tags(bp.batch_id, cid, str(s0))
                status = self._run(bp, merge={"kind": "historical", "historical_plan": plan_doc})
                out.append((cid, bp.method, status))
                if status != "VALIDATED":
                    return out
                cid += 1
            self._mark_historical_done(cid, s0)
            return out
        start = int(svc.store.watermark(ctx.table_id).to_wm)
        live_deletes = svc.spark.sql(f"SELECT count(*) n FROM {ctx.source}.delete_files").first()["n"] > 0
        chain = [s for s in snaps]
        from ..inventory.iceberg_meta import ancestry_range

        rng = ancestry_range(chain, start, cur)
        if not rng:
            return []
        mode = resolve_mode("iceberg", [s.operation for s in rng], live_deletes, ctx.keys, ctx.configured_mode)
        if mode == "iceberg-append":
            for r in ia.split_range(rng, start, ctx.batch_target_bytes):
                bid = self._new_id()
                bp = BatchPlan(ctx.table_id, ctx.target, mode, bid, cid, str(r.from_id), str(r.to_id),
                               tags=self._tags(bid, cid, str(r.to_id)), source=ctx.source, source_kind="iceberg",
                               method="append", projection=ctx.projection, est_bytes=r.est_bytes)
                status = self._run(bp)
                out.append((cid, "append", status))
                if status != "VALIDATED":
                    break
                cid += 1
            return out
        bid = self._new_id()
        merge, rows = self._plan_merge(mode, start, cur, [s.snapshot_id for s in rng if s.operation != "replace"])
        bp = BatchPlan(ctx.table_id, ctx.target, mode, bid, cid, str(start), str(cur), tags=self._tags(bid, cid, str(cur)),
                       source=ctx.source, source_kind="iceberg", method=merge["method"], projection=ctx.projection)
        if rows.limit(1).count() == 0:                          # the range nets out to no change: nothing to stage
            out.append((cid, "noop", self._noop(bp, None, "range has no net change")))
            return out
        out.append((cid, merge["method"], self._run(bp, merge=merge, rows=rows)))
        return out

    def _mark_historical_done(self, cid: int, s0: int) -> None:
        """An empty INCREMENTAL cycle at S0: marks the historical load complete (and is the first watermark)."""
        bp = BatchPlan(self.ctx.table_id, self.ctx.target, "iceberg-append", self._new_id(), cid, str(s0), str(s0),
                       source=self.ctx.source, source_kind="iceberg", method="append", projection=self.ctx.projection)
        self._noop(bp, None, "historical load complete")

    def _historical_plan(self) -> list[dict] | None:
        """The slice plan recorded with the first historical cycle (slices are matched by their predicate)."""
        for cid, c in sorted(self.svc.store.cycles(self.ctx.table_id).items()):
            if c.kind == "HISTORICAL" and not c.voided and self._details(cid):
                m = rebuild(self._details(cid))[2] or {}
                if m.get("historical_plan") is not None:
                    return m["historical_plan"]
        return None

    def _historical_state(self):
        """(S0, done): S0 None = no historical load yet; done True = every slice VALIDATED (a later incremental
        cycle exists, or no slice is missing); else the set of finished slice predicates (resume)."""
        states = {c: s for c, s in self.svc.store.cycles(self.ctx.table_id).items() if not s.voided}
        hist = [s for s in states.values() if s.kind == "HISTORICAL"]
        if not hist:
            return None, None
        if any(s.kind != "HISTORICAL" and s.status in GOOD for s in states.values()):
            return int(hist[0].to_wm), True
        finished = set()
        for s in hist:
            if s.status in GOOD:
                bp, _, _ = rebuild(self._details(s.cycle_id))
                finished.add(bp.predicate or "")
        return int(hist[0].to_wm), finished

    def _plan_merge(self, mode: str, start: int, cur: int, ids: list[int]):
        from . import iceberg_mor as mor
        from .iceberg_upsert import prepare

        ctx, spark = self.ctx, self.svc.spark
        if mode == "iceberg-upsert":
            catalog, table = ctx.source.split(".", 1)
            rows, loc = prepare(spark, catalog=catalog, table=table, keys=ctx.keys, start=start, end=cur,
                                projection=ctx.projection, locality=ctx.locality)
            return {"kind": "upsert", "method": "upsert", "catalog": catalog, "table": table,
                    "locality": asdict(loc) if loc else None}, rows
        from ..inventory.iceberg_meta import spark_sql

        touched = mor.touched_partitions(spark_sql(spark), ctx.source, ids)
        spec_map = mor.specs(spark, ctx.source)
        types = {c.lower(): t for c, t in [(f.name, f.dataType.simpleString())
                                           for f in spark.table(ctx.source).schema.fields]}
        scope = mor.scope_of(touched, spec_map, types)
        scope_t = mor.scope_of(touched, spec_map, types, alias="t")
        old = ia.read_snapshot(spark, ctx.source, start, scope).selectExpr(*ctx.projection)
        new = ia.read_snapshot(spark, ctx.source, cur, scope).selectExpr(*ctx.projection)
        if ctx.keys:
            rows, loc, _ = mor.keyed_diff(old, new, ctx.keys, ctx.columns, ctx.locality)
            return {"kind": "mor_keyed", "method": "upsert", "scope": scope,
                    "locality": asdict(loc) if loc else None}, rows
        rows, delta, in_scope, expected = mor.keyless_diff(old, new, ctx.columns, with_counts=True)
        dense = in_scope and delta / in_scope >= ctx.replace_density_threshold
        if dense and st.merge_on_read(spark, ctx.target):
            return {"kind": "mor_slice", "method": "slice_replace", "scope": scope,
                    "scope_t": scope_t or "TRUE"}, mor.full_rows(new, ctx.columns)
        return {"kind": "mor_keyless", "method": "row_value_replace", "scope": scope, "scope_t": scope_t,
                "expected_counts": {str(h): c for h, c in expected.items()}}, rows

    # -------------------------------------------------------------------------------------------- L2 / preview
    def l2_pending(self, *, file_col: str = "_metadata.file_path", runner_name: str = "databricks") -> list[tuple]:
        """The asynchronous scoped L2 (VAL-12): every cycle still VALIDATED, on the warehouse, over the files its
        commit added, pinned to the version it committed. Cycles without a pinnable version are left VALIDATED and
        reported (R8: the version mapping is required to pin on DBSQL)."""
        store, spark, ctx = self.svc.store, self.svc.spark, self.ctx
        runner = self.svc.runners[runner_name]
        names = ctx.names if runner_name == "onprem" else ctx.names.on(self.svc.uc_catalog)
        out = []
        for cid in cmp.pending_l2(store, ctx.table_id):
            c = store.cycles(ctx.table_id)[cid]
            src = [r for r in store.rows("validation_events", ctx.table_id)
                   if int(r["cycle_id"]) == cid and r["level"] == cmp.M and r["side"] == "SRC"]
            bp, _, _ = rebuild(self._details(cid)) if self._details(cid) else (None, None, None)
            if not src or c.target_snapshot_id is None or bp is None or bp.method in MERGE_FAMILY:
                out.append((cid, "skipped", "no source fingerprint / commit, or a MERGE batch (L2 ran with it)"))
                continue
            pin = (f"VERSION AS OF {int(c.target_snapshot_id)}" if runner_name == "onprem"
                   else (f"VERSION AS OF {int(c.target_version)}" if c.target_version is not None else None))
            if pin is None:
                out.append((cid, "skipped", "no target_version to pin the warehouse query to (R8)"))
                continue
            files = fp.commit_metrics(spark, ctx.target, c.target_snapshot_id, []).files
            n, s_ = runner.execute(fp.scoped_sql(names.target, ctx.columns, fp.file_scope(files, file_col), at=pin))[0]
            m = src[-1]["metrics"]
            o = cmp.compare_l2(cmp.L2S, (int(m["rows"]), m.get("hash_sum")), (int(n), str(s_)))
            out.append((cid, cmp.conclude(store, ctx.table_id, cid, cmp.L2S, m, {"rows": str(n), "hash_sum": str(s_)},
                                          o), "; ".join(o.mismatches)))
        return out

    def preview(self) -> dict:
        """--dry-run: what the next sync would do, without writing anything (NFR-07)."""
        ctx, svc = self.ctx, self.svc
        states = svc.store.cycles(ctx.table_id)
        unfinished = {c: s.status for c, s in states.items() if not s.voided and s.status in
                      ("PLANNED", "STARTED", "COMMITTED")}
        out = {"table_id": ctx.table_id, "unfinished_cycles": unfinished,
               "watermark": (svc.store.watermark(ctx.table_id) or type("W", (), {"to_wm": None})).to_wm}
        if ctx.source_kind == "hive":
            listing = hp.list_partitions(svc.hms, svc.lister, ctx.hive_db, ctx.hive_table, ctx.hive_keys, ctx.location)
            plan = hp.plan_cycle(ctx.table_id, ctx.hive_keys, listing, svc.partitions, lookback=ctx.lookback,
                                 target_bytes=ctx.batch_target_bytes,
                                 target_partitioned_by=ctx.partitioned_by if ctx.hive_keys else None,
                                 hash_diff_min_bytes=ctx.hash_diff_min_bytes)
            out["batches"] = [{"method": m, "partitions": [p.partition_key for p in ps],
                               "bytes": sum(p.bytes_to_send for p in ps)} for m, ps in plan.batches]
            out["dropped"] = plan.dropped
        return out

    def historical_complete(self) -> bool:
        s0, done = self._historical_state() if self.ctx.source_kind == "iceberg" else (None, None)
        if self.ctx.source_kind != "iceberg":
            return self.svc.store.watermark(self.ctx.table_id) is not None
        return s0 is not None and done is True

    def restart(self, *, truncate_target: bool) -> str:
        """`h2mi load --restart`: start the historical load over (an expired S0 / watermark, INC-11, INI-12; a RESTORE
        point beyond retention, VAL-11). Every cycle is voided and the target emptied as ddl-admin; without
        `truncate_target` it refuses, because re-loading into a non-empty target would duplicate rows."""
        if not truncate_target:
            raise BlockedError(f"{self.ctx.table_id}: --restart re-loads from scratch; add --truncate-target to empty "
                               "the target first (a reload into existing rows would duplicate them)")
        if self.svc.ddl_runner is None:
            raise BlockedError("--restart needs the ddl-admin runner")
        store, ctx = self.svc.store, self.ctx
        self.svc.fence()
        names = ctx.names.on(self.svc.uc_catalog)
        self.svc.ddl_runner.execute(f"DELETE FROM {names.target}")
        self.svc.ddl_runner.execute(f"DELETE FROM {names.staging}")
        live = sorted(c for c, s in store.cycles(ctx.table_id).items() if not s.voided)
        if live:
            store.cycle_event(ctx.table_id, live[0], "RESTORED", details="load --restart: target emptied")
        self.svc.spark.sql(f"REFRESH TABLE {ctx.target}")
        return f"voided cycles {live[0] if live else '-'}.. and emptied the target"

    def l2_full(self, runner_name: str = "databricks"):
        """L2-full (VAL-02, §8.8): per-partition count + hash_sum of the whole source (current state) against the
        whole target on the warehouse; the cutover gate on a frozen source. Recorded as L2F validation events
        against the latest cycle; does not change cycle statuses."""
        spark, ctx, svc = self.svc.spark, self.ctx, self.svc
        if ctx.source_kind == "hive":
            src = spark.table(ctx.source).selectExpr(*ctx.projection)
        else:
            from ..inventory.iceberg_meta import snapshots, spark_sql

            cur = snapshots(spark_sql(spark), ctx.source)[-1].snapshot_id
            src = ia.read_snapshot(spark, ctx.source, cur).selectExpr(*ctx.projection)
        view = f"h2mi_l2f_{abs(hash(ctx.table_id))}"
        src.createOrReplaceTempView(view)
        parts = ctx.partitioned_by
        s_rows = spark.sql(fp.partition_fingerprints_sql(view, ctx.columns, parts)).collect()
        names = ctx.names if runner_name == "onprem" else ctx.names.on(svc.uc_catalog)
        t_rows = svc.runners[runner_name].execute(fp.partition_fingerprints_sql(names.target, ctx.columns, parts))
        o = cmp.compare_partitions({r[0]: (int(r[1]), str(r[2])) for r in s_rows},
                                   {r[0]: (int(r[1]), str(r[2])) for r in t_rows})
        cid = max(svc.store.cycles(ctx.table_id) or [0])
        cmp.record(svc.store, ctx.table_id, cid, cmp.L2F, {"partitions": str(len(s_rows))},
                   {"partitions": str(len(t_rows))}, o, sample=json.dumps(o.mismatches[:20]))
        return o

    # -------------------------------------------------------------------------------------------- entry
    def sync(self, *, backfill: list[str] = (), reconcile_only: bool = False) -> RunSummary:
        out = RunSummary(self.ctx.table_id)
        try:
            out.reconciled = self.reconcile()
            if reconcile_only:
                return out
            self.guard()
            if self.ctx.source_kind == "hive":
                out.cycles = self.run_hive(backfill=backfill, kind="BACKFILL" if backfill else "INCREMENTAL")
            else:
                if backfill:
                    raise BlockedError("--partitions backfill is for hive-partition tables (INC-07)")
                out.cycles = self.run_iceberg()
        except BlockedError as e:
            out.blocked = str(e)
            raise
        return out
