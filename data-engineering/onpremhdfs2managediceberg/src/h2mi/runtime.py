"""Wiring for the cluster commands (`load`, `sync`, `backfill`, `reconcile`, `validate`, `restore`, `status`, `mirror`,
`state maintain`): config + inventory -> sync.cycle.TableContext (pure), and the live services (Spark with the `uc`
catalog attached at runtime, HMS, HDFS, the h2mi_ctl state store with spool replay, the table lease with its keeper,
Statement API runners per role).

Order at start (design §7.2, §7.3, §8.7): replay crashed runs' spools -> acquire the lease (exit 3 if held) -> the
keeper heartbeats it and touches the run's spool marker -> reconcile -> guard -> plan / execute -> flush -> mirror
(never fails the run) -> release.
"""
from __future__ import annotations

import contextlib
import json
import uuid
from dataclasses import dataclass

from .config.loader import EffectiveTable
from .config.models import EnvConfig
from .scanner.typemap import quote
from .sync.cycle import Services, TableContext
from .util.errors import BlockedError

SPARK_UC = "uc"                                   # the Spark catalog name the UC IRC catalog is registered as


def onprem_target(e: EffectiveTable, spark_catalog: str = SPARK_UC) -> str:
    _, schema, table = e.target_fq.split(".")
    return f"{spark_catalog}.{schema}.{table}"


def build_context(e: EffectiveTable, rec, plans, *, spark_catalog: str = SPARK_UC, defaults=None,
                  hms_catalog: str = "hms") -> TableContext:
    """Pure: the effective table config + its inventory record + scan plans -> TableContext."""
    t = e.table
    if any(p.expr is None or p.target_type is None for p in plans):
        raise BlockedError(f"{t.source}: columns without a projection (REDESIGN / BLOCK): scan the table first")
    columns = [(p.name, p.target_type.lower().replace("`", "").replace(": ", ":")) for p in plans]
    types = {c.lower(): ty for c, ty in columns}
    loc = (t.locality_column, types[t.locality_column.lower()]) if t.locality_column else None
    d = defaults
    hive = rec.source_kind == "hive"
    db, _, name = rec.table_id.partition(".")
    ctx = TableContext(
        table_id=rec.table_id, source_kind=rec.source_kind,
        source=rec.table_id if hive else f"{hms_catalog}.{quote(db)}.{quote(name)}",
        target=onprem_target(e, spark_catalog), columns=columns, projection=[p.expr for p in plans],
        keys=list(t.keys), partitioned_by=list(t.layout.partitioned_by or []), cluster_by=list(t.layout.cluster_by or []),
        locality=loc, hive_db=db if hive else None, hive_table=name if hive else None,
        hive_keys=list(rec.partition_keys) if hive else [], location=rec.location,
        spec_ids=list(rec.spec_ids) if not hive else None,
        identity_cols=[k for k in rec.partition_keys if "(" not in k] if not hive else [],
        configured_mode=t.mode, merge_executor=e.merge_executor, budget_bytes=e.onprem_merge_budget_bytes,
        batch_target_bytes=e.batch_target_bytes)
    if d is not None:
        ctx.lookback = d.late_data_lookback_partitions
        ctx.replace_density_threshold = d.replace_density_threshold
        ctx.small_partition_bytes = d.small_partition_bytes
        ctx.hash_diff_min_bytes = d.small_partition_bytes
    return ctx


@dataclass
class Opened:
    services: Services
    backend: object
    lease_manager: object
    lease: object
    keeper: object


def _sp_runner(env: EnvConfig, principal, run_id: str):
    from .dbx.client import workspace_client
    from .dbx.statements import Statements
    from .secrets import resolve

    ws = workspace_client(env.databricks.host, principal.client_id,
                          resolve(principal.client_secret, region=env.databricks.region), run_id)
    return Statements(ws, env.databricks.warehouse_id)


@contextlib.contextmanager
def open_table(env: EnvConfig, e: EffectiveTable, spark, run_id: str, *, expected=None, auto_restore: bool = False,
               dry_run: bool = False, principal: str | None = None):
    """Live services for one table under its lease (cluster only; the pieces are tested separately).

    dry_run: read-only (NFR-07): no table creation, no spool replay, no lease, no state writes, nothing flushed.
    The lease is taken last, after every service is built, and always released (a setup failure must not leave the
    table locked until the TTL)."""
    from .inventory.hdfs import HadoopLister
    from .inventory.hms_client import JvmHmsClient
    from .secrets import sp_credential
    from .spark.session import attach_uc
    from .state.iceberg_hms_store import HadoopSpoolFS, IcebergHmsBackend
    from .state.leases_hdfs import HadoopLeaseFS, LeaseKeeper, LeaseManager
    from .state.store import StateStore, StorePartitionState
    from .sync.staging import SparkRunner

    sp = env.principals.sync.get(e.table.domain)
    if sp is None:
        raise BlockedError(f"{e.table.source}: no sync principal for domain {e.table.domain!r} (D6)")
    attach_uc(spark, env.databricks.host, env.databricks.uc_catalog, env.databricks.region,
              sp_credential(sp.client_id, sp.client_secret, region=env.databricks.region), SPARK_UC, run_id)
    root = env.state.hdfs_root
    backend = IcebergHmsBackend(spark, HadoopSpoolFS.from_spark(spark), root, run_id, database=env.state.hms_database,
                                stale_ms=(env.audit.lease_ttl_s + env.audit.lease_grace_s) * 1000)
    if not dry_run:
        backend.ensure_tables()
        backend.replay()                                  # before any state is read (§7.2)
    store = StateStore(backend, run_id)
    if dry_run:
        store.append_rows = lambda table, rows: rows      # type: ignore[method-assign]  read-only
    hms = JvmHmsClient.from_spark(spark, env.source.hms_uri, env.source.hms_conf, page_size=env.source.hms_page_size,
                                  calls_per_s=env.source.hms_calls_per_s)
    lm = lease = keeper = None
    try:
        sync_runner = _sp_runner(env, sp, run_id)
        ddl_runner = _sp_runner(env, env.principals.ddl_admin, run_id)

        def live(fq):
            from .ddl.diff import fetch_live

            return fetch_live(ddl_runner, fq)

        svc = Services(spark, store, StorePartitionState(store), {"onprem": SparkRunner(spark),
                                                                    "databricks": sync_runner},
                       env.databricks.uc_catalog, hms=hms,
                       lister=HadoopLister.from_spark(spark, env.source.fs_calls_per_s), principal=principal,
                       live_target=live if expected is not None else None, expected=expected,
                       ddl_execute=ddl_runner.execute, ddl_runner=ddl_runner, auto_restore=auto_restore)
        if dry_run:
            yield Opened(svc, backend, None, None, None)
            return
        lm = LeaseManager(HadoopLeaseFS.from_spark(spark), root, run_id, ttl_s=env.audit.lease_ttl_s,
                          grace_s=env.audit.lease_grace_s, yarn_app_id=spark.sparkContext.applicationId)
        lease = lm.acquire(e.table.source.lower())        # LeaseHeldError -> exit 3
        keeper = LeaseKeeper(lm, lease, on_beat=backend.touch)
        svc.fence = keeper.fence
        with keeper:
            try:
                yield Opened(svc, backend, lm, lease, keeper)
            finally:
                store.flush()
    finally:
        hms.close()
        if lease is not None:
            lm.release(lease)


def run_result(summary, run_id: str) -> dict:
    """OPS-01: the JSON result of a run."""
    return {"run_id": run_id, "table_id": summary.table_id, "reconciled": summary.reconciled,
            "cycles": [{"cycle_id": c, "method": m, "status": s} for c, m, s in summary.cycles],
            "blocked": summary.blocked}


def new_run_id() -> str:
    return str(uuid.uuid4())


def to_json(doc) -> str:
    return json.dumps(doc, indent=2, default=str)
