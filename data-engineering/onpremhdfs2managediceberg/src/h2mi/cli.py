"""`h2mi` command line (design §10). Exit codes: 0 ok, 1 error, 2 validation mismatch, 3 lease held, 4 blocked,
5 config invalid. Every mutating command takes --dry-run (NFR-07).

Commands: `version`, `config check`, `inventory` (§8.1), `scan`, `bridge` (§8.2), `ddl plan | apply` (§8.3, INC-13
via `--from-source`), `load | sync | backfill | reconcile | validate | restore` (§8.4-§8.10, one JSON result per run,
OPS-01), `status`, `mirror`, `state maintain`, `doctor` (§9.1).

Column sources for scan / bridge / ddl, in order: `--columns` (offline, one table), `--inventory <dir|jsonl>` (a
previous `h2mi inventory` run), `--from-source` (inventory the source now; needs Spark on the edge node).
"""
from __future__ import annotations

import argparse
import json
import sys
import uuid
from pathlib import Path

from . import __version__
from .util.errors import EXIT_BLOCKED, EXIT_ERROR, EXIT_OK, EXIT_VALIDATION_MISMATCH, BlockedError, ConfigError, H2miError

NOT_YET: dict[str, str] = {}


def _emit(a, doc, text: str) -> None:
    print(json.dumps(doc, indent=2, default=str) if a.json else text)


# ------------------------------------------------------------------------------------------------ config
def _config_check(a) -> int:
    from .config import effective, load_env, load_table
    from .config.loader import check_collisions

    env = load_env(a.env)
    out = {"env": env.env, "uc_catalog": env.databricks.uc_catalog, "tables": []}
    effs = [effective(env, load_table(t)) for t in a.table]
    check_collisions(effs)
    for e in effs:
        out["tables"].append({"source": e.table.source, "target": e.target_fq, "mode": e.table.mode,
                              "engine": e.engine, "format_version": e.format_version, "layout": e.table.layout.model_dump(),
                              "merge_executor": e.merge_executor, "validation_tier": e.validation_tier,
                              "config_hash": e.config_hash, "findings": list(e.findings)})
    _emit(a, out, _pretty(out))
    return EXIT_OK


def _pretty(out: dict) -> str:
    lines = [f"env={out['env']} uc_catalog={out['uc_catalog']}"]
    for t in out["tables"]:
        lines.append(f"- {t['source']} -> {t['target']}  mode={t['mode']} engine={t['engine']} v{t['format_version']} "
                     f"layout={t['layout']} merge_executor={t['merge_executor']} tier={t['validation_tier']} "
                     f"hash={t['config_hash']}")
        lines += [f"    finding: {f}" for f in t["findings"]]
    return "\n".join(lines)


# ------------------------------------------------------------------------------------------------ inventory
def _spark(env, app: str):
    from .spark.session import session

    return session(env, app)


def _inventory_run(env, spark, dbs, tables, run_id):
    from .inventory.hdfs import HadoopLister
    from .inventory.hms_client import JvmHmsClient
    from .inventory.iceberg_meta import spark_sql
    from .inventory.inventory import expand, run_inventory

    s = env.source
    hms = JvmHmsClient.from_spark(spark, s.hms_uri, s.hms_conf, page_size=s.hms_page_size, calls_per_s=s.hms_calls_per_s)
    try:
        targets = expand(hms, dbs or (), tables or (), exclude_dbs=[env.state.hms_database])
        yield from run_inventory(hms, HadoopLister.from_spark(spark, s.fs_calls_per_s), spark_sql(spark), targets, run_id)
    finally:
        hms.close()


def _inventory(a) -> int:
    from .config import load_env
    from .inventory.inventory import JsonlSink

    env = load_env(a.env)
    if not (a.db or a.table):
        raise ConfigError("inventory needs --db and/or --table (`<db>.<table>` or `<db>.*`)")
    run_id = str(uuid.uuid4())
    sink, rows, failed = JsonlSink(a.out), [], 0
    spark = _spark(env, "h2mi-inventory")
    for inv in _inventory_run(env, spark, a.db, a.table, run_id):
        sink.write(inv)
        r = inv.record
        failed += bool(r.error)
        rows.append({"table_id": r.table_id, "kind": r.table_type, "partitions": r.partitions, "files": r.files,
                     "bytes": r.bytes, "has_delete_files": r.has_delete_files, "error": r.error})
    text = "\n".join(f"{r['table_id']:<50} {r['kind']:<9} parts={r['partitions']:<6} files={r['files']:<8} "
                     f"bytes={r['bytes']}" + (f"  ERROR {r['error']}" if r["error"] else "") for r in rows)
    _emit(a, {"run_id": run_id, "out": str(a.out), "tables": rows}, text + f"\n-- {len(rows)} tables -> {a.out}")
    return EXIT_ERROR if failed else EXIT_OK


# ------------------------------------------------------------------------------------------------ records
def _records(a, env, tables) -> dict:
    """table_id -> InventoryRecord for the given TableConfigs, from --inventory or --from-source."""
    from .inventory.inventory import load_records

    if getattr(a, "from_source", False):
        spark = _spark(env, "h2mi-ddl-from-source")
        recs = {inv.record.table_id: inv.record
                for inv in _inventory_run(env, spark, (), [t.source for t in tables], str(uuid.uuid4()))}
    elif getattr(a, "inventory", None):
        recs = load_records(a.inventory)
    else:
        raise ConfigError("needs --inventory <dir> (from `h2mi inventory`), --from-source, or --columns")
    missing = [t.source for t in tables if t.source.lower() not in recs]
    if missing:
        raise ConfigError(f"not in the inventory: {missing}; run `h2mi inventory --table ...` first")
    return recs


def _offline_record(a, t):
    from .inventory.inventory import InventoryRecord
    from .scanner.typemap import split_top

    cols = [c.split(":", 1) for c in split_top(a.columns)]       # commas inside <> and () belong to the type
    if any(len(c) != 2 for c in cols):
        raise ConfigError(f"--columns must be name:type pairs (got {a.columns!r})")
    schema = [{"name": n, "type": typ, "comment": None} for n, typ in cols]
    return InventoryRecord("offline", "", "offline", t.source.lower(),
                           "ICEBERG" if a.source_kind == "iceberg" else "EXTERNAL", "", storage_family="read_through",
                           schema=json.dumps(schema), raw_schema=json.dumps([{**c, "partition": False} for c in schema]),
                           schema_source="offline")


def _load(a):
    from .config import effective, load_env, load_table
    from .config.loader import check_collisions

    env = load_env(a.env)
    tables = [load_table(p) for p in a.table]
    effs = [effective(env, t) for t in tables]
    check_collisions(effs)
    if getattr(a, "columns", None):
        if len(tables) != 1:
            raise ConfigError("--columns describes one table; pass exactly one --table")
        recs = {tables[0].source.lower(): _offline_record(a, tables[0])}
    else:
        recs = _records(a, env, tables)
    return env, effs, recs


# ------------------------------------------------------------------------------------------------ scan / bridge
def _scan(a) -> int:
    from dataclasses import asdict

    from .scanner.classify import scan_record

    _, effs, recs = _load(a)
    out, blocked = [], 0
    for e in effs:
        r = scan_record(recs[e.table.source.lower()], e.table, e.char_policy)
        blocked += not r.loadable
        out.append({"table_id": r.table_id, "loadable": r.loadable, "blockers": r.blockers,
                    "findings": [asdict(f) for f in r.findings]})
    if a.out:
        Path(a.out).mkdir(parents=True, exist_ok=True)
        with open(Path(a.out) / "scan_findings.jsonl", "a") as f:
            for t in out:
                for fd in t["findings"]:
                    f.write(json.dumps({"table_id": t["table_id"], **fd}) + "\n")
    lines = []
    for t in out:
        lines.append(f"{t['table_id']}: {'loadable' if t['loadable'] else 'NOT loadable (exit 4)'}")
        lines += [f"  blocker: {b}" for b in t["blockers"]]
        lines += [f"  [{f['klass']}] {f['column']} {f['hive_type']}: {f['message']}" for f in t["findings"]]
    _emit(a, {"tables": out}, "\n".join(lines))
    return EXIT_BLOCKED if blocked else EXIT_OK


def _bridge(a) -> int:
    import yaml

    from .scanner.bridges import bridge_script

    env, effs, recs = _load(a)
    docs, texts = [], []
    for e in effs:
        rec = recs[e.table.source.lower()]
        if rec.source_kind != "hive":
            raise BlockedError(f"{rec.table_id}: bridges are for Hive tables; Iceberg types are readable")
        raw = json.loads(rec.raw_schema)
        db, _, name = rec.table_id.partition(".")
        cm = {c["name"]: c["comment"] for c in raw if c.get("comment")}
        b = bridge_script(db, name, [(c["name"], c["type"]) for c in raw if not c["partition"]],
                          [(c["name"], c["type"]) for c in raw if c["partition"]], e.table.column_decisions, cm,
                          jar_path=a.jar, suffix=a.suffix, partition_filter=a.partition_filter)
        path = Path(a.out) / f"{rec.table_id}.hql"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(b.script)
        docs.append({"source": b.source, "target": b.target, "script": str(path), "needs_jar": b.needs_jar,
                     "bridged": [c.name for c in b.bridged], "table_yaml": b.table_yaml_hint(), "notes": b.notes})
        texts.append(f"-- {b.source} -> {b.target}: wrote {path}\n" + "".join(f"-- note: {n}\n" for n in b.notes)
                     + "-- after running it in Hive, set in the table yaml:\n"
                     + yaml.safe_dump(b.table_yaml_hint(), sort_keys=False))
    _emit(a, {"bridges": docs}, "\n".join(texts))
    return EXIT_OK


# ------------------------------------------------------------------------------------------------ ddl
def _statements(env, run_id: str):
    from .dbx.client import workspace_client
    from .dbx.statements import Statements
    from .secrets import resolve

    p = env.principals.ddl_admin
    ws = workspace_client(env.databricks.host, p.client_id, resolve(p.client_secret, region=env.databricks.region),
                          run_id)
    return Statements(ws, env.databricks.warehouse_id)


def _ddl_plans(a, env, effs, recs, stmts):
    """-> [(EffectiveTable, ScanResult, [DdlPlan])]; tables that are not loadable carry no plans."""
    from .ddl.diff import expected_tables, plan_offline, plan_tables
    from .scanner.classify import scan_record

    out = []
    for e in effs:
        r = scan_record(recs[e.table.source.lower()], e.table, e.char_policy)
        if not r.loadable:
            out.append((e, r, [], []))
            continue
        exp = expected_tables(e, r.plans, recs[e.table.source.lower()].table_comment)
        out.append((e, r, plan_tables(stmts, exp) if stmts is not None else plan_offline(exp), exp))
    return out


def _render(e, r, plans, aux=()) -> str:
    lines = [f"-- {e.table.source} -> {e.target_fq}"]
    lines += [f"-- [{f.klass}] {f.column} {f.hive_type}: {f.message}" for f in r.findings]
    lines += [f"-- blocker: {b}" for b in r.blockers]
    if not r.loadable:
        return "\n".join(lines + ["-- table is NOT loadable: resolve the REDESIGN / BLOCK findings first (exit 4)"])
    for p in plans:
        lines.append(f"-- {p.role} {p.fq}: {p.action}" + (f" ({'; '.join(p.reasons)})" if p.reasons else ""))
        lines += [f"--   note: {n}" for n in p.notes]
        lines += [s.sql + ";" for s in p.statements]
    lines += [s.sql + ";" for s in aux]
    return "\n".join(lines)


def _ddl_plan(a) -> int:
    from .ddl.apply import auxiliary
    from .ddl.diff import DRIFT

    env, effs, recs = _load(a)
    offline = bool(a.columns) or a.offline
    stmts = None if offline else _statements(env, str(uuid.uuid4()))
    rc, docs, texts = EXIT_OK, [], []
    for e, r, plans, _ in _ddl_plans(a, env, effs, recs, stmts):
        if not r.loadable or any(p.action == DRIFT for p in plans):
            rc = EXIT_BLOCKED
        aux = []
        if r.loadable and env.principals.sync.get(e.table.domain):
            aux = auxiliary(env, e)
        text = _render(e, r, plans, aux)
        texts.append(text)
        if a.out and r.loadable:                                          # DDL-01: one reviewable file per table
            Path(a.out).mkdir(parents=True, exist_ok=True)
            (Path(a.out) / f"{e.target_fq}.sql").write_text(text + "\n")
        docs.append({"source": e.table.source, "target": e.target_fq, "loadable": r.loadable, "blockers": r.blockers,
                     "plans": [{"object": p.fq, "role": p.role, "action": p.action, "reasons": p.reasons,
                                "statements": [s.sql for s in p.statements]} for p in plans],
                     "auxiliary": [s.sql for s in aux]})
    _emit(a, {"offline": offline, "tables": docs}, "\n\n".join(texts))
    return rc


def _ddl_apply(a) -> int:
    from .ddl.apply import JsonlDdlEventLog, apply_table, auxiliary
    from .ddl.diff import DRIFT, diff, fetch_live

    env, effs, recs = _load(a)
    run_id = str(uuid.uuid4())
    stmts = _statements(env, run_id)
    log = JsonlDdlEventLog(Path(a.state_dir) / "ddl_events.jsonl")
    rc, docs = EXIT_OK, []
    for e, r, plans, exp in _ddl_plans(a, env, effs, recs, stmts):
        if not r.loadable:
            print(_render(e, r, plans), file=sys.stderr)
            rc = EXIT_BLOCKED
            continue
        by_fq = {x.fq: x for x in exp}

        def verify(fq, by_fq=by_fq):
            after = diff(by_fq[fq], fetch_live(stmts, fq))
            if after.action in (DRIFT, "CREATE"):
                raise BlockedError(f"{fq}: after CREATE the live table is {after.action}: {'; '.join(after.reasons)}")

        try:
            res = apply_table(e.table.source.lower(), plans, auxiliary(env, e), execute=stmts.execute, log=log,
                              run_id=run_id, actor_sp=env.principals.ddl_admin.client_id,
                              warehouse_id=env.databricks.warehouse_id,
                              statement_id=lambda: stmts.last_statement_id, dry_run=a.dry_run, force_aux=a.force_aux,
                              verify=verify)
        except BlockedError as ex:
            print(f"h2mi: {ex}", file=sys.stderr)
            rc = EXIT_BLOCKED
            continue
        docs.append({"source": e.table.source, "target": e.target_fq,
                     "actions": {p.fq: p.action for p in plans},
                     "applied": res.count("APPLIED"), "skipped": res.count("SKIPPED"), "dry_run": res.count("DRY_RUN")})
        if a.dry_run:
            docs[-1]["statements"] = [ev.sql for ev in res.events]
            if not a.json:
                print(_render(e, r, plans, auxiliary(env, e)))
    text = "\n".join(f"{d['source']} -> {d['target']}: {d['actions']} applied={d['applied']} skipped={d['skipped']}"
                     + (f" dry_run={d['dry_run']}" if a.dry_run else "") for d in docs)
    _emit(a, {"run_id": run_id, "tables": docs}, text)
    return rc


# ------------------------------------------------------------------------------------------------ cluster commands
def _prepare_tables(a, env, spark, run_id):
    """Fresh inventory of each configured source (raw HMS types, D4) -> scan -> TableContext + expected DDL.
    Yields (effective, ctx | None, expected | None, problem | None) per table; one table's problem never stops the
    others."""
    from .config import effective, load_table
    from .config.loader import check_collisions
    from .ddl.diff import expected_tables
    from .runtime import build_context
    from .scanner.classify import scan_record

    effs = [effective(env, load_table(p)) for p in a.table]
    check_collisions(effs)
    recs = {inv.record.table_id: inv.record
            for inv in _inventory_run(env, spark, (), [e.table.source for e in effs], run_id)}
    for e in effs:
        try:
            rec = recs[e.table.source.lower()]
            r = scan_record(rec, e.table, e.char_policy)
            if not r.loadable:
                yield e, None, None, BlockedError("; ".join(r.blockers) or "REDESIGN / BLOCK columns: run `h2mi scan`")
                continue
            yield (e, build_context(e, rec, r.plans, defaults=env.defaults),
                   expected_tables(e, r.plans, rec.table_comment)[0], None)
        except Exception as ex:  # noqa: BLE001
            yield e, None, None, ex


def _registry_row(e, ctx):
    from .state import events as ev

    t = e.table
    return ev.event("table_registry", "", table_id=ctx.table_id, target=e.target_fq, domain=t.domain, engine=e.engine,
                    mode=t.mode, config_hash=e.config_hash, lifecycle="ACTIVE", format_version=e.format_version,
                    partitioned_by=list(t.layout.partitioned_by or []), cluster_by=list(t.layout.cluster_by or []))


def _post_commit_failure(reconciled: list[str]) -> bool:
    """Exit 2 only for a real mismatch after a commit; closing a crashed run's unstarted / uncommitted cycle is
    self-healing, not a page."""
    return any(r.endswith("FAILED") and "PLANNED" not in r for r in reconciled) or \
        any("FAILED(re-MERGE" in r for r in reconciled)


def _cycle_cmd(a) -> int:
    """load | sync | backfill | reconcile | validate | restore (per table, under its lease)."""
    from .audit.run_context import capture
    from .config import load_env
    from .runtime import new_run_id, open_table, run_result
    from .state import uc_mirror
    from .sync.cycle import TableRun
    from .util.errors import EXIT_LEASE_HELD, LeaseHeldError
    from .util.logging import configure, set_context

    configure()
    env = load_env(a.env)
    run_id = new_run_id()
    set_context(run_id=run_id, command=a.cmd)
    spark = _spark(env, f"h2mi-{a.cmd}")
    rc, results = EXIT_OK, []
    cmd_store = None                                       # for failures outside a table's lease (scan, setup)
    dry = a.dry_run and a.cmd != "restore"

    def record_failure(rctx, table_id, label, ex, store):
        nonlocal cmd_store
        if dry:
            return
        target = store
        if target is None:
            if cmd_store is None:
                cmd_store = _state_open(env, spark, run_id)[1]
            target = cmd_store
        try:
            target.append_rows("run_events", [rctx.event("FAILED", details=f"{label}: {ex}"[:2000], table_id=table_id)])
            target.flush()
        except Exception:  # noqa: BLE001  never mask the original failure
            pass

    for e, ctx, expected, problem in _prepare_tables(a, env, spark, run_id):
        tid = e.table.source.lower()
        sync_sp = env.principals.sync.get(e.table.domain)
        rctx = capture(a.cmd, spark=spark, env=env, config_hash=e.config_hash,
                       sync_sp=sync_sp.client_id if sync_sp else None, scheduler_env=env.audit.scheduler_run_id_env,
                       egress_ip=env.audit.egress_ip, run_id=run_id)
        if problem is not None:
            label = "BLOCKED" if isinstance(problem, BlockedError) else type(problem).__name__
            results.append({"table_id": tid, "error": f"{label}: {problem}"})
            rc = max(rc, getattr(problem, "exit_code", EXIT_ERROR))
            record_failure(rctx, tid, label, problem, None)
            continue
        store = None
        try:
            with open_table(env, e, spark, run_id, expected=expected, auto_restore=a.auto_restore, dry_run=dry,
                            principal=rctx.kerberos_principal) as o:
                store = o.services.store
                store.append_rows("run_events", [rctx.event("STARTED", table_id=tid)])
                store.append_rows("table_registry", [_registry_row(e, ctx)])
                tr = TableRun(ctx, o.services, run_id)
                failed = False
                if a.cmd == "restore":
                    results.append(_restore(a, env, ctx, o.services, run_id))
                elif dry:
                    results.append({"dry_run": True, **tr.preview()})
                elif a.cmd == "validate":
                    rec = tr.reconcile()
                    doc = {"table_id": tid, "reconciled": rec}
                    if a.full:
                        o2 = tr.l2_full()
                        doc["l2_full"] = {"match": o2.match, "mismatches": o2.mismatches[:20]}
                        failed = not o2.match
                    else:
                        l2 = tr.l2_pending()
                        doc["l2"] = [{"cycle_id": c, "status": s_, "detail": d} for c, s_, d in l2]
                        failed = any(s_ == "FAILED" for _, s_, _ in l2)
                    results.append(doc)
                else:
                    if a.cmd == "load":
                        if getattr(a, "restart", False):
                            results.append({"table_id": tid, "restart": tr.restart(truncate_target=a.truncate_target)})
                        elif tr.historical_complete():
                            raise BlockedError(f"{tid}: the historical load is complete; use `h2mi sync` (or "
                                               "`h2mi load --restart --truncate-target` to start over)")
                    summary = tr.sync(backfill=getattr(a, "partitions", None) or (),
                                      reconcile_only=a.cmd == "reconcile")
                    results.append(run_result(summary, run_id))
                    failed = any(s_ == "FAILED" for _, _, s_ in summary.cycles) or \
                        _post_commit_failure(summary.reconciled)
                if failed:
                    rc = max(rc, EXIT_VALIDATION_MISMATCH)
                store.append_rows("run_events", [rctx.event(
                    "FAILED" if failed else "SUCCEEDED", details="VALIDATION_MISMATCH" if failed else None, table_id=tid)])
        except LeaseHeldError as ex:
            results.append({"table_id": tid, "lease_held": str(ex)})
            rc = max(rc, EXIT_LEASE_HELD)
        except Exception as ex:  # noqa: BLE001  BLOCKED, SourceChanged, UnknownCommitOutcome, Py4J, ...: next table
            label = "BLOCKED" if isinstance(ex, BlockedError) else type(ex).__name__
            results.append({"table_id": tid, "error": f"{label}: {ex}"})
            rc = max(rc, ex.exit_code if isinstance(ex, H2miError) else EXIT_ERROR)
            record_failure(rctx, tid, label, ex, store)
    if cmd_store is not None:
        cmd_store.flush()
    if not dry and a.cmd != "restore":                     # the mirror runs after every command, errors included
        try:
            m = uc_mirror.mirror(spark, ctl=f"hms.{env.state.hms_database}",
                                 mirror_ctl=f"uc.{env.state.uc_mirror_schema}")
            mirror_errors = m.errors
        except Exception as ex:  # noqa: BLE001  never fails the run (§7.4)
            mirror_errors = {"*": str(ex)[:300]}
    else:
        mirror_errors = {}
    print(json.dumps({"run_id": run_id, "command": a.cmd, "results": results, "mirror_errors": mirror_errors},
                     indent=2, default=str))
    return rc


def _restore(a, env, ctx, svc, run_id):
    from .dbx import restore as rs
    from .state.store import StoreDdlEventLog

    ddl = _statements(env, run_id)
    names = ctx.names.on(env.databricks.uc_catalog)
    history = ddl.execute(f"DESCRIBE HISTORY {names.target}")
    plan = rs.plan_restore(svc.store, ctx.table_id, names.target, to_cycle=a.to_cycle, history=history)
    rs.execute_restore(plan, ddl, svc.store, dry_run=a.dry_run, ddl_log=StoreDdlEventLog(svc.store),
                       actor_sp=env.principals.ddl_admin.client_id)
    return {"table_id": ctx.table_id, "restored_to_cycle": plan.to_cycle, "version": plan.version,
            "statement": plan.statement, "dry_run": a.dry_run}


def _state_open(env, spark, run_id):
    from .state.iceberg_hms_store import HadoopSpoolFS, IcebergHmsBackend
    from .state.store import StateStore

    be = IcebergHmsBackend(spark, HadoopSpoolFS.from_spark(spark), env.state.hdfs_root, run_id,
                           database=env.state.hms_database,
                           stale_ms=(env.audit.lease_ttl_s + env.audit.lease_grace_s) * 1000)
    be.ensure_tables()
    return be, StateStore(be, run_id)


def _status(a) -> int:
    from .config import effective, load_env, load_table
    from .runtime import new_run_id
    from .state.leases_hdfs import HadoopLeaseFS, LeaseManager
    from .validate.compare import pending_l2

    env = load_env(a.env)
    spark = _spark(env, "h2mi-status")
    _, store = _state_open(env, spark, new_run_id())
    lm = LeaseManager(HadoopLeaseFS.from_spark(spark), env.state.hdfs_root, "status")
    out = []
    for p in a.table:
        e = effective(env, load_table(p))
        tid = e.table.source.lower()
        states = store.cycles(tid)
        last = states[max(states)] if states else None
        wm = store.watermark(tid)
        lock = lm.fs.read(lm.path(tid))
        out.append({"table_id": tid, "target": e.target_fq, "cycles": len(states),
                    "latest": {"cycle_id": last.cycle_id, "status": last.status, "error": last.error} if last else None,
                    "watermark": wm.to_wm if wm else None, "pending_l2": pending_l2(store, tid),
                    "lease": json.loads(lock) if lock else None})
    print(json.dumps({"tables": out}, indent=2, default=str))
    return EXIT_OK


def _mirror(a) -> int:
    from datetime import datetime

    from .config import load_env
    from .secrets import sp_credential
    from .spark.session import attach_uc
    from .state import uc_mirror

    env = load_env(a.env)
    since = datetime.fromisoformat(a.since) if a.since else None
    ctl = f"{env.databricks.uc_catalog}.{env.state.uc_mirror_schema}"
    if a.print_sql:
        from .audit.views import alert_sql, dashboard_sql

        sla = env.defaults.staleness_sla_hours
        print(json.dumps({"dashboard": dashboard_sql(ctl, sla), "alerts": alert_sql(ctl, sla)}, indent=2))
        return EXIT_OK
    if a.dry_run or a.create:
        from .audit.views import audit_view_statements

        stmts = uc_mirror.mirror_statements(env.databricks.uc_catalog, env.state.uc_mirror_schema,
                                            [sp.client_id for sp in env.principals.sync.values()],
                                            env.databricks.readers) + \
            audit_view_statements(ctl)
        if a.dry_run:
            print(json.dumps({"dry_run": True, "statements": stmts}, indent=2))
            return EXIT_OK
        from .runtime import new_run_id

        ddl = _statements(env, new_run_id())                     # ddl-admin creates the mirror (D9)
        done, failed = 0, []
        for x in stmts:
            try:
                ddl.execute(x)
                done += 1
            except Exception as ex:  # noqa: BLE001  e.g. no SELECT on system.access.audit: the rest still applies
                failed.append({"statement": x[:120], "error": str(ex)[:300]})
        print(json.dumps({"executed": done, "failed": failed}, indent=2))
        return EXIT_OK if not failed else EXIT_ERROR
    spark = _spark(env, "h2mi-mirror")
    sp = env.principals.sync[a.domain or next(iter(env.principals.sync))]
    attach_uc(spark, env.databricks.host, env.databricks.uc_catalog, env.databricks.region,
              sp_credential(sp.client_id, sp.client_secret, region=env.databricks.region))
    r = uc_mirror.mirror(spark, ctl=f"hms.{env.state.hms_database}", mirror_ctl=f"uc.{env.state.uc_mirror_schema}",
                         since=since)
    print(json.dumps({"appended": r.appended, "errors": r.errors}, indent=2))
    return EXIT_OK if r.ok else EXIT_ERROR


def _state_maintain(a) -> int:
    from .config import load_env
    from .state import maintain

    env = load_env(a.env)
    spark = _spark(env, "h2mi-state-maintain")
    res = maintain.run(spark, maintain.statements("hms", env.state.hms_database), dry_run=a.dry_run)
    print(json.dumps([{"statement": s_, "result": r} for s_, r in res], indent=2))
    return EXIT_OK if all(r in ("OK", "DRY_RUN") for _, r in res) else EXIT_ERROR


def _doctor(a) -> int:
    from . import doctor as dr
    from .config import effective, load_env, load_table
    from .dbx.client import workspace_client
    from .dbx.statements import Statements
    from .secrets import resolve, sp_credential
    from .spark.session import attach_uc

    env = load_env(a.env)
    host = env.databricks.host
    checks = [dr.run_check("dns", lambda: dr.dns(host)), dr.run_check("tls", lambda: dr.tls(host))]
    for name, p in [("ddl-admin", env.principals.ddl_admin), *[(f"sync:{d}", sp) for d, sp in env.principals.sync.items()]]:
        def me(p=p):
            ws = workspace_client(host, p.client_id, resolve(p.client_secret, region=env.databricks.region))
            return ws.current_user.me().user_name
        checks.append(dr.run_check(f"token:{name}", me))
    effs = [effective(env, load_table(t)) for t in (a.table or [])]
    for e in effs[:1] or []:
        sp = env.principals.sync.get(e.table.domain)

        def wh(sp=sp):
            ws = workspace_client(host, sp.client_id, resolve(sp.client_secret, region=env.databricks.region))
            return Statements(ws, env.databricks.warehouse_id).execute("SELECT 1")
        checks.append(dr.run_check("warehouse", wh))
    if effs and not a.no_spark:
        spark = _spark(env, "h2mi-doctor")
        e0 = effs[0]
        sp = env.principals.sync[e0.table.domain]
        attach_uc(spark, host, env.databricks.uc_catalog, env.databricks.region,
                  sp_credential(sp.client_id, sp.client_secret, region=env.databricks.region))
        checks.append(dr.run_check("versions", lambda: dr.versions(spark)))
        from .runtime import onprem_target

        for e in effs:
            fq = onprem_target(e)
            checks.append(dr.run_check(f"load_table:{e.target_fq}", lambda fq=fq: spark.sql(f"DESCRIBE TABLE {fq}").count()))
            checks.append(dr.run_check(f"vended_creds:{e.target_fq}",
                                       lambda fq=fq: spark.sql(f"SELECT count(*) FROM {fq}.files").first()[0]))
    rep = dr.report(checks)
    if a.json:
        print(json.dumps(rep, indent=2))
    else:
        for c in rep["checks"]:
            hint = f"\n     hint: {c['hint']}" if c["hint"] else ""
            print(f"{'ok  ' if c['ok'] else 'FAIL'} {c['name']:<32} {c['detail']}{hint}")
    return EXIT_OK if rep["ok"] else EXIT_ERROR


def _submit(a) -> int:
    from .config import load_env
    from .deploy import DRIVER, DRIVER_SOURCE, submit_command

    env = load_env(a.env)
    driver = DRIVER
    if a.write_driver:
        Path(a.write_driver).mkdir(parents=True, exist_ok=True)
        driver = str((Path(a.write_driver) / DRIVER).resolve())
        Path(driver).write_text(DRIVER_SOURCE)
    cmd = submit_command(env, a.command, driver=driver)          # client mode: paths are used as given
    print(json.dumps({"command": cmd}) if a.json else cmd)
    return EXIT_OK


# ------------------------------------------------------------------------------------------------ parser
def _sources(p, many: bool = True) -> None:
    p.add_argument("--env", required=True)
    p.add_argument("--table", nargs="+" if many else 1, required=True, help="table yaml path(s)")
    p.add_argument("--inventory", help="dir or inventory_snapshots.jsonl from `h2mi inventory`")
    p.add_argument("--from-source", action="store_true", help="inventory the sources now (needs Spark; INC-13)")
    p.add_argument("--columns", help="offline column list for one table, e.g. id:bigint,qty:tinyint,dt:string")
    p.add_argument("--source-kind", default="hive", choices=["hive", "iceberg"], help="with --columns")


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="h2mi", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--json", action="store_true", help="machine-readable output")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("version")
    c = sub.add_parser("config", help="validate configuration").add_subparsers(dest="sub", required=True)
    cc = c.add_parser("check")
    cc.add_argument("--env", required=True)
    cc.add_argument("--table", nargs="+", required=True)

    inv = sub.add_parser("inventory", help="HMS + HDFS + Iceberg metadata per table (§8.1)")
    inv.add_argument("--env", required=True)
    inv.add_argument("--db", nargs="*", default=[])
    inv.add_argument("--table", nargs="*", default=[], help="<db>.<table> or <db>.*")
    inv.add_argument("--out", default="out/inventory")

    sc = sub.add_parser("scan", help="classify columns, exit 4 if REDESIGN / BLOCK (§8.2)")
    _sources(sc)
    sc.add_argument("--out", default="out/scan")

    br = sub.add_parser("bridge", help="emit Hive-side bridge scripts (§8.2, TYP-08)")
    _sources(br)
    br.add_argument("--out", default="out/bridges")
    br.add_argument("--jar", default="<path>/union_to_struct.jar")
    br.add_argument("--suffix", default="_bridged")
    br.add_argument("--partition-filter", help="Hive predicate limiting a refresh, e.g. \"dt >= '2026-11-01'\"")

    d = sub.add_parser("ddl", help="generate / diff / apply target DDL (§8.3)").add_subparsers(dest="sub", required=True)
    dp = d.add_parser("plan", help="dry-run: diff against the live target (DDL-02, DDL-03)")
    _sources(dp)
    dp.add_argument("--offline", action="store_true", help="no Statement API: print the CREATE DDL only")
    dp.add_argument("--out", default=None, help="write one reviewable .sql per table (DDL-01)")
    da = d.add_parser("apply", help="apply as ddl-admin; DRIFT is refused (exit 4)")
    _sources(da)
    da.add_argument("--dry-run", action="store_true")
    da.add_argument("--force-aux", action="store_true", help="re-issue grants / owner / tags already applied")
    da.add_argument("--state-dir", default="out/state", help="ddl_events manifest until the state store lands (WP4)")
    for name, help_ in (("load", "historical load (§8.4, §8.5)"), ("sync", "reconcile, then incremental cycles"),
                        ("backfill", "restate explicit Hive partitions; HWM untouched (INC-07)"),
                        ("reconcile", "§8.7 only"), ("validate", "asynchronous scoped L2 (§8.8)"),
                        ("restore", "RESTORE to the last VERIFIED cycle (§8.10)")):
        p = sub.add_parser(name, help=help_)
        p.add_argument("--env", required=True)
        p.add_argument("--table", nargs="+", required=True, help="table yaml path(s)")
        p.add_argument("--dry-run", action="store_true")
        p.add_argument("--auto-restore", action="store_true", help="RESTORE a post-commit FAILED cycle instead of BLOCKED")
        if name == "backfill":
            p.add_argument("--partitions", nargs="+", required=True, help="Hive partition names, e.g. dt=2026-10-01")
        if name == "restore":
            p.add_argument("--to-cycle", type=int)
        if name == "load":
            p.add_argument("--restart", action="store_true", help="start the historical load over (voids all cycles)")
            p.add_argument("--truncate-target", action="store_true", help="with --restart: empty the target first")
        if name == "validate":
            p.add_argument("--full", action="store_true", help="L2-full per partition (the cutover gate)")
    stt = sub.add_parser("status", help="current state from the control tables (§7.1)")
    stt.add_argument("--env", required=True)
    stt.add_argument("--table", nargs="+", required=True)
    mi = sub.add_parser("mirror", help="catch up the UC mirror (§7.4)")
    mi.add_argument("--env", required=True)
    mi.add_argument("--since", help="ISO time: re-send events from here (idempotent)")
    mi.add_argument("--domain", help="sync SP domain to write the mirror as")
    mi.add_argument("--dry-run", action="store_true", help="print the ddl-admin mirror DDL")
    mi.add_argument("--create", action="store_true", help="create the mirror tables + views + grants as ddl-admin")
    mi.add_argument("--print-sql", action="store_true", help="the dashboard and alert queries (configured SLA)")
    sm = sub.add_parser("state", help="control-table maintenance (§7.2)").add_subparsers(dest="sub", required=True)
    smm = sm.add_parser("maintain")
    smm.add_argument("--env", required=True)
    smm.add_argument("--dry-run", action="store_true")
    sb = sub.add_parser("submit", help="print the spark-submit line for an h2mi command (§5.1)")
    sb.add_argument("--env", required=True)
    sb.add_argument("--write-driver", metavar="DIR", help="also write h2mi_driver.py into DIR")
    sb.add_argument("command", nargs=argparse.REMAINDER, help="the h2mi command, e.g. sync --env env.yaml --table t.yaml")
    dc = sub.add_parser("doctor", help="connectivity + version preflight (§9.1)")
    dc.add_argument("--env", required=True)
    dc.add_argument("--table", nargs="*", default=[])
    dc.add_argument("--no-spark", action="store_true", help="HTTP checks only (no IRC / S3)")
    return ap


def main(argv: list[str] | None = None) -> int:
    a = build_parser().parse_args(argv)
    handlers = {("version", None): None, ("config", "check"): _config_check, ("inventory", None): _inventory,
                ("scan", None): _scan, ("bridge", None): _bridge, ("ddl", "plan"): _ddl_plan,
                ("ddl", "apply"): _ddl_apply, ("status", None): _status, ("mirror", None): _mirror,
                ("state", "maintain"): _state_maintain, ("doctor", None): _doctor, ("submit", None): _submit,
                **{(c, None): _cycle_cmd for c in ("load", "sync", "backfill", "reconcile", "validate", "restore")}}
    try:
        if a.cmd == "version":
            print(__version__)
            return EXIT_OK
        h = handlers.get((a.cmd, getattr(a, "sub", None)))
        if h:
            return h(a)
        print(f"h2mi {a.cmd}: not implemented yet (design {NOT_YET.get(a.cmd, '')})", file=sys.stderr)
        return EXIT_ERROR
    except H2miError as e:
        print(f"h2mi: {e}", file=sys.stderr)
        return e.exit_code


if __name__ == "__main__":
    sys.exit(main())
