"""`h2mi` command line (design §10). Exit codes: 0 ok, 1 error, 2 validation mismatch, 3 lease held, 4 blocked,
5 config invalid. Every mutating command takes --dry-run (NFR-07).

Implemented: `version`, `config check`, `inventory` (§8.1), `scan` and `bridge` (§8.2), `ddl plan` and `ddl apply`
(§8.3, INC-13 via `--from-source`). Everything else prints the design section it will implement and exits 1.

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
from .util.errors import EXIT_BLOCKED, EXIT_ERROR, EXIT_OK, BlockedError, ConfigError, H2miError

NOT_YET = {
    "doctor": "§9.1 preflight: DNS, TLS, token, loadTable, vended-credential S3 HEAD",
    "load": "§8.5 / §8.6", "sync": "§8.6 / §8.7",
    "backfill": "§8.6 hive-partition", "validate": "§8.8", "restore": "§8.10", "reconcile": "§8.7",
    "status": "§7.1 views", "mirror": "§7.4", "state": "§7.2 maintain",
}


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
    for name in NOT_YET:
        p = sub.add_parser(name)
        p.add_argument("--env")
        p.add_argument("--table", nargs="*")
        p.add_argument("--dry-run", action="store_true")
    return ap


def main(argv: list[str] | None = None) -> int:
    a = build_parser().parse_args(argv)
    handlers = {("version", None): None, ("config", "check"): _config_check, ("inventory", None): _inventory,
                ("scan", None): _scan, ("bridge", None): _bridge, ("ddl", "plan"): _ddl_plan,
                ("ddl", "apply"): _ddl_apply}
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
