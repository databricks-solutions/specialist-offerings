"""`h2mi ddl apply` as ddl-admin through the Statement API (DDL-02, DDL-08, DDL-09, DDL-12, DDL-13, INC-13).

Order per table: refuse if any object of the table is in DRIFT (nothing is executed for it), then CREATE / ALTER the
target and staging table (each CREATE re-checked against the live table: `verify`), then the auxiliary statements:
grants, UC tags, and owner = group last (ddl-admin may lose the right to grant once it no longer owns the table).
Every statement is recorded in the applied-state manifest `ddl_events` with its SHA-256 (DDL-12):

  APPLIED   executed and succeeded            DRY_RUN   --dry-run: printed, not executed (DDL-03)
  SKIPPED   auxiliary statement already APPLIED with the same hash (re-run is a no-op; --force-aux re-issues).
            Never skipped when this run CREATEd an object of the table: a re-created table has no grants.
  FAILED    the statement failed; the rest of that table's statements are not executed

Idempotent: a second apply sees NO-OP for the tables and SKIPPED for the auxiliary statements. Transient Statement
API errors (IP-ACL flaps, 429, 503) are retried with backoff (SEC-09) only while the statement was never accepted
(no statement id): once submitted, its outcome is unknown (§9.2) and the error is recorded; re-run `ddl plan`.

Until the state store lands (WP4), the manifest is `JsonlDdlEventLog` (`out/state/ddl_events.jsonl`); the record shape
is the `h2mi_ctl.ddl_events` row of design §7.1.
"""
from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol

from ..util.errors import BlockedError
from ..util.retry import with_backoff
from . import generate as g
from .diff import DRIFT, DdlPlan, Statement


def sha256(sql: str) -> str:
    return hashlib.sha256(sql.strip().encode()).hexdigest()


@dataclass
class DdlEvent:
    event_id: str
    event_ts: str
    run_id: str
    table_id: str                   # source db.table
    object: str                     # the UC object the statement touches
    action: str                     # CREATE | ALTER | GRANT | OWNER | TAG
    ddl_sha256: str
    status: str                     # APPLIED | DRY_RUN | SKIPPED | FAILED
    actor_sp: str | None = None
    warehouse_id: str | None = None
    statement_id: str | None = None
    error: str | None = None
    sql: str = ""


class DdlEventLog(Protocol):
    def append(self, ev: DdlEvent) -> None: ...
    def applied(self, table_id: str) -> set[str]: ...


class JsonlDdlEventLog:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, ev: DdlEvent) -> None:
        with open(self.path, "a") as f:
            f.write(json.dumps(asdict(ev), sort_keys=True) + "\n")

    def events(self) -> list[DdlEvent]:
        if not self.path.exists():
            return []
        return [DdlEvent(**json.loads(x)) for x in self.path.read_text().splitlines() if x.strip()]

    def applied(self, table_id: str) -> set[str]:
        return {e.ddl_sha256 for e in self.events() if e.table_id == table_id and e.status == "APPLIED"}


class MemoryDdlEventLog:
    def __init__(self):
        self.items: list[DdlEvent] = []

    def append(self, ev: DdlEvent) -> None:
        self.items.append(ev)

    def applied(self, table_id: str) -> set[str]:
        return {e.ddl_sha256 for e in self.items if e.table_id == table_id and e.status == "APPLIED"}


def auxiliary(env, e, mode: str | None = None) -> list[Statement]:
    """Owner, grants and tags for one EffectiveTable (DDL-08, DDL-09). The sync SP of the table's domain is required."""
    env_db = env.databricks
    t = e.table
    sp = env.principals.sync.get(t.domain)
    if sp is None:
        raise BlockedError(f"{t.source}: no sync principal for domain {t.domain!r} in env.yaml (DDL-08, D6)")
    fq, staged = e.target_fq, True                         # every table has a staging table (row-value replace)
    objs = [fq] + ([g.staging_name(fq)] if staged else [])
    out = [Statement("GRANT", fq, s) for s in g.grants(fq, sp.client_id, [*env_db.readers, *t.readers], staged)]
    out.append(Statement("TAG", fq, g.tags(fq, {"source_system": "hive_metastore", "source": t.source.lower(),
                                                "domain": t.domain, "wave": t.wave, "mode": mode or t.mode})))
    if env_db.owner_group:                                   # last: see the module docstring
        out += [Statement("OWNER", o, g.owner(o, env_db.owner_group)) for o in objs]
    return out


@dataclass
class ApplyResult:
    table_id: str
    events: list[DdlEvent] = field(default_factory=list)

    def count(self, status: str) -> int:
        return sum(1 for e in self.events if e.status == status)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def apply_table(table_id: str, plans: list[DdlPlan], aux: list[Statement], *, execute: Callable[[str], object] | None,
                log: DdlEventLog, run_id: str, actor_sp: str | None = None, warehouse_id: str | None = None,
                statement_id: Callable[[], str | None] = lambda: None, dry_run: bool = False,
                force_aux: bool = False, retry: Callable = with_backoff,
                verify: Callable[[str], None] | None = None) -> ApplyResult:
    """Apply one table's plans + auxiliary statements. `execute(sql)` runs one statement (Statements.execute);
    `verify(fq)` re-reads an object after its CREATE and raises if it is not the expected table (a concurrent or
    pre-existing table makes CREATE TABLE IF NOT EXISTS a silent no-op)."""
    drift = [p for p in plans if p.action == DRIFT]
    if drift:
        raise BlockedError(f"{table_id}: DRIFT, nothing applied: "
                           + "; ".join(f"{p.fq}: {', '.join(p.reasons)}" for p in drift))
    if not dry_run and execute is None:
        raise ValueError("execute is required unless dry_run")
    res = ResultBuilder(table_id, log, run_id, actor_sp, warehouse_id)
    creates = any(s.kind == "CREATE" for p in plans for s in p.statements)
    done = log.applied(table_id) if not (force_aux or creates) else set()
    work = [(s, False) for p in plans for s in p.statements] + [(s, True) for s in aux]
    for stmt, is_aux in work:
        h = sha256(stmt.sql)
        if dry_run:
            res.add(stmt, h, "DRY_RUN")
            continue
        if is_aux and h in done:
            res.add(stmt, h, "SKIPPED")
            continue
        before = statement_id()
        try:
            retry(lambda s=stmt.sql: execute(s), label=f"{stmt.kind} {stmt.object}",
                  retryable=lambda _e, b=before: statement_id() == b)      # never re-submit an accepted statement
            if stmt.kind == "CREATE" and verify is not None:
                verify(stmt.object)
        except Exception as e:  # noqa: BLE001
            sid = statement_id()
            res.add(stmt, h, "FAILED", sid if sid != before else None, f"{type(e).__name__}: {str(e)[:500]}")
            raise
        res.add(stmt, h, "APPLIED", statement_id())
    return res.result


class ResultBuilder:
    def __init__(self, table_id, log, run_id, actor_sp, warehouse_id):
        self.result = ApplyResult(table_id)
        self.log, self.run_id, self.actor, self.wh = log, run_id, actor_sp, warehouse_id

    def add(self, stmt: Statement, h: str, status: str, statement_id: str | None = None, error: str | None = None):
        ev = DdlEvent(str(uuid.uuid4()), _now(), self.run_id, self.result.table_id, stmt.object, stmt.kind, h, status,
                      self.actor, self.wh, statement_id, error, stmt.sql)
        self.log.append(ev)
        self.result.events.append(ev)
