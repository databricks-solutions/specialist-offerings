"""StateStore: append events, read the derived current state (§7.1 views), adapters for the other packages.

Writes go to an in-run buffer that the backend makes durable at once (the HDFS spool for the Iceberg/HMS backend,
§7.2) and appends to the control tables once per run (`flush`). Reads are backend rows + the buffer, so a run sees its
own events before the flush.

Derived state is computed here in Python from the events of one table (the store reads them filtered by table_id),
and the same rules are published as SQL views on the UC mirror (`VIEWS`) for dashboards. One definition per rule:
  v_cycle_state  per (table, cycle): the most advanced status by the state machine's rank (PLANNED < STARTED <
                 COMMITTED < VALIDATED < VERIFIED < FAILED / BLOCKED < RESTORED), not the latest event_ts: an async
                 FAILED written by a host whose clock lags must still win. A retry after FAILED is a new cycle_id.
                 batch / range / mode: the earliest non-NULL value. Two runs PLANNING the same cycle_id (a spool not
                 yet replayed) is a conflict: BlockedError, never a silent merge.
  RESTORED       voids its cycle and every cycle that started before the RESTORE event with a higher cycle_id: their
                 commits were rolled back with it (§8.10)
  v_watermark    to_wm of the highest cycle_id whose latest status is VALIDATED or VERIFIED (cycle order, never
                 snapshot-id order). The §7.1 sketch filtered on VALIDATED only, which would drop a cycle the moment
                 its async L2 promoted it to VERIFIED.
  v_verified     the highest VERIFIED cycle: the RESTORE point (§8.10)
Hive partition state for sync.hive_partition: the latest partition_event per partition, counted as SYNCED only when
its cycle reached VALIDATED / VERIFIED (the HWM advances after VALIDATED, §8.6); backfill rows never move the HWM.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Protocol

from . import events as ev

GOOD = ("VALIDATED", "VERIFIED")
RANK = {"PLANNED": 0, "STARTED": 1, "COMMITTED": 2, "VALIDATED": 3, "VERIFIED": 4, "FAILED": 5, "BLOCKED": 5,
        "RESTORED": 6}


class Backend(Protocol):
    def persist(self, table: str, rows: list[dict]) -> None:
        """Make rows durable now (spool); they reach the control table at flush()."""
        ...

    def read(self, table: str, table_id: str | None = None) -> list[dict]:
        """Rows already in the control table (not the buffer)."""
        ...

    def flush(self) -> dict[str, int]: ...


class MemoryBackend:
    """Tests and dry runs: 'persisted' rows are readable immediately after flush."""

    def __init__(self):
        self.tables: dict[str, list[dict]] = {t: [] for t in ev.TABLES}
        self.pending: dict[str, list[dict]] = {t: [] for t in ev.TABLES}
        self.flushes = 0

    def persist(self, table, rows):
        self.pending[table].extend(rows)

    def read(self, table, table_id=None):
        return [r for r in self.tables[table] if table_id is None or r.get("table_id") == table_id]

    def flush(self):
        self.flushes += 1
        out = {}
        for t, rows in self.pending.items():
            if rows:
                seen = {r["event_id"] for r in self.tables[t]}
                new = [r for r in rows if r["event_id"] not in seen]
                self.tables[t].extend(new)
                out[t] = len(new)
            self.pending[t] = []
        return out


# ------------------------------------------------------------------------------------------------ derived state
@dataclass
class CycleState:
    table_id: str
    cycle_id: int
    status: str
    kind: str | None = None
    mode: str | None = None
    batch_id: str | None = None
    from_wm: str | None = None
    to_wm: str | None = None
    partitions: list[str] = field(default_factory=list)
    target_snapshot_id: int | None = None
    target_version: int | None = None
    error: str | None = None
    last_event_ts: str = ""
    first_event_ts: str = ""
    restored_at: str | None = None
    voided: bool = False                        # rolled back by a RESTORE of this or an earlier cycle


def cycle_states(rows: Iterable[dict]) -> dict[int, CycleState]:
    from ..util.errors import BlockedError

    out: dict[int, CycleState] = {}
    planners: dict[int, set[str]] = {}
    for r in sorted(rows, key=lambda r: (str(r["event_ts"]), RANK.get(r["status"], 0), r["event_id"])):
        cid = int(r["cycle_id"])
        c = out.get(cid) or CycleState(r["table_id"], cid, r["status"], first_event_ts=str(r["event_ts"]))
        if r["status"] == "PLANNED":
            planners.setdefault(cid, set()).add(r["run_id"])
        if RANK.get(r["status"], 0) >= RANK.get(c.status, 0):
            c.status = r["status"]
        if r["status"] == "RESTORED" and c.restored_at is None:
            c.restored_at = str(r["event_ts"])
        c.last_event_ts = str(r["event_ts"])
        for k in ("kind", "mode", "batch_id", "from_wm", "to_wm"):
            if getattr(c, k) is None and r.get(k) is not None:
                setattr(c, k, r[k])
        if not c.partitions and r.get("partitions"):
            c.partitions = list(r["partitions"])
        for k in ("target_snapshot_id", "target_version", "error"):
            if r.get(k) is not None:
                setattr(c, k, r[k])
        out[cid] = c
    clash = {cid: sorted(runs) for cid, runs in planners.items() if len(runs) > 1}
    if clash:
        raise BlockedError(f"cycle ids planned by more than one run {clash}: a crashed run's spool was not replayed "
                           "before planning (§7.2); replay it, then reconcile")
    for r in [c for c in out.values() if c.restored_at]:
        for c in out.values():
            if c.cycle_id >= r.cycle_id and c.first_event_ts < r.restored_at:
                c.voided = True
    return out


def watermark(states: dict[int, CycleState]) -> CycleState | None:
    good = [c for c in states.values() if c.status in GOOD and c.kind != "BACKFILL" and not c.voided]
    return max(good, key=lambda c: c.cycle_id) if good else None


def lowest_failed(states: dict[int, CycleState]) -> int | None:
    """The lowest non-voided cycle that FAILED after committing (it has a target snapshot): corruption may be in the
    target from there on."""
    bad = [c.cycle_id for c in states.values() if c.status == "FAILED" and not c.voided
           and c.target_snapshot_id is not None]
    return min(bad) if bad else None


def verified(states: dict[int, CycleState]) -> CycleState | None:
    """The RESTORE point: the highest VERIFIED cycle BELOW the lowest post-commit FAILED one (a later cycle that
    verified its own files does not make the target good again)."""
    cap = lowest_failed(states)
    v = [c for c in states.values() if c.status == "VERIFIED" and not c.voided and (cap is None or c.cycle_id < cap)]
    return max(v, key=lambda c: c.cycle_id) if v else None


def latest(states: dict[int, CycleState]) -> CycleState | None:
    return states[max(states)] if states else None


VIEWS = {
    "v_cycle_state": """
SELECT table_id, cycle_id,
       max_by(status, CASE status WHEN 'PLANNED' THEN 0 WHEN 'STARTED' THEN 1 WHEN 'COMMITTED' THEN 2
                      WHEN 'VALIDATED' THEN 3 WHEN 'VERIFIED' THEN 4 WHEN 'FAILED' THEN 5 WHEN 'BLOCKED' THEN 5
                      WHEN 'RESTORED' THEN 6 END)                       AS status,
       max_by(target_snapshot_id, CASE WHEN target_snapshot_id IS NOT NULL THEN event_ts END) AS target_snapshot_id,
       max_by(target_version, CASE WHEN target_version IS NOT NULL THEN event_ts END)         AS target_version,
       min_by(kind, CASE WHEN kind IS NOT NULL THEN event_ts END)         AS kind,
       min_by(mode, CASE WHEN mode IS NOT NULL THEN event_ts END)         AS mode,
       min_by(batch_id, CASE WHEN batch_id IS NOT NULL THEN event_ts END) AS batch_id,
       min_by(from_wm, CASE WHEN from_wm IS NOT NULL THEN event_ts END)   AS from_wm,
       min_by(to_wm, CASE WHEN to_wm IS NOT NULL THEN event_ts END)       AS to_wm,
       min(event_ts) AS first_event_ts, max(event_ts) AS last_event_ts
FROM {ctl}.cycle_events GROUP BY table_id, cycle_id""",
    "v_watermark": """
SELECT table_id, max_by(to_wm, cycle_id) AS watermark, max(cycle_id) AS cycle_id,
       max_by(target_version, cycle_id) AS last_good_target_version
FROM {ctl}.v_cycle_state c WHERE status IN ('VALIDATED', 'VERIFIED') AND coalesce(kind, '') <> 'BACKFILL'
  AND NOT EXISTS (SELECT 1 FROM {ctl}.v_cycle_state r WHERE r.table_id = c.table_id AND r.status = 'RESTORED'
                  AND c.cycle_id >= r.cycle_id AND c.first_event_ts < r.last_event_ts)
GROUP BY table_id""",
    "v_verified": """
SELECT table_id, max(cycle_id) AS cycle_id, max_by(target_version, cycle_id) AS target_version,
       max_by(target_snapshot_id, cycle_id) AS target_snapshot_id
FROM {ctl}.v_cycle_state c WHERE status = 'VERIFIED'
  AND NOT EXISTS (SELECT 1 FROM {ctl}.v_cycle_state r WHERE r.table_id = c.table_id AND r.status = 'RESTORED'
                  AND c.cycle_id >= r.cycle_id AND c.first_event_ts < r.last_event_ts)
GROUP BY table_id""",
    "v_runs": """
SELECT run_id, min_by(command, event_ts) AS command,
       CASE WHEN count_if(status = 'FAILED') > 0 THEN 'FAILED'
            WHEN count_if(status = 'SUCCEEDED') > 0 THEN 'SUCCEEDED' ELSE 'STARTED' END AS status,
       min(event_ts) AS started_at, CASE WHEN count_if(status <> 'STARTED') > 0 THEN max(event_ts) END AS finished_at,
       min_by(kerberos_principal, event_ts) AS kerberos_principal, min_by(os_user, event_ts) AS os_user,
       min_by(host, event_ts) AS host, min_by(yarn_app_id, event_ts) AS yarn_app_id,
       min_by(scheduler_run_id, event_ts) AS scheduler_run_id, min_by(egress_ip, event_ts) AS egress_ip,
       min_by(sync_sp, event_ts) AS sync_sp, min_by(ddl_sp, event_ts) AS ddl_sp
FROM {ctl}.run_events GROUP BY run_id""",
    "v_table_runs": """
SELECT table_id, run_id, min_by(command, event_ts) AS command, max_by(status, event_ts) AS status,
       max_by(details, event_ts) AS details, max(event_ts) AS at
FROM {ctl}.run_events WHERE table_id IS NOT NULL GROUP BY table_id, run_id""",
}


def view_sql(name: str, ctl: str) -> str:
    return VIEWS[name].format(ctl=ctl).strip()


# ------------------------------------------------------------------------------------------------ store
class StateStore:
    def __init__(self, backend: Backend, run_id: str):
        self.backend, self.run_id = backend, run_id
        self.buffer: dict[str, list[dict]] = {t: [] for t in ev.TABLES}

    def append(self, table: str, **fields) -> dict:
        return self.append_rows(table, [ev.event(table, self.run_id, **fields)])[0]

    def append_rows(self, table: str, rows: list[dict]) -> list[dict]:
        if not rows:
            return rows
        self.backend.persist(table, rows)                     # durable before the caller acts on it
        self.buffer[table].extend(rows)
        return rows

    def rows(self, table: str, table_id: str | None = None) -> list[dict]:
        seen, out = set(), []
        for r in self.backend.read(table, table_id) + [b for b in self.buffer[table]
                                                       if table_id is None or b.get("table_id") == table_id]:
            if r["event_id"] not in seen:
                seen.add(r["event_id"])
                out.append(r)
        return out

    def flush(self) -> dict[str, int]:
        n = self.backend.flush()
        self.buffer = {t: [] for t in ev.TABLES}
        return n

    # ---- cycle state ------------------------------------------------------------------------------------------
    def cycles(self, table_id: str) -> dict[int, CycleState]:
        return cycle_states(self.rows("cycle_events", table_id.lower()))

    def next_cycle_id(self, table_id: str) -> int:
        c = self.cycles(table_id)
        return max(c) + 1 if c else 1

    def cycle_event(self, table_id: str, cycle_id: int, status: str, **fields) -> dict:
        return self.append("cycle_events", table_id=table_id, cycle_id=cycle_id, status=status, **fields)

    def watermark(self, table_id: str) -> CycleState | None:
        return watermark(self.cycles(table_id))

    def restore_point(self, table_id: str) -> CycleState | None:
        return verified(self.cycles(table_id))

    # ---- registry (spec guard input, DDL-16) ------------------------------------------------------------------
    def registry(self, table_id: str) -> dict | None:
        rows = sorted(self.rows("table_registry", table_id.lower()), key=lambda r: str(r["event_ts"]))
        return rows[-1] if rows else None


class StorePartitionState:
    """sync.hive_partition.PartitionState over partition_events + cycle_events."""

    def __init__(self, store: StateStore):
        self.store = store

    def _rows(self, table_id: str) -> list[dict]:
        """partition_events that count, oldest first: SYNCED only from validated, non-voided cycles."""
        good = {c.cycle_id for c in self.store.cycles(table_id).values() if c.status in GOOD and not c.voided}
        return [r for r in sorted(self.store.rows("partition_events", table_id.lower()), key=lambda r: str(r["event_ts"]))
                if r["status"] != "SYNCED" or int(r["cycle_id"]) in good]

    def _effective(self, table_id: str) -> dict[str, dict]:
        last: dict[str, dict] = {}
        for r in self._rows(table_id):
            last[r["partition_key"]] = r
        return {k: r for k, r in last.items() if r["status"] == "SYNCED"}

    def synced(self, table_id: str):
        from ..sync.hive_partition import Synced

        return {k: Synced(int(r["fp_files"]), int(r["fp_bytes"]), int(r["fp_max_mtime"]), r["fp_digest"])
                for k, r in self._effective(table_id).items()}

    def hwm(self, table_id: str) -> str | None:
        from ..sync.hive_partition import ALL, order_key

        live = self._effective(table_id)
        # every validated forward sync counts, not only a partition's latest row: a later backfill of the HWM
        # partition must not move the HWM backwards (INC-07)
        keys = {r["partition_key"] for r in self._rows(table_id) if r["status"] == "SYNCED"
                and r.get("reason") != "backfill" and r["partition_key"] in live and r["partition_key"] != ALL}
        return max(keys, key=order_key) if keys else None

    def record(self, table_id: str, cycle_id: int, parts, status: str = "SYNCED") -> list[dict]:
        rows = [ev.event("partition_events", self.store.run_id, table_id=table_id, partition_key=p.partition_key,
                         fp_files=p.fp_files, fp_bytes=p.fp_bytes, fp_max_mtime=p.fp_max_mtime_ms,
                         fp_digest=p.fp_digest, cycle_id=cycle_id, status=status, reason=p.reason)
                for p in parts]
        return self.store.append_rows("partition_events", rows)

    def record_dropped(self, table_id: str, cycle_id: int, keys: list[str]) -> list[dict]:
        rows = [ev.event("partition_events", self.store.run_id, table_id=table_id, partition_key=k, cycle_id=cycle_id,
                         status="DROPPED") for k in keys]
        return self.store.append_rows("partition_events", rows)


class StoreDdlEventLog:
    """ddl.apply.DdlEventLog over ddl_events (DDL-12)."""

    def __init__(self, store: StateStore):
        self.store = store

    def append(self, e) -> None:
        from dataclasses import asdict

        self.store.append_rows("ddl_events", [ev.from_record("ddl_events", asdict(e))])

    def applied(self, table_id: str) -> set[str]:
        return {r["ddl_sha256"] for r in self.store.rows("ddl_events", table_id.lower()) if r["status"] == "APPLIED"}


class StoreInventorySink:
    """inventory.inventory sink over inventory_snapshots (partition fingerprints are cycle state, not inventory)."""

    def __init__(self, store: StateStore):
        self.store = store

    def write(self, inv) -> None:
        from dataclasses import asdict

        self.store.append_rows("inventory_snapshots", [ev.from_record("inventory_snapshots", asdict(inv.record))])
