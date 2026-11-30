"""`h2mi inventory`: one inventory_snapshots record per table (SRC-01, SRC-10, D4), plus per-partition fingerprints.

Read-only and re-runnable. Sources per table kind (§8.1):
  * all tables     raw HMS metadata via hms_client (raw type strings, SerDe, formats, location, partition keys)
  * Hive tables    paged + throttled partition listing (OPS-11); a Hadoop listing per partition location gives the
                   fingerprint (files, bytes, max mtime, size histogram) that hive-partition sync compares (INC-06)
  * Iceberg tables metadata tables through the `hms` catalog (snapshots, data/delete files, manifests, properties);
                   the Spark-facing schema comes from the Iceberg schema, not the HMS columns (Iceberg's HMS column
                   rendering loses the timestamptz / timestamp distinction)
A table that fails is recorded with `error` set and the run continues; the CLI exits 1 if any table failed.

Persisting into `h2mi_ctl.inventory_snapshots` / `table_registry` goes through the state store (WP4); until then
`JsonlSink` writes the same records to `out/inventory/`.
"""
from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from ..scanner.typemap import classify_storage
from ..util.errors import ConfigError
from .describe import identity_columns, parse_describe, parse_iceberg_partitioning
from .hdfs import Fingerprint, Lister, fingerprint_location
from .hms_client import HmsClient, RawTable, SourceNotFound
from .iceberg_meta import Sql, ident, read_meta

log = logging.getLogger("h2mi.inventory")
EXCLUDED_DBS = {"sys", "information_schema"}


@dataclass
class PartitionFingerprint:
    table_id: str
    partition_key: str            # `dt=2026-10-01` (HMS partition name)
    location: str | None
    fp_files: int
    fp_bytes: int
    fp_max_mtime_ms: int
    fp_digest: str
    missing: bool


@dataclass
class InventoryRecord:
    event_id: str
    event_ts: str
    run_id: str
    table_id: str
    table_type: str                                   # VIEW | ICEBERG | ACID | MANAGED | EXTERNAL
    hms_table_type: str
    input_format: str | None = None
    output_format: str | None = None
    serde: str | None = None
    serde_props: dict[str, str] = field(default_factory=dict)
    storage_family: str | None = None                 # read_through | string_only | json | refuse (SRC-02)
    storage_label: str | None = None
    storage_tested: bool = True
    location: str | None = None
    owner: str | None = None
    partition_keys: list[str] = field(default_factory=list)     # Hive keys; Iceberg identity columns + transforms
    table_comment: str | None = None
    partitions: int = 0
    missing_partition_dirs: int = 0
    files: int = 0
    bytes: int = 0
    file_size_hist: dict[str, int] = field(default_factory=dict)
    last_modified_ms: int | None = None
    num_buckets: int | None = None
    raw_schema: str = "[]"                            # JSON [{name, type, comment, partition}], raw HMS strings (D4)
    schema: str = "[]"                                # JSON [{name, type, comment}], the types the scanner maps
    schema_source: str = "hms_raw"                    # hms_raw (Hive) | iceberg
    iceberg_format_version: int | None = None
    write_modes: dict[str, str] = field(default_factory=dict)
    has_delete_files: bool | None = None
    delete_files: dict[str, int] = field(default_factory=dict)
    delete_records: int | None = None
    snapshot_count: int | None = None
    current_snapshot_id: int | None = None
    spec_ids: list[int] = field(default_factory=list)
    data_file_formats: list[str] = field(default_factory=list)
    table_props: dict[str, str] = field(default_factory=dict)
    error: str | None = None

    @property
    def source_kind(self) -> str:
        return "iceberg" if self.table_type == "ICEBERG" else "hive"

    def columns(self) -> list[tuple[str, str]]:
        return [(c["name"], c["type"]) for c in json.loads(self.schema)]

    def comments(self) -> dict[str, str]:
        return {c["name"]: c["comment"] for c in json.loads(self.schema) if c.get("comment")}

    @classmethod
    def from_dict(cls, d: dict) -> InventoryRecord:
        known = cls.__dataclass_fields__
        return cls(**{k: v for k, v in d.items() if k in known})


@dataclass
class TableInventory:
    record: InventoryRecord
    partitions: list[PartitionFingerprint] = field(default_factory=list)


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _base(raw: RawTable, run_id: str) -> InventoryRecord:
    st = classify_storage(raw.serde, raw.input_format)
    raw_schema = [{"name": c.name, "type": c.type, "comment": c.comment, "partition": False} for c in raw.columns]
    raw_schema += [{"name": c.name, "type": c.type, "comment": c.comment, "partition": True} for c in raw.partition_keys]
    # Hive: partition columns become real target columns (SRC-06), after the data columns.
    schema = [{"name": c["name"], "type": c["type"], "comment": c["comment"]} for c in raw_schema]
    return InventoryRecord(
        event_id=str(uuid.uuid4()), event_ts=now_utc(), run_id=run_id, table_id=raw.fqn.lower(),
        table_type=raw.kind, hms_table_type=raw.table_type, input_format=raw.input_format,
        output_format=raw.output_format, serde=raw.serde, serde_props=dict(raw.serde_params),
        storage_family=None if raw.is_view or raw.is_iceberg else st.family,
        storage_label=None if raw.is_view or raw.is_iceberg else st.label, storage_tested=st.tested,
        location=raw.location, owner=raw.owner, partition_keys=[c.name for c in raw.partition_keys],
        table_comment=raw.parameters.get("comment") or None,
        num_buckets=raw.num_buckets if raw.num_buckets and raw.num_buckets > 0 else None,
        raw_schema=json.dumps(raw_schema), schema=json.dumps(schema), table_props=dict(raw.parameters))


def _hive(rec: InventoryRecord, raw: RawTable, hms: HmsClient, lister: Lister) -> list[PartitionFingerprint]:
    total, parts = Fingerprint(), []
    if raw.partition_keys:
        for p in hms.partitions(raw.db, raw.name, [k.name for k in raw.partition_keys]):
            fp = fingerprint_location(lister, p.location)
            total.add(fp)
            parts.append(PartitionFingerprint(rec.table_id, p.spec, p.location, fp.files, fp.bytes, fp.max_mtime_ms,
                                              fp.digest, fp.missing))
        rec.partitions = len(parts)
        rec.missing_partition_dirs = sum(1 for p in parts if p.missing)
    else:
        total = fingerprint_location(lister, raw.location)
        rec.missing_partition_dirs = int(total.missing)
    rec.files, rec.bytes, rec.file_size_hist = total.files, total.bytes, total.hist
    rec.last_modified_ms = total.max_mtime_ms or None
    return parts


def _iceberg(rec: InventoryRecord, raw: RawTable, sql: Sql, catalog: str) -> None:
    fq = ident(catalog, raw.db, raw.name)
    rows = [(r.get("col_name"), r.get("data_type"), r.get("comment")) for r in sql(f"DESCRIBE TABLE {fq}")]
    info = parse_describe(rows)
    rec.schema = json.dumps([{"name": n, "type": t, "comment": info.comments.get(n)} for n, t in info.columns])
    rec.schema_source = "iceberg"
    transforms = parse_iceberg_partitioning(rows)                 # identity columns and e.g. days(ts)
    ident_cols, other = identity_columns(transforms)
    rec.partition_keys = ident_cols + other
    m = read_meta(sql, fq)
    rec.iceberg_format_version, rec.write_modes = m.format_version, m.write_modes
    rec.has_delete_files, rec.delete_files, rec.delete_records = m.has_delete_files, m.delete_files, m.delete_records
    rec.snapshot_count, rec.current_snapshot_id, rec.spec_ids = m.snapshot_count, m.current_snapshot_id, m.spec_ids
    rec.files, rec.bytes, rec.file_size_hist, rec.data_file_formats = m.data_files, m.data_bytes, m.file_size_hist, \
        m.file_formats
    rec.last_modified_ms = m.last_commit_ms
    if transforms:
        rec.partitions = int(sql(f"SELECT count(*) AS n FROM {fq}.partitions")[0]["n"])


def inventory_table(hms: HmsClient, lister: Lister, sql: Sql | None, db: str, name: str, run_id: str,
                    catalog: str = "hms") -> TableInventory:
    raw = hms.table(db, name)
    rec = _base(raw, run_id)
    parts: list[PartitionFingerprint] = []
    try:
        if raw.is_view:
            pass
        elif raw.is_iceberg:
            if sql is None:
                raise RuntimeError("Iceberg table needs a Spark session for its metadata tables")
            _iceberg(rec, raw, sql, catalog)
        else:
            parts = _hive(rec, raw, hms, lister)
    except Exception as e:  # noqa: BLE001  record and continue with the next table
        rec.error = f"{type(e).__name__}: {str(e).splitlines()[0][:500] if str(e) else ''}"
    return TableInventory(rec, parts)


def expand(hms: HmsClient, dbs: Iterable[str] = (), tables: Iterable[str] = (),
           exclude_dbs: Iterable[str] = ()) -> list[tuple[str, str]]:
    """--db / --table selectors -> sorted (db, table) pairs. `db.*` in tables means every table of db."""
    skip = {d.lower() for d in exclude_dbs} | EXCLUDED_DBS
    out: set[tuple[str, str]] = set()
    known: set[str] | None = None
    for t in tables:
        db, _, name = t.partition(".")
        if not name:
            raise ConfigError(f"--table must be <db>.<table> (got {t!r})")
        if name == "*":
            dbs = [*dbs, db]
        else:
            out.add((db.lower(), name.lower()))
    for db in dbs:
        if db.lower() in skip:
            continue
        known = known if known is not None else {d.lower() for d in hms.databases()}
        if db.lower() not in known:                       # getAllTables returns [] for a missing db: fail closed
            raise SourceNotFound(f"database {db!r} is not in the HMS")
        out.update((db.lower(), n.lower()) for n in hms.tables(db))
    return sorted(out)


def run_inventory(hms: HmsClient, lister: Lister, sql: Sql | None, targets: list[tuple[str, str]], run_id: str,
                  catalog: str = "hms") -> Iterator[TableInventory]:
    for db, name in targets:
        try:
            inv = inventory_table(hms, lister, sql, db, name, run_id, catalog)
        except Exception as e:  # noqa: BLE001  e.g. SourceNotFound: still one record per requested table
            inv = TableInventory(InventoryRecord(str(uuid.uuid4()), now_utc(), run_id, f"{db}.{name}", "UNKNOWN", "",
                                                 error=f"{type(e).__name__}: {e}"))
        r = inv.record
        log.info("inventory %s kind=%s partitions=%d files=%d bytes=%d%s", r.table_id, r.table_type, r.partitions,
                 r.files, r.bytes, f" error={r.error}" if r.error else "")
        yield inv


class JsonlSink:
    """`<dir>/inventory_snapshots.jsonl` + `<dir>/partition_fingerprints.jsonl`, appended per run."""

    def __init__(self, directory: str | Path):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)

    def write(self, inv: TableInventory) -> None:
        with open(self.dir / "inventory_snapshots.jsonl", "a") as f:
            f.write(json.dumps(asdict(inv.record), sort_keys=True) + "\n")
        if inv.partitions:
            with open(self.dir / "partition_fingerprints.jsonl", "a") as f:
                for p in inv.partitions:
                    f.write(json.dumps(asdict(p), sort_keys=True) + "\n")


def load_records(path: str | Path) -> dict[str, InventoryRecord]:
    """Latest record per table_id from an inventory_snapshots.jsonl (later lines win)."""
    p = Path(path)
    if p.is_dir():
        p = p / "inventory_snapshots.jsonl"
    out: dict[str, InventoryRecord] = {}
    for line in p.read_text().splitlines():
        if line.strip():
            r = InventoryRecord.from_dict(json.loads(line))
            out[r.table_id] = r
    return out
