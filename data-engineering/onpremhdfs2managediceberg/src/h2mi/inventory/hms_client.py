"""Raw HMS metadata via the JVM `HiveMetaStoreClient` over py4j (D4, §8.1, SRC-01).

Spark's catalog throws CANNOT_RECOGNIZE_HIVE_TYPE on LTZ / UNIONTYPE / INTERVAL columns, so the column types the
scanner sees come from the metastore's Thrift objects, as the raw strings Hive stored (`timestamp with local time zone`,
`uniontype<int,string>`, `interval_day_time`).

Two layers:
  * `table_from_thrift` / `partition_from_thrift` turn Thrift `Table` / `Partition` objects (py4j proxies, or any
    object with the same getters) into plain dataclasses. Pure, unit-tested with fakes.
  * `JvmHmsClient` drives the JVM client that ships on the Spark driver classpath (Spark's built-in Hive client jars;
    the methods used exist in Hive 2.3 and 3.1). Kerberos: the client runs as the driver's current UGI, i.e. the
    principal spark-submit logged in with `--principal/--keytab` or the ticket cache (SEC-08 hardens this in WP9).

Partition listing is paged (`getPartitionsByNames` in pages of `page_size`) and throttled (OPS-11): one 100k-partition
`listPartitions` call is what knocks over a shared HMS.

Risk VER-06 (implementation plan WP1): when `spark.sql.hive.metastore.jars` points at an isolated Hive 3 client, the
classes are not reachable through `spark._jvm`; the built-in client is used and talks Thrift to the 3.1 server. The
fallback, if a call turns out to be incompatible, is a small Java helper on the driver classpath.
"""
from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Protocol

from ..util.errors import H2miError
from ..util.retry import Throttle

HIVE_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"
# FileUtils.escapePathName: characters Hive percent-encodes in partition directory names.
_ESCAPE = set('"#%\'*/:=?\\\x7f{[]^') | {chr(c) for c in range(0x20)}


class SourceNotFound(H2miError):
    """The database / table does not exist in the HMS."""


@dataclass
class RawColumn:
    name: str
    type: str                   # the raw HMS type string, never parsed by Spark
    comment: str | None = None


@dataclass
class RawTable:
    db: str
    name: str
    table_type: str             # MANAGED_TABLE | EXTERNAL_TABLE | VIRTUAL_VIEW | MATERIALIZED_VIEW
    columns: list[RawColumn] = field(default_factory=list)
    partition_keys: list[RawColumn] = field(default_factory=list)
    location: str | None = None
    input_format: str | None = None
    output_format: str | None = None
    serde: str | None = None
    serde_params: dict[str, str] = field(default_factory=dict)
    parameters: dict[str, str] = field(default_factory=dict)
    owner: str | None = None
    create_time: int | None = None          # epoch seconds
    view_text: str | None = None
    num_buckets: int | None = None
    bucket_cols: list[str] = field(default_factory=list)

    @property
    def fqn(self) -> str:
        return f"{self.db}.{self.name}"

    @property
    def is_view(self) -> bool:
        return self.table_type in ("VIRTUAL_VIEW", "MATERIALIZED_VIEW")

    @property
    def is_iceberg(self) -> bool:
        return self.parameters.get("table_type", "").upper() == "ICEBERG"

    @property
    def is_acid(self) -> bool:
        return self.parameters.get("transactional", "").lower() == "true"

    @property
    def kind(self) -> str:
        """SRC-01 table type: VIEW | ICEBERG | ACID | MANAGED | EXTERNAL."""
        if self.is_view:
            return "VIEW"
        if self.is_iceberg:
            return "ICEBERG"
        if self.is_acid:
            return "ACID"
        return "EXTERNAL" if self.table_type == "EXTERNAL_TABLE" else "MANAGED"


@dataclass
class RawPartition:
    spec: str                   # Hive partition name, `k1=v1/k2=v2`, values escaped as on disk
    values: list[str]
    location: str | None
    create_time: int | None = None
    parameters: dict[str, str] = field(default_factory=dict)


class HmsClient(Protocol):
    def databases(self) -> list[str]: ...
    def tables(self, db: str) -> list[str]: ...
    def table(self, db: str, name: str) -> RawTable: ...
    def partitions(self, db: str, name: str, keys: list[str] | None = None) -> Iterator[RawPartition]: ...


# ------------------------------------------------------------------------------------------------ pure helpers
def escape_path_name(v: str) -> str:
    return "".join(f"%{ord(c):02X}" if c in _ESCAPE else c for c in v)


def make_part_name(keys: list[str], values: list[str | None]) -> str:
    """Hive's FileUtils.makePartName: `k1=v1/k2=v2`, keys lower-cased, values escaped, null/empty -> default."""
    if len(keys) != len(values):
        raise ValueError(f"partition keys {keys} and values {values} differ in length")
    return "/".join(f"{escape_path_name(k.lower())}={escape_path_name(v) if v else HIVE_DEFAULT_PARTITION}"
                    for k, v in zip(keys, values, strict=True))


def _s(v) -> str | None:
    return None if v is None else str(v)


def _map(m) -> dict[str, str]:
    return {} if m is None else {str(k): str(v) for k, v in dict(m).items()}


def _cols(fields) -> list[RawColumn]:
    return [RawColumn(str(f.getName()), str(f.getType()), _s(f.getComment())) for f in (fields or [])]


def table_from_thrift(t) -> RawTable:
    """org.apache.hadoop.hive.metastore.api.Table (py4j proxy or a fake with the same getters) -> RawTable."""
    sd = t.getSd()
    serde = sd.getSerdeInfo() if sd is not None else None
    return RawTable(
        db=str(t.getDbName()), name=str(t.getTableName()), table_type=str(t.getTableType() or ""),
        columns=_cols(sd.getCols()) if sd is not None else [],
        partition_keys=_cols(t.getPartitionKeys()),
        location=_s(sd.getLocation()) if sd is not None else None,
        input_format=_s(sd.getInputFormat()) if sd is not None else None,
        output_format=_s(sd.getOutputFormat()) if sd is not None else None,
        serde=_s(serde.getSerializationLib()) if serde is not None else None,
        serde_params=_map(serde.getParameters()) if serde is not None else {},
        parameters=_map(t.getParameters()), owner=_s(t.getOwner()),
        create_time=int(t.getCreateTime()) if t.getCreateTime() is not None else None,
        view_text=_s(t.getViewOriginalText()) or None,
        num_buckets=int(sd.getNumBuckets()) if sd is not None and sd.getNumBuckets() is not None else None,
        bucket_cols=[str(c) for c in (sd.getBucketCols() or [])] if sd is not None else [],
    )


def partition_from_thrift(p, keys: list[str]) -> RawPartition:
    values = [None if v is None else str(v) for v in p.getValues()]
    sd = p.getSd()
    return RawPartition(spec=make_part_name(keys, values), values=[v or "" for v in values],
                        location=_s(sd.getLocation()) if sd is not None else None,
                        create_time=int(p.getCreateTime()) if p.getCreateTime() is not None else None,
                        parameters=_map(p.getParameters()))


def pages(items: list, size: int) -> Iterator[list]:
    size = size if size > 0 else max(len(items), 1)
    for i in range(0, len(items), size):
        yield items[i:i + size]


# ------------------------------------------------------------------------------------------------ JVM client
def hive_conf(jvm, hadoop_conf=None, uris: str | None = None, extra: dict[str, str] | None = None):
    """A HiveConf seeded from the driver's Hadoop configuration (hive-site.xml / core-site.xml on the classpath carry
    the SASL / Kerberos settings), with the metastore URI and `extra` (env.yaml `source.hms_conf`) on top."""
    HiveConf = jvm.org.apache.hadoop.hive.conf.HiveConf
    conf = None
    if hadoop_conf is not None:
        try:
            loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
            cls = jvm.java.lang.Class.forName("org.apache.hadoop.hive.conf.HiveConf", True, loader)
            conf = HiveConf(hadoop_conf, cls)
        except Exception:  # noqa: BLE001  older / shaded builds: fall back to a plain HiveConf + hive-site.xml
            conf = None
    conf = conf or HiveConf()
    if uris:
        conf.set("hive.metastore.uris", uris)
    for k, v in (extra or {}).items():
        conf.set(k, str(v))
    return conf


def _not_found(e: Exception) -> bool:
    return "NoSuchObjectException" in f"{type(e).__name__} {e}"


class JvmHmsClient:
    """HiveMetaStoreClient over py4j. Build with `JvmHmsClient.from_spark(spark, env.source)`; close() when done."""

    def __init__(self, client, *, page_size: int = 500, throttle: Throttle | None = None):
        self._c = client
        self.page_size = page_size
        self.throttle = throttle or Throttle(0)

    @classmethod
    def from_spark(cls, spark, uris: str | None, extra: dict[str, str] | None = None, *, page_size: int = 500,
                   calls_per_s: float = 20.0) -> JvmHmsClient:
        jvm = spark._jvm
        conf = hive_conf(jvm, spark.sparkContext._jsc.hadoopConfiguration(), uris, extra)
        return cls(jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(conf), page_size=page_size,
                   throttle=Throttle(calls_per_s))

    def _call(self, fn, *args):
        self.throttle.wait()
        try:
            return fn(*args)
        except Exception as e:  # noqa: BLE001  py4j wraps the Thrift exception
            if _not_found(e):
                raise SourceNotFound(f"not in the HMS: {'.'.join(str(a) for a in args[:2])}") from None
            raise

    def databases(self) -> list[str]:
        return sorted(str(d) for d in self._call(self._c.getAllDatabases))

    def tables(self, db: str) -> list[str]:
        return sorted(str(t) for t in self._call(self._c.getAllTables, db))

    def table(self, db: str, name: str) -> RawTable:
        return table_from_thrift(self._call(self._c.getTable, db, name))

    def partition_names(self, db: str, name: str) -> list[str]:
        return [str(n) for n in self._call(self._c.listPartitionNames, db, name, -1)]   # py4j: int -> short

    def partitions(self, db: str, name: str, keys: list[str] | None = None) -> Iterator[RawPartition]:
        keys = keys if keys is not None else [k.name for k in self.table(db, name).partition_keys]
        if not keys:
            return
        for page in pages(self.partition_names(db, name), self.page_size):
            for p in self._call(self._c.getPartitionsByNames, db, name, page):
                yield partition_from_thrift(p, keys)

    def close(self) -> None:
        try:
            self._c.close()
        except Exception:  # noqa: BLE001
            pass
