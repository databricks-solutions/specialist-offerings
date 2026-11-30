"""HDFS listing and per-partition fingerprints: files, bytes, max mtime, size histogram (§8.1, SRC-01, INC-05, INC-06).

The fingerprint is what the hive-partition mode compares between cycles to find late data: a partition whose
(files, bytes, max_mtime) changed since its last SYNCED fingerprint is re-examined. Listing is what Hive itself would
read: files whose name or any directory between the partition root and the file starts with `_` or `.` are skipped
(`_SUCCESS`, `.hive-staging_*`, `_tmp.*`, Spark's `_temporary`), as Hadoop's FileInputFormat hidden-file filter does.

`HadoopLister` uses the driver JVM's Hadoop FileSystem (Kerberos via the current UGI). `LocalLister` walks a local
directory with the same rules; it backs the unit and integration tests and `file://` locations.
"""
from __future__ import annotations

import hashlib
import os
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from typing import Protocol
from urllib.parse import urlparse

from ..util.retry import Throttle

MIB = 1024 ** 2
# Upper bounds (exclusive) of the size-histogram buckets; the label is what lands in file_size_hist (SRC-01).
HIST_BUCKETS: tuple[tuple[str, int | None], ...] = (
    ("lt_1m", 1 * MIB), ("1m_16m", 16 * MIB), ("16m_64m", 64 * MIB), ("64m_128m", 128 * MIB),
    ("128m_512m", 512 * MIB), ("512m_1g", 1024 * MIB), ("ge_1g", None))


@dataclass(frozen=True)
class FileStat:
    path: str
    size: int
    mtime_ms: int


@dataclass
class Fingerprint:
    files: int = 0
    bytes: int = 0
    max_mtime_ms: int = 0
    hist: dict[str, int] = field(default_factory=lambda: {b: 0 for b, _ in HIST_BUCKETS})
    missing: bool = False           # the location does not exist (a partition registered in HMS with no directory)

    @property
    def digest(self) -> str:
        """Stable identity of the partition contents as far as a listing can tell (INC-06)."""
        return hashlib.sha256(f"{self.files}|{self.bytes}|{self.max_mtime_ms}".encode()).hexdigest()[:16]

    def add(self, other: Fingerprint) -> None:
        self.files += other.files
        self.bytes += other.bytes
        self.max_mtime_ms = max(self.max_mtime_ms, other.max_mtime_ms)
        for k, v in other.hist.items():
            self.hist[k] = self.hist.get(k, 0) + v


def bucket(size: int) -> str:
    for label, upper in HIST_BUCKETS:
        if upper is None or size < upper:
            return label
    raise AssertionError("unreachable")


def fingerprint(stats: Iterable[FileStat]) -> Fingerprint:
    fp = Fingerprint()
    for s in stats:
        fp.files += 1
        fp.bytes += s.size
        fp.max_mtime_ms = max(fp.max_mtime_ms, s.mtime_ms)
        fp.hist[bucket(s.size)] += 1
    return fp


def is_hidden(rel_path: str) -> bool:
    """True if any component of the path relative to the listed root starts with `_` or `.`."""
    return any(part[:1] in ("_", ".") for part in rel_path.replace("\\", "/").split("/") if part)


def relative(root: str, path: str) -> str:
    """`path` relative to `root`, tolerant of scheme/authority differences (hdfs://nn/x vs /x)."""
    r, p = urlparse(root).path.rstrip("/"), urlparse(path).path
    return p[len(r):].lstrip("/") if p.startswith(r + "/") or p == r else p


class Lister(Protocol):
    def list_files(self, location: str) -> Iterator[FileStat]:
        """Visible data files under `location`, recursively. Raises FileNotFoundError if it does not exist."""
        ...


def fingerprint_location(lister: Lister, location: str | None) -> Fingerprint:
    if not location:
        return Fingerprint(missing=True)
    try:
        return fingerprint(lister.list_files(location))
    except FileNotFoundError:
        return Fingerprint(missing=True)


class LocalLister:
    def __init__(self, throttle: Throttle | None = None):
        self.throttle = throttle or Throttle(0)

    def list_files(self, location: str) -> Iterator[FileStat]:
        root = urlparse(location).path if location.startswith("file:") else location
        self.throttle.wait()
        if not os.path.isdir(root):
            raise FileNotFoundError(location)
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = sorted(d for d in dirnames if d[:1] not in ("_", "."))
            for f in sorted(filenames):
                if f[:1] in ("_", "."):
                    continue
                full = os.path.join(dirpath, f)
                st = os.stat(full)
                yield FileStat(full, st.st_size, int(st.st_mtime * 1000))


class HadoopLister:
    """Hadoop FileSystem.listFiles(recursive) through the driver JVM. One throttled call per location (OPS-11)."""

    def __init__(self, jvm, hadoop_conf, throttle: Throttle | None = None):
        self.jvm, self.conf = jvm, hadoop_conf
        self.throttle = throttle or Throttle(0)

    @classmethod
    def from_spark(cls, spark, calls_per_s: float = 50.0) -> HadoopLister:
        return cls(spark._jvm, spark.sparkContext._jsc.hadoopConfiguration(), Throttle(calls_per_s))

    def list_files(self, location: str) -> Iterator[FileStat]:
        self.throttle.wait()
        path = self.jvm.org.apache.hadoop.fs.Path(location)
        fs = path.getFileSystem(self.conf)
        if not fs.exists(path):
            raise FileNotFoundError(location)
        it = fs.listFiles(path, True)
        while it.hasNext():
            st = it.next()
            p = str(st.getPath().toString())
            if is_hidden(relative(location, p)):
                continue
            yield FileStat(p, int(st.getLen()), int(st.getModificationTime()))
