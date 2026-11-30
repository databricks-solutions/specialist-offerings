"""State backend: append-only OSS Iceberg tables in the on-prem HMS `h2mi_ctl`, fed from an HDFS JSONL spool
(§7.2, D8, ARC-07).

HMS is not an OLTP store, so a run never commits per event:
  persist(table, rows)  writes one small JSONL file under `<hdfs_root>/spool/<run_id>/<seq>/<table>/` (durable at once;
                        what reconcile needs before a target commit)
  flush()               first opens segment <seq + 1> (later persists never land in a segment being flushed), then
                        appends every pending segment of this run, one append per control table each, tagged
                        `h2mi.spool_id = <run_id>:<seq>`, removing a segment once all its tables are in. A segment
                        that fails stays on disk and is retried by the next flush or a replay.
  touch()               marks the run alive (`<spool>/<run_id>/_alive`); called with every lease heartbeat, so a spool
                        goes stale exactly when the run's leases do (stale_ms = lease ttl + grace)
  replay()              BEFORE any state is read or planned: spools of runs that are not alive (untouched for
                        `stale_ms`) are flushed first, so a crashed run's STARTED / COMMITTED events are visible to
                        reconcile and its cycle ids are never handed out again. Each is claimed by an atomic rename to
                        `<run>.replay.<me>` so two starting runs cannot both append it. A segment whose tag is already
                        on the table was appended before the crash: only its files are removed (no duplicates)
Reads render event_ts as a UTC ISO string in Spark (`date_format` under the pinned UTC session zone), never through
Python datetimes, which PySpark converts to the driver process's local zone.
The spool is read back with the explicit schema from state.events (never inferred).

`SpoolFS` is the small filesystem surface this needs: `HadoopSpoolFS` (driver JVM, HDFS) and `LocalSpoolFS`.
"""
from __future__ import annotations

import logging
import os
import shutil
import uuid
from typing import Protocol

from . import events as ev

log = logging.getLogger("h2mi.state")
TAG = "h2mi.spool_id"


class SpoolFS(Protocol):
    def write(self, path: str, data: str) -> None: ...
    def exists(self, path: str) -> bool: ...
    def list_dirs(self, path: str) -> list[str]: ...
    def delete(self, path: str) -> None: ...
    def rename(self, src: str, dst: str) -> bool: ...
    def newest_mtime_ms(self, path: str) -> int: ...
    def touch(self, path: str) -> None: ...


class LocalSpoolFS:
    def write(self, path, data):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = os.path.join(os.path.dirname(path), f".{os.path.basename(path)}.tmp")    # hidden: Spark never reads it
        with open(tmp, "w") as f:
            f.write(data)
        os.replace(tmp, path)

    def exists(self, path):
        return os.path.exists(path)

    def list_dirs(self, path):
        return sorted(d for d in os.listdir(path) if os.path.isdir(os.path.join(path, d))) if os.path.isdir(path) else []

    def delete(self, path):
        shutil.rmtree(path, ignore_errors=True)

    def rename(self, src, dst):
        if os.path.exists(dst) or not os.path.exists(src):
            return False
        os.rename(src, dst)
        return True

    def touch(self, path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a"):
            pass
        os.utime(path)

    def newest_mtime_ms(self, path):
        newest = os.stat(path).st_mtime
        for d, _, files in os.walk(path):
            newest = max([newest, os.stat(d).st_mtime] + [os.stat(os.path.join(d, f)).st_mtime for f in files])
        return int(newest * 1000)


class HadoopSpoolFS:
    def __init__(self, jvm, hadoop_conf):
        self.jvm, self.conf = jvm, hadoop_conf

    @classmethod
    def from_spark(cls, spark) -> HadoopSpoolFS:
        return cls(spark._jvm, spark.sparkContext._jsc.hadoopConfiguration())

    def _p(self, path):
        p = self.jvm.org.apache.hadoop.fs.Path(path)
        return p, p.getFileSystem(self.conf)

    def write(self, path, data):
        p, fs = self._p(path)
        tmp = self.jvm.org.apache.hadoop.fs.Path(p.getParent(), f".{p.getName()}.tmp")    # hidden from Spark
        out = fs.create(tmp, True)
        try:
            out.write(bytearray(data.encode()))
        finally:
            out.close()
        if not fs.rename(tmp, p):                       # files are unique per write: rename only fails on a bug
            raise OSError(f"spool rename failed: {path}")

    def exists(self, path):
        p, fs = self._p(path)
        return bool(fs.exists(p))

    def list_dirs(self, path):
        p, fs = self._p(path)
        if not fs.exists(p):
            return []
        return sorted(str(s.getPath().getName()) for s in fs.listStatus(p) if s.isDirectory())

    def delete(self, path):
        p, fs = self._p(path)
        fs.delete(p, True)

    def rename(self, src, dst):
        s_, fs = self._p(src)
        d_, _ = self._p(dst)
        return bool(fs.rename(s_, d_))                  # atomic on HDFS; False if dst exists or src is gone

    def touch(self, path):
        import time

        p, fs = self._p(path)
        if not fs.exists(p):
            fs.create(p, True).close()
        fs.setTimes(p, int(time.time() * 1000), -1)

    def newest_mtime_ms(self, path):
        p, fs = self._p(path)
        newest = int(fs.getFileStatus(p).getModificationTime())
        it = fs.listFiles(p, True)
        while it.hasNext():
            newest = max(newest, int(it.next().getModificationTime()))
        return newest


class IcebergHmsBackend:
    def __init__(self, spark, fs: SpoolFS, spool_root: str, run_id: str, *, catalog: str = "hms",
                 database: str = "h2mi_ctl", stale_ms: int = (4500 + 120) * 1000, clock=None):
        import time

        self.spark, self.fs, self.root, self.run_id = spark, fs, spool_root.rstrip("/"), run_id
        self.stale_ms, self.clock = stale_ms, clock or (lambda: int(time.time() * 1000))
        self.ctl = f"{catalog}.{database}"
        self.catalog, self.database = catalog, database
        self.seq = 0
        tz = spark.conf.get("spark.sql.session.timeZone", None)
        if tz not in ("UTC", "Etc/UTC", "+00:00", "Z"):
            from ..util.errors import ConfigError

            raise ConfigError(f"the state store needs spark.sql.session.timeZone=UTC (DT-02), got {tz!r}")

    # -------------------------------------------------------------------------------------------- setup
    def ensure_tables(self) -> None:
        self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {self.ctl}")
        for t in ev.TABLES:
            self.spark.sql(ev.onprem_ddl(t, self.catalog, self.database))

    def _segment(self, run_id: str, seq: int | str) -> str:
        return f"{self.root}/spool/{run_id}/{seq}"

    # -------------------------------------------------------------------------------------------- Backend
    def touch(self) -> None:
        self.fs.touch(f"{self.root}/spool/{self.run_id}/_alive")

    def persist(self, table: str, rows: list[dict]) -> None:
        data = "".join(ev.to_json(r) + "\n" for r in rows)
        self.fs.write(f"{self._segment(self.run_id, self.seq)}/{table}/{uuid.uuid4().hex}.jsonl", data)

    def read(self, table: str, table_id: str | None = None) -> list[dict]:
        from pyspark.sql import functions as F

        df = self.spark.table(f"{self.ctl}.{table}")
        if table_id is not None:
            df = df.where(df["table_id"] == table_id)
        df = df.withColumn("event_ts", F.date_format("event_ts", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'+00:00'"))
        return [r.asDict(recursive=True) for r in df.collect()]

    def _tagged(self, table: str, spool_id: str) -> bool:
        rows = self.spark.sql(f"SELECT summary FROM {self.ctl}.{table}.snapshots").collect()
        return any((r["summary"] or {}).get(TAG) == spool_id for r in rows)

    def _flush_segment(self, run_id: str, seq: str, spool_run: str | None = None) -> dict[str, int]:
        """`run_id` names the directory; `spool_run` the run the events belong to (differs for a claimed spool)."""
        seg, out = self._segment(run_id, seq), {}
        for table in self.fs.list_dirs(seg):
            if table not in ev.SCHEMAS:
                log.warning("spool: unknown table dir %s/%s left in place", seg, table)
                continue
            spool_id = f"{spool_run or run_id}:{seq}"
            if self._tagged(table, spool_id):
                out[table] = 0                              # appended before a crash; only clean up
                continue
            df = self.spark.read.schema(ev.spark_schema_ddl(table)).json(f"{seg}/{table}")
            df.writeTo(f"{self.ctl}.{table}").option(f"snapshot-property.{TAG}", spool_id).append()
            out[table] = df.count()
        self.fs.delete(seg)
        return out

    def flush(self) -> dict[str, int]:
        upto = self.seq
        self.seq += 1                                   # new persists go to a fresh segment from here on
        out: dict[str, int] = {}
        first_error = None
        for seq in sorted((d for d in self.fs.list_dirs(f"{self.root}/spool/{self.run_id}") if d.isdigit()), key=int):
            if int(seq) > upto:
                continue
            try:
                for t, n in self._flush_segment(self.run_id, seq).items():
                    out[t] = out.get(t, 0) + n
            except Exception as e:  # noqa: BLE001  keep the segment; the next flush / a replay retries it
                log.warning("flush of spool %s:%s failed: %s", self.run_id, seq, e)
                first_error = first_error or e
        if first_error is not None:
            raise first_error
        return out

    def replay(self) -> dict[str, dict[str, int]]:
        """Flush the spools of crashed runs (untouched for stale_ms), each claimed by rename first."""
        done, base = {}, f"{self.root}/spool"
        for name in self.fs.list_dirs(base):
            if name == self.run_id or name.endswith(f".replay.{self.run_id}") or name.startswith((".", "_")):
                continue
            if self.clock() - self.fs.newest_mtime_ms(f"{base}/{name}") < self.stale_ms:
                continue                                    # a live run, or a replay in progress
            owner = name.split(".replay.")[0]
            claimed = f"{owner}.replay.{self.run_id}"
            if not self.fs.rename(f"{base}/{name}", f"{base}/{claimed}"):
                continue                                    # another starting run claimed it first
            for seq in self.fs.list_dirs(f"{base}/{claimed}"):
                done[f"{owner}:{seq}"] = self._flush_segment(claimed, seq, spool_run=owner)
            self.fs.delete(f"{base}/{claimed}")
        return done
