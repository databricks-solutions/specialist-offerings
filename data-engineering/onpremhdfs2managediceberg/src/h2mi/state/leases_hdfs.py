"""Single writer per table: atomic HDFS lock files (§7.3, OPS-03, test L-9).

    <hdfs_root>/leases/<table_id>.lock     JSON {table_id, run_id, token, host, yarn_app_id, acquired_at}

acquire   create(lock, overwrite=False): atomic on HDFS, exactly one creator wins -> OWNED.
          Lock exists and its mtime + ttl + grace < now (stale owner): rename(lock, lock.stale.<run_id>) -- atomic,
          one contender wins -- then the winner checks it moved the stale lease it read (same token). If it moved a
          fresh one instead (another contender took over in between) it renames it back and reports HELD.
          Otherwise HELD_BY(run_id) -> LeaseHeldError, exit 3; the scheduler retries later.
heartbeat setTimes(lock, now): bumps the lock's mtime only, after checking the token is still ours. The content is
          never rewritten, so a stale owner that wakes up late can at worst extend the new owner's lease, never
          overwrite it (refinement of the §7.3 sketch, which rewrote the file).
fence     before every target commit: the lock must exist and carry our token, else LeaseLost (abort the commit).
release   delete the lock if it still carries our token.

Expiry is judged from the NameNode's mtime against the local clock; `grace_s` absorbs clock skew. `LeaseKeeper`
heartbeats every ttl/3 on a daemon thread for as long as the run works on the table (and touches the run's spool
marker, so state replay and lease takeover agree on when a run is dead). The default TTL (75 min) exceeds the 45 min
batch ceiling (R11): the fence runs before a write, so only a driver stalled longer than the TTL -- writes included --
can lose the lease mid-batch; the post-write fence then reports it (LeaseLost) and reconcile owns the outcome.
"""
from __future__ import annotations

import json
import socket
import time
import uuid
from dataclasses import dataclass
from typing import Protocol

from ..util.errors import H2miError, LeaseHeldError


class LeaseLost(H2miError):
    """The lease is no longer ours (taken over after a stall): abort before committing."""


class LeaseFS(Protocol):
    def create_exclusive(self, path: str, data: str) -> bool: ...
    def read(self, path: str) -> str | None: ...
    def mtime_ms(self, path: str) -> int | None: ...
    def touch(self, path: str, mtime_ms: int) -> bool: ...
    def rename(self, src: str, dst: str) -> bool: ...
    def delete(self, path: str) -> bool: ...


class HadoopLeaseFS:
    def __init__(self, jvm, hadoop_conf):
        self.jvm, self.conf = jvm, hadoop_conf

    @classmethod
    def from_spark(cls, spark) -> HadoopLeaseFS:
        return cls(spark._jvm, spark.sparkContext._jsc.hadoopConfiguration())

    def _p(self, path):
        p = self.jvm.org.apache.hadoop.fs.Path(path)
        return p, p.getFileSystem(self.conf)

    def create_exclusive(self, path, data):
        p, fs = self._p(path)
        try:
            out = fs.create(p, False)
        except Exception as e:  # noqa: BLE001  FileAlreadyExistsException / AlreadyBeingCreatedException over py4j
            msg = f"{type(e).__name__} {e}"
            if any(m in msg for m in ("AlreadyExists", "already exists", "AlreadyBeingCreated",
                                      "is currently owned by")):
                return False
            raise
        try:
            out.write(bytearray(data.encode()))
        finally:
            out.close()
        return True

    def read(self, path):
        p, fs = self._p(path)
        try:
            stream = fs.open(p)
        except Exception as e:  # noqa: BLE001  gone between calls: not an error for a lock
            if "FileNotFound" in f"{type(e).__name__} {e}":
                return None
            raise
        try:
            return self.jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
        finally:
            stream.close()

    def mtime_ms(self, path):
        p, fs = self._p(path)
        try:
            return int(fs.getFileStatus(p).getModificationTime())
        except Exception as e:  # noqa: BLE001
            if "FileNotFound" in f"{type(e).__name__} {e}":
                return None
            raise

    def touch(self, path, mtime_ms):
        p, fs = self._p(path)
        if not fs.exists(p):
            return False
        fs.setTimes(p, int(mtime_ms), -1)
        return True

    def rename(self, src, dst):
        s_, fs = self._p(src)
        d_, _ = self._p(dst)
        return bool(fs.rename(s_, d_))

    def delete(self, path):
        p, fs = self._p(path)
        return bool(fs.delete(p, False))


@dataclass
class Lease:
    table_id: str
    run_id: str
    token: str
    path: str


def _sanitize(table_id: str) -> str:
    return "".join(c if c.isalnum() or c in "._-" else "_" for c in table_id.lower())


class LeaseManager:
    def __init__(self, fs: LeaseFS, root: str, run_id: str, *, ttl_s: int = 1800, grace_s: int = 120,
                 clock=None, yarn_app_id: str | None = None):
        self.fs, self.root, self.run_id = fs, root.rstrip("/"), run_id
        self.ttl_ms, self.grace_ms = ttl_s * 1000, grace_s * 1000
        self.clock = clock or (lambda: int(time.time() * 1000))
        self.yarn_app_id = yarn_app_id

    def path(self, table_id: str) -> str:
        return f"{self.root}/leases/{_sanitize(table_id)}.lock"

    def _content(self, table_id: str, token: str) -> str:
        return json.dumps({"table_id": table_id, "run_id": self.run_id, "token": token, "host": socket.gethostname(),
                           "yarn_app_id": self.yarn_app_id, "acquired_at": self.clock()}, sort_keys=True)

    def _parse(self, raw: str | None) -> dict | None:
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except ValueError:
            return {"run_id": "<unreadable>", "token": None}

    def acquire(self, table_id: str, _attempt: int = 0) -> Lease:
        path, token = self.path(table_id), uuid.uuid4().hex
        if self.fs.create_exclusive(path, self._content(table_id, token)):
            return Lease(table_id, self.run_id, token, path)
        cur = self._parse(self.fs.read(path))
        mtime = self.fs.mtime_ms(path)
        if cur is None or mtime is None:                       # released between create and read: try once more
            if _attempt < 2:
                return self.acquire(table_id, _attempt + 1)
            raise LeaseHeldError(f"{table_id}: lease contended")
        if mtime + self.ttl_ms + self.grace_ms < self.clock() and _attempt < 2:
            stale = f"{path}.stale.{self.run_id}.{uuid.uuid4().hex[:6]}"
            if self.fs.rename(path, stale):
                moved = self._parse(self.fs.read(stale))
                if moved and moved.get("token") == cur.get("token"):
                    self.fs.delete(stale)
                    return self.acquire(table_id, _attempt + 1)
                if not self.fs.rename(stale, path):            # moved a fresh lease: put it back ...
                    self.fs.delete(stale)                      # ... or, if a third run already re-created the lock,
                                                               # drop it: that owner's fence fails, nothing strands
        raise LeaseHeldError(f"{table_id}: lease held by run {cur.get('run_id')} (exit 3; retry later)")

    def _ours(self, lease: Lease) -> bool:
        cur = self._parse(self.fs.read(lease.path))
        return bool(cur) and cur.get("token") == lease.token

    def heartbeat(self, lease: Lease) -> None:
        if not self._ours(lease):
            raise LeaseLost(f"{lease.table_id}: lease lost (taken over)")
        self.fs.touch(lease.path, self.clock())

    def fence(self, lease: Lease) -> None:
        """Before every target commit (§8.5): abort unless the lease is still ours."""
        if not self._ours(lease):
            raise LeaseLost(f"{lease.table_id}: lease lost before commit; aborting (OPS-03)")

    def release(self, lease: Lease) -> None:
        if self._ours(lease):
            self.fs.delete(lease.path)


class MemoryLeaseFS:
    """Atomic in-memory FS with an injectable clock: the lease protocol tests (design §11 'fake FS')."""

    def __init__(self, clock):
        import threading

        self.files: dict[str, tuple[str, int]] = {}
        self.clock, self.lock = clock, threading.Lock()

    def create_exclusive(self, path, data):
        with self.lock:
            if path in self.files:
                return False
            self.files[path] = (data, self.clock())
            return True

    def read(self, path):
        with self.lock:
            return self.files.get(path, (None, 0))[0]

    def mtime_ms(self, path):
        with self.lock:
            return self.files[path][1] if path in self.files else None

    def touch(self, path, mtime_ms):
        with self.lock:
            if path not in self.files:
                return False
            self.files[path] = (self.files[path][0], mtime_ms)
            return True

    def rename(self, src, dst):
        with self.lock:
            if src not in self.files or dst in self.files:
                return False
            self.files[dst] = self.files.pop(src)
            return True

    def delete(self, path):
        with self.lock:
            return self.files.pop(path, None) is not None


class LeaseKeeper:
    """Heartbeat a lease every `interval_s` (default ttl/3) on a daemon thread; `on_beat` runs with each heartbeat
    (the state backend's touch()). After a failed heartbeat `lost` is set and fence() raises."""

    def __init__(self, manager: LeaseManager, lease: Lease, interval_s: float | None = None, on_beat=None):
        import threading

        self.manager, self.lease, self.on_beat = manager, lease, on_beat
        self.interval = interval_s if interval_s is not None else manager.ttl_ms / 3000
        self.lost: Exception | None = None
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._run, name=f"lease-{lease.table_id}", daemon=True)

    def _run(self):
        while not self._stop.wait(self.interval):
            try:
                self.manager.heartbeat(self.lease)
                if self.on_beat:
                    self.on_beat()
            except Exception as e:  # noqa: BLE001
                self.lost = e
                return

    def __enter__(self):
        self._t.start()
        return self

    def __exit__(self, *exc):
        self.stop()

    def stop(self):
        self._stop.set()
        if self._t.is_alive():
            self._t.join(timeout=5)

    def fence(self) -> None:
        if self.lost is not None:
            raise LeaseLost(f"{self.lease.table_id}: heartbeat failed ({self.lost}); aborting (OPS-03)")
        self.manager.fence(self.lease)
