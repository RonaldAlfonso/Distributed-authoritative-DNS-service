"""Faults of the disk of one node: a wrapper around a ``FileStore`` (docs/testing/test-plan.md section 7, SC-07 and SC-09).

``FaultyFileStore(inner)`` is the ``FileStore`` of a node with a trap in front of it. Armed, it stops the node at a named point of what the
node writes, as a power cut would; unarmed it only counts and passes every call on.

The points of SC-07 that are file writes:

| Point                | Where                                                                                  |
|----------------------|----------------------------------------------------------------------------------------|
| ``before_log_flush`` | an entry was appended to the log and the flush that makes it durable has not happened  |
| ``after_log_flush``  | the entry is durable and the node has not yet told anyone                              |
| ``before_hardstate`` | the node is about to record its term or its vote                                       |
| ``after_hardstate``  | the term or the vote is recorded and the answer that depends on it has not gone        |
| ``before_snapshot``  | a snapshot is about to be written                                                      |
| ``after_snapshot``   | the snapshot is written and the old ones are not deleted yet                           |

(The two points that are not writes, after the commit is known but before the entry is applied and after it is applied but before the
reply, are in the node simulator.)

Two more faults are about the disk and not about a point: ``fail_after(n)`` makes every write raise ``OSError`` after ``n`` of them (the node
stops and says why), and ``slow(ms)`` makes every flush and replace take ``ms`` longer (a slow disk slows replication, never queries).

What the trap does is ``on_trap``, called with the name of the point: the simulator raises ``PowerCut`` and drops the node's memory and its
unflushed bytes; a Ray actor ends its process. It runs before the write for a ``before_`` point and after it for an ``after_`` point.
"""
from __future__ import annotations

import errno
import threading
import time

POINTS = {
    "before_log_flush": ("flush", "before", "log/"),
    "after_log_flush": ("flush", "after", "log/"),
    "before_hardstate": ("replace", "before", "hardstate"),
    "after_hardstate": ("replace", "after", "hardstate"),
    "before_snapshot": ("replace", "before", "snapshots/"),
    "after_snapshot": ("replace", "after", "snapshots/"),
}


class PowerCut(BaseException):
    """The power went off at a trap: nothing of the node runs after this.

    It is not an ``Exception`` because a power cut is not something that code can catch and survive. The node stops on any ``Exception`` and says why
    (``NodeCore.handle``), and that would turn the power cut of a test into a stop that the node reports and then lives through."""

    def __init__(self, point: str = "") -> None:
        super().__init__(point)
        self.point = point


def _raise_power_cut(point: str) -> None:
    raise PowerCut(point)


class FaultyFileStore:
    def __init__(self, inner, on_trap=_raise_power_cut) -> None:
        self.inner = inner
        self.on_trap = on_trap
        self._armed: dict | None = None
        self._failing: int | None = None  # writes left before the disk fails; None: it does not
        self.failed = False
        self.slow_ms = 0
        self.calls = {"append": 0, "flush": 0, "replace": 0, "truncate": 0, "remove": 0}
        self.trapped: list = []  # the points at which a trap went off

    # --- arming ------------------------------------------------------------------------------

    def crash_at(self, point: str, nth: int = 1) -> None:
        """Go off at the ``nth`` time the node reaches ``point`` from now on. Raises ``ValueError`` for a point that is not one of ``POINTS``."""
        if point not in POINTS:
            raise ValueError("a crash point is one of %s" % ", ".join(sorted(POINTS)))
        if not isinstance(nth, int) or isinstance(nth, bool) or nth < 1:
            raise ValueError("nth is a positive number")
        self._armed = {"point": point, "left": nth}

    def fail_after(self, writes: int) -> None:
        """After ``writes`` more writes (an append, a flush, a replace, a truncate or a remove) every write raises ``OSError``: a disk that is
        full or gone. A node whose write fails stops and says why."""
        if not isinstance(writes, int) or isinstance(writes, bool) or writes < 0:
            raise ValueError("writes is a number from 0")
        self._failing, self.failed = writes, False

    def slow(self, ms) -> None:
        """Every flush and every replace takes ``ms`` more milliseconds, in real time: a slow disk. 0 puts it right."""
        if not isinstance(ms, (int, float)) or isinstance(ms, bool) or not 0 <= ms <= 10_000:
            raise ValueError("ms is from 0 to 10000")
        self.slow_ms = ms

    def disarm(self) -> None:
        self._armed = None
        self._failing, self.failed, self.slow_ms = None, False, 0

    def _write(self, op: str) -> None:
        """Count a write; raise if the disk has failed. Called before the write is made."""
        if self._failing is not None:
            if self._failing <= 0:
                self.failed = True
                raise OSError(errno.EIO, "injected disk failure: the %s did not happen" % op)
            self._failing -= 1
        if self.slow_ms and op in ("flush", "replace"):
            time.sleep(self.slow_ms / 1000.0)

    @property
    def armed(self) -> str | None:
        return self._armed["point"] if self._armed else None

    def _reached(self, op: str, when: str, path: str) -> None:
        armed = self._armed
        if armed is None:
            return
        want_op, want_when, prefix = POINTS[armed["point"]]
        if (op, when) != (want_op, want_when) or not path.startswith(prefix):
            return
        armed["left"] -= 1
        if armed["left"] > 0:
            return
        self._armed = None
        self.trapped.append(armed["point"])
        self.on_trap(armed["point"])

    # --- the FileStore port ------------------------------------------------------------------

    def read(self, path):
        return self.inner.read(path)

    def list(self, prefix):
        return self.inner.list(prefix)

    def append(self, path, data):
        self.calls["append"] += 1
        self._write("append")
        self.inner.append(path, data)

    def flush(self, path):
        self.calls["flush"] += 1
        self._write("flush")
        self._reached("flush", "before", path)
        self.inner.flush(path)
        self._reached("flush", "after", path)

    def replace(self, path, data):
        self.calls["replace"] += 1
        self._write("replace")
        self._reached("replace", "before", path)
        self.inner.replace(path, data)
        self._reached("replace", "after", path)

    def remove(self, path):
        self.calls["remove"] += 1
        self._write("remove")
        self.inner.remove(path)

    def truncate(self, path, size):
        self.calls["truncate"] += 1
        self._write("truncate")
        self.inner.truncate(path, size)

    def __getattr__(self, name):  # crash(), and anything else the double offers
        return getattr(self.inner, name)


DAMAGES = ("cut_last_record", "flip_byte", "delete_hardstate", "damage_snapshot", "damage_all_snapshots")


def damage(files, how: str) -> str:
    """Damage the files of a node that is not running, through the ``FileStore`` calls (so it works on a ``MemFileStore`` and on a directory
    with ``FsFileStore``). Returns what was done, as text. ``ValueError`` if there is nothing to damage in that way."""
    logs = files.list("log/")
    if how == "cut_last_record":
        if not logs:
            raise ValueError("the node has no log to cut")
        path = logs[-1]
        data = files.read(path)
        from p18.core.store import read_records

        last = read_records(data).records[-1]
        whole = data[last.offset:]
        # A write the power cut half-way: the start of one more record, which was never acknowledged. (Cutting the end of a record that was acknowledged is not a
        # torn tail but a loss of data, and recovery refuses to start on it when the commit hint covers it: DS-03 6.5 step 6.)
        files.append(path, whole[:-3])
        return "added half of a record to the end of %s" % path
    if how == "flip_byte":
        if not logs:
            raise ValueError("the node has no log to damage")
        data = bytearray(files.read(logs[0]))
        data[len(data) // 2] ^= 0xFF
        files.replace(logs[0], bytes(data))
        return "flipped a byte in the middle of %s" % logs[0]
    if how == "delete_hardstate":
        files.remove("hardstate")
        return "deleted hardstate"
    if how == "damage_snapshot":
        snapshots = files.list("snapshots/")
        if not snapshots:
            raise ValueError("the node has no snapshot to damage")
        data = bytearray(files.read(snapshots[-1]))
        data[len(data) // 2] ^= 0xFF
        files.replace(snapshots[-1], bytes(data))
        return "flipped a byte in %s" % snapshots[-1]
    if how == "damage_all_snapshots":
        snapshots = files.list("snapshots/")
        if not snapshots:
            raise ValueError("the node has no snapshot to damage")
        for path in snapshots:
            data = bytearray(files.read(path))
            data[len(data) // 2] ^= 0xFF
            files.replace(path, bytes(data))
        return "flipped a byte in each of %d snapshots" % len(snapshots)
    if how == "wipe_all":
        # The disk is replaced by an empty one and the node keeps its name (SC-15): it has forgotten every vote it gave and every entry it acknowledged.
        paths = files.list("")
        for path in paths:
            files.remove(path)
        return "removed all %d files" % len(paths)
    raise ValueError("unknown way to damage a disk: %r" % how)


class MeteredFileStore:
    """A ``FileStore`` that times the calls that make data durable (the ``fsync`` of the log, of ``hardstate`` and of a snapshot), for the metrics of
    TS-01 8.1. It passes every call on and keeps, for ``flush`` and ``replace``, how many there were and how long they took. Put it outermost, so that what
    it measures is what the node waited for, a slow disk of the fault wrapper included."""

    def __init__(self, inner) -> None:
        self.inner = inner
        self._lock = threading.Lock()
        self._timing = {"flush": [0, 0.0, 0.0], "replace": [0, 0.0, 0.0]}  # count, total ms, longest ms

    def _timed(self, op, call, *args):
        started = time.monotonic()
        try:
            return call(*args)
        finally:
            ms = (time.monotonic() - started) * 1000.0
            with self._lock:
                timing = self._timing[op]
                timing[0] += 1
                timing[1] += ms
                timing[2] = max(timing[2], ms)

    def flush(self, path):
        return self._timed("flush", self.inner.flush, path)

    def replace(self, path, data):
        return self._timed("replace", self.inner.replace, path, data)

    def metrics(self) -> dict:
        with self._lock:
            flush, replace = self._timing["flush"], self._timing["replace"]
            return {"flushes": flush[0], "flush_ms_total": round(flush[1], 3), "flush_ms_max": round(flush[2], 3),
                    "replaces": replace[0], "replace_ms_total": round(replace[1], 3), "replace_ms_max": round(replace[2], 3)}

    def __getattr__(self, name):  # read, append, list, remove, truncate, crash... go straight to the files
        return getattr(self.inner, name)
