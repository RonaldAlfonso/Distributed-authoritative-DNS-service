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

What the trap does is ``on_trap``, called with the name of the point: the simulator raises ``PowerCut`` and drops the node's memory and its
unflushed bytes; a Ray actor ends its process. It runs before the write for a ``before_`` point and after it for an ``after_`` point.
"""
from __future__ import annotations

POINTS = {
    "before_log_flush": ("flush", "before", "log/"),
    "after_log_flush": ("flush", "after", "log/"),
    "before_hardstate": ("replace", "before", "hardstate"),
    "after_hardstate": ("replace", "after", "hardstate"),
    "before_snapshot": ("replace", "before", "snapshots/"),
    "after_snapshot": ("replace", "after", "snapshots/"),
}


class PowerCut(Exception):
    """The power went off at a trap: nothing of the node runs after this."""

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

    def disarm(self) -> None:
        self._armed = None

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
        self.inner.append(path, data)

    def flush(self, path):
        self.calls["flush"] += 1
        self._reached("flush", "before", path)
        self.inner.flush(path)
        self._reached("flush", "after", path)

    def replace(self, path, data):
        self.calls["replace"] += 1
        self._reached("replace", "before", path)
        self.inner.replace(path, data)
        self._reached("replace", "after", path)

    def remove(self, path):
        self.calls["remove"] += 1
        self.inner.remove(path)

    def truncate(self, path, size):
        self.calls["truncate"] += 1
        self.inner.truncate(path, size)

    def __getattr__(self, name):  # crash(), and anything else the double offers
        return getattr(self.inner, name)


DAMAGES = ("cut_last_record", "flip_byte", "delete_hardstate", "damage_snapshot")


def damage(files, how: str) -> str:
    """Damage the files of a node that is not running, through the ``FileStore`` calls (so it works on a ``MemFileStore`` and on a directory
    with ``FsFileStore``). Returns what was done, as text. ``ValueError`` if there is nothing to damage in that way."""
    logs = files.list("log/")
    if how == "cut_last_record":
        if not logs:
            raise ValueError("the node has no log to cut")
        path = logs[-1]
        files.truncate(path, len(files.read(path)) - 3)  # the last record loses its tail: a write the power cut half-way
        return "cut the last record of %s" % path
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
    raise ValueError("unknown way to damage a disk: %r" % how)
