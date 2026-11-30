"""Faults inside one node (docs/testing/test-plan.md section 7).

A node that is opted in to fault injection has a ``Faults`` object. The driver of a scenario sends it commands, one dict each
(``{"do": "loss", "rate": 0.2}``), and the node changes how it behaves from then on. There is no proxy between the nodes: the
faults are wrappers around what the node already uses.

| Command                          | Effect                                                                                        |
|----------------------------------|-----------------------------------------------------------------------------------------------|
| ``block`` ``peers``              | frames to those peers are dropped. A partition is a ``block`` on every node, each blocking the other side |
| ``heal``                         | no peer is blocked                                                                            |
| ``loss`` ``rate``                | each frame to a peer is dropped with that probability                                         |
| ``duplicate`` ``rate``           | each frame is sent twice with that probability                                                |
| ``delay`` ``min`` ``max``        | each frame waits a random time in milliseconds before it is sent, so frames can arrive out of order |
| ``drift`` ``rate``               | the clock of the node runs at that many times real time, without a jump                       |
| ``pause`` / ``resume``           | the node loop and its DNS and administrative answers stop, and later go on. Frames that arrive meanwhile wait in the inbox, as in the socket buffer of a stopped process |
| ``corrupt`` ``zone`` ``name`` ``value`` | one record changes without a new version (a bad disk, a bug): the divergence check must find it |
| ``crash_at`` ``point`` ``nth``   | the process ends, as if killed, the nth time the node reaches that point of what it writes (``filefaults.POINTS``). On Ray the bytes the process had written stay in the page cache, so what a power cut would lose is not lost: this tests a node that dies at that point, not a disk that forgets |
| ``fail_after`` ``writes``        | after that many writes every write of the node fails with an ``OSError``: the node stops and its status says why |
| ``slow`` ``ms``                  | every flush and replace of the node takes that long more: a slow disk slows replication and never queries |
| ``reset``                        | every fault above is removed (a corrupted record stays: only a snapshot repairs it)           |

The pause is cooperative: the Ray worker stays alive and answers Ray's own calls, because a real ``SIGSTOP`` of a worker would make
Ray think it died. What the test needs is a node that neither answers nor sends, and that is what this gives.

Commands that cannot be applied come back as ``{"ok": False, "error": ...}``. Nothing here raises to the caller.
"""
from __future__ import annotations

import heapq
import random
import threading
import time

from p18.core.codec import A, TYPE_A
from p18.core.names import parse_name
from p18.core.zone import make_rrset

from .errorhook import report

MAX_DELAY_MS = 10_000
COMMANDS = ("block", "heal", "loss", "duplicate", "delay", "drift", "pause", "resume", "corrupt", "crash_at", "fail_after", "slow", "reset")


class DriftClock:
    """A clock that runs at ``rate`` times the base clock and never jumps when the rate changes."""

    def __init__(self, base) -> None:
        self._base = base
        self._line = (base(), base(), 1.0)  # (base time, local time, rate) at the last change

    def __call__(self) -> float:
        base, local, rate = self._line
        return local + (self._base() - base) * rate

    @property
    def rate(self) -> float:
        return self._line[2]

    def set_rate(self, rate: float) -> None:
        self._line = (self._base(), self(), rate)


class _DelayLine:
    """Sends frames at their due time, from one thread, in the order of their due times."""

    def __init__(self, on_error=None) -> None:
        self._on_error = on_error  # ``on_error(where, failure)``, or None
        self._heap: list = []
        self._counter = 0
        self._cv = threading.Condition()
        self._thread = threading.Thread(target=self._run, name="p18-delay-line", daemon=True)
        self._thread.start()

    def put(self, due: float, send, dst: str, frame: bytes) -> None:
        with self._cv:
            self._counter += 1
            heapq.heappush(self._heap, (due, self._counter, send, dst, frame))
            self._cv.notify()

    def _run(self) -> None:
        while True:
            with self._cv:
                while not self._heap:
                    self._cv.wait()
                due = self._heap[0][0]
                wait = due - time.monotonic()
                if wait > 0:
                    self._cv.wait(wait)
                    continue
                _, _, send, dst, frame = heapq.heappop(self._heap)
            try:
                send(dst, frame)
            except Exception as failure:  # the inner transport must not raise; if it does, the frame is lost, and the failure is reported
                report(self._on_error, "faults.delay_line", failure)


class FaultyTransport:
    """The ``Transport`` port with faults in front of another transport."""

    def __init__(self, inner, rng: random.Random, paused, on_error=None) -> None:
        self.inner, self._rng, self._paused = inner, rng, paused
        self._on_error = on_error  # called as ``on_error(where, failure)``, looked up when it is needed
        self.blocked: frozenset = frozenset()
        self.loss = 0.0
        self.duplicate = 0.0
        self.delay = (0, 0)
        self.counts = {"blocked": 0, "lost": 0, "duplicated": 0, "delayed": 0, "paused": 0}
        self._line: _DelayLine | None = None

    def send(self, dst: str, frame: bytes) -> None:
        if self._paused():
            self.counts["paused"] += 1  # a stopped process sends nothing
            return
        if dst in self.blocked:
            self.counts["blocked"] += 1
            return
        if self.loss and self._rng.random() < self.loss:
            self.counts["lost"] += 1
            return
        copies = 1
        if self.duplicate and self._rng.random() < self.duplicate:
            copies = 2
            self.counts["duplicated"] += 1
        low, high = self.delay
        for _ in range(copies):
            wait = self._rng.uniform(low, high) if high > 0 else 0.0
            if wait <= 0:
                self.inner.send(dst, frame)
            else:
                self.counts["delayed"] += 1
                if self._line is None:
                    self._line = _DelayLine(lambda where, failure: report(self._on_error, where, failure))
                self._line.put(time.monotonic() + wait / 1000.0, self.inner.send, dst, frame)


def corrupt_record(state, zone, name, address: str) -> str | None:
    """Replace the A record at ``name`` in ``zone`` by ``address`` without a new version. Returns an error text, or None.

    The caller must be the one thread that owns the state. The generation is bumped so that the node publishes a new view.
    """
    good = state._zones.get(zone)
    if good is None:
        return "the node has no zone %s" % zone.to_text()
    try:
        octets = bytes(int(p) for p in address.split("."))
        if len(octets) != 4:
            raise ValueError
    except ValueError:
        return "value must be an IPv4 address"
    rrset, error = make_rrset(name, TYPE_A, 60, (A(octets),))
    if error is not None:
        return str(error)
    changed, error = good.with_rrset(rrset)
    if error is not None:
        return str(error)
    state._zones = {**state._zones, zone: changed.with_version(good.version)}
    state.new_generation()
    return None


def _rate(command, key="rate"):
    value = command.get(key)
    return isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 1


class Faults:
    """The fault state of one node. ``apply`` changes it; the wrappers read it."""

    def __init__(self, base_clock, seed: int = 0, on_error=None) -> None:
        self.on_error = on_error  # ``on_error(where, failure)``: told of a failure that a thread of the faults caught. The node gives its own (``NodeRuntime.report_error``)
        self.clock = DriftClock(base_clock)
        self.rng = random.Random(seed)
        self._paused = threading.Event()
        self._transport: FaultyTransport | None = None
        self._files = None  # the ``FaultyFileStore`` of the node, when it has one
        self.log: list = []  # (clock time, command) of every command applied

    # --- what the node plugs in --------------------------------------------------------------

    def wrap_transport(self, inner) -> FaultyTransport:
        self._transport = FaultyTransport(inner, self.rng, self._paused.is_set, lambda where, failure: report(self.on_error, where, failure))
        return self._transport

    def attach_files(self, files) -> None:
        self._files = files

    @property
    def paused(self) -> bool:
        return self._paused.is_set()

    def is_paused(self) -> bool:
        return self._paused.is_set()

    # --- commands ----------------------------------------------------------------------------

    def apply(self, command, corrupt=None) -> dict:
        """Apply a command. ``corrupt(zone, name, value) -> error`` runs the corruption on the thread that owns the state."""
        try:
            return self._apply(command, corrupt)
        except Exception as failure:  # a bad command from the driver must not hurt the node
            return {"ok": False, "error": "%s: %s" % (type(failure).__name__, failure)}

    def _apply(self, command, corrupt) -> dict:
        if not isinstance(command, dict) or command.get("do") not in COMMANDS:
            return {"ok": False, "error": "do is one of %s" % ", ".join(COMMANDS)}
        what, net = command["do"], self._transport
        if what == "block":
            peers = command.get("peers")
            if not (isinstance(peers, (list, tuple)) and all(isinstance(p, str) for p in peers)):
                return {"ok": False, "error": "peers is a list of node names"}
            net.blocked = frozenset(peers)
        elif what == "heal":
            net.blocked = frozenset()
        elif what in ("loss", "duplicate"):
            if not _rate(command):
                return {"ok": False, "error": "rate is a number from 0 to 1"}
            setattr(net, what, float(command["rate"]))
        elif what == "delay":
            low, high = command.get("min"), command.get("max")
            if not all(isinstance(x, (int, float)) and not isinstance(x, bool) and 0 <= x <= MAX_DELAY_MS for x in (low, high)) or low > high:
                return {"ok": False, "error": "delay needs 0 <= min <= max <= %d ms" % MAX_DELAY_MS}
            net.delay = (low, high)
        elif what == "drift":
            rate = command.get("rate")
            if not (isinstance(rate, (int, float)) and not isinstance(rate, bool) and 0.5 <= rate <= 2):
                return {"ok": False, "error": "rate is between 0.5 and 2"}
            self.clock.set_rate(float(rate))
        elif what == "pause":
            self._paused.set()
        elif what == "resume":
            self._paused.clear()
        elif what == "corrupt":
            if corrupt is None:
                return {"ok": False, "error": "this node cannot corrupt a record"}
            zone, name = parse_name(command.get("zone", ""))[0], parse_name(command.get("name", ""))[0]
            if zone is None or name is None or not isinstance(command.get("value"), str):
                return {"ok": False, "error": "corrupt needs zone, name and value as text"}
            error = corrupt(zone, name, command["value"])
            if error is not None:
                return {"ok": False, "error": error}
        elif what == "crash_at":
            if self._files is None:
                return {"ok": False, "error": "this node has no disk wrapper"}
            self._files.crash_at(command.get("point"), command.get("nth", 1))  # ValueError for a bad point: reported below
        elif what in ("fail_after", "slow"):
            if self._files is None:
                return {"ok": False, "error": "this node has no disk wrapper"}
            if what == "fail_after":
                self._files.fail_after(command.get("writes"))
            else:
                self._files.slow(command.get("ms"))
        elif what == "reset":
            net.blocked, net.loss, net.duplicate, net.delay = frozenset(), 0.0, 0.0, (0, 0)
            if self._files is not None:
                self._files.disarm()
            self.clock.set_rate(1.0)
            self._paused.clear()
        self.log.append((self.clock(), dict(command)))
        return {"ok": True, **self.state()}

    def state(self) -> dict:
        net = self._transport
        return {"blocked": sorted(net.blocked), "loss": net.loss, "duplicate": net.duplicate, "delay": list(net.delay),
                "drift": self.clock.rate, "paused": self.paused, "counts": dict(net.counts), "armed": self._files.armed if self._files is not None else None}
