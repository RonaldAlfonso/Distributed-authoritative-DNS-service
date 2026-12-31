"""The runtime of a node: threads, queues and clocks around a ``NodeCore`` (docs/architecture/architecture.md sections 2, 4.3, 6).

The core is a function from events to actions. This module is what runs it:

- **One loop thread** owns the core. It takes events from a bounded inbox, calls ``handle``, and carries
  out the actions. Nothing else touches the core, so the core needs no lock.
- **Ticks** come from the loop itself, every ``tick_ms``.
- **Frames from peers** are put in the inbox by ``deliver``, which never blocks: when the inbox is full the
  newest frame is dropped and counted (R3.12: no unbounded queue). Administrative requests have their own
  small queue; when it is full the answer is ``rate_limited`` at once.
- **Frames to peers** go through one bounded queue and one thread per peer, so a slow or dead peer cannot
  hold up the loop. A newer AppendEntries replaces an older one waiting for the same peer: the leader
  resends from ``next_index`` every time, so the newer one carries everything the older one did.
- **The view** is a reference, replaced by the loop and read without a lock by the DNS threads.
- **DNS** is served by ``DnsFrontend`` on this node's address, reading that view.

The runtime knows nothing about Ray: it needs a ``Transport`` and, for restarts, a storage. The Ray actor
(``ray_node``) and the in-process network of the tests (``localnet``) both plug into it.
"""
from __future__ import annotations

import collections
import queue
import random
import threading
import traceback
import time
from concurrent.futures import Future

from p18.core import node as nodemod, store as storemod
from p18.core.store import Snapshot, encode_snapshot
from p18.core.names import Name
from p18.core.resolver import resolve
from p18.core.view import regime
from p18.ports.sink import NullSink

from .admin_http import AdminHttp
from .audit_log import AuditLog
from .dns_frontend import DnsFrontend
from .errorhook import SinkReporter, report
from .faults import corrupt_record
from .noanswer import NoAnswer

FRAME_APPEND_ENTRIES = 5
_ADMIN_QUEUE = 256
_WAKE = object()  # put in the inbox to take the loop out of its wait: a request for the loop is in another queue and would wait for the next tick


class RecoveryError(Exception):
    """The disk of the node is damaged or unreadable: it must not start."""


def monotonic_ms() -> float:
    return time.monotonic() * 1000.0


def wall_ms() -> int:
    return int(time.time() * 1000)


class _Outbound:
    """A bounded queue of frames for one peer, drained by its own thread."""

    def __init__(self, dst: str, transport, capacity: int, on_error, on_drop, on_failure=None) -> None:
        """``on_error()`` counts a send that raised; ``on_failure(where, failure)``, if given, is told what it raised (``errorhook.report``)."""
        self.dst, self.transport, self.capacity = dst, transport, capacity
        self._on_error, self._on_drop, self._on_failure = on_error, on_drop, on_failure
        self._frames: collections.deque = collections.deque()
        self._cv = threading.Condition()
        self._stop = False
        self._thread = threading.Thread(target=self._run, name="p18-out-" + dst, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        with self._cv:
            self._stop = True
            self._cv.notify()

    def put(self, frame: bytes) -> None:
        with self._cv:
            if frame[5] == FRAME_APPEND_ENTRIES:
                kept = [f for f in self._frames if f[5] != FRAME_APPEND_ENTRIES]
                if len(kept) != len(self._frames):
                    self._frames = collections.deque(kept)  # the newer heartbeat replaces the one still waiting
            if len(self._frames) >= self.capacity:
                self._on_drop()
                return
            self._frames.append(frame)
            self._cv.notify()

    def _run(self) -> None:
        while True:
            with self._cv:
                while not self._frames and not self._stop:
                    self._cv.wait()
                if self._stop:
                    return
                frame = self._frames.popleft()
            try:
                self.transport.send(self.dst, frame)
            except Exception as failure:  # a transport must not raise, but one that does must not kill the thread
                self._on_error()
                report(self._on_failure, "runtime.send", failure)


class NodeRuntime:
    def __init__(
        self,
        config: nodemod.NodeConfig,
        storage,
        transport,
        clock=monotonic_ms,
        wall=wall_ms,
        rand=None,
        sink=None,
        dns_host: str | None = None,
        dns_port: int = 0,
        inbox_size: int = 1024,
        outbound_size: int = 64,
        tick_ms: float = 10.0,
        restored=None,
        state=None,
        last_current_ms=None,
        admin_host: str | None = None,
        admin_port: int = 0,
        admin_keys=None,
        faults=None,
        audit_files=None,
    ) -> None:
        """``faults`` is a ``Faults`` object, for a node that takes part in failure tests: it puts the fault wrappers around the transport and the
        clock, and lets the node loop be paused. Without it none of that exists. ``storage`` is a ``RaftStorage``, normally a ``Store``. ``restored`` and ``state`` are what the recovery of the
        store read back (see ``NodeCore``); without them the node starts as a new one. ``recover`` does both steps.
        ``admin_keys`` (the ``Keys`` of ``admin-keys.json``) makes the administrative endpoint take signed requests
        only; without it the endpoint is open, on the loopback address only. ``audit_files`` (a ``FileStore``, the
        node's own disk when ``recover`` builds the runtime) keeps ``audit.log``, one record per administrative
        request (DS-03 8.5)."""
        self.config = config
        self.faults = faults
        if faults is not None:
            transport = faults.wrap_transport(transport)
            clock = faults.clock  # a clock that can drift, over the one given
        self._clock, self._wall = clock, wall
        self._sink = sink or NullSink()
        self._errors = SinkReporter(self._sink, config.node_id)  # the ``on_error`` of every thread of this node: what a catch-all caught goes to the sink as an ``error`` event
        if faults is not None and faults.on_error is None:
            faults.on_error = self.report_error
        self._core = nodemod.NodeCore(config, storage, rand or (lambda lo, hi: random.randint(lo, hi)), self._sink, restored, state, last_current_ms)
        self._inbox: queue.Queue = queue.Queue(maxsize=inbox_size)
        self._held = None  # a frame taken from the inbox and kept for the next turn: it arrived after the time the tick of its turn ran at
        self._admin_inbox: queue.Queue = queue.Queue(maxsize=_ADMIN_QUEUE)
        self._tick_ms = tick_ms
        self._files = None  # the files of the node, set by ``recover``: they may keep the metrics of the disk
        self._last_now = 0.0  # the time of the last event the core was given
        self._futures: dict = {}
        self._next_req = 0
        self._lock = threading.Lock()  # guards _futures and _next_req, never held while the core runs
        self._view = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="p18-loop-" + config.node_id, daemon=True)
        self._out = {peer: _Outbound(peer, transport, outbound_size, self._count_send_error, self._count_out_drop, self.report_error) for peer in config.peers}
        self._dns = DnsFrontend(dns_host, dns_port, lambda: self._view, clock=clock, paused=faults.is_paused if faults is not None else None,
                                on_error=self.report_error) if dns_host else None
        self._audit = AuditLog(audit_files, config.node_id) if admin_host and audit_files is not None else None
        self._admin_http = AdminHttp(self, admin_host, admin_port, keys=admin_keys,
                                     wall_s=lambda: self._wall() / 1000.0, audit=self._audit, on_error=self.report_error) if admin_host else None
        for note in self._audit.notes if self._audit is not None else ():
            self._sink.log({"event": "audit", "node": config.node_id, "note": note})
        self.stopped_reason: str | None = None
        self._stats = collections.Counter()
        self._stats["recovered_entries"] = len(restored.log) if restored is not None else 0  # log entries read back from disk at start

    @classmethod
    def recover(cls, config: nodemod.NodeConfig, files, transport, segment_size: int | None = None, **options) -> "NodeRuntime":
        """Read back what the node keeps in ``files`` (a ``FileStore``) and build the runtime from it (DS-03 6.5): the
        term, the vote and the log, and the state of the newest good snapshot with the entries the node knew were
        committed applied after it. The rest of the log is applied as the leader announces commits. A damaged disk,
        or the files of another node, raise ``RecoveryError``: the node must not start on data it cannot trust. What
        the recovery repaired or skipped goes to the sink's log."""
        recovered, error = storemod.recover(files, storemod.Meta(config.node_id, config.cluster), joining=not config.bootstrap and bool(config.peers),
                                            **({"segment_size": segment_size} if segment_size else {}))
        if error is not None:
            raise RecoveryError(str(error))
        snapshot = (recovered.snapshot.index, recovered.snapshot.state) if recovered.snapshot is not None else None
        rebuilt, problem = nodemod.rebuild_state(recovered.restored, snapshot)
        if problem is not None:
            raise RecoveryError(problem)
        restored, state = rebuilt
        options.setdefault("audit_files", files)  # the audit file goes on the same disk as the store
        runtime = cls(config, recovered.store, transport, restored=restored, state=state, last_current_ms=recovered.last_current_ms, **options)
        runtime._files = files
        for note in recovered.notes:
            runtime._sink.log({"event": "recovery", "node": config.node_id, "note": note})
        return runtime

    # --- lifecycle ---------------------------------------------------------------------------

    def start(self) -> None:
        self._do(self._core.start(self._clock(), self._wall()))
        for out in self._out.values():
            out.start()
        self._thread.start()
        if self._dns is not None:
            self._dns.start()
        if self._admin_http is not None:
            self._admin_http.start()

    def stop(self) -> None:
        """Stop the node. Safe before ``start`` and more than once. A node that stops cleanly says so (``stopped_reason`` is ``"stopped"``, unless
        an error had already given another), so that from here on a request is answered at once, as it is by a node that an error stopped, and not
        left to wait for a loop that is gone."""
        if self.stopped_reason is None:
            self.stopped_reason = "stopped"
        self._stop.set()
        for out in self._out.values():
            out.stop()
        if self._admin_http is not None:
            self._admin_http.stop()
        if self._dns is not None:
            self._dns.stop()
        self._wake()
        if self._thread.is_alive():  # a thread that was never started cannot be joined
            self._thread.join(timeout=2.0)
        self._fail_pending()
        if self._audit is not None:
            try:
                self._audit.flush()  # the records of reads that were not flushed yet (audit_log): a stop is the last chance to make them durable
            except Exception as failure:  # noqa: BLE001 stopping must finish, and the disk that failed is the news
                self.report_error("runtime.audit_flush", failure)
        closer = getattr(self._files, "close", None)  # a store on the file system keeps descriptors open for the files it appends to (``FsFileStore``)
        if closer is not None:
            try:
                closer()
            except Exception as failure:  # noqa: BLE001 as above
                self.report_error("runtime.files_close", failure)

    def report_error(self, where: str, failure: BaseException) -> None:
        """The ``on_error`` hook of this node: what a catch-all of a thread caught goes to the sink as an ``error`` event (``errorhook.SinkReporter``). Also
        for a transport or a ``Faults`` that the owner built, which can be given this method to call."""
        self._errors(where, failure)

    @property
    def view(self):
        return self._view

    @property
    def dns_address(self):
        return self._dns.address if self._dns is not None else None

    @property
    def admin_address(self):
        return self._admin_http.address if self._admin_http is not None else None

    def stats(self) -> dict:
        out = dict(self._stats)
        out["boot_ms"] = self._core.boot_ms  # a changed value means the process was restarted
        out["node"] = {nodemod._counter_name(k): v for k, v in tuple(self._core.counters.items())}  # the loop adds counters while this reads them
        if self._dns is not None:
            out["dns"] = self._dns.stats()
            out["dns"]["queue_now"] = self._dns.queue_size()
        out["queues"] = {"inbox_now": self._inbox.qsize(), "inbox_bound": self._inbox.maxsize, "admin_now": self._admin_inbox.qsize(), "admin_bound": self._admin_inbox.maxsize,
                         "outbound_now": {peer: len(o._frames) for peer, o in self._out.items()}}
        if self._admin_http is not None:
            out["admin_http"] = self._admin_http.stats()  # requests served and refused, connections turned away, workers busy, requests waiting
        out["errors"] = {"reported": self._errors.reported, "suppressed": self._errors.suppressed}  # exceptions the catch-alls caught: written to the sink, or left out for lack of budget
        sink_stats = getattr(self._sink, "stats", None)
        if sink_stats is not None:
            out["sink_write_errors"] = sink_stats()["write_errors"]  # events the sink could not write: a disk that failed costs events, never the node
        if hasattr(self._files, "metrics"):
            out["disk"] = self._files.metrics()  # how many fsyncs and how long they took
        if self.faults is not None:
            out["faults"] = self.faults.state()
        return out

    # --- what the transport and the administrative path call ------------------------------------

    def deliver(self, frame: bytes) -> None:
        """A frame arrived from a peer. Never blocks: a full inbox drops the newest frame.

        The frame is stamped with the time it arrived. The loop may take it much later (the process was paused, or the inbox was full of
        work) and a heartbeat that waited that long must not count as one that has just been heard: the lease of a follower runs from
        the arrival (see ``_handle_frame``)."""
        if self.stopped_reason is not None:  # nobody is reading the inbox any more
            self._stats["inbox_dropped_stopped"] += 1
            return
        try:
            self._inbox.put_nowait((self._clock(), frame))
            depth = self._inbox.qsize()
            if depth > self._stats["inbox_high_water"]:
                self._stats["inbox_high_water"] = depth  # the most frames that ever waited: the bound is the size of the inbox
        except queue.Full:
            self._stats["inbox_dropped"] += 1

    def admin(self, op, op_id: str, principal: str = "admin", timeout: float = 10.0) -> nodemod.AdminOutcome:
        """Submit an operation and wait for its outcome. Blocks the caller, never the loop."""
        if self.stopped_reason is not None:  # nothing was taken: the answer is the refusal of DS-03 7.1, and it is immediate
            return nodemod.AdminOutcome("refused", "not_ready", detail="the node has stopped: %s" % self.stopped_reason)
        future, req_id = self._new_future()
        request = nodemod.AdminRequest(0.0, req_id, principal, op_id, op, self._wall())
        try:
            self._admin_inbox.put_nowait(request)
        except queue.Full:
            self._drop_future(req_id)
            self._stats["admin_rate_limited"] += 1  # the answer is explicit and the queue stays at its bound
            return nodemod.AdminOutcome("refused", "rate_limited")
        self._wake()
        self._release_if_stopped()
        try:
            outcome = future.result(timeout=timeout)
        except Exception:
            self._drop_future(req_id)
            return nodemod.AdminOutcome("unknown", "unknown", detail="no answer in time")
        # The request was queued when the node stopped: it may have been appended and committed, so it is unknown and the ID resolves it.
        return outcome if outcome is not None else nodemod.AdminOutcome("unknown", "unknown", detail="the node stopped: %s" % self.stopped_reason)

    def read(self, what: str = "status", zone: Name | None = None, timeout: float = 5.0, op_id: str | None = None):
        """Ask the loop for a view of the node: ``"status"``, ``"zones"``, ``"zone"`` or ``"op"``. ``None`` means one thing: the loop answered and
        there is no such zone or operation. A node that cannot answer (the queue is full, the time is up, the node stopped) raises ``NoAnswer``,
        because a missing operation is evidence that it was never accepted and a busy node has no such evidence to give (DS-03 6.5)."""
        if self.stopped_reason is not None:  # the loop has ended: the status view still says why (DS-03 6.5, R7)
            return self._stopped_read(what)
        future, req_id = self._new_future()
        try:
            self._admin_inbox.put_nowait(nodemod.AdminRead(0.0, req_id, "admin", what, zone, op_id))
        except queue.Full:
            self._drop_future(req_id)
            raise NoAnswer("the queue of the node is full") from None
        self._wake()
        self._release_if_stopped()
        try:
            result = future.result(timeout=timeout)
        except Exception:
            self._drop_future(req_id)
            raise NoAnswer("no answer in time") from None
        if result is None and self.stopped_reason is not None:  # a future that the stop completed looks like "not found": it is not known
            return self._stopped_read(what)
        return result

    def _stopped_read(self, what: str):
        """What a read gets from a node whose loop has ended: the status still says why, and the rest is not known."""
        if what != "status":
            raise NoAnswer("the node has stopped: %s" % self.stopped_reason)
        view = self._view
        return {"node": self.config.node_id, "role": None, "regime": regime(view, self._clock()).value if view is not None else "down", "stopped": self.stopped_reason}

    def observe(self, query: bytes):
        """Answer a DNS query as the front end would and say in which regime the node was when it did: what a test needs to judge
        the answer. ``None`` if the node has no view yet or is paused (a stopped process answers nothing)."""
        view = self._view
        if view is None or (self.faults is not None and self.faults.paused):
            return None
        now = self._clock()
        reply = resolve(view, now, query, True)
        if reply is None:
            return None
        return {"reply": reply, "regime": regime(view, now).value, "divergent": bool(view.divergent)}

    def fault(self, command: dict, timeout: float = 5.0) -> dict:
        """Apply a fault command (see ``faults``). Only a node started with ``faults`` takes them."""
        if self.faults is None:
            return {"ok": False, "error": "this node was not started for fault injection"}
        return self.faults.apply(command, corrupt=lambda zone, name, value: self._in_loop(lambda: corrupt_record(self._core.state, zone, name, value), timeout))

    def _in_loop(self, call, timeout: float):
        """Run ``call`` on the loop thread, which owns the core, and return what it returns. A node that has stopped answers at once that it has, and not
        after ``timeout``: the loop is not there to run the call."""
        if self.stopped_reason is not None:
            return "the node has stopped: %s" % self.stopped_reason
        future, req_id = self._new_future()
        try:
            self._admin_inbox.put_nowait(_Call(req_id, lambda: (call(),)))  # in a tuple, so that a call that returns None is not mistaken for the None of a node that stopped
        except queue.Full:
            self._drop_future(req_id)
            return "the node is busy"
        self._wake()
        self._release_if_stopped()
        try:
            result = future.result(timeout=timeout)
        except Exception:
            self._drop_future(req_id)
            return "the node did not answer in time"
        if result is None:  # the future was completed by the stop of the node, not by the loop
            return "the node has stopped: %s" % self.stopped_reason
        return result[0] if isinstance(result, tuple) else result  # a text is what the loop made of an exception of the call

    # --- the loop ----------------------------------------------------------------------------

    def _wake(self) -> None:
        """Take the loop out of its wait for a frame, so that a request put in the other queue is taken now and not at the next tick. A full
        inbox needs no wake: the loop is busy and will look at the other queue when it has emptied it."""
        try:
            self._inbox.put_nowait((0.0, _WAKE))
        except queue.Full:
            pass

    def _run(self) -> None:
        """The thread of the node. Nothing may end it without a word: the node that stops says why, the status view answers, and what was waiting
        for the loop is told (DS-03 6.5, R7)."""
        try:
            self._loop()
        except Exception as failure:  # a defect outside what the core guards: the loop is gone, and so is the node, so say it
            self._fatal(failure)

    def _fatal(self, failure: BaseException) -> None:
        reason = "internal error: %s: %s" % (type(failure).__name__, failure)
        # The event first and the reason after it: whoever sees the reason (a status read, a test) may look for the event at once.
        self._sink.log({"event": "stop", "node": self.config.node_id, "reason": reason, "trace": traceback.format_exc(limit=8)[-1500:]})
        self.stopped_reason = reason
        self._stop.set()
        self._fail_pending()

    def _release_if_stopped(self) -> None:
        """Called after a future was registered and its request queued. If the node stopped meanwhile, nobody will complete it, so do it now: ``stop``
        sets the reason before it completes the pending futures, so either the reason is seen here or the future is seen there."""
        if self.stopped_reason is not None:
            self._fail_pending()

    def _fail_pending(self) -> None:
        """Complete every future that is waiting for the loop, with None: the callers read it as 'the node stopped'."""
        with self._lock:
            pending, self._futures = list(self._futures.values()), {}
        for future in pending:
            if not future.done():
                future.set_result(None)

    def _loop(self) -> None:
        next_tick = self._clock()
        while not self._stop.is_set():
            if self.faults is not None and self.faults.paused:
                time.sleep(0.005)  # a stopped process: frames and requests wait in their queues
                continue
            now = self._clock()
            wait = max(0.0, next_tick - now) / 1000.0
            if self._held is not None:  # the frame kept from the last turn goes before any newer one
                frame, self._held = self._held, None
            else:
                try:
                    frame = self._inbox.get(timeout=min(wait, 0.05))
                except queue.Empty:
                    frame = None
            if frame is not None:
                self._handle_frame(frame)
                self._take_frames(self._clock())
            waiting = []  # the administrative requests found together: one batch, so one write of the log and one frame to each peer
            for _ in range(32):
                try:
                    request = self._admin_inbox.get_nowait()
                except queue.Empty:
                    break
                if isinstance(request, nodemod.AdminRequest):
                    waiting.append(request)
                    continue
                self._take_admin(waiting)  # what came before keeps its place before this
                now = self._clock()
                if isinstance(request, _Call):
                    self._answer_call(request)
                    continue
                if isinstance(request, nodemod.SnapshotPrepared):
                    self._last_now = max(self._last_now, now)
                    self._do(self._core.handle(nodemod.SnapshotPrepared(now, request.index, request.term, request.data, request.error)))
                    continue
                self._last_now = max(self._last_now, now)
                self._do(self._core.handle(_with_time(request, now)))
            self._take_admin(waiting)
            now = self._clock()
            if now >= next_tick:
                self._last_now = max(self._last_now, now)
                self._do(self._core.handle(nodemod.Tick(now, self._wall())))
                next_tick = max(next_tick + self._tick_ms, now)

    def _take_frames(self, until: float) -> None:
        """The frames that wait: 63 more in the turn, and past that every frame that arrived by ``until``, the time the requests and the tick of
        the turn are about to run at. A node that wakes from a pause finds more than one turn's worth, and a frame left for a later turn would be
        handled after the tick, so with its time: a heartbeat that waited would give a lease from now with an old commit (SC-11c, INV-6). The
        first frame that arrived later is kept for the next turn, so the tick does not starve under a stream of frames."""
        taken = 1
        while not (self.faults is not None and self.faults.paused):
            try:
                frame = self._inbox.get_nowait()
            except queue.Empty:
                return
            if taken >= 64 and frame[0] > until:
                self._held = frame
                return
            self._handle_frame(frame)
            taken += 1

    def _take_admin(self, waiting: list) -> None:
        """Give the core the administrative requests collected so far, as one batch (``nodemod.AdminBatch``)."""
        if not waiting:
            return
        now = self._clock()
        self._last_now = max(self._last_now, now)
        batch = nodemod.AdminBatch(now, tuple(waiting))
        waiting.clear()
        self._do(self._core.handle(batch))

    def _handle_frame(self, item) -> None:
        """Hand a frame to the core with the time it arrived, but never earlier than the last event the core saw: its clock does not go back."""
        arrived, frame = item
        if frame is _WAKE:
            return
        now = self._last_now = max(arrived, self._last_now)
        self._do(self._core.handle(nodemod.Frame(now, frame)))

    def _answer_call(self, call) -> None:
        try:
            result = call.fn()
        except Exception as failure:
            result = "%s: %s" % (type(failure).__name__, failure)
        with self._lock:
            future = self._futures.pop(call.req_id, None)
        if future is not None and not future.done():
            future.set_result(result)

    def _do(self, actions) -> None:
        for action in actions:
            if isinstance(action, nodemod.Send):
                out = self._out.get(action.dst)
                if out is not None:
                    out.put(action.frame)
            elif isinstance(action, nodemod.Publish):
                self._view = action.view
            elif isinstance(action, (nodemod.AdminReply, nodemod.ReadReply)):
                payload = action.outcome if isinstance(action, nodemod.AdminReply) else action.data
                with self._lock:
                    future = self._futures.pop(action.req_id, None)
                if future is not None and not future.done():
                    future.set_result(payload)
            elif isinstance(action, nodemod.PrepareSnapshot):
                threading.Thread(target=self._prepare_snapshot, args=(action,), name="p18-snapshot-%d" % action.index, daemon=True).start()
            elif isinstance(action, nodemod.Stop):
                self.stopped_reason = action.reason
                self._stop.set()
                self._fail_pending()

    def _prepare_snapshot(self, action) -> None:
        """Encode a snapshot off the loop and give it back to the loop to write (see ``nodemod.PrepareSnapshot``). Only the capture is read here, and
        it is immutable: nothing the loop owns is touched."""
        try:
            data, error = encode_snapshot(Snapshot(action.index, action.term, action.capture.body()))
            event = nodemod.SnapshotPrepared(0.0, action.index, action.term, data, None if error is None else str(error))
        except Exception as failure:  # noqa: BLE001 the loop must be told whatever went wrong, so that it stops and says why
            event = nodemod.SnapshotPrepared(0.0, action.index, action.term, None, "%s: %s" % (type(failure).__name__, failure))
        while not self._stop.is_set():
            try:
                self._admin_inbox.put(event, timeout=0.5)
                self._wake()
                return
            except queue.Full:
                continue

    # --- small helpers -----------------------------------------------------------------------

    def _new_future(self):
        with self._lock:
            self._next_req += 1
            req_id = self._next_req
            future = self._futures[req_id] = Future()
        return future, req_id

    def _drop_future(self, req_id) -> None:
        with self._lock:
            self._futures.pop(req_id, None)

    def _count_send_error(self) -> None:
        self._stats["send_errors"] += 1

    def _count_out_drop(self) -> None:
        self._stats["outbound_dropped"] += 1


class _Call:
    """A function for the loop thread to run (a fault that changes the state the loop owns)."""

    def __init__(self, req_id, fn) -> None:
        self.req_id, self.fn = req_id, fn


def _with_time(request, now: float):
    """The request carries the time at which the loop takes it, not the time at which the caller made it."""
    if isinstance(request, nodemod.AdminRequest):
        return nodemod.AdminRequest(now, request.req_id, request.principal, request.op_id, request.op, request.wall_ms)
    return nodemod.AdminRead(now, request.req_id, request.principal, request.what, request.zone, request.op_id)
