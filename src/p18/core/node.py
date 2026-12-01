"""The node core (components C4 node-fsm and C5 repl-logic; docs/architecture/architecture.md section 3).

A node is a function from events to actions. The runtime (the Ray actor, or the simulator) feeds it
events and carries out the actions it returns; the core itself reads no clock, draws no random number,
touches no disk and sends nothing:

    Tick(now_ms)                          the loop checks every deadline
    Frame(now_ms, data)                   a frame arrived from a peer
    AdminRequest(...)                     an operation from the administrative path, already authenticated
    AdminBatch(now_ms, requests)          the requests the loop found waiting, taken together (group commit)
    AdminRead(...)                        a read of the node's status or zones

    Send(dst, frame)                      give the frame to the transport
    AdminReply(req_id, outcome)           the answer to an administrative request
    ReadReply(req_id, data)               the answer to a read
    Publish(view)                         replace the view the DNS threads read
    Stop(reason)                          a fault the node cannot survive

Inside it joins three things that were built apart: the replicated log (``raft.RaftNode``), the replicated
state that applies committed entries (``state.ReplicatedState``) and the frame codec (``msg``).

**Administrative writes** (DS-03 4.2, 4.3; architecture 3.4). Only the leader takes them, and only once it
has committed an entry of its own term (``ready``). It first looks the ID up in the table and in the
entries appended but not yet applied, so a retry gets the recorded outcome. New requests are appended and
replicated, those of one batch as one write of the log and one frame to each peer, and a reply is sent when the entry is applied, as Accepted or Rejected. If the node stops
being leader, or the entry does not apply within ``admin_timeout_ms``, the reply is Unknown, and the
client retries with the same ID.

**The view.** After every event the core computes ``fresh_until``: the time until which the node proves it is
current. For a follower it is the end of its lease, and only while it has applied everything the leader
announced; for a leader it is the (quorum-1)-th newest acknowledgement plus the step-down time. It
publishes a new view when that changes, when the zones change, when a zone is found divergent, and
about every ``view_refresh_ms`` while fresh, so ``last_current`` stays close to the truth. A node is
Starting, and answers SERVFAIL, until it has been fresh once: a restarted node has only the state of its snapshot
(an empty one if it has none) until the leader's commit index lets it apply the rest of its log.

**Divergence.** The leader sends a hash of each zone with its heartbeats. A follower that holds the same
version of a zone compares hashes; a different one marks the zone divergent and the view makes the node
answer SERVFAIL for it, until a later comparison matches (DS-02 4.5).

All times are the node's own monotonic milliseconds. The wall clock appears only in the ``at`` of an
entry, supplied by the runtime with the request, and in the ``boot`` of the frames.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field

from p18.ports.sink import NullSink

from . import auth, msg, ops, raft, zonestate
from .names import Name
from .state import NOOP_COMMAND, OP, ReplicatedState, command_from_bytes, command_to_bytes, encode_entry, make_operation_command
from .store import Hint, Snapshot, decode_snapshot
from .view import Regime, View, regime

INF = 2**62


@dataclass(frozen=True)
class NodeConfig:
    cluster: str
    node_id: str
    peers: tuple
    boot_ms: int  # wall-clock time at which this process started: a larger value is a newer process
    key: bytes | None = None  # cluster key for the MAC of frames; None disables it
    raft: raft.Config = raft.Config()
    admin_timeout_ms: int = 5000
    view_refresh_ms: int = 50
    max_entry_bytes: int = 1_000_000
    snapshot_every: int = 1000  # entries applied since the last snapshot that make the node take one (DS-03 6.4); 0: never
    log_keep: int = 1000  # entries before the newest snapshot that stay in the log, so that a node a little behind needs no snapshot
    hint_every_ms: int = 1000  # tau: the longest between two writes of the hint while the node is fresh (DS-03 6.3)
    bootstrap: bool = False  # this node is one of the founders of the group, created with it. Any other node that starts with empty files is joining (DS-03 6.5)
    max_write_rate: int | None = 100  # operations a second that the leader appends, sustained; the rest are Refused (rate_limited). None: no limit, and no promise about retries
    write_burst: int = 1000  # operations the leader appends at once after a quiet time (the size of the bucket of the limit above)


def write_window_operations(rate: int, burst: int) -> int:
    """The most operations the leader appends while a signed request can still be repeated: a request is accepted when its time is within ``TIME_WINDOW_S``
    of the clock of the node on either side, so a copy of it can be sent up to twice that after the operation was appended. The operations are the burst and
    the rate over that time. The table of IDs must keep more than this, or a repeated request meets an ID that was forgotten and is applied again."""
    return burst + rate * 2 * auth.TIME_WINDOW_S


# --- events --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Tick:
    now_ms: float
    wall_ms: float = 0.0  # the wall clock, for the hint file; 0 if the runtime does not give it, and then no hint is written


@dataclass(frozen=True, slots=True)
class Frame:
    now_ms: float
    data: bytes


@dataclass(frozen=True, slots=True)
class SnapshotPrepared:
    """The answer to ``PrepareSnapshot``: the encoded snapshot (``store.encode_snapshot``), or why it could not be made."""

    now_ms: float
    index: int
    term: int
    data: bytes | None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class AdminRequest:
    now_ms: float
    req_id: object
    principal: str
    op_id: str
    op: ops.Operation
    wall_ms: int  # the runtime's wall clock: stored in the entry as ``at``


@dataclass(frozen=True, slots=True)
class AdminBatch:
    """The administrative requests the loop found waiting when it looked, in the order they came. They are decided one by one, as if each had come
    alone, but what they add to the log is written to disk once and sent to each peer once: the cost of a write that waits for the disk and the
    network is paid by the batch, not by each request. A batch of one is a request."""

    now_ms: float
    requests: tuple


@dataclass(frozen=True, slots=True)
class AdminRead:
    now_ms: float
    req_id: object
    principal: str
    what: str  # "status", "zones", "zone" or "op"
    zone: Name | None = None
    op_id: str | None = None  # for "op": the ID to look up in the deduplication table


# --- actions -------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Send:
    dst: str
    frame: bytes


@dataclass(frozen=True, slots=True)
class AdminOutcome:
    status: str  # "accepted", "rejected", "refused" or "unknown"
    code: str  # applied, no_change, a rejection code of DS-03 2.2, a refusal code, or "unknown"
    version: int | None = None
    index: int | None = None
    detail: str = ""
    leader: str | None = None  # on not_leader: who to ask instead
    duplicate: bool = False  # the ID had been applied before: this is the recorded outcome


@dataclass(frozen=True, slots=True)
class AdminReply:
    req_id: object
    outcome: AdminOutcome


@dataclass(frozen=True, slots=True)
class ReadReply:
    req_id: object
    data: object


@dataclass(frozen=True, slots=True)
class Publish:
    view: View


@dataclass(frozen=True, slots=True)
class PrepareSnapshot:
    """Ask the runtime to encode a snapshot of ``capture`` (a ``StateCapture``) with ``store.encode_snapshot`` and answer with ``SnapshotPrepared``.

    Encoding the whole state grows with its size, and done in the loop it stopped the node for as long: with a zone of 9 000 records the leader missed
    the acknowledgements it waits for and stepped down at every snapshot. The runtime does it off the loop; the files are still written by the loop,
    when the answer comes, because they have one owner."""

    index: int
    term: int
    capture: object


@dataclass(frozen=True, slots=True)
class Stop:
    reason: str


@dataclass
class _Waiter:
    req_id: object
    op_id: str
    principal: str
    deadline: float


# --- the node ------------------------------------------------------------------------------------


class NodeCore:
    def __init__(self, config: NodeConfig, storage, rand, sink=None, restored: raft.Restored | None = None, state: ReplicatedState | None = None,
                 last_current_ms: int | None = None) -> None:
        """``restored`` is what the node read back from its disk (term, vote, log, and ``applied``, the index up to which
        its state already holds the entries); it defaults to a new node. ``state`` is that state, rebuilt from a
        snapshot, and is required exactly when ``restored.applied`` is not zero. ``last_current_ms`` is the wall-clock time at which
        the node was last fresh, from the hint (DS-03 6.5 step 6): a node that restarts with state starts Stale if that is within the stale
        window and Expired if it is older or unknown, as DS-02 5.1 says; a node with nothing applied starts Starting."""
        self.cfg = config
        self.sink = sink or NullSink()
        problems = config.raft.problems()
        if config.raft.max_batch > msg.MAX_ENTRIES:  # the encoder refuses a frame with more, and the leader would never get past it to the follower
            problems.append("max_batch (%d) is above the %d entries a frame can carry" % (config.raft.max_batch, msg.MAX_ENTRIES))
        if config.max_write_rate is not None and (not isinstance(config.max_write_rate, int) or config.max_write_rate < 1):
            problems.append("max_write_rate must be a whole number above zero, or None")
        if not isinstance(config.write_burst, int) or config.write_burst < 1:
            problems.append("write_burst must be a whole number above zero")
        if problems:
            raise ValueError("invalid configuration: " + "; ".join(problems))
        for text in config.raft.advice():
            self.sink.log({"event": "config_advice", "node": config.node_id, "advice": text})
        restored = restored if restored is not None else raft.Restored()
        self.state = state if state is not None else ReplicatedState()
        if config.max_write_rate is not None:
            # The limit is what keeps the table of operation IDs from forgetting an ID while a signed request that carries it can still be repeated (DS-03 8.4).
            kept = self.state.dedup_cap
            needed = write_window_operations(config.max_write_rate, config.write_burst)
            if needed >= kept:
                raise ValueError("invalid configuration: at %d writes a second and a burst of %d the group can append %d operations while a signed request is valid, "
                                 "and the table of operation IDs keeps %d" % (config.max_write_rate, config.write_burst, needed, kept))
        if self.state.last_applied != restored.applied:
            raise ValueError("the restored log says %d entries are applied, but the state holds %d" % (restored.applied, self.state.last_applied))
        meta = getattr(storage, "meta", None)
        # What the files say, not what the configuration says: a node does not become a founder by a restart. A group of one has no leader that could bring
        # a node up to date, so nothing can be joining in it.
        self.joining = bool(meta is not None and meta.joining and config.peers)
        self.boot_ms = config.boot_ms
        if meta is not None:
            # The peers drop the frames of an incarnation older than the one they know, and they tell incarnations apart by this number, taken from
            # the wall clock. A host whose clock went back would start with a number the peers take for an old process, and everything it sent would
            # be dropped while it kept answering as if all were well. So each start is after the last one, which the files remember (``meta``), and
            # after the last wall time the previous process reached (the hint).
            after = max(meta.boot_ms, -1 if last_current_ms is None else last_current_ms)
            self.boot_ms = max(config.boot_ms, after + 1)
            if self.boot_ms != meta.boot_ms:
                storage.update_meta(boot_ms=self.boot_ms)
        self.sender = msg.Sender(config.cluster, config.node_id, self.boot_ms, config.key)
        self.tracker = msg.PeerTracker()
        self._tokens = float(config.write_burst)  # the bucket of ``max_write_rate``: it starts full, and fills at that rate up to ``write_burst``
        self._tokens_at: float | None = None
        self.storage = storage
        self.on_state_replaced = None  # called with the new state after a snapshot from the leader replaced it (the simulator watches the state)
        self._restored_last_current_ms = last_current_ms
        self._latest_snapshot: tuple | None = None  # (index, term, bytes) of the newest snapshot file this node holds, read when first needed
        self._snapshot_inflight = False  # a PrepareSnapshot was sent and its answer has not come
        self._last_snapshot = max(restored.applied if restored.base else 0, restored.base)  # the index of the newest snapshot this node holds, taken or installed
        indexes = storage.snapshot_indexes() if hasattr(storage, "snapshot_indexes") else []
        if indexes:
            self._last_snapshot = indexes[-1]
        self._hint_at: float | None = None
        self._hint_fresh = False
        self.raft = raft.RaftNode(config.node_id, config.peers, config.raft, storage, rand, self._apply, restored, snapshots=_Snapshots(self), joining=self.joining)
        self.counters: Counter = Counter()
        self.divergent: set = set()
        self._waiters: dict[int, _Waiter] = {}
        self._out: list = []
        self._stopped = False
        self._starting = restored.applied == 0  # with state loaded the node is Stale or Expired from the start (``start``), with none it knows nothing
        self._last_current = 0
        self._view: View | None = None
        self._signature = None
        self._seen_role = (raft.FOLLOWER, None, 0)
        self._was_fresh = False
        self._started_at = 0.0  # for the state of a zone (zonestate): when the node started, when the current run of being fresh began,
        self._fresh_since: float | None = None  # when each divergence was found, and the wall clock minus the monotonic one
        self._divergent_since: dict = {}
        self._first_fresh_at: float | None = None  # when the node was first fresh since it started: ``recovery_ms`` of the status is the time it took
        self._wall_offset: float | None = None

    # --- the interface -----------------------------------------------------------------------

    def start(self, now_ms: float, wall_ms: float = 0.0) -> list:
        """The first view. With nothing loaded it is Starting: the node answers SERVFAIL until it has been fresh once. With state loaded from a
        snapshot and the hint it is Stale if the node was fresh within the stale window and Expired if longer ago or never known (DS-02 5.1)."""
        self._out = []
        self._started_at = now_ms
        if wall_ms:
            self._wall_offset = wall_ms - now_ms
        if not self._starting:
            window = self.raft.cfg.stale_window_ms
            known = self._restored_last_current_ms
            age = wall_ms - known if known is not None and wall_ms >= known else None
            self._last_current = now_ms - age if age is not None and age <= window else now_ms - window - 1
            self.raft.last_current = self._last_current
        self._refresh(now_ms, force=True)
        return self._take()

    def view(self) -> View:
        return self._view

    def handle(self, event) -> list:
        if self._stopped:
            return []
        self._out = []
        if self._view is None:
            self._refresh(getattr(event, "now_ms", 0), force=True)
        try:
            if isinstance(event, Tick):
                if event.wall_ms:
                    self._wall_offset = event.wall_ms - event.now_ms
                self._on_tick(event.now_ms)
            elif isinstance(event, Frame):
                self._on_frame(event.now_ms, event.data)
            elif isinstance(event, AdminRequest):
                self._on_admin(event.now_ms, (event,))
            elif isinstance(event, AdminBatch):
                self._on_admin(event.now_ms, event.requests)
            elif isinstance(event, AdminRead):
                self._on_read(event)
            elif isinstance(event, SnapshotPrepared):
                self._on_snapshot_prepared(event)
            else:
                self._count("unknown_event")
            self._refresh(getattr(event, "now_ms", 0))
            self._maintain(event)
        except Exception as failure:  # an invariant of the log or the state broke, the disk failed, or a defect: stop and say why, do not guess
            self._stopped = True
            reason = "%s: %s" % (type(failure).__name__, failure)
            self._out.append(Stop(reason))
            self.sink.log({"event": "stop", "node": self.cfg.node_id, "reason": str(failure), "error": type(failure).__name__})
        return self._take()

    # --- events ------------------------------------------------------------------------------

    def _on_tick(self, now: float) -> None:
        self._send_all(self.raft.tick(now), now)
        if self.joining and not self.raft.joining:
            self.storage.update_meta(joining=False)  # after the vote it gave up (raft wrote it): a restart must not make the node join again
            self.joining = False
            self.sink.log({"event": "joined", "node": self.cfg.node_id, "term": self.raft.term, "last_applied": self.raft.last_applied})
        for index, waiter in list(self._waiters.items()):
            if now >= waiter.deadline:
                del self._waiters[index]
                self._reply(waiter.req_id, AdminOutcome("unknown", "unknown", index=index, detail="no answer in time"), waiter.op_id)

    def _on_frame(self, now: float, data: bytes) -> None:
        envelope, error = msg.decode_frame(data, self.cfg.cluster, self.cfg.key)
        if error is not None:
            self._count("frame_dropped", reason=error.code)
            return
        if envelope.sender not in self.cfg.peers:
            self._count("frame_dropped", reason="unknown_sender")
            return
        verdict = self.tracker.check(envelope)
        if not verdict.process:
            self._count("frame_dropped", reason="old_boot")
            return
        message = envelope.message
        self._count("frame_received", type=type(message).__name__)
        wire = self._from_wire(message)
        if wire is None:
            return
        lease_before, ready_before = self.raft.lease_until, self.raft.leader_ready
        sends = self.raft.receive(now, envelope.sender, wire)
        if not verdict.extend_lease:
            # A repeated or late heartbeat is no sign of life, and it is no news about the leader either: what it says about whether the leader is ready
            # describes the leader as it was, and an older ``ready = False`` must not turn a fresh node stale until the next heartbeat.
            self.raft.lease_until = lease_before
            self.raft.leader_ready = ready_before
            self._count("heartbeat_not_newer")
        if isinstance(message, msg.AppendEntries) and message.term == self.raft.term and self.raft.leader_id == envelope.sender:
            self._check_digests(message.digests, now)
        self._send_all(sends, now)

    def _on_admin(self, now: float, requests) -> None:
        r = self.raft
        if r.role != raft.LEADER or r.commit_index < r.term_start_index:
            for request in requests:
                if r.role != raft.LEADER:
                    outcome = AdminOutcome("refused", "not_leader", leader=r.leader_id) if r.leader_id else AdminOutcome("refused", "no_leader")
                else:
                    outcome = AdminOutcome("refused", "not_ready")
                self._reply(request.req_id, outcome, request.op_id)
            return
        pending = None  # the operations in the log that are not applied yet, read once for the whole batch and added to as the batch grows
        taken = []  # (request, command) of what the batch appends
        for request in requests:
            command, problem = make_operation_command(request.op_id, request.principal, request.wall_ms, request.op)
            if problem is not None:
                self._reply(request.req_id, AdminOutcome("refused", "malformed", detail=problem), request.op_id)
                continue
            if len(encode_entry(r._last_index() + 1 + len(taken), r.term, command)) > self.cfg.max_entry_bytes:
                self._reply(request.req_id, AdminOutcome("refused", "too_large"), request.op_id)
                continue
            digest = ops.digest(request.op)
            seen = self.state.lookup(request.op_id)
            if seen is not None:
                if seen.principal == request.principal and seen.digest == digest:
                    outcome = AdminOutcome("accepted" if seen.accepted else "rejected", seen.code, seen.version, seen.index, duplicate=True)
                    self._reply(request.req_id, outcome, request.op_id)
                else:
                    self._reply(request.req_id, AdminOutcome("refused", "id_reused"), request.op_id)
                continue
            if pending is None:
                pending = {op_id: (principal, other) for op_id, principal, other in self._unapplied()}
            earlier = pending.get(request.op_id)
            if earlier is not None:
                if earlier == (request.principal, digest):
                    self._reply(request.req_id, AdminOutcome("unknown", "unknown", detail="the same request is already in the log"), request.op_id)
                else:
                    self._reply(request.req_id, AdminOutcome("refused", "id_reused"), request.op_id)
                continue
            if not self._take_write_token(now):
                # Not appended, so nothing was decided about it and the client may send it again. The duplicates above cost nothing: they add no entry.
                self._count("admin_write_limited")
                self._reply(request.req_id, AdminOutcome("refused", "rate_limited", detail="the group accepts at most %d writes a second" % self.cfg.max_write_rate), request.op_id)
                continue
            pending[request.op_id] = (request.principal, digest)
            taken.append((request, command))
        if not taken:
            return
        first = r._last_index() + 1
        # The waiters go in first: in a group of one the entry commits, and is applied, inside ``propose_many``.
        for k, (request, _) in enumerate(taken):
            self._waiters[first + k] = _Waiter(request.req_id, request.op_id, request.principal, now + self.cfg.admin_timeout_ms)
        index, sends = r.propose_many(now, [command_to_bytes(command) for _, command in taken])
        if index is None:
            for k, (request, _) in enumerate(taken):
                del self._waiters[first + k]
                # The node was a leader a moment ago: it says who it knows now, as it does at the top of this method, and not a bare 421.
                outcome = AdminOutcome("refused", "not_leader", leader=r.leader_id) if r.leader_id else AdminOutcome("refused", "no_leader")
                self._reply(request.req_id, outcome, request.op_id)
            return
        self._count("admin_batch")
        for k, (request, _) in enumerate(taken):
            self._count("admin_appended")
            self._log_op("appended", request.op_id, principal=request.principal, index=first + k, term=r.term)
        self._send_all(sends, now)

    def _take_write_token(self, now: float) -> bool:
        """One operation more for the leader to append, or False if it has used up the rate. A bucket: ``write_burst`` operations at once, and ``max_write_rate``
        more every second. It is the clock of this node only, and nothing of it is replicated."""
        rate = self.cfg.max_write_rate
        if rate is None:
            return True
        if self._tokens_at is not None and now > self._tokens_at:
            self._tokens = min(float(self.cfg.write_burst), self._tokens + (now - self._tokens_at) * rate / 1000.0)
        self._tokens_at = now if self._tokens_at is None else max(self._tokens_at, now)
        if self._tokens < 1.0:
            return False
        self._tokens -= 1.0
        return True

    def _on_read(self, request: AdminRead) -> None:
        now = request.now_ms
        if request.what == "zones":
            data = self.state.digests()
        elif request.what == "zone":
            data = self.state.zones().get(request.zone)
        elif request.what == "op":
            record = self.state.lookup(request.op_id) if isinstance(request.op_id, str) else None
            data = None if record is None else {"principal": record.principal, "accepted": record.accepted, "code": record.code,
                                                "version": record.version, "index": record.index}
        else:
            view = self._view
            data = {
                "node": self.cfg.node_id,
                "role": self.raft.role,
                "term": self.raft.term,
                "leader": self.raft.leader_id,
                "regime": regime(view, now).value,
                "starting": self._starting,
                "joining": self.joining,
                "commit_index": self.raft.commit_index,
                "last_index": self.raft.last_index(),
                "last_applied": self.raft.last_applied,
                "fresh_until": view.fresh_until,
                "divergent": sorted(z.to_text() for z in self.divergent),
                "zones": self.state.digests(),
                "base": self.raft.base,
                "last_snapshot": self._last_snapshot,
                "recovery_ms": None if self._first_fresh_at is None else int(self._first_fresh_at - self._started_at),
                "replication": {peer: {"match_index": match, "lag_entries": max(0, self.raft.last_index() - match)}
                                for peer, match in sorted(self.raft.match_index.items())} if self.raft.role == raft.LEADER else {},
                "zone_states": {text: z.as_dict() for text, z in self._zone_states(now, view).items()},
                "counters": {_counter_name(k): v for k, v in self.counters.items()},
            }
        self._out.append(ReadReply(request.req_id, data))

    def _zone_states(self, now: float, view: View) -> dict:
        """The state of each zone (R7.1): see ``zonestate``. A node with no zones reports none."""
        r = self.raft
        facts = zonestate.Facts(regime(view, now), now, r.role, r.leader_id is not None, r.commit_index, r.last_applied, view.fresh_until,
                                view.last_current, view.stale_window_ms, self._started_at, self._fresh_since, self._wall_offset)
        return zonestate.describe(facts, [(text, version) for text, version, _ in self.state.digests()], self._divergent_since)

    # --- the state machine -------------------------------------------------------------------

    def _apply(self, index: int, entry) -> None:
        """Called by the replicated log, once per committed entry, in order."""
        command = command_from_bytes(entry.command)
        outcome = self.state.apply(index, entry.term, command)
        self._count("entry_applied", kind=command.kind)
        waiter = self._waiters.pop(index, None)
        if outcome is not None:
            self._count("operation", code=outcome.code)
            if command.kind == OP:
                self._log_op("applied", command.op_id, index=index, code=outcome.code, accepted=outcome.accepted, version=outcome.version)
            if outcome.code == "internal_error":  # a defect in the apply function: the entry was rejected on every node, and this says why
                self.sink.log({"event": "apply_error", "node": self.cfg.node_id, "index": index, "op_id": command.op_id, "detail": outcome.detail})
        if waiter is None:
            return
        mine = command.kind == OP and command.op_id == waiter.op_id and command.principal == waiter.principal
        if not mine or outcome is None:
            self._reply(waiter.req_id, AdminOutcome("unknown", "unknown", index=index, detail="the entry was replaced by another leader"), waiter.op_id)
            return
        status = "accepted" if outcome.accepted else "rejected"
        self._reply(waiter.req_id, AdminOutcome(status, outcome.code, outcome.version, outcome.index, outcome.detail, duplicate=outcome.duplicate), waiter.op_id)

    def _unapplied(self):
        """(id, principal, digest) of the operations in the log that are not applied yet."""
        for entry in self.raft.entries_after(self.raft.last_applied):
            command = command_from_bytes(entry.command)
            if command.kind == OP and command.op is not None:
                yield command.op_id, command.principal, ops.digest(command.op)

    def _check_digests(self, digests, now: float = 0.0) -> None:
        """Compare the leader's zone hashes with ours, for the zones where we hold the same version."""
        mine = {text: (version, digest) for text, version, digest in self.state.digests()}
        by_text = {zone.to_text(): zone for zone in self.state.zones()}
        for text, version, theirs in digests:
            have = mine.get(text)
            if have is None or have[0] != version:
                continue
            apex = by_text[text]
            if have[1] != theirs and apex not in self.divergent:
                self.divergent.add(apex)
                self._divergent_since[text] = now
                self._count("divergence_detected")
                self.sink.log({"event": "divergence", "node": self.cfg.node_id, "zone": text, "version": version})
            elif have[1] == theirs and apex in self.divergent:
                self.divergent.discard(apex)
                self._divergent_since.pop(text, None)
                self.sink.log({"event": "divergence_cleared", "node": self.cfg.node_id, "zone": text, "version": version})

    # --- frames ------------------------------------------------------------------------------

    def _from_wire(self, message):
        """The message of the codec as the message of the log, or None if it cannot be used."""
        if isinstance(message, msg.PreVote):
            return raft.PreVote(message.term, message.candidate, message.last_log_index, message.last_log_term)
        if isinstance(message, msg.PreVoteReply):
            return raft.PreVoteReply(message.term, message.for_term, message.granted)
        if isinstance(message, msg.RequestVote):
            return raft.RequestVote(message.term, message.candidate, message.last_log_index, message.last_log_term)
        if isinstance(message, msg.VoteReply):
            return raft.VoteReply(message.term, message.granted)
        if isinstance(message, msg.AppendReply):
            return raft.AppendReply(message.term, message.success, message.match_index, message.sent_us / 1000, message.hint)
        if isinstance(message, msg.AppendEntries):
            entries = []
            for position, (index, term, command) in enumerate(message.entries):
                if index != message.prev_index + 1 + position:
                    self._count("frame_dropped", reason="entry_index")
                    return None
                entries.append(raft.Entry(term, command_to_bytes(command) if command.kind == OP else None))
            return raft.AppendEntries(message.term, message.leader, message.prev_index, message.prev_term, tuple(entries),
                                      message.commit, message.ready, message.sent_us / 1000)
        if isinstance(message, msg.InstallSnapshot):
            return raft.InstallSnapshot(message.term, message.leader, message.index, message.snap_term, message.total, message.sha256, message.offset, message.data, message.done)
        if isinstance(message, msg.SnapshotReply):
            return raft.SnapshotReply(message.term, message.index, message.next_offset, message.ok)
        self._count("frame_dropped", reason="unsupported_type")
        return None

    def _to_wire(self, message, shorten: int | None = None):
        if isinstance(message, raft.PreVote):
            return msg.PreVote(message.term, message.candidate, message.last_log_index, message.last_log_term)
        if isinstance(message, raft.PreVoteReply):
            return msg.PreVoteReply(message.term, message.for_term, message.granted)
        if isinstance(message, raft.RequestVote):
            return msg.RequestVote(message.term, message.candidate, message.last_log_index, message.last_log_term)
        if isinstance(message, raft.VoteReply):
            return msg.VoteReply(message.term, message.granted)
        if isinstance(message, raft.AppendReply):
            return msg.AppendReply(message.term, message.success, message.match_index, round(message.sent_at * 1000), message.hint)
        if isinstance(message, raft.InstallSnapshot):
            return msg.InstallSnapshot(message.term, message.leader, message.index, message.snap_term, message.total, message.sha256, message.offset, message.data, message.done)
        if isinstance(message, raft.SnapshotReply):
            return msg.SnapshotReply(message.term, message.index, message.next_offset, message.ok)
        entries = message.entries if shorten is None else message.entries[:shorten]
        wire = tuple((message.prev_index + 1 + k, e.term, command_from_bytes(e.command)) for k, e in enumerate(entries))
        if any(command.malformed for _, _, command in wire):
            return None  # the log holds an entry nobody can read: it is not sent, and the caller counts it
        # The zone hashes ride on the heartbeats, which carry no entries, and not on the messages that carry them: a node that is being sent entries is
        # behind, and its hashes would be compared at other versions and ignored (``_check_digests``). With 64 zones the hashes are 7 KB, more than
        # most entries, and every write sent them to every peer.
        digests = () if wire else tuple(self.state.digests()[: msg.MAX_DIGESTS])
        return msg.AppendEntries(message.term, message.leader, message.prev_index, message.prev_term, wire, message.commit,
                                 message.ready, round(message.sent_at * 1000), digests)

    def _send_all(self, sends, now: float) -> None:
        for dst, message in sends:
            shorten = None
            while True:
                wire = self._to_wire(message, shorten)
                if wire is None:
                    self._count("frame_not_built", reason="unreadable_entry")
                    break
                data, error = self.sender.frame(wire)
                if error is not None and error.code == "too_large" and isinstance(message, raft.AppendEntries):
                    count = len(message.entries) if shorten is None else shorten
                    if count > 1:
                        shorten = count // 2  # fewer entries per message: the follower acknowledges what it got and the leader goes on
                        continue
                break
            if wire is None:
                continue
            if error is not None:
                self._count("frame_not_built", reason=error.code)
                continue
            self._count("frame_sent", type=type(message).__name__)
            self._out.append(Send(dst, data))

    # --- the view ----------------------------------------------------------------------------

    def _fresh_until(self, now: float) -> float:
        r = self.raft
        if r.role == raft.LEADER:
            if r.commit_index < r.term_start_index:
                return now
            need = r.quorum - 1
            if need == 0:
                return INF
            acks = sorted((r.ack_sent_at.get(p, -INF) for p in r.peers), reverse=True)
            return acks[need - 1] + r.cfg.stepdown_ms
        if r.leader_ready and r.last_applied >= r.announced_commit:
            return r.lease_until
        return now

    def _refresh(self, now: float, force: bool = False) -> None:
        r = self.raft
        if r.role != raft.LEADER and self._waiters:
            for index, waiter in list(self._waiters.items()):  # no longer the leader: the entry may or may not commit
                self._reply(waiter.req_id, AdminOutcome("unknown", "unknown", index=index, detail="this node stopped being the leader"), waiter.op_id)
            self._waiters.clear()
        seen = (r.role, r.leader_id, r.term)
        if seen != self._seen_role:
            if seen[0] != self._seen_role[0] or seen[1] != self._seen_role[1]:
                self.sink.log({"event": "role", "node": self.cfg.node_id, "role": r.role, "leader": r.leader_id, "term": r.term})
            if seen[2] != self._seen_role[2]:
                self._count("term_changed")
            self._seen_role = seen
        self.divergent &= set(self.state.zones())  # a zone that was deleted is no longer divergent
        if self._divergent_since:
            still = {z.to_text() for z in self.divergent}
            self._divergent_since = {t: since for t, since in self._divergent_since.items() if t in still}
        fresh_until = self._fresh_until(now)
        fresh = now < fresh_until
        if fresh:
            self._starting = False
            if not self._was_fresh:
                self._fresh_since = now
                if self._first_fresh_at is None:
                    self._first_fresh_at = now
        previous = self._view
        signature = (self.state.generation, frozenset(self.divergent), self._starting, fresh_until, fresh)
        due = previous is not None and fresh and now - previous.last_current >= self.cfg.view_refresh_ms
        if not force and previous is not None and signature == self._signature and not due:
            return
        if fresh:
            self._last_current = now
        self._signature = signature
        self._view = View(self.state.zones(), fresh_until, self._last_current, r.cfg.stale_window_ms, frozenset(self.divergent), self._starting)
        self._out.append(Publish(self._view))
        if previous is None or fresh != self._was_fresh:
            self.sink.metric("node_fresh", 1 if fresh else 0, {"node": self.cfg.node_id})
        self._was_fresh = fresh

    # --- snapshots and the hint (DS-03 6.3, 6.4) ---------------------------------------------

    def _maintain(self, event) -> None:
        """After an event: ask for a snapshot when enough entries were applied since the last one, and on a tick write the hint."""
        r = self.raft
        if (self.cfg.snapshot_every and not self._snapshot_inflight and r.last_applied - self._last_snapshot >= self.cfg.snapshot_every
                and hasattr(self.storage, "save_snapshot_bytes")):
            self._start_snapshot()
        if isinstance(event, Tick) and event.wall_ms and hasattr(self.storage, "save_hint"):
            self._write_hint(event.now_ms, event.wall_ms)

    def _start_snapshot(self) -> None:
        """First half of a snapshot: capture the applied state, which costs references and not data, and have the runtime encode it. The loop goes
        on with its entries, its heartbeats and its requests while that is done."""
        r = self.raft
        index = r.last_applied
        self._snapshot_inflight = True
        self._out.append(PrepareSnapshot(index, r._term_at(index), self.state.capture()))

    def _on_snapshot_prepared(self, event: SnapshotPrepared) -> None:
        """Second half: write the snapshot, then drop from memory and from the files the log that is far enough behind it. The snapshot is durable
        before anything is dropped. An answer that comes after a newer snapshot was installed from the leader is out of date and is dropped."""
        self._snapshot_inflight = False
        if event.error is not None or event.data is None:
            raise ValueError("a snapshot at %d could not be made: %s" % (event.index, event.error))  # a defect: stop and say so, do not guess
        if event.index <= self._last_snapshot:
            self._count("snapshot_outdated")
            return
        r = self.raft
        self.storage.save_snapshot_bytes(event.index, event.data)
        # The bytes just written are the newest snapshot, and this node holds them: to send them to a follower it need not read the file and decode
        # the whole body again, which for a large state held the loop for a second or more (``_Snapshots.latest``).
        self._last_snapshot, self._latest_snapshot = event.index, (event.index, event.term, event.data)
        keep = max(0, event.index - self.cfg.log_keep)
        r.compact(keep)
        if hasattr(self.storage, "compact"):
            self.storage.compact(keep + 1)
        self._count("snapshot_taken")
        self.sink.log({"event": "snapshot", "node": self.cfg.node_id, "index": event.index, "term": event.term, "log_from": r.base + 1})

    def _write_hint(self, now: float, wall: float) -> None:
        """Replace the hint at most every tau while fresh, and once when the node stops being fresh (DS-03 6.3). ``last_current_ms`` is the wall
        time of the end of the last lease: now while fresh, earlier after."""
        fresh = now < self._fresh_until(now)
        due = self._hint_at is None or now - self._hint_at >= self.cfg.hint_every_ms
        if (fresh and due) or (not fresh and self._hint_fresh):
            last = self._last_current if not fresh else now
            self.storage.save_hint(Hint(max(0, int(wall - (now - last))), self.raft.commit_index))
            self._hint_at = now
        self._hint_fresh = fresh

    # --- small helpers -----------------------------------------------------------------------

    def _reply(self, req_id, outcome: AdminOutcome, op_id=None) -> None:
        self._count("admin_reply", status=outcome.status, code=outcome.code)
        if op_id is not None:
            self._log_op("replied", op_id, status=outcome.status, code=outcome.code, index=outcome.index)
        self._out.append(AdminReply(req_id, outcome))

    def _log_op(self, stage: str, op_id: str, **fields) -> None:
        """One record of the life of an operation (R10.2). ``op_id`` is the client's ID, so a ``grep`` of it over the event files of the nodes
        follows one change: ``appended`` on the leader, ``applied`` on every node, ``replied`` on the node that took the request."""
        self.sink.log({"event": "op", "stage": stage, "node": self.cfg.node_id, "op_id": op_id, **{k: v for k, v in fields.items() if v is not None}})

    def _count(self, name: str, **labels) -> None:
        self.counters[(name, tuple(sorted(labels.items())))] += 1
        self.sink.metric(name, 1, dict(labels, node=self.cfg.node_id))

    def _take(self) -> list:
        out, self._out = self._out, []
        return out


class _Snapshots:
    """What the log needs of the snapshots (DS-03 6.4): the newest one, to send it, and the installation of one received."""

    def __init__(self, core: "NodeCore") -> None:
        self._core = core

    def latest(self):
        core = self._core
        if not hasattr(core.storage, "snapshot_indexes"):
            return None
        indexes = core.storage.snapshot_indexes()
        if not indexes:
            return None
        if core._latest_snapshot is None or core._latest_snapshot[0] != indexes[-1]:
            data = core.storage.snapshot_file(indexes[-1])
            snapshot, error = decode_snapshot(data or b"")
            if snapshot is None:
                return None  # not whole: nothing to send (a node does not compact on a snapshot it cannot read back)
            core._latest_snapshot = (snapshot.index, snapshot.term, data)
        return core._latest_snapshot

    def install(self, index: int, term: int, data: bytes) -> bool:
        """Verify a snapshot from the leader (DS-03 6.4): the envelope and its SHA-256, the zones against their hashes and the serials against
        the versions, then write it, replace the log, and swap the state in one step. False, and nothing changed, if anything is wrong."""
        core = self._core
        snapshot, error = decode_snapshot(data)
        if snapshot is None or snapshot.index != index or snapshot.term != term:
            core._count("snapshot_refused", reason="envelope")
            return False
        state, problem = ReplicatedState.from_snapshot(snapshot.state)
        if state is None or state.last_applied != index:
            core._count("snapshot_refused", reason="state")
            return False
        core.storage.install_snapshot(snapshot)
        core.state = state
        core._last_snapshot, core._latest_snapshot = index, (index, term, data)
        core.divergent.clear()
        core._count("snapshot_installed")
        core.sink.log({"event": "snapshot_installed", "node": core.cfg.node_id, "index": index, "term": term})
        if core.on_state_replaced is not None:
            core.on_state_replaced(state)
        return True


# --- a restart -----------------------------------------------------------------------------------


def rebuild_state(restored: raft.Restored, snapshot: tuple[int, bytes] | None = None
                  ) -> tuple[tuple[raft.Restored, ReplicatedState] | None, str | None]:
    """Step 7 of DS-03 6.5: the state a restarted node starts with, and the ``Restored`` that agrees with it.

    ``restored`` is what the store read back, and ``snapshot`` the ``(index, body)`` of its newest good snapshot.
    The state is loaded from the snapshot, or starts empty, and the log entries after it are applied up to
    ``restored.applied``: the entries the node knew were committed when it stopped (the commit hint). Raft is told
    that the state holds them, so they are not applied twice. With no snapshot and no hint nothing is applied, and
    the node waits for a leader to announce the commit. An error means that the snapshot does not fit the log, and
    the node must not start. The log starts after ``restored.base`` (what compaction removed).
    """
    state = ReplicatedState()
    if snapshot is not None:
        at, body = snapshot
        state, error = ReplicatedState.from_snapshot(body)
        if error is not None:
            return None, "the snapshot at %d cannot be restored: %s" % (at, error)
        if state.last_applied != at:
            return None, "the snapshot at %d holds the state at %d" % (at, state.last_applied)
        if at > restored.base + len(restored.log):
            return None, "the snapshot is at %d, but the log ends at %d" % (at, restored.base + len(restored.log))
    if state.last_applied < restored.base:
        return None, "the log starts after entry %d, but the state holds only %d" % (restored.base, state.last_applied)
    for index in range(state.last_applied + 1, restored.applied + 1):
        entry = restored.log[index - restored.base - 1]
        state.apply(index, entry.term, command_from_bytes(entry.command))
    return (raft.Restored(restored.term, restored.voted_for, restored.log, state.last_applied, restored.base, restored.base_term), state), None


def _counter_name(key) -> str:
    name, labels = key
    return name + "".join(",%s=%s" % pair for pair in labels)
