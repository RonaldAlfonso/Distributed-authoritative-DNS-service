"""A deterministic simulator for whole nodes: ``NodeCore`` instances that talk through real frames.

Same idea as ``simcluster`` (the spike), one level up. There the objects under test were bare Raft
nodes passing opaque commands. Here they are ``NodeCore`` instances that apply real administrative
operations to real zones and exchange the byte frames of ``msg``, so the codec, the state machine,
the deduplication table, the view and the divergence check run inside the chaos as well.

The simulator owns the clock (each node reads a local clock that runs a little fast or slow), the
network (loss, duplication, delay, partitions) and the nodes' lives (crash, restart with their stored
log but an empty state). Everything is drawn from one seeded generator, so a failing seed replays.

Invariants it checks all the time, each reported as a violation string:

- **state machine safety**: every node that applies index *i* reaches the same zones (same hashes) and
  the same outcome as every other node;
- **exactly once**: an operation ID is executed at most once, however often it is retried and on how many
  leaders: a second entry with the same ID must return the recorded outcome;
- **honest answers**: an Accepted reply names an index whose outcome was that very operation;
- **election safety** and **leader completeness**, as in the spike;
- **lease**: a node whose view says Fresh has applied everything committed more than a slack ago, and is
  not on the side of a leader that has been replaced;
- **no Stop**: no node hit an invariant of its own.
"""
from __future__ import annotations

import bisect
import heapq
import random
from typing import Dict, List, Optional

from p18.core import node as nodemod, raft
from p18.core.state import OP
from p18.core.view import Regime, regime

from p18.adapters.filefaults import FaultyFileStore, PowerCut, POINTS, damage
from p18.adapters.storage_mem import MemFileStore
from p18.core.store import Meta, Snapshot, encode_snapshot, recover

TICK_MS = 10
HELD_LIMIT = 1024  # the size of the inbox of the runtime


class NodeSim:
    def __init__(self, n=3, seed=0, config: raft.Config = raft.Config(), loss=0.0, dup=0.0, delay=(1, 30), drift=0.01,
                 lease_slack_ms=500, key: bytes | None = None, cluster="sim", sink_factory=None, arrival_stamps=True, segment_size=None, **node_options):
        self.seed = seed
        self.rng = random.Random(seed)
        self.cfg = config
        self.ids = [f"n{i}" for i in range(n)]
        self.loss, self.dup, self.delay = loss, dup, delay
        self.lease_slack_ms = lease_slack_ms
        self.key, self.cluster = key, cluster
        self.node_options = node_options
        self.sinks = {i: sink_factory(i, lambda: self.t) for i in self.ids} if sink_factory else {}  # what each node reports, kept across restarts
        self.t = 0.0
        self.queue: list = []
        self.counter = 0
        self.files = {i: FaultyFileStore(MemFileStore()) for i in self.ids}  # the disk of each node: a crash is a power cut that loses what was not flushed
        self.traps: Dict[str, str] = {}  # node -> a crash point that is not a file write (after_commit, after_apply)
        self.cut: set = set()  # nodes the power was cut on at a trap: what they find on their disk may be shorter than what they had in memory
        self.damaged: set = set()  # nodes whose files a scenario damaged: failing to start is then expected
        self.start_errors: List[dict] = []  # {"t", "node", "code", "detail"} for every node that refused to start on its files
        self.refused: Dict[str, str] = {}  # node -> why it is not running, as its status view would say
        self.failing: set = set()  # nodes whose disk a scenario made fail: stopping is then expected
        self.stops: List[dict] = []  # {"t", "node", "reason"} for every node that stopped itself while it ran
        self.stopped: Dict[str, str] = {}  # node -> why it stopped
        self.saved = {i: raft.Restored() for i in self.ids}  # what each node had when it stopped, to check that it reads it back
        self.rate = {i: 1.0 + self.rng.uniform(-drift, drift) for i in self.ids}
        self.nodes: Dict[str, Optional[nodemod.NodeCore]] = {i: None for i in self.ids}
        self.boot: Dict[str, float] = {}
        self.incarnation = {i: 0 for i in self.ids}
        self.groups: Optional[List[set]] = None
        self.violations: List[str] = []
        self.reply_loss: Dict[str, float] = {}  # node -> share of its answers to the administrator that never arrive
        self.paused: set = set()  # processes that are stopped but keep their memory (SIGSTOP)
        self.held: Dict[str, list] = {i: [] for i in self.ids}  # frames that reached a paused node: (its clock on arrival, frame)
        self.segment_size = segment_size  # None: the default of the store; a small one makes the log many segments, so that compaction removes some
        self.arrival_stamps = arrival_stamps  # True: a frame is handled with the time it arrived, as the runtime does. False: with the time it is taken from the queue
        self.views: Dict[str, object] = {}
        self.replies: Dict[object, tuple] = {}  # req_id -> (time, node, outcome)
        self.requests: Dict[object, tuple] = {}  # req_id -> (op_id, principal, digest)
        self.next_req = 0
        # What each node applied, to compare them.
        self.applied_state: Dict[int, tuple] = {}  # index -> (outcome, digests) as first applied
        self.effects: Dict[str, int] = {}  # op_id -> index where it took effect
        self.outcome_at: Dict[int, tuple] = {}  # index -> (op_id, principal)
        # As in the spike.
        self.leader_of_term: Dict[int, str] = {}
        self.seen_leader = set()
        self.committed: Dict[int, object] = {}
        self.commit_times: List[float] = []
        self.commit_max: List[int] = []
        self.commit_term: List[int] = []
        self.max_commit = 0
        self.frames_sent = 0
        for i in self.ids:
            self._start(i)

    # ------------------------------------------------------------------ plumbing

    def _schedule(self, delay, kind, *data):
        self.counter += 1
        heapq.heappush(self.queue, (self.t + delay, self.counter, kind, data))

    def local(self, node_id):
        return (self.t - self.boot[node_id]) * self.rate[node_id]

    def _start(self, node_id, snapshot=None):
        """Start a node from what its storage holds, as ``NodeRuntime.recover`` does. With ``snapshot`` (the pair
        ``take_snapshot`` returns) its state starts from that snapshot, in place of the store's own, and the log entries
        up to its index are not applied again."""
        founder = self.incarnation[node_id] == 0  # the first start of a node is the creation of the group; any later start with blank files is a node that joins it
        self.incarnation[node_id] += 1
        self.boot[node_id] = self.t
        peers = tuple(i for i in self.ids if i != node_id)
        config = nodemod.NodeConfig(self.cluster, node_id, peers, boot_ms=int(self.t) + self.incarnation[node_id], key=self.key, raft=self.cfg, bootstrap=founder,
                                    **self.node_options)
        recovered, error = recover(self.files[node_id], Meta(node_id, self.cluster), joining=not founder, **({"segment_size": self.segment_size} if self.segment_size else {}))
        if error is not None:
            if node_id in self.damaged:  # a scenario damaged these files: refusing to start is what must happen
                self.start_errors.append({"t": self.t, "node": node_id, "code": error.code, "detail": error.detail})
                self.refused[node_id] = "%s: %s" % (error.code, error.detail)
            else:
                self._violate(f"recovery: {node_id} cannot start: {error}")
            return
        self.refused.pop(node_id, None)
        read, saved = recovered.restored, self.saved[node_id]
        lenient = node_id in self.cut or node_id in self.damaged  # a power cut in the middle of a write, or a cut record: the disk holds less than the memory did, never something else
        self.cut.discard(node_id)
        self.damaged.discard(node_id)
        if not self._same_disk(read, saved, lenient):
            self._violate(f"durability: {node_id} read back a term or a log that is not "
                          + ("a prefix of what it had when the power went off" if lenient else "what it had when it stopped"))
        if snapshot is None and recovered.snapshot is not None:
            snapshot = (recovered.snapshot.index, recovered.snapshot.state)
        rebuilt, problem = nodemod.rebuild_state(read, snapshot)
        if problem is not None:
            self._violate(f"recovery: {node_id} cannot start: {problem}")
            return
        restored, state = rebuilt
        core = nodemod.NodeCore(config, recovered.store, rand=lambda lo, hi: self.rng.randint(lo, hi), sink=self.sinks.get(node_id), restored=restored, state=state,
                                last_current_ms=recovered.last_current_ms)
        self.nodes[node_id] = core
        self._do(node_id, core.start(0.0, int(self.t)))
        self._schedule(self.rng.uniform(0, TICK_MS), "tick", node_id, self.incarnation[node_id])
        self._watch(node_id, core)
        core.on_state_replaced = lambda state, nid=node_id, core=core: self._state_replaced(nid, core, state)

    def _watch(self, node_id, core):
        """Put the checks of the simulator, and the crash traps, around the apply of the state of a node."""
        original = core.state.apply

        def watched(index, term, command, nid=node_id, core=core, original=original):
            if self.traps.get(nid) == "after_commit":
                del self.traps[nid]
                raise PowerCut("after_commit")  # the commit is known, the entry is not applied
            outcome = original(index, term, command)
            self._on_apply(nid, core, index, command, outcome)
            if self.traps.get(nid) == "after_apply":
                del self.traps[nid]
                raise PowerCut("after_apply")  # applied, and nobody has been told
            return outcome

        core.state.apply = watched

    def _state_replaced(self, node_id, core, state):
        """A snapshot from the leader replaced the state of a node: it must hold what every other node held at that index."""
        digests = tuple(state.digests())
        seen = self.applied_state.get(state.last_applied)
        if seen is None:
            self.applied_state[state.last_applied] = (None, digests)
        elif seen[1] != digests:
            self._violate(f"state machine safety: {node_id} installed a snapshot at index {state.last_applied} with other zones than the first node that applied it")
        self._watch(node_id, core)

    @staticmethod
    def _same_disk(read, saved, lenient):
        """Whether what a node read back from its disk is what it had in memory when it stopped. The disk can hold more of the old log than the
        memory did (it removes whole segments, the memory exactly), never less of what the memory held, unless the power was cut in a write."""
        if lenient:
            if read.term > saved.term:
                return False
        elif (read.term, read.voted_for) != (saved.term, saved.voted_for):
            return False
        read_end, saved_end = read.base + len(read.log), saved.base + len(saved.log)
        if read_end > saved_end or (not lenient and read_end != saved_end):
            return False
        for index in range(max(read.base, saved.base) + 1, read_end + 1):
            if read.log[index - read.base - 1] != saved.log[index - saved.base - 1]:
                return False
        return True

    def _handle(self, node_id, event):
        """Give an event to a node. If it reaches a crash trap the power goes off: the node loses its memory and what it did not flush,
        and nothing it was about to do (the messages and the reply of this event) happens."""
        try:
            return self.nodes[node_id].handle(event)
        except PowerCut:
            self.cut.add(node_id)
            self.crash(node_id)
            return []

    def crash_at(self, node_id, point, nth=1):
        """Cut the power on a node when it next reaches ``point`` (SC-07): a file point of ``filefaults.POINTS``, ``after_commit`` (the commit
        is known, the entry is not applied) or ``after_apply`` (applied, not yet answered)."""
        if point in POINTS:
            self.files[node_id].crash_at(point, nth)
        elif point in ("after_commit", "after_apply"):
            self.traps[node_id] = point
        else:
            raise ValueError("unknown crash point %r" % point)

    def fail_after(self, node_id, writes):
        """Make the disk of a running node fail after ``writes`` more writes: every write then raises ``OSError`` (SC-13)."""
        self.files[node_id].fail_after(writes)
        self.failing.add(node_id)

    def damage_disk(self, node_id, how):
        """Damage the files of a node that is down (SC-09). Returns what was done, as text."""
        if self.is_up(node_id):
            raise ValueError("the files of a running node are not damaged: stop it first")
        done = damage(self.files[node_id].inner, how)
        self.damaged.add(node_id)
        return done

    def is_up(self, node_id):
        return self.nodes[node_id] is not None

    def crash(self, node_id):
        """A power cut: the node loses its memory and every write it did not flush."""
        core = self.nodes[node_id]
        if core is None:
            return
        self.saved[node_id] = raft.Restored(core.raft.term, core.raft.voted_for, tuple(core.raft.log), 0, core.raft.base, core.raft.base_term)
        self.nodes[node_id] = None
        self.traps.pop(node_id, None)
        self.stopped.pop(node_id, None)
        self.failing.discard(node_id)
        self.files[node_id].disarm()
        self.views.pop(node_id, None)
        self.held[node_id] = []
        self.paused.discard(node_id)
        self.files[node_id].crash()

    def log_of(self, node_id):
        """``(base, entries)``: the log of a node, or the one it had when it stopped. Entry ``base + 1`` is the first it holds (the ones before it
        are in a snapshot)."""
        core = self.nodes[node_id]
        return (core.raft.base, core.raft.log) if core is not None else (self.saved[node_id].base, list(self.saved[node_id].log))

    def restart(self, node_id, snapshot=None):
        if not self.is_up(node_id):
            self._start(node_id, snapshot)

    def take_snapshot(self, node_id):
        """``(applied index, snapshot body)`` of a running node: what the store would have written to disk."""
        state = self.nodes[node_id].state
        return state.last_applied, state.snapshot_body()

    # ------------------------------------------------------------------ faults beyond crash and partition

    def pause(self, node_id):
        """Stop a process without losing its memory, as ``SIGSTOP`` does. Its clock keeps running."""
        if self.is_up(node_id):
            self.paused.add(node_id)

    def resume(self, node_id):
        """Let a paused process go on. It first takes the frames that arrived while it was stopped, in order, as it would from its socket."""
        if node_id not in self.paused:
            return
        self.paused.discard(node_id)
        held, self.held[node_id] = self.held[node_id], []
        for arrived, frame in held:
            core = self.nodes[node_id]
            if core is None:
                break
            stamp = arrived if self.arrival_stamps else self.local(node_id)
            self._do(node_id, self._handle(node_id, nodemod.Frame(stamp, frame)))
            self._after_event(node_id)

    def set_drift(self, node_id, rate):
        """Make the clock of a node run at ``rate`` times real time, without a jump."""
        now = self.local(node_id)
        self.rate[node_id] = rate
        self.boot[node_id] = self.t - now / rate

    def corrupt(self, node_id, zone, name, address):
        """Change a record on one node without a new version: what a bad disk or a bug could do (SC-10)."""
        from .faults import corrupt_record

        error = corrupt_record(self.nodes[node_id].state, zone, name, address)
        assert error is None, error

    def regime_of(self, node_id):
        """The regime a node reports now, from its published view and its own clock. None if it is down or paused."""
        view = self.views.get(node_id)
        if view is None or not self.is_up(node_id) or node_id in self.paused:
            return None
        return regime(view, self.local(node_id)).value

    def query(self, node_id, name, qtype=1, edns=True):
        """Ask a node a DNS question the way a client would, and return what a harness records of the answer.

        ``None`` if the node is down or paused (nobody answers). Otherwise a dict with the node, the time, the regime it
        was in, the response code, AA, the extended error code, the records, and the serial if the SOA was asked.
        """
        from p18.core.resolver import resolve

        from .observe import question_wire, read_answer

        view = self.views.get(node_id)
        if view is None or not self.is_up(node_id) or node_id in self.paused:
            return None
        local = self.local(node_id)
        seen = read_answer(resolve(view, local, question_wire(name, qtype, edns), True))
        return {"t": self.t, "node": node_id, "name": name, "qtype": qtype, "regime": regime(view, local).value, **seen}

    def connected(self, a, b):
        return self.groups is None or any(a in g and b in g for g in self.groups)

    def partition(self, groups):
        self.groups = [set(g) for g in groups] if groups else None

    def leaders(self):
        return [i for i in self.ids if self.is_up(i) and self.nodes[i].raft.role == raft.LEADER]

    def leader(self):
        found = self.leaders()
        if not found:
            return None
        return max(found, key=lambda i: self.nodes[i].raft.term)

    # ------------------------------------------------------------------ doing what a node asks

    def _do(self, node_id, actions):
        for action in actions:
            if isinstance(action, nodemod.Send):
                self._send(node_id, action.dst, action.frame)
            elif isinstance(action, nodemod.AdminReply):
                rate = self.reply_loss.get(node_id)
                if rate and self.rng.random() < rate:
                    continue  # the work was done, the answer is lost on its way to the administrator
                self.replies.setdefault(action.req_id, []).append((self.t, node_id, action.outcome))
                self._check_reply(node_id, action)
            elif isinstance(action, nodemod.Publish):
                self.views[node_id] = action.view
            elif isinstance(action, nodemod.PrepareSnapshot):
                # There is no other thread in the simulation: the encoding is done at once, and the answer goes to the node as the next event, so that
                # what the node writes and when is what it was before the work moved off the loop, and a power cut at a file point still lands in it.
                try:
                    data, error = encode_snapshot(Snapshot(action.index, action.term, action.capture.body()))
                    event = nodemod.SnapshotPrepared(self.local(node_id), action.index, action.term, data, None if error is None else str(error))
                except Exception as failure:  # noqa: BLE001 as the runtime does
                    event = nodemod.SnapshotPrepared(self.local(node_id), action.index, action.term, None, "%s: %s" % (type(failure).__name__, failure))
                self._do(node_id, self._handle(node_id, event))
            elif isinstance(action, nodemod.Stop):
                if node_id in self.failing:  # its disk was made to fail: stopping with the reason is the right answer
                    self.stops.append({"t": self.t, "node": node_id, "reason": action.reason})
                    self.stopped[node_id] = action.reason
                else:
                    self._violate(f"{node_id} stopped: {action.reason}")

    def _send(self, src, dst, frame):
        self.frames_sent += 1
        if not self.connected(src, dst) or self.rng.random() < self.loss:
            return
        self._schedule(self.rng.uniform(*self.delay), "frame", dst, src, frame)
        if self.rng.random() < self.dup:
            self._schedule(self.rng.uniform(*self.delay), "frame", dst, src, frame)

    def admin(self, node_id, op, op_id, principal="admin"):
        """Send an administrative request to a node. Returns the request ID, or None if the node is down or paused: nobody answers."""
        if not self.is_up(node_id) or node_id in self.paused:
            return None
        self.next_req += 1
        req_id = self.next_req
        from p18.core import ops

        self.requests[req_id] = (op_id, principal, ops.digest(op))
        request = nodemod.AdminRequest(self.local(node_id), req_id, principal, op_id, op, int(self.t))
        self._do(node_id, self._handle(node_id, request))
        self._after_event(node_id)
        return req_id

    def admin_many(self, node_id, requests, principal="admin"):
        """Send several administrative requests as the loop of a node takes them when it finds them waiting together: one batch, one write of the
        log. ``requests`` is a list of ``(op, op_id)``. Returns the request IDs, or None if the node is down or paused."""
        if not self.is_up(node_id) or node_id in self.paused:
            return None
        from p18.core import ops

        batch, ids = [], []
        for op, op_id in requests:
            self.next_req += 1
            self.requests[self.next_req] = (op_id, principal, ops.digest(op))
            batch.append(nodemod.AdminRequest(self.local(node_id), self.next_req, principal, op_id, op, int(self.t)))
            ids.append(self.next_req)
        self._do(node_id, self._handle(node_id, nodemod.AdminBatch(self.local(node_id), tuple(batch))))
        self._after_event(node_id)
        return ids

    def read(self, node_id, what="status", zone=None):
        """Read a node's status or zones now. Returns the data, or None if the node is down or paused. A node that refused to start on its
        files says so: ``{"stopped": reason}``."""
        if node_id in self.refused:
            return {"node": node_id, "regime": "down", "stopped": self.refused[node_id]}
        if node_id in self.stopped:
            view = self.views.get(node_id)
            return {"node": node_id, "role": None, "regime": regime(view, self.local(node_id)).value if view is not None else "down", "stopped": self.stopped[node_id]}
        if not self.is_up(node_id) or node_id in self.paused:
            return None
        request = nodemod.AdminRead(self.local(node_id), "read", "admin", what, zone)
        for action in self._handle(node_id, request):
            if isinstance(action, nodemod.ReadReply):
                return action.data
        return None

    def outcomes(self, req_id):
        return [outcome for _, _, outcome in self.replies.get(req_id, [])]

    # ------------------------------------------------------------------ invariants

    def _violate(self, text):
        if len(self.violations) < 8:
            self.violations.append(f"t={self.t:.0f} seed={self.seed}: {text}")

    def _on_apply(self, node_id, core, index, command, outcome):
        digests = tuple(core.state.digests())
        seen = self.applied_state.get(index)
        if seen is None:
            self.applied_state[index] = (outcome, digests)
        else:
            if seen[1] != digests:
                self._violate(f"state machine safety: {node_id} has other zones than the first node that applied index {index}")
            if seen[0] != outcome:
                self._violate(f"state machine safety: index {index} had outcome {seen[0]} and on {node_id} {outcome}")
        if command.kind == OP:
            self.outcome_at.setdefault(index, (command.op_id, command.principal))
            # An ID may be executed once. A second entry with the same ID must come back as the recorded outcome
            # (``duplicate``) or as ``id_reused``; if it ran again, the deduplication failed.
            if outcome is not None and not outcome.duplicate and outcome.code not in ("id_reused", "malformed"):
                previous = self.effects.setdefault(command.op_id, index)
                if previous != index:
                    self._violate(f"exactly once: operation {command.op_id} was executed at indexes {previous} and {index}")

    def _check_reply(self, node_id, action):
        outcome = action.outcome
        request = self.requests.get(action.req_id)
        if outcome.status in ("accepted", "rejected") and outcome.index is not None and request is not None:
            who = self.outcome_at.get(outcome.index)
            if who is not None and who != (request[0], request[1]):
                self._violate(f"honest answers: request {action.req_id} ({request[0]}) was answered with index {outcome.index}, which is {who}")

    def _after_event(self, node_id):
        core = self.nodes[node_id]
        if core is None:
            return
        r = core.raft
        if r.role == raft.LEADER:
            owner = self.leader_of_term.setdefault(r.term, node_id)
            if owner != node_id:
                self._violate(f"election safety: {owner} and {node_id} are both leaders of term {r.term}")
            key = (node_id, r.term, self.incarnation[node_id])
            if key not in self.seen_leader:
                self.seen_leader.add(key)
                for index, entry in self.committed.items():
                    if index > r._last_index() or (index > r.base and r._entry(index) != entry):
                        self._violate(f"leader completeness: {node_id} leader of term {r.term} lacks committed entry {index}")
                        break
        self._scan_commits()
        view = self.views.get(node_id)
        if view is not None and regime(view, self.local(node_id)) is Regime.FRESH:
            newest = self._newest_committing_term()
            if r.term < newest:
                self._violate(f"lease: {node_id} is fresh in term {r.term}, but a leader of term {newest} already committed")
            needed = self._committed_before(self.t - self.lease_slack_ms)
            if r.last_applied < needed:
                self._violate(f"lease: {node_id} is fresh at applied {r.last_applied}, but {needed} was committed more than {self.lease_slack_ms} ms ago")

    def _scan_commits(self):
        for node_id in self.leaders():
            r = self.nodes[node_id].raft
            if r.commit_index <= self.max_commit:
                continue
            for index in range(self.max_commit + 1, r.commit_index + 1):
                if index <= r.base:
                    continue  # compacted before the simulator looked: a snapshot holds it
                entry = r._entry(index)
                if self.committed.get(index, entry) != entry:
                    self._violate(f"committed entry {index} changed")
                self.committed[index] = entry
            self.max_commit = r.commit_index
            self.commit_times.append(self.t)
            self.commit_max.append(self.max_commit)
            self.commit_term.append(max(r.term, self.commit_term[-1] if self.commit_term else 0))

    def _committed_before(self, when):
        position = bisect.bisect_right(self.commit_times, when)
        return self.commit_max[position - 1] if position else 0

    def _newest_committing_term(self):
        position = bisect.bisect_left(self.commit_times, self.t)
        return self.commit_term[position - 1] if position else 0

    def check_logs(self):
        """Log matching: the same term at an index means the same log up to that index. The logs are compared where both hold entries."""
        for a in self.ids:
            for b in self.ids:
                if a >= b:
                    continue
                (base_a, log_a), (base_b, log_b) = self.log_of(a), self.log_of(b)
                low, high = max(base_a, base_b) + 1, min(base_a + len(log_a), base_b + len(log_b))
                for i in range(high, low - 1, -1):
                    if log_a[i - base_a - 1].term == log_b[i - base_b - 1].term:
                        if any(log_a[j - base_a - 1] != log_b[j - base_b - 1] for j in range(low, i + 1)):
                            self._violate(f"log matching: {a} and {b} differ before index {i}")
                        break

    # ------------------------------------------------------------------ the loop

    def run_for(self, duration, hook=None):
        end = self.t + duration
        next_check = self.t
        while self.queue and self.queue[0][0] <= end:
            when, _, kind, data = heapq.heappop(self.queue)
            self.t = when
            if kind == "tick":
                node_id, incarnation = data
                core = self.nodes[node_id]
                if core is not None and self.incarnation[node_id] == incarnation:
                    if node_id not in self.paused:
                        self._do(node_id, self._handle(node_id, nodemod.Tick(self.local(node_id), int(self.t))))
                        self._after_event(node_id)
                    self._schedule(TICK_MS, "tick", node_id, incarnation)
            elif kind == "frame":
                dst, src, frame = data
                core = self.nodes[dst]
                if core is not None and dst in self.paused:  # a stopped process does not read: the frame waits in its socket buffer
                    if len(self.held[dst]) < HELD_LIMIT:
                        self.held[dst].append((self.local(dst), frame))
                elif core is not None:
                    self._do(dst, self._handle(dst, nodemod.Frame(self.local(dst), frame)))
                    self._after_event(dst)
            elif kind == "call":
                data[0]()
            if self.t >= next_check:
                self.check_logs()
                next_check = self.t + 100
            if hook is not None:
                hook()
        self.t = end

    def at(self, delay, fn):
        self._schedule(delay, "call", fn)

    def run_until(self, condition, limit_ms, step_ms=50):
        """Run until ``condition()`` is true or ``limit_ms`` have passed. Returns whether it became true."""
        waited = 0.0
        while waited < limit_ms:
            if condition():
                return True
            self.run_for(step_ms)
            waited += step_ms
        return condition()


# ---------------------------------------------------------------------- scenario


class Result:
    def __init__(self, **fields):
        self.__dict__.update(fields)

    def __repr__(self):
        return "Result(%s)" % ", ".join("%s=%r" % kv for kv in self.__dict__.items())


class _Clients:
    """Administrators that retry: each request has one ID and is sent again, to the leader if a node names one,
    until it gets a final answer or runs out of attempts."""

    def __init__(self, sim, rng, zones):
        from p18.core import ops
        from p18.core.codec import A, SOA, TXT, TYPE_A, TYPE_TXT
        from p18.core.names import parse_name

        self.sim, self.rng, self.ops = sim, rng, ops
        self.A, self.SOA, self.TXT, self.TYPE_A, self.TYPE_TXT, self.parse = A, SOA, TXT, TYPE_A, TYPE_TXT, parse_name
        self.zones = [parse_name(z)[0] for z in zones]
        self.pending: Dict[str, dict] = {}
        self.final: Dict[str, str] = {}
        self.issued = 0

    def _op(self):
        r, ops_ = self.rng, self.ops
        zone = r.choice(self.zones)
        name = self.parse("h%d.%s" % (r.randrange(6), zone.to_text()))[0]
        roll = r.random()
        if roll < 0.1:
            soa = self.SOA(self.parse("ns1." + zone.to_text())[0], self.parse("admin." + zone.to_text())[0], r.randrange(100), 3600, 600, 86400, 120)
            return ops_.make_create_zone(zone, soa, 300, [self.parse("ns1." + zone.to_text())[0]], 300)[0]
        if roll < 0.14:
            return ops_.make_delete_zone(zone)[0]
        if roll < 0.3:
            items = [ops_.make_put(name, self.TYPE_A, 60, [self.A(bytes([10, 0, r.randrange(3), r.randrange(3)]))])[0] for _ in range(r.randrange(1, 4))]
            items = [i for i in items if i is not None]
            return ops_.make_batch(zone, items)[0]
        if roll < 0.4:
            return ops_.make_delete_rrset(zone, ops_.make_delete(name, self.TYPE_A)[0])[0]
        put = ops_.make_put(name, r.choice([self.TYPE_A, self.TYPE_TXT]), r.choice([30, 60]), [self.A(bytes([10, 0, 0, r.randrange(4)])) if r.random() < 0.7 else self.TXT((b"t",))])[0]
        if put is None or (put.rtype == self.TYPE_A and any(not isinstance(v, self.A) for v in put.rdata)) or (put.rtype == self.TYPE_TXT and any(not isinstance(v, self.TXT) for v in put.rdata)):
            put = ops_.make_put(name, self.TYPE_A, 60, [self.A(bytes([10, 9, 9, 9]))])[0]
        return ops_.make_put_rrset(zone, put, if_version=None if r.random() < 0.8 else r.randrange(1, 40))[0]

    def new(self):
        self.issued += 1
        op_id = "req-%d" % self.issued
        op = self._op()
        if op is None:
            return
        self.pending[op_id] = {"op": op, "tries": 0, "req": None, "sent": None, "target": None}
        self._send(op_id, self.rng.choice(self.sim.ids))

    def _send(self, op_id, target):
        entry = self.pending[op_id]
        entry["tries"] += 1
        entry["target"] = target
        entry["req"] = self.sim.admin(target, entry["op"], op_id)
        entry["sent"] = self.sim.t

    def step(self):
        for op_id, entry in list(self.pending.items()):
            replies = self.sim.outcomes(entry["req"]) if entry["req"] is not None else []
            reply = replies[-1] if replies else None
            if reply is not None and reply.status in ("accepted", "rejected"):
                self.final[op_id] = reply.status + ":" + reply.code
                del self.pending[op_id]
                continue
            waited = self.sim.t - entry["sent"]
            lost = waited > (400 if entry["req"] is None else 2500)  # a node that is down answers nothing
            if reply is not None or lost:
                if entry["tries"] >= 30:
                    self.final[op_id] = "gave_up"
                    del self.pending[op_id]
                    continue
                if reply is not None and reply.status == "refused" and reply.code == "not_leader" and reply.leader:
                    target = reply.leader
                elif reply is not None and reply.code == "id_reused":
                    self.final[op_id] = "id_reused"
                    del self.pending[op_id]
                    continue
                else:
                    target = self.sim.leader() or self.rng.choice(self.sim.ids)
                self._send(op_id, target)


def run_chaos(seed, n=3, chaos_ms=30000, heal_ms=20000, config=raft.Config(), drift=0.01, loss_choices=(0.0, 0.05, 0.2, 0.4), delay=(1, 30),
              lease_slack_ms=500, key=None, **node_options):
    """Random faults and retrying clients for ``chaos_ms``, then no faults. Checks safety all the time, and at the end that the group
    is whole again: a leader, every node fresh, the same zones everywhere. ``node_options`` go to the nodes (for instance ``snapshot_every``)."""
    sim = NodeSim(n, seed, config, loss=0.0, dup=0.05, delay=delay, drift=drift, lease_slack_ms=lease_slack_ms, key=key, admin_timeout_ms=2000, **node_options)
    rng = sim.rng
    clients = _Clients(sim, rng, ["alpha.test.", "beta.test."])

    def chaos():
        action = rng.random()
        if action < 0.25:
            ids = sim.ids[:]
            rng.shuffle(ids)
            cut = rng.randint(1, n - 1)
            sim.partition([ids[:cut], ids[cut:]])
        elif action < 0.40:
            leaders = sim.leaders()
            if leaders:
                alone = rng.choice(leaders)
                sim.partition([[alone], [i for i in sim.ids if i != alone]])
        elif action < 0.60:
            sim.partition(None)
        elif action < 0.85:
            up = [i for i in sim.ids if sim.is_up(i)]
            if up:
                victim = rng.choice(up)
                sim.crash(victim)
                sim.at(rng.uniform(300, 6000), lambda v=victim: sim.restart(v))
        else:
            sim.loss = rng.choice(loss_choices)
        sim.at(rng.uniform(200, 2000), chaos)

    def writer():
        if len(clients.pending) < 6:
            clients.new()
        sim.at(rng.uniform(40, 250), writer)

    def retry():
        clients.step()
        sim.at(100, retry)

    sim.at(500, chaos)
    sim.at(100, writer)
    sim.at(150, retry)
    sim.run_for(chaos_ms)

    # Stop the faults and the new requests; keep retrying what is pending.
    stop = sim.t
    sim.queue = [e for e in sim.queue if e[2] in ("tick", "msg", "frame") or (e[2] == "call" and getattr(e[3][0], "__name__", "") == "retry")]
    heapq.heapify(sim.queue)
    sim.partition(None)
    sim.loss = 0.0
    sim.dup = 0.0
    for i in sim.ids:
        sim.restart(i)
    sim.at(100, retry)

    def whole():
        return (sim.leader() is not None and not clients.pending
                and all(sim.nodes[i].raft.is_fresh(sim.local(i)) for i in sim.ids)
                and len({sim.nodes[i].raft.last_applied for i in sim.ids}) == 1)

    settled = sim.run_until(whole, heal_ms, step_ms=100)
    sim.check_logs()
    same = len({tuple(sim.nodes[i].state.digests()) for i in sim.ids}) == 1
    if settled and not same:
        sim._violate("after healing the nodes hold different zones")
    return Result(
        seed=seed, violations=sim.violations, elections=len(sim.leader_of_term), committed=sim.max_commit, issued=clients.issued,
        final=dict(clients.final), live=settled and same, recovery_ms=(sim.t - stop) if settled else None, frames=sim.frames_sent,
    )
