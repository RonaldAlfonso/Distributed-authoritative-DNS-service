"""Deterministic cluster simulator for the replication core (ADR 0001, section 8.1).

One seed gives one run, always the same. Time is simulated: nothing sleeps. The simulator is a
runtime adapter: it provides the clock, the network, the storage and the randomness that the
core asks for, injects faults, and checks the invariants after every event.

Faults: message loss, duplication and reordering (random delay), partitions, crashes with
restarts, and clock drift (each node's clock runs at its own rate).

A crash is a power cut. Each node keeps its term, vote and log with the real store
(`p18.core.store.Store`) on a `MemFileStore`, and a crash loses the node's memory and every
write it did not flush. On restart the node reads its files back with the recovery of
DS-03 6.5, and the simulator checks that it got exactly what it had: everything the store
returned from was durable.
"""
import bisect
import heapq
import random
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from p18.adapters.storage_mem import MemFileStore
from p18.core import raft
from p18.core.raft import Config, Entry, RaftNode, Restored
from p18.core.store import Meta, recover

TICK_MS = 10
GROUP = "sim"


def command(number: int) -> bytes:
    """The command of the n-th proposal: a canonical JSON object, as the node writes them."""
    return b'{"c":%d}' % number


@dataclass
class Result:
    seed: int
    violations: List[str] = field(default_factory=list)
    elections: int = 0  # distinct terms that had a leader
    committed: int = 0  # highest index committed
    proposals_accepted: int = 0
    live: bool = False  # after the faults stopped, a write committed and every node caught up
    recovery_ms: Optional[float] = None  # from the end of the faults to that point
    fresh_ms: Optional[float] = None  # from the end of the faults until every node was fresh


class Sim:
    def __init__(self, n=3, seed=0, config=Config(), loss=0.0, dup=0.0, delay=(1, 30), drift=0.01,
                 lease_slack_ms=500, disk=MemFileStore):
        self.cfg = config
        self.rng = random.Random(seed)
        self.seed = seed
        self.ids = [f"n{i}" for i in range(n)]
        self.loss, self.dup, self.delay = loss, dup, delay
        self.lease_slack_ms = lease_slack_ms
        self.t = 0.0
        self.queue: list = []
        self.counter = 0
        self.files = {i: disk() for i in self.ids}  # the disk of each node
        # What each node had when it stopped. The simulator's state machine is volatile, so a
        # restarted node has `applied` 0 and applies its log again as commits are announced.
        self.saved = {i: Restored() for i in self.ids}
        self.rate = {i: 1.0 + self.rng.uniform(-drift, drift) for i in self.ids}
        self.nodes: Dict[str, Optional[RaftNode]] = {i: None for i in self.ids}
        self.boot: Dict[str, float] = {}
        self.incarnation = {i: 0 for i in self.ids}
        self.groups: Optional[List[set]] = None
        self.violations: List[str] = []
        # Invariant bookkeeping.
        self.leader_of_term: Dict[int, str] = {}
        self.seen_leader = set()
        self.committed: Dict[int, Entry] = {}
        self.applied: Dict[int, Entry] = {}
        self.commit_times: List[float] = []
        self.commit_max: List[int] = []
        self.commit_term: List[int] = []  # highest leader term that committed, up to each time
        self.max_commit = 0
        self.next_command = 0
        self.proposals_accepted = 0
        for i in self.ids:
            self._start(i)

    # ------------------------------------------------------------------ plumbing

    def _schedule(self, delay, kind, *data):
        self.counter += 1
        heapq.heappush(self.queue, (self.t + delay, self.counter, kind, data))

    def local(self, node_id):
        return (self.t - self.boot[node_id]) * self.rate[node_id]

    def _start(self, node_id):
        recovered, error = recover(self.files[node_id], Meta(node_id, GROUP))
        if error is not None:
            self._violate(f"recovery: {node_id} cannot start: {error}")
            return
        store, restored = recovered.store, recovered.restored
        saved = self.saved[node_id]
        if restored != saved:
            self._violate(f"durability: {node_id} read back term {restored.term}, vote {restored.voted_for} and "
                          f"{len(restored.log)} entries, but had {saved.term}, {saved.voted_for} and {len(saved.log)}")
        self.incarnation[node_id] += 1
        self.boot[node_id] = self.t
        peers = [i for i in self.ids if i != node_id]
        self.nodes[node_id] = RaftNode(
            node_id, peers, self.cfg, store,
            rand=lambda lo, hi: self.rng.randint(lo, hi),
            apply=lambda index, entry, nid=node_id: self._on_apply(nid, index, entry),
            restored=restored,
        )
        self._schedule(self.rng.uniform(0, TICK_MS), "tick", node_id, self.incarnation[node_id])

    def is_up(self, node_id):
        return self.nodes[node_id] is not None

    def crash(self, node_id):
        """A power cut: the node loses its memory and every write it did not flush."""
        node = self.nodes[node_id]
        if node is None:
            return
        self.saved[node_id] = Restored(node.term, node.voted_for, tuple(node.log))
        self.nodes[node_id] = None
        self.files[node_id].crash()

    def log_of(self, node_id) -> List[Entry]:
        """The log of a node, or the one it had when it stopped."""
        node = self.nodes[node_id]
        return node.log if node is not None else list(self.saved[node_id].log)

    def restart(self, node_id):
        if not self.is_up(node_id):
            self._start(node_id)

    def connected(self, a, b):
        if self.groups is None:
            return True
        return any(a in g and b in g for g in self.groups)

    def partition(self, groups):
        self.groups = [set(g) for g in groups] if groups else None

    def _send(self, src, messages):
        for dst, msg in messages:
            if not self.connected(src, dst) or self.rng.random() < self.loss:
                continue
            self._schedule(self.rng.uniform(*self.delay), "msg", dst, src, msg)
            if self.rng.random() < self.dup:
                self._schedule(self.rng.uniform(*self.delay), "msg", dst, src, msg)

    def leaders(self):
        return [i for i in self.ids if self.is_up(i) and self.nodes[i].role == raft.LEADER]

    def propose(self, node_id=None):
        """Offer a new command to a node (a random up node by default)."""
        candidates = [i for i in self.ids if self.is_up(i)]
        if node_id is None:
            if not candidates:
                return None
            node_id = self.rng.choice(candidates)
        if not self.is_up(node_id):
            return None
        self.next_command += 1
        index, out = self.nodes[node_id].propose(self.local(node_id), command(self.next_command))
        if index is not None:
            self.proposals_accepted += 1
            self._send(node_id, out)
        self._after_event(node_id)
        return index

    # ------------------------------------------------------------------ invariants

    def _violate(self, text):
        if len(self.violations) < 5:
            self.violations.append(f"t={self.t:.0f} seed={self.seed}: {text}")

    def _on_apply(self, node_id, index, entry):
        previous = self.applied.get(index)
        if previous is not None and previous != entry:
            self._violate(f"state machine safety: index {index} applied as {previous} and as {entry}")
        self.applied[index] = entry

    def _after_event(self, node_id):
        node = self.nodes[node_id]
        if node is not None and node.role == raft.LEADER:
            self._check_leader(node_id, node)
        self._scan_commits()
        if node is not None:
            self._check_lease(node_id, node)

    def _check_leader(self, node_id, node):
        owner = self.leader_of_term.setdefault(node.term, node_id)
        if owner != node_id:
            self._violate(f"election safety: {owner} and {node_id} are both leaders of term {node.term}")
        key = (node_id, node.term, self.incarnation[node_id])
        if key in self.seen_leader:
            return
        self.seen_leader.add(key)
        for index, entry in self.committed.items():
            if index > len(node.log) or node.log[index - 1] != entry:
                self._violate(f"leader completeness: {node_id} leader of term {node.term} lacks committed entry {index}")
                break

    def _scan_commits(self):
        for node_id in self.leaders():
            node = self.nodes[node_id]
            if node.commit_index <= self.max_commit:
                continue
            for index in range(self.max_commit + 1, node.commit_index + 1):
                entry = node.log[index - 1]
                if self.committed.get(index, entry) != entry:
                    self._violate(f"committed entry {index} changed")
                self.committed[index] = entry
            self.max_commit = node.commit_index
            self.commit_times.append(self.t)
            self.commit_max.append(self.max_commit)
            self.commit_term.append(max(node.term, self.commit_term[-1] if self.commit_term else 0))

    def committed_before(self, when):
        """Highest index that had been committed by simulated time `when`."""
        position = bisect.bisect_right(self.commit_times, when)
        return self.commit_max[position - 1] if position else 0

    def newest_committing_term(self):
        """Highest leader term that has committed an entry before now."""
        position = bisect.bisect_left(self.commit_times, self.t)
        return self.commit_term[position - 1] if position else 0

    def _check_lease(self, node_id, node):
        """Criterion 3. A Fresh node (a) is not on the side of a deposed leader, and (b) has applied
        everything committed more than the slack ago."""
        if node.is_fresh(self.local(node_id)):
            newest = self.newest_committing_term()
            if node.term < newest:
                self._violate(f"lease: {node_id} is fresh in term {node.term}, "
                              f"but a leader of term {newest} already committed")
            needed = self.committed_before(self.t - self.lease_slack_ms)
            if node.last_applied < needed:
                self._violate(f"lease: {node_id} is fresh at applied {node.last_applied}, "
                              f"but {needed} was committed more than {self.lease_slack_ms} ms ago")

    def check_logs(self):
        """Log matching: the same term at an index means the same log up to that index."""
        for a in self.ids:
            for b in self.ids:
                if a >= b:
                    continue
                log_a, log_b = self.log_of(a), self.log_of(b)
                for i in range(min(len(log_a), len(log_b)), 0, -1):
                    if log_a[i - 1].term == log_b[i - 1].term:
                        if log_a[:i] != log_b[:i]:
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
                node = self.nodes[node_id]
                if node is not None and self.incarnation[node_id] == incarnation:
                    self._send(node_id, node.tick(self.local(node_id)))
                    self._schedule(TICK_MS, "tick", node_id, incarnation)
                    self._after_event(node_id)
            elif kind == "msg":
                dst, src, msg = data
                node = self.nodes[dst]
                if node is not None:
                    self._send(dst, node.receive(self.local(dst), src, msg))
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


# ---------------------------------------------------------------------- scenario


def run_chaos(seed, n=3, chaos_ms=30000, heal_ms=25000, config=Config(), drift=0.01, loss_choices=(0.0, 0.05, 0.2, 0.4),
              delay=(1, 30), lease_slack_ms=500, disk=MemFileStore):
    """Random faults for `chaos_ms`, then no faults. Checks safety all the time, liveness at the end."""
    sim = Sim(n, seed, config, loss=0.0, dup=0.05, delay=delay, drift=drift, lease_slack_ms=lease_slack_ms, disk=disk)
    rng = sim.rng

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
        sim.propose()
        sim.at(rng.uniform(50, 300), writer)

    sim.at(500, chaos)
    sim.at(100, writer)
    sim.run_for(chaos_ms)

    # Stop the faults: heal the network, bring every node back, keep only the writer off.
    stop = sim.t
    sim.queue = [e for e in sim.queue if e[2] in ("tick", "msg")]
    heapq.heapify(sim.queue)
    sim.partition(None)
    sim.loss = 0.0
    sim.dup = 0.0
    for i in sim.ids:
        sim.restart(i)
    probe = {"index": None, "command": None, "sent": None, "done": None, "fresh": None}

    def watch():
        if probe["done"] is None:
            lost = probe["sent"] is not None and sim.t - probe["sent"] > 1500
            if probe["index"] is None or lost:  # a probe sent to a leader that was deposed is lost: send another
                leaders = sim.leaders()
                if leaders:
                    probe["index"] = sim.propose(leaders[0])
                    probe["command"] = command(sim.next_command)
                    probe["sent"] = sim.t
            elif all(sim.is_up(i) and sim.nodes[i].last_applied >= probe["index"] for i in sim.ids):
                entry = sim.applied.get(probe["index"])
                if entry is not None and entry.command == probe["command"]:
                    probe["done"] = sim.t - stop
        # A node that could not read its files back stays down, and the run is not live.
        if probe["fresh"] is None and all(sim.is_up(i) and sim.nodes[i].is_fresh(sim.local(i)) for i in sim.ids):
            probe["fresh"] = sim.t - stop

    sim.run_for(heal_ms, hook=watch)
    sim.check_logs()
    return Result(
        seed=seed,
        violations=sim.violations,
        elections=len(sim.leader_of_term),
        committed=sim.max_commit,
        proposals_accepted=sim.proposals_accepted,
        live=probe["done"] is not None and probe["fresh"] is not None,
        recovery_ms=probe["done"],
        fresh_ms=probe["fresh"],
    )
