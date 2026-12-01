"""Replication core: a Raft-family replicated log with freshness leases (ADR 0001).

This is the code of the validation spike (ADR 0001, section 8.1). It is portable: it does not
read a clock, draw random numbers, touch a disk or send a message by itself. The runtime calls
`tick`, `receive` and `propose` with the node's own monotonic time in milliseconds, and sends
the messages they return. Storage, randomness and the state machine are ports
(`p18.ports.raft`).

What it adds to the classic algorithm, all from ADR 0001:
  * a no-op entry at the start of each term (section 4.3);
  * the vote rule that ignores a candidate while a leader was heard within the minimum
    election timeout (section 4.4), plus Pre-Vote, so a node that was cut off cannot raise the term
    and depose a healthy leader when it returns (not needed for safety, see the spike results);
  * a leader that stops claiming to be current when a majority has not acknowledged it for `stepdown_ms`, and gives up the role when that lasts
    `quorum_ms` (two timers: not being able to prove it is current is cheap and passes by itself, giving up the role is an election);
  * a freshness lease and the three regimes Fresh, Stale and Expired (section 4.5, DS-02).
"""
import hashlib
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"
FRESH, STALE, EXPIRED = "fresh", "stale", "expired"
SNAPSHOT_RETRY_HEARTBEATS = 1  # heartbeats to wait for the reply to a snapshot chunk before sending it again: about a round trip, so a chunk in flight is not sent twice
SNAPSHOT_REFUSED_HEARTBEATS = 10  # heartbeats to wait before sending a snapshot again to a follower that refused it; doubles with each refusal, up to 32 times this


@dataclass(frozen=True)
class Config:
    """Timers in milliseconds. Defaults are the proposals of DS-02, section 3."""

    heartbeat_ms: int = 100
    election_min_ms: int = 1000
    election_max_ms: int = 2000
    lease_ms: int = 300
    stepdown_ms: int = 300  # S: how old the acknowledgement of a majority may be for the leader to count as current (the freshness of a leader)
    stale_window_ms: int = 30000
    max_batch: int = 64
    snapshot_chunk: int = 256 * 1024  # octets of a snapshot in one InstallSnapshot (AR-01 4.2)
    # Q: how long a leader goes without the acknowledgement of a majority before it gives up the role. None: four fifths of election_min_ms (never below
    # stepdown_ms), the time after which the rest of the group may elect another leader, so that the old one has stopped claiming the role by then.
    quorum_timeout_ms: Optional[int] = None

    @property
    def quorum_ms(self) -> int:
        if self.quorum_timeout_ms is not None:
            return self.quorum_timeout_ms
        return max(self.stepdown_ms, self.election_min_ms * 4 // 5)

    def problems(self) -> list:
        """What makes the configuration impossible to run: a node with any of these does not start. They are the shapes that break the protocol
        itself (a lease that outlives the wait for an election, a leader that keeps the role after the others may elect another, a timer of zero),
        not a matter of how well it performs."""
        found = []
        for name in ("heartbeat_ms", "election_min_ms", "election_max_ms", "lease_ms", "stepdown_ms", "stale_window_ms", "max_batch", "snapshot_chunk"):
            if not isinstance(getattr(self, name), int) or getattr(self, name) < 1:
                found.append("%s must be a whole number above zero" % name)
        if self.quorum_timeout_ms is not None and (not isinstance(self.quorum_timeout_ms, int) or self.quorum_timeout_ms < 1):
            found.append("quorum_timeout_ms must be a whole number above zero, or none")
        if found:
            return found
        if self.election_max_ms < self.election_min_ms:
            found.append("election_max_ms (%d) is below election_min_ms (%d)" % (self.election_max_ms, self.election_min_ms))
        if self.stepdown_ms + self.lease_ms >= self.election_min_ms:
            # A follower that can reach only a deposed leader keeps answering as current for a lease after the leader stops hearing a majority, which takes
            # stepdown_ms; another leader can be elected after election_min_ms. If the two add up to more, both can serve as current at once (DS-02 3, constraint 1).
            found.append("stepdown_ms + lease_ms (%d) must be below election_min_ms (%d)" % (self.stepdown_ms + self.lease_ms, self.election_min_ms))
        if self.quorum_ms < self.stepdown_ms:
            found.append("quorum_timeout_ms (%d) must not be below stepdown_ms (%d): the leader would give up the role before it stops counting as current" % (self.quorum_ms, self.stepdown_ms))
        if self.quorum_ms >= self.election_min_ms:
            found.append("quorum_timeout_ms (%d) must be below election_min_ms (%d): a leader cut off from the group would still claim the role when another is elected" % (self.quorum_ms, self.election_min_ms))
        return found

    def advice(self, margin_ms: int = 200) -> list:
        """The constraints of DS-02 section 3 that this configuration does not meet but can run with, for the node to report. ``margin_ms`` is the
        allowance for message delay and clock drift (mu)."""
        found = []
        if self.stepdown_ms + self.lease_ms + margin_ms >= self.election_min_ms:
            found.append("stepdown_ms + lease_ms + %d ms of margin (%d) is not below election_min_ms (%d): the lease has no room for message delay" % (margin_ms, self.stepdown_ms + self.lease_ms + margin_ms, self.election_min_ms))
        if self.lease_ms < 2 * self.heartbeat_ms:
            found.append("lease_ms (%d) is below twice heartbeat_ms (%d): one lost heartbeat makes a node flap between fresh and stale" % (self.lease_ms, self.heartbeat_ms))
        if self.stale_window_ms < 3 * self.election_max_ms:
            found.append("stale_window_ms (%d) is below three times election_max_ms (%d): a normal election can expire a node" % (self.stale_window_ms, self.election_max_ms))
        return found


@dataclass(frozen=True)
class Entry:
    term: int
    # The operation as a canonical JSON object, written by the node and never read by Raft
    # (DS-03 4.4). None is the no-op entry of a new leader.
    command: Optional[bytes]


@dataclass(frozen=True)
class Restored:
    """What a node had saved before it stopped, read back by the recovery of DS-03 6.5.

    The default is a new node. ``applied`` is the index up to which the state machine
    already holds the entries, from a snapshot and the commit hint: those entries were
    committed before the stop, and they are not applied again.
    """

    term: int = 0
    voted_for: Optional[str] = None
    log: Tuple[Entry, ...] = ()
    applied: int = 0
    # The log read back starts after ``base``: entries 1 to ``base`` were compacted away (DS-03 6.4), and ``log[0]`` is entry ``base + 1``.
    # ``base_term`` is the term of entry ``base`` when the recovery knows it (a snapshot at ``base`` says it), else None.
    base: int = 0
    base_term: Optional[int] = None


@dataclass(frozen=True)
class PreVote:
    term: int  # the term the sender would use
    candidate: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True)
class PreVoteReply:
    term: int  # the sender's own term
    for_term: int
    granted: bool


@dataclass(frozen=True)
class RequestVote:
    term: int
    candidate: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True)
class VoteReply:
    term: int
    granted: bool


@dataclass(frozen=True)
class AppendEntries:
    term: int
    leader: str
    prev_index: int
    prev_term: int
    entries: Tuple[Entry, ...]
    commit: int
    # The leader can prove that it is current: it committed an entry of its own term (so `commit` is exact) and a majority acknowledged it within
    # stepdown_ms. A follower is fresh only on such a heartbeat, so a leader that lost its majority stops extending leases after stepdown_ms, as soon
    # as it stops counting as current, and not only when it gives up the role (quorum_ms).
    ready: bool
    sent_at: float  # the leader's own time, echoed back so it can date the acknowledgement


@dataclass(frozen=True)
class InstallSnapshot:
    term: int
    leader: str
    index: int  # the last entry the snapshot includes
    snap_term: int  # the term of that entry
    total: int  # size of the whole snapshot in octets
    sha256: str  # of the whole snapshot, lowercase hexadecimal
    offset: int
    data: bytes  # this chunk
    done: bool


@dataclass(frozen=True)
class SnapshotReply:
    term: int
    index: int
    next_offset: int  # where the leader should go on, the octets the follower holds in order
    ok: bool


@dataclass(frozen=True)
class AppendReply:
    term: int
    success: bool
    match_index: int
    sent_at: float
    hint: int  # on failure: where the leader should retry


Send = Tuple[str, object]


class RaftNode:
    def __init__(self, node_id, peers, config, storage, rand, apply, restored=Restored(), snapshots=None, joining=False):
        """``joining``: the node was created empty in a group that already existed (a replacement for a node whose disk was lost, or a node that
        started again with a blank memory). It may have promised votes and acknowledged entries that it no longer remembers, so it neither votes
        nor stands for election until a leader has brought it up to date; see ``_finish_joining``.

        ``snapshots`` serves and installs snapshots (DS-03 6.4): ``latest()`` gives ``(index, term, data)`` of the newest one the node holds or
        None, and ``install(index, term, data)`` verifies a snapshot received from the leader, replaces the state with it and returns whether it did.
        Without it the node never compacts and cannot catch up past the log of its leader."""
        assert restored.base <= restored.applied <= restored.base + len(restored.log), "applied entries must be in the log or in the snapshot"
        self.id = node_id
        self.peers = tuple(sorted(peers))
        self.cfg = config
        self.storage = storage
        self.rand = rand
        self.apply = apply
        self.term, self.voted_for = restored.term, restored.voted_for
        self.snapshots = snapshots
        self.joining = joining
        self.base = restored.base  # entries 1 to base are not in ``log``: a snapshot holds their effect
        self.base_term = restored.base_term if restored.base else 0  # the term of entry ``base``, None if not known (then ``log`` is not empty)
        assert restored.base == 0 or restored.log or restored.base_term is not None, "a log with nothing in it needs the term of its base"
        self.log: List[Entry] = list(restored.log)
        self.snap_out: Dict[str, dict] = {}  # leader side: the snapshot being sent to each peer and how far it got
        self._snapshot_sha: Optional[tuple] = None  # (index, SHA-256 in hexadecimal) of the snapshot being sent
        self.snap_in: Optional[dict] = None  # follower side: the snapshot being received
        self.quorum = (len(self.peers) + 1) // 2 + 1

        self.role = FOLLOWER
        self.leader_id: Optional[str] = None
        self.commit_index = restored.applied
        self.last_applied = restored.applied

        self.election_deadline: Optional[float] = None
        self.last_leader_contact: Optional[float] = None
        self.prevote_term: Optional[int] = None
        self.prevotes: set = set()
        self.votes: set = set()

        # Freshness (follower side).
        self.lease_until = -1.0
        self.announced_commit = 0
        self.leader_ready = False
        self.last_current: Optional[float] = None

        # Leader state.
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}
        self.ack_sent_at: Dict[str, float] = {}
        self.next_heartbeat = 0.0
        self.term_start_index = 0

    # ------------------------------------------------------------------ helpers

    def entries_after(self, index: int) -> list:
        """The entries that follow entry ``index``, in order. The list starts at entry ``base + 1`` once the log has been compacted, so a caller
        that slices ``log`` by an index of its own has to subtract ``base``: it asks here instead."""
        return self.log[max(0, index - self.base):]

    def _last_index(self):
        return self.base + len(self.log)

    def last_index(self):
        """The index of the last entry in the log, for the status view."""
        return self._last_index()

    def _entry(self, index):
        return self.log[index - self.base - 1]

    def _term_at(self, index):
        """The term of an entry, 0 before the first. None for ``base`` when it is not known; the entries before ``base`` are not held."""
        if index == 0:
            return 0
        if index == self.base:
            return self.base_term
        assert index > self.base, "entry %d was compacted" % index
        return self.log[index - self.base - 1].term

    def compact(self, upto):
        """Drop the entries up to ``upto`` from memory, once a snapshot holds their effect. Only applied entries go (DS-03 6.4)."""
        upto = min(upto, self.last_applied)
        if upto <= self.base:
            return
        self.base_term = self._term_at(upto)
        del self.log[:upto - self.base]
        self.base = upto

    def _reset_election(self, now):
        self.election_deadline = now + self.rand(self.cfg.election_min_ms, self.cfg.election_max_ms)

    def _heard_leader(self, now):
        if self.role == LEADER:
            return True
        return self.last_leader_contact is not None and now - self.last_leader_contact < self.cfg.election_min_ms

    def _log_ok(self, last_term, last_index):
        mine = self._term_at(self._last_index())
        return last_term > mine or (last_term == mine and last_index >= self._last_index())

    def _become_follower(self, term):
        if term > self.term:
            self.term = term
            self.voted_for = None
            self.storage.save_hard_state(self.term, self.voted_for)
        self.role = FOLLOWER
        self.leader_id = None
        self.prevote_term = None

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            self.apply(self.last_applied, self._entry(self.last_applied))

    # ------------------------------------------------------------------ freshness

    def _majority_acked(self, now, window):
        """True if a majority (this node counts) acknowledged a message sent within the last ``window`` ms."""
        recent = sum(1 for p in self.peers if self.ack_sent_at.get(p, -1e18) >= now - window)
        return recent + 1 >= self.quorum

    def is_fresh(self, now):
        """True if this node can prove it is current (DS-02, section 4.4)."""
        if self.role == LEADER:
            # A leader serves reads only after it committed an entry of its own term, so its
            # state includes everything committed before, and only while a majority follows it.
            return self.commit_index >= self.term_start_index and self._majority_acked(now, self.cfg.stepdown_ms)
        return self.lease_until > now and self.leader_ready and self.last_applied >= self.announced_commit

    def regime(self, now):
        if self.is_fresh(now):
            return FRESH
        if self.last_current is not None and now - self.last_current <= self.cfg.stale_window_ms:
            return STALE
        return EXPIRED

    # ------------------------------------------------------------------ events

    def tick(self, now) -> List[Send]:
        out: List[Send] = []
        if self.election_deadline is None:
            self._reset_election(now)
        if self.role == LEADER:
            if not self._majority_acked(now, self.cfg.quorum_ms):
                # Not for the short window of the freshness: a pause of the loop of a few hundred ms (a large zone, a snapshot, the disk) leaves the leader
                # not current for a moment, which passes by itself, and used to cost an election and seconds without a leader.
                self.role = FOLLOWER
                self.leader_id = None
                self.last_leader_contact = None
                self._reset_election(now)
            else:
                if now >= self.next_heartbeat:
                    out += self._broadcast(now)
                # A chunk whose reply is late is sent again at the tick it falls due, not at the next heartbeat: the wait for a lost chunk is the wait
                # for its reply, and not that plus up to a heartbeat.
                out += [m for m in (self._snapshot_message(peer, now) for peer in list(self.snap_out)) if m is not None]
        elif now >= self.election_deadline:
            if self.joining:
                self._reset_election(now)  # it does not stand: its log may lack entries a majority acknowledged
            else:
                out += self._start_prevote(now)
        if self.role == FOLLOWER and self.leader_id is not None and not self._heard_leader(now):
            # Nothing from it for the minimum election timeout, after which the rest of the group may elect another (ADR 0001, 4.4). The node no longer
            # knows who leads, and says so (``no_leader``, DS-02 5.2) instead of sending its clients to a node that may be gone until its own election starts.
            self.leader_id = None
        if self.is_fresh(now):
            self.last_current = now
            if self.joining:
                self._finish_joining()
        return out

    def propose(self, now, command) -> Tuple[Optional[int], List[Send]]:
        """Append a command if this node is the leader. Returns (index, messages)."""
        return self.propose_many(now, [command])

    def propose_many(self, now, commands) -> Tuple[Optional[int], List[Send]]:
        """Append several commands in one write of the log and send one message to each peer (group commit): the cost of the write to disk and of
        the frames is paid once for all of them, not once for each. Returns (index of the first, messages); None if this node is not the leader."""
        if self.role != LEADER or not commands:
            return None, []
        first = self._last_index() + 1
        self._append([Entry(self.term, command) for command in commands])
        out = [m for m in (self._append_message(p, now) for p in self.peers) if m is not None]
        self._advance_commit()
        return first, out

    def receive(self, now, src, msg) -> List[Send]:
        if isinstance(msg, AppendEntries):
            return self._on_append(now, src, msg)
        if isinstance(msg, AppendReply):
            return self._on_append_reply(now, src, msg)
        if isinstance(msg, InstallSnapshot):
            return self._on_install_snapshot(now, src, msg)
        if isinstance(msg, SnapshotReply):
            return self._on_snapshot_reply(now, src, msg)
        if isinstance(msg, PreVote):
            return self._on_prevote(now, src, msg)
        if isinstance(msg, PreVoteReply):
            return self._on_prevote_reply(now, src, msg)
        if isinstance(msg, RequestVote):
            return self._on_request_vote(now, src, msg)
        if isinstance(msg, VoteReply):
            return self._on_vote_reply(now, src, msg)
        return []

    # ------------------------------------------------------------------ elections

    def _start_prevote(self, now):
        self.prevote_term = self.term + 1
        self.prevotes = {self.id}
        self._reset_election(now)
        if len(self.prevotes) >= self.quorum:
            return self._start_election(now)
        msg = PreVote(self.prevote_term, self.id, self._last_index(), self._term_at(self._last_index()))
        return [(p, msg) for p in self.peers]

    def _finish_joining(self):
        """A joining node that is fresh holds every entry the leader had committed, and has applied them. From here its log is as good as any
        other, but it may still have promised, before it lost its memory, a vote in the term it now sees. It takes that vote to be for the
        leader it follows, so it cannot give the same term to a second candidate (a request delayed in the network would do it). In the
        next term it votes as any node does. The caller makes the end of the joining durable once this has been written."""
        self.joining = False
        if self.voted_for is None and self.leader_id is not None:
            self.voted_for = self.leader_id
            self.storage.save_hard_state(self.term, self.voted_for)

    def _on_prevote(self, now, src, m):
        if self.joining or self._heard_leader(now):
            return []
        granted = m.term > self.term and self._log_ok(m.last_log_term, m.last_log_index)
        return [(src, PreVoteReply(self.term, m.term, granted))]

    def _on_prevote_reply(self, now, src, m):
        if m.term > self.term:
            self._become_follower(m.term)
            return []
        if self.role == LEADER or self.prevote_term is None or m.for_term != self.prevote_term:
            return []
        if m.granted:
            self.prevotes.add(src)
            if len(self.prevotes) >= self.quorum:
                return self._start_election(now)
        return []

    def _start_election(self, now):
        self.prevote_term = None
        self.term += 1
        self.voted_for = self.id
        self.storage.save_hard_state(self.term, self.voted_for)
        self.role = CANDIDATE
        self.leader_id = None
        self.votes = {self.id}
        self._reset_election(now)
        if len(self.votes) >= self.quorum:
            return self._become_leader(now)
        msg = RequestVote(self.term, self.id, self._last_index(), self._term_at(self._last_index()))
        return [(p, msg) for p in self.peers]

    def _on_request_vote(self, now, src, m):
        if self.joining:
            return []  # it may have voted in this term before it lost its memory: it gives no vote until it is up to date
        if self._heard_leader(now):
            return []  # ADR 0001, section 4.4: a healthy leader is not deposed by a vote request
        if m.term < self.term:
            return [(src, VoteReply(self.term, False))]
        if m.term > self.term:
            self._become_follower(m.term)
        granted = self.voted_for in (None, m.candidate) and self._log_ok(m.last_log_term, m.last_log_index)
        if granted:
            self.voted_for = m.candidate
            self.storage.save_hard_state(self.term, self.voted_for)  # durable before the reply
            self._reset_election(now)
        return [(src, VoteReply(self.term, granted))]

    def _on_vote_reply(self, now, src, m):
        if m.term > self.term:
            self._become_follower(m.term)
            return []
        if self.role == CANDIDATE and m.term == self.term and m.granted:
            self.votes.add(src)
            if len(self.votes) >= self.quorum:
                return self._become_leader(now)
        return []

    def _become_leader(self, now):
        self.role = LEADER
        self.leader_id = self.id
        self.next_index = {p: self._last_index() + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.ack_sent_at = {p: now for p in self.peers}
        self.term_start_index = self._append([Entry(self.term, None)])
        self._advance_commit()
        return self._broadcast(now)

    # ------------------------------------------------------------------ replication

    def _append(self, entries):
        first = self._last_index() + 1
        self.log.extend(entries)
        self.storage.replace_log_suffix(first, entries)  # durable before anything is sent
        return self._last_index()

    def _append_message(self, peer, now):
        """What to send a peer: the entries after its ``next_index``, or the snapshot if the leader no longer holds the entry it needs.
        None if neither can be sent."""
        prev = self.next_index[peer] - 1
        if prev == self.base and self.base_term is None and self.snapshots is not None:
            latest = self.snapshots.latest()
            if latest is not None and latest[0] == self.base:
                self.base_term = latest[1]  # the term of the entry the snapshot ends with: a node restarted from disk learns it here
        if prev < self.base or (prev == self.base and self.base_term is None):
            return self._snapshot_message(peer, now)
        self.snap_out.pop(peer, None)
        entries = tuple(self.log[prev - self.base:prev - self.base + self.cfg.max_batch])
        ready = self.is_fresh(now)
        return peer, AppendEntries(self.term, self.id, prev, self._term_at(prev), entries,
                                   self.commit_index, ready, now)

    def _broadcast(self, now):
        self.next_heartbeat = now + self.cfg.heartbeat_ms
        return [m for m in (self._append_message(p, now) for p in self.peers) if m is not None]

    # ------------------------------------------------------------------ snapshots (DS-03 6.4)

    def _snapshot_message(self, peer, now):
        latest = self.snapshots.latest() if self.snapshots is not None else None
        if latest is None or latest[0] < self.base:
            return None  # nothing to send: the peer waits (a leader compacts only after it holds a snapshot, so this does not happen)
        index, term, data = latest
        sending = self.snap_out.get(peer)
        if sending is None or sending["index"] != index:
            if self._snapshot_sha is None or self._snapshot_sha[0] != index:
                self._snapshot_sha = (index, hashlib.sha256(data).hexdigest())  # once for all the followers, not once for each
            sending = self.snap_out[peer] = {"index": index, "term": term, "data": data, "offset": 0, "sha": self._snapshot_sha[1],
                                             "sent_offset": None, "sent_at": 0.0, "refused": 0, "retry_at": 0.0}
        if now < sending["retry_at"]:
            return None  # it refused the last one: not again at once (see ``_on_snapshot_reply``)
        offset = sending["offset"]
        if sending["sent_offset"] == offset and now - sending["sent_at"] < SNAPSHOT_RETRY_HEARTBEATS * self.cfg.heartbeat_ms:
            # The chunk is on its way and its reply has not come. Every heartbeat used to send it again, and every copy started a chain of replies and
            # chunks of its own: a snapshot of 64 chunks took 430 frames. A chunk is sent again only when the reply is late enough to be lost.
            return None
        sending["sent_offset"], sending["sent_at"] = offset, now
        chunk = data[offset:offset + self.cfg.snapshot_chunk]
        return peer, InstallSnapshot(self.term, self.id, index, term, len(data), sending["sha"], offset, chunk, offset + len(chunk) >= len(data))

    def _on_snapshot_reply(self, now, src, m):
        if m.term > self.term:
            self._become_follower(m.term)
            return []
        sending = self.snap_out.get(src)
        if self.role != LEADER or m.term < self.term or sending is None or sending["index"] != m.index:
            return []
        sending["sent_offset"] = None  # an answer came: the next chunk may go at once
        if not m.ok:
            # The follower refused what it got (it did not verify, or it could not install it). The same snapshot sent at once would be refused at once,
            # and each refusal would bring the next copy at the speed of the network, for ever: it starts again after a wait that doubles with each refusal.
            sending["offset"] = 0
            sending["refused"] += 1
            wait = SNAPSHOT_REFUSED_HEARTBEATS * self.cfg.heartbeat_ms * 2 ** min(sending["refused"] - 1, 5)
            sending["retry_at"] = now + wait
            return []
        sending["refused"] = 0
        sending["offset"] = min(m.next_offset, len(sending["data"]))
        if m.ok and sending["offset"] >= len(sending["data"]):  # all of it arrived and was installed
            self.match_index[src] = max(self.match_index[src], m.index)
            self.next_index[src] = max(self.next_index[src], m.index + 1)
            del self.snap_out[src]
        reply = self._append_message(src, now)
        return [reply] if reply is not None else []

    def _on_install_snapshot(self, now, src, m):
        if m.term < self.term:
            return [(src, SnapshotReply(self.term, m.index, 0, False))]
        if m.term > self.term or self.role != FOLLOWER:
            self._become_follower(m.term)
        self.leader_id = m.leader
        self.last_leader_contact = now
        self._reset_election(now)
        self.prevote_term = None
        # A log that already holds the entry the snapshot ends with, in the same term, holds everything before it (log matching): the entries
        # up to it are committed, and the node applies them from its own log. Nothing to install.
        if m.index <= self.last_applied or (m.index > self.base and m.index <= self._last_index() and self._term_at(m.index) == m.snap_term):
            self.snap_in = None
            if m.index > self.commit_index:
                self.commit_index = m.index
                self._apply_committed()
            return [(src, SnapshotReply(self.term, m.index, m.total, True))]
        incoming = self.snap_in
        if incoming is None or incoming["index"] != m.index or incoming["sha"] != m.sha256:
            if m.offset != 0:
                return [(src, SnapshotReply(self.term, m.index, 0, True))]  # a chunk of one I do not hold: from the start
            incoming = self.snap_in = {"index": m.index, "sha": m.sha256, "total": m.total, "buffer": bytearray()}
        if m.offset != len(incoming["buffer"]):
            return [(src, SnapshotReply(self.term, m.index, len(incoming["buffer"]), True))]  # not the chunk I wait for: say where I am
        incoming["buffer"] += m.data
        if not m.done:
            return [(src, SnapshotReply(self.term, m.index, len(incoming["buffer"]), True))]
        data, self.snap_in = bytes(incoming["buffer"]), None
        if len(data) != incoming["total"] or hashlib.sha256(data).hexdigest() != incoming["sha"]:
            return [(src, SnapshotReply(self.term, m.index, 0, False))]
        if self.snapshots is None or not self.snapshots.install(m.index, m.snap_term, data):
            return [(src, SnapshotReply(self.term, m.index, 0, False))]
        self.log = []  # the snapshot replaces the log: what the node had is behind it or does not agree with it
        self.base, self.base_term = m.index, m.snap_term
        self.commit_index = self.last_applied = m.index
        self.announced_commit = max(self.announced_commit, m.index)
        return [(src, SnapshotReply(self.term, m.index, m.total, True))]

    def _on_append(self, now, src, m):
        if m.term < self.term:
            return [(src, AppendReply(self.term, False, 0, m.sent_at, 0))]
        if m.term > self.term or self.role != FOLLOWER:
            self._become_follower(m.term)
        self.leader_id = m.leader
        self.last_leader_contact = now
        self._reset_election(now)
        self.prevote_term = None

        last = self._last_index()
        if m.prev_index > last:
            return [(src, AppendReply(self.term, False, 0, m.sent_at, last + 1))]
        # Below ``base`` the entries are committed and compacted: they agree with the leader's, so there is nothing to check (log matching).
        known = self._term_at(m.prev_index) if m.prev_index >= self.base else None
        if m.prev_index > 0 and known is not None and known != m.prev_term:
            first = m.prev_index
            conflict = known
            while first > self.base + 1 and self._term_at(first - 1) == conflict:
                first -= 1
            return [(src, AppendReply(self.term, False, 0, m.sent_at, first))]

        for k, entry in enumerate(m.entries):
            index = m.prev_index + 1 + k
            if index <= self.base:
                continue  # compacted, so committed and the same
            if index <= self._last_index():
                if self._term_at(index) == entry.term:
                    continue
                assert index > self.commit_index, "a committed entry would be overwritten"
                del self.log[index - self.base - 1:]
            self._append(list(m.entries[k:]))
            break

        verified = m.prev_index + len(m.entries)
        self.announced_commit = max(self.announced_commit, m.commit)
        self.leader_ready = m.ready
        self.lease_until = max(self.lease_until, now + self.cfg.lease_ms)
        new_commit = min(m.commit, verified)
        if new_commit > self.commit_index:
            self.commit_index = new_commit
            self._apply_committed()
        return [(src, AppendReply(self.term, True, verified, m.sent_at, 0))]

    def _on_append_reply(self, now, src, m):
        if m.term > self.term:
            self._become_follower(m.term)
            return []
        if self.role != LEADER or m.term < self.term:
            return []
        self.ack_sent_at[src] = max(self.ack_sent_at.get(src, -1e18), m.sent_at)
        if m.success:
            self.match_index[src] = max(self.match_index[src], m.match_index)
            self.next_index[src] = max(self.next_index[src], self.match_index[src] + 1)
            self._advance_commit()
            if self.next_index[src] <= self._last_index():
                more = self._append_message(src, now)
                return [more] if more is not None else []
            return []
        self.next_index[src] = max(1, min(m.hint, self.next_index[src] - 1))
        retry = self._append_message(src, now)
        return [retry] if retry is not None else []

    def _advance_commit(self):
        for index in range(self._last_index(), self.commit_index, -1):
            if self._entry(index).term != self.term:
                break  # only entries of the current term are counted (Raft, section 5.4.2)
            replicas = 1 + sum(1 for p in self.peers if self.match_index.get(p, 0) >= index)
            if replicas >= self.quorum:
                self.commit_index = index
                self._apply_committed()
                break
