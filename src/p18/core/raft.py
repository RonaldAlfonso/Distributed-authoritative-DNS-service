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
  * a leader that steps down when a majority has not acknowledged it for `stepdown_ms`;
  * a freshness lease and the three regimes Fresh, Stale and Expired (section 4.5, DS-02).
"""
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"
FRESH, STALE, EXPIRED = "fresh", "stale", "expired"


@dataclass(frozen=True)
class Config:
    """Timers in milliseconds. Defaults are the proposals of DS-02, section 3."""

    heartbeat_ms: int = 100
    election_min_ms: int = 1000
    election_max_ms: int = 2000
    lease_ms: int = 300
    stepdown_ms: int = 300
    stale_window_ms: int = 30000
    max_batch: int = 64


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
    ready: bool  # the leader has committed an entry of its own term, so `commit` is exact
    sent_at: float  # the leader's own time, echoed back so it can date the acknowledgement


@dataclass(frozen=True)
class AppendReply:
    term: int
    success: bool
    match_index: int
    sent_at: float
    hint: int  # on failure: where the leader should retry


Send = Tuple[str, object]


class RaftNode:
    def __init__(self, node_id, peers, config, storage, rand, apply, restored=Restored()):
        assert 0 <= restored.applied <= len(restored.log), "applied entries must be in the log"
        self.id = node_id
        self.peers = tuple(sorted(peers))
        self.cfg = config
        self.storage = storage
        self.rand = rand
        self.apply = apply
        self.term, self.voted_for = restored.term, restored.voted_for
        self.log: List[Entry] = list(restored.log)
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

    def _last_index(self):
        return len(self.log)

    def last_index(self):
        """The index of the last entry in the log, for the status view."""
        return self._last_index()

    def _term_at(self, index):
        return self.log[index - 1].term if index > 0 else 0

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
            self.apply(self.last_applied, self.log[self.last_applied - 1])

    # ------------------------------------------------------------------ freshness

    def _majority_acked(self, now):
        recent = sum(1 for p in self.peers if self.ack_sent_at.get(p, -1e18) >= now - self.cfg.stepdown_ms)
        return recent + 1 >= self.quorum

    def is_fresh(self, now):
        """True if this node can prove it is current (DS-02, section 4.4)."""
        if self.role == LEADER:
            # A leader serves reads only after it committed an entry of its own term, so its
            # state includes everything committed before, and only while a majority follows it.
            return self.commit_index >= self.term_start_index and self._majority_acked(now)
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
            if not self._majority_acked(now):
                self.role = FOLLOWER
                self.leader_id = None
                self.last_leader_contact = None
                self._reset_election(now)
            elif now >= self.next_heartbeat:
                out += self._broadcast(now)
        elif now >= self.election_deadline:
            out += self._start_prevote(now)
        if self.is_fresh(now):
            self.last_current = now
        return out

    def propose(self, now, command) -> Tuple[Optional[int], List[Send]]:
        """Append a command if this node is the leader. Returns (index, messages)."""
        if self.role != LEADER:
            return None, []
        index = self._append([Entry(self.term, command)])
        out = [self._append_message(p, now) for p in self.peers]
        self._advance_commit()
        return index, out

    def receive(self, now, src, msg) -> List[Send]:
        if isinstance(msg, AppendEntries):
            return self._on_append(now, src, msg)
        if isinstance(msg, AppendReply):
            return self._on_append_reply(now, src, msg)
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

    def _on_prevote(self, now, src, m):
        if self._heard_leader(now):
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
        prev = self.next_index[peer] - 1
        entries = tuple(self.log[prev:prev + self.cfg.max_batch])
        ready = self.commit_index >= self.term_start_index
        return peer, AppendEntries(self.term, self.id, prev, self._term_at(prev), entries,
                                   self.commit_index, ready, now)

    def _broadcast(self, now):
        self.next_heartbeat = now + self.cfg.heartbeat_ms
        return [self._append_message(p, now) for p in self.peers]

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
        if m.prev_index > 0 and self._term_at(m.prev_index) != m.prev_term:
            first = m.prev_index
            conflict = self._term_at(first)
            while first > 1 and self._term_at(first - 1) == conflict:
                first -= 1
            return [(src, AppendReply(self.term, False, 0, m.sent_at, first))]

        for k, entry in enumerate(m.entries):
            index = m.prev_index + 1 + k
            if index <= self._last_index():
                if self._term_at(index) == entry.term:
                    continue
                assert index > self.commit_index, "a committed entry would be overwritten"
                del self.log[index - 1:]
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
                return [self._append_message(src, now)]
            return []
        self.next_index[src] = max(1, min(m.hint, self.next_index[src] - 1))
        return [self._append_message(src, now)]

    def _advance_commit(self):
        for index in range(self._last_index(), self.commit_index, -1):
            if self.log[index - 1].term != self.term:
                break  # only entries of the current term are counted (Raft, section 5.4.2)
            replicas = 1 + sum(1 for p in self.peers if self.match_index.get(p, 0) >= index)
            if replicas >= self.quorum:
                self.commit_index = index
                self._apply_committed()
                break
