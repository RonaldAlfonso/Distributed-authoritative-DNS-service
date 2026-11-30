"""Compaction and InstallSnapshot in the replicated log (DS-03 6.4), with the nodes driven by hand: a leader whose log starts late, a follower
that needs what it no longer holds, chunks that are lost, repeated or out of order, and a snapshot that does not verify."""
import hashlib
import unittest

from p18.core import raft
from p18.core.raft import Entry, FOLLOWER, LEADER, RaftNode, Restored

CFG = raft.Config(heartbeat_ms=10, election_min_ms=100, election_max_ms=200, lease_ms=30, stepdown_ms=30, snapshot_chunk=8)


class Storage:
    """What a node stores, kept in memory: only what these tests look at."""

    def __init__(self):
        self.term, self.vote, self.log = 0, None, []

    def save_hard_state(self, term, voted_for):
        self.term, self.vote = term, voted_for

    def replace_log_suffix(self, from_index, entries):
        del self.log[from_index - 1:]
        self.log.extend(entries)


class Snapshots:
    """The port of a node: the newest snapshot it holds, and what installing one does."""

    def __init__(self, held=None, accept=True):
        self.held, self.accept, self.installed = held, accept, []

    def latest(self):
        return self.held

    def install(self, index, term, data):
        self.installed.append((index, term, data))
        if self.accept:
            self.held = (index, term, data)
        return self.accept


def entry(term=1, tag=b"x"):
    return Entry(term, tag)


def leader_with(base, count, snapshot, term=1):
    """A leader whose log holds ``count`` entries after ``base``, with a snapshot at ``snapshot`` (a ``(index, term, bytes)``)."""
    store = Storage()
    log = tuple(entry(term, b"e%d" % (base + 1 + i)) for i in range(count))
    node = RaftNode("L", ("F",), CFG, store, lambda lo, hi: lo, lambda i, e: None, Restored(term, None, log, base + count, base, term if not log else None),
                    snapshots=Snapshots(snapshot))
    node.role, node.leader_id, node.term = LEADER, "L", term
    node.next_index, node.match_index, node.ack_sent_at, node.term_start_index = {"F": 1}, {"F": 0}, {"F": 0.0}, 0
    return node, store


def follower(log=(), applied=0, accept=True):
    store, applied_log = Storage(), []
    node = RaftNode("F", ("L",), CFG, store, lambda lo, hi: lo, lambda i, e: applied_log.append(i), Restored(1, None, tuple(log), applied), snapshots=Snapshots(None, accept))
    return node, store, applied_log


def exchange(leader, node, first, now=0.0, limit=50, drop=lambda step, message: False):
    """Pass messages between the two until nothing is left to send. Returns the messages the leader sent."""
    sent, queue, step = [], [first], 0
    while queue and step < limit:
        step += 1
        src, dst, message = queue.pop(0)
        sent.append(message)
        if drop(step, message):
            continue
        receiver = node if dst == "F" else leader
        for target, reply in receiver.receive(now, src, message):
            queue.append((receiver.id, target, reply))
    return sent


class CompactTest(unittest.TestCase):
    def make(self):
        node = RaftNode("L", ("F",), CFG, Storage(), lambda lo, hi: lo, lambda i, e: None, Restored(1, None, tuple(entry(1 if i < 6 else 2) for i in range(10)), 8))
        return node

    def test_only_applied_entries_are_dropped_and_the_term_of_the_last_one_is_kept(self):
        node = self.make()
        node.compact(20)  # asked for more than is applied: it stops at the applied entry
        self.assertEqual((node.base, node.base_term, len(node.log), node._last_index()), (8, 2, 2, 10))
        node.compact(4)  # already past it: nothing
        self.assertEqual(node.base, 8)

    def test_the_log_is_read_by_absolute_index_after_a_compaction(self):
        node = self.make()
        node.compact(5)
        self.assertEqual((node.base, node.base_term, node._term_at(5), node._term_at(6), node._term_at(7), node._last_index()), (5, 1, 1, 1, 2, 10))
        with self.assertRaises(AssertionError):
            node._term_at(3)

    def test_an_election_after_everything_was_compacted_uses_the_term_of_the_snapshot(self):
        node = RaftNode("F", ("L",), CFG, Storage(), lambda lo, hi: lo, lambda i, e: None, Restored(3, None, (), 7, 7, 2))
        self.assertEqual((node._last_index(), node._term_at(7)), (7, 2))
        self.assertTrue(node._log_ok(2, 7))
        self.assertFalse(node._log_ok(2, 6))

    def test_a_log_with_nothing_and_no_term_for_its_base_is_refused(self):
        with self.assertRaises(AssertionError):
            RaftNode("F", ("L",), CFG, Storage(), lambda lo, hi: lo, lambda i, e: None, Restored(1, None, (), 7, 7, None))


class AppendAfterCompactionTest(unittest.TestCase):
    def test_a_follower_with_a_compacted_log_takes_entries_and_skips_the_ones_it_has_dropped(self):
        node, store, applied = follower([entry() for _ in range(6)], applied=6)
        node.compact(4)
        message = raft.AppendEntries(1, "L", 2, 1, tuple(entry() for _ in range(6)), 8, True, 0.0)  # entries 3 to 8, of which 3 and 4 are dropped here
        reply = node.receive(0.0, "L", message)[0][1]
        self.assertEqual((reply.success, reply.match_index, node._last_index(), node.commit_index), (True, 8, 8, 8))
        self.assertEqual(applied[-2:], [7, 8])

    def test_a_conflict_is_searched_only_down_to_the_first_entry_held(self):
        node, store, _ = follower([entry(1)] * 4 + [entry(2)] * 4, applied=2)
        node.compact(2)
        reply = node.receive(0.0, "L", raft.AppendEntries(3, "L", 7, 3, (), 2, True, 0.0))[0][1]  # entry 7 has term 2 here, the leader says 3
        self.assertEqual((reply.success, reply.hint), (False, 5))  # entries 5 to 8 are term 2, the hint is where that run starts


class SendSnapshotTest(unittest.TestCase):
    DATA = (b"0123456789abcdefghij", )

    def test_a_follower_that_needs_a_dropped_entry_is_sent_the_snapshot_in_chunks(self):
        data = b"0123456789abcdefghij"
        node, _ = leader_with(base=10, count=5, snapshot=(10, 1, data))
        sent = node._append_message("F", 0.0)[1]
        self.assertIsInstance(sent, raft.InstallSnapshot)
        self.assertEqual((sent.index, sent.snap_term, sent.total, sent.offset, sent.data, sent.done, sent.sha256),
                         (10, 1, 20, 0, data[:8], False, hashlib.sha256(data).hexdigest()))

    def test_a_follower_that_needs_nothing_dropped_is_sent_entries(self):
        node, _ = leader_with(base=10, count=5, snapshot=(10, 1, b"s"))
        node.next_index["F"] = 12
        message = node._append_message("F", 0.0)[1]
        self.assertIsInstance(message, raft.AppendEntries)
        self.assertEqual((message.prev_index, message.prev_term, len(message.entries)), (11, 1, 4))

    def test_the_entry_right_after_the_base_needs_the_term_of_the_base(self):
        known, _ = leader_with(base=0, count=15, snapshot=(10, 1, b"s"))
        known.last_applied = 15
        known.compact(10)  # it dropped them itself and knows the term of entry 10
        known.next_index["F"] = 11
        self.assertIsInstance(known._append_message("F", 0.0)[1], raft.AppendEntries)
        lost = RaftNode("L", ("F",), CFG, Storage(), lambda lo, hi: lo, lambda i, e: None, Restored(1, None, (entry(),) * 3, 13, 10, None), snapshots=Snapshots((12, 1, b"s")))
        lost.role, lost.next_index = LEADER, {"F": 11}
        self.assertIsInstance(lost._append_message("F", 0.0)[1], raft.InstallSnapshot)  # restarted from disk: the term of entry 10 is not known
        lost.snapshots.held = (10, 4, b"s")  # a snapshot that ends at the base says it
        self.assertIsInstance(lost._append_message("F", 0.0)[1], raft.AppendEntries)
        self.assertEqual(lost.base_term, 4)

    def test_with_no_snapshot_to_send_nothing_is_sent(self):
        node, _ = leader_with(base=10, count=5, snapshot=None)
        self.assertIsNone(node._append_message("F", 0.0))
        self.assertEqual(node.propose(0.0, b"x")[1], [])  # and a proposal does not fail for it


class InstallTest(unittest.TestCase):
    DATA = b"0123456789abcdefghij"  # three chunks of 8, 8 and 4

    def pair(self, accept=True, follower_log=()):
        leader, _ = leader_with(base=10, count=5, snapshot=(10, 1, self.DATA))
        node, store, applied = follower(follower_log, accept=accept)
        return leader, node, store, applied

    def test_the_whole_snapshot_is_installed_and_the_leader_goes_on_with_entries(self):
        leader, node, store, _ = self.pair()
        sent = exchange(leader, node, ("L", "F", leader._append_message("F", 0.0)[1]))
        self.assertEqual([type(m).__name__ for m in sent], ["InstallSnapshot", "SnapshotReply", "InstallSnapshot", "SnapshotReply", "InstallSnapshot", "SnapshotReply", "AppendEntries", "AppendReply"])
        self.assertEqual(node.snapshots.installed, [(10, 1, self.DATA)])
        self.assertEqual((node.base, node.base_term, node.commit_index, node.last_applied, len(node.log), node._last_index()), (10, 1, 15, 15, 5, 15))  # then the five entries after it
        self.assertEqual((leader.match_index["F"], leader.next_index["F"], leader.snap_out), (15, 16, {}))

    def test_a_chunk_that_is_lost_is_sent_again_from_where_the_follower_is(self):
        leader, node, _, _ = self.pair()
        first = leader._append_message("F", 0.0)[1]
        replies = node.receive(0.0, "L", first)
        lost = leader.receive(0.0, "F", replies[0][1])  # the answer to the first chunk reaches the leader, which sends the second
        self.assertEqual(lost[0][1].offset, 8)
        # the second chunk never arrives. Within the wait for its reply (a heartbeat) the leader does not send it again: that made a chain of replies for every copy
        self.assertEqual(leader._broadcast(1.0), [])
        # when the reply is late enough to be lost, the current chunk is sent again, from the tick at which it falls due
        again = leader.tick(10.0)[0][1]
        self.assertEqual((again.offset, again.data), (8, self.DATA[8:16]))

    def test_a_chunk_whose_reply_is_awaited_is_not_sent_again_by_the_heartbeat(self):
        leader, node, _, _ = self.pair()
        first = leader._append_message("F", 0.0)[1]
        self.assertEqual(leader._broadcast(5.0), [], "the first chunk is on its way and its reply has not come")
        self.assertEqual(leader.tick(10.0)[0][1].offset, 0)  # a heartbeat later it is repeated

    def test_a_repeated_chunk_changes_nothing_and_one_that_skips_ahead_asks_for_the_right_one(self):
        leader, node, _, _ = self.pair()
        first = leader._append_message("F", 0.0)[1]
        node.receive(0.0, "L", first)
        again = node.receive(0.0, "L", first)[0][1]
        self.assertEqual((again.next_offset, again.ok), (8, True))
        ahead = raft.InstallSnapshot(1, "L", 10, 1, 20, first.sha256, 16, self.DATA[16:], True)
        reply = node.receive(0.0, "L", ahead)[0][1]
        self.assertEqual((reply.next_offset, reply.ok, node.snapshots.installed), (8, True, []))

    def test_a_chunk_of_a_snapshot_it_never_began_asks_for_the_start(self):
        leader, node, _, _ = self.pair()
        stray = raft.InstallSnapshot(1, "L", 10, 1, 20, hashlib.sha256(self.DATA).hexdigest(), 8, self.DATA[8:16], False)
        reply = node.receive(0.0, "L", stray)[0][1]
        self.assertEqual((reply.next_offset, reply.ok), (0, True))

    def test_bytes_that_do_not_hash_to_the_digest_are_refused_and_nothing_is_installed(self):
        leader, node, _, _ = self.pair()
        broken = b"0123456789abcdefghiX"
        digest = hashlib.sha256(self.DATA).hexdigest()
        replies = []
        for offset in (0, 8, 16):
            chunk = broken[offset:offset + 8]
            replies = node.receive(0.0, "L", raft.InstallSnapshot(1, "L", 10, 1, 20, digest, offset, chunk, offset + len(chunk) >= 20))
        self.assertEqual((replies[0][1].ok, replies[0][1].next_offset, node.snapshots.installed, node.base), (False, 0, [], 0))

    def test_a_snapshot_the_node_will_not_install_is_answered_not_ok_and_the_leader_starts_again(self):
        leader, node, _, _ = self.pair(accept=False)
        sent = exchange(leader, node, ("L", "F", leader._append_message("F", 0.0)[1]), limit=12)
        self.assertEqual((node.base, leader.snap_out["F"]["offset"] <= 8), (0, True))  # it keeps trying from the start, not forever in one exchange
        self.assertTrue(any(isinstance(m, raft.SnapshotReply) and not m.ok for m in sent))

    def test_a_refusal_is_not_answered_with_the_same_snapshot_at_once_and_the_wait_doubles(self):
        """A follower that cannot install a snapshot refuses it again every time it is sent: sent at once, each refusal brought the next copy at the speed of
        the network, for ever."""
        leader, node, _, _ = self.pair(accept=False)
        first = leader._append_message("F", 0.0)[1]
        refusal = raft.SnapshotReply(1, 10, 0, False)
        self.assertEqual(leader.receive(1.0, "F", refusal), [], "nothing goes back at once")
        self.assertEqual(leader.tick(50.0), [], "nor at the heartbeat")
        wait = raft.SNAPSHOT_REFUSED_HEARTBEATS * CFG.heartbeat_ms
        self.assertEqual(leader._append_message("F", 1.0 + wait - 1), None)
        again = leader._append_message("F", 1.0 + wait)
        self.assertIsNotNone(again, "after the wait it is sent again, from the start")
        self.assertEqual((again[1].index, again[1].offset), (first.index, 0))
        later = 1.0 + wait
        self.assertEqual(leader.receive(later, "F", refusal), [])
        self.assertIsNone(leader._append_message("F", later + 2 * wait - 1))
        self.assertIsNotNone(leader._append_message("F", later + 2 * wait))
        for k in range(10):  # the wait stops growing
            leader.receive(later, "F", refusal)
        self.assertEqual(leader.snap_out["F"]["retry_at"] - later, 32 * wait)

    def test_a_snapshot_that_goes_well_after_a_refusal_starts_the_count_again(self):
        leader, node, _, _ = self.pair()
        leader._append_message("F", 0.0)
        leader.receive(1.0, "F", raft.SnapshotReply(1, 10, 0, False))
        self.assertEqual(leader.snap_out["F"]["refused"], 1)
        leader._append_message("F", 1000.0)
        leader.receive(1001.0, "F", raft.SnapshotReply(1, 10, 8, True))
        self.assertEqual(leader.snap_out["F"]["refused"], 0)

    def test_a_node_that_holds_the_last_entry_in_the_same_term_needs_no_install(self):
        leader, node, _, applied = self.pair(follower_log=[entry(1)] * 12)
        sent = exchange(leader, node, ("L", "F", leader._append_message("F", 0.0)[1]))
        self.assertEqual((node.snapshots.installed, node.base, 10 in applied), ([], 0, True))  # the entries up to 10 are committed: it applies them from its own log

    def test_an_older_leader_is_refused_and_a_newer_term_is_followed(self):
        leader, node, _, _ = self.pair()
        node.term = 5
        reply = node.receive(0.0, "L", leader._append_message("F", 0.0)[1])[0][1]
        self.assertEqual((reply.ok, reply.term), (False, 5))
        node.role = LEADER
        newer = raft.InstallSnapshot(7, "L", 10, 1, 20, hashlib.sha256(self.DATA).hexdigest(), 0, self.DATA[:8], False)
        node.receive(0.0, "L", newer)
        self.assertEqual((node.role, node.term, node.leader_id), (FOLLOWER, 7, "L"))

    def test_a_reply_for_a_snapshot_the_leader_is_not_sending_is_ignored(self):
        leader, _ = leader_with(base=10, count=5, snapshot=(10, 1, self.DATA))
        self.assertEqual(leader.receive(0.0, "F", raft.SnapshotReply(1, 10, 8, True)), [])
        leader._append_message("F", 0.0)
        self.assertEqual(leader.receive(0.0, "F", raft.SnapshotReply(1, 99, 8, True)), [])  # another index
        self.assertEqual(leader.receive(0.0, "F", raft.SnapshotReply(0, 10, 8, True)), [])  # an old term


if __name__ == "__main__":
    unittest.main()
