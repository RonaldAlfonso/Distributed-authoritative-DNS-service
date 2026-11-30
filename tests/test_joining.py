"""A node that starts with empty files in a group that already exists is joining (DS-03 6.5 step 2).

It may have promised votes and acknowledged entries that it no longer remembers. Until a leader has brought it up to date it neither votes nor
stands for election, so a majority that includes it cannot elect a leader that lacks an entry the group committed.
"""
import unittest

from p18.adapters.filefaults import FaultyFileStore
from p18.adapters.nodesim import NodeSim
from p18.adapters.storage_mem import MemFileStore
from p18.core import raft
from p18.core.raft import AppendEntries, Config, Entry, PreVote, RaftNode, RequestVote
from p18.core.store import Meta, recover

from tests.test_node import ZONE, create, submit


class Storage:
    """What Raft needs of a disk, remembering what it was asked to keep."""

    def __init__(self):
        self.hard = []

    def save_hard_state(self, term, voted_for):
        self.hard.append((term, voted_for))

    def replace_log_suffix(self, from_index, entries):
        pass


def node(joining, storage=None):
    return RaftNode("a", ["b", "c"], Config(), storage or Storage(), rand=lambda low, high: low, apply=lambda index, entry: None, joining=joining)


class RaftRulesTest(unittest.TestCase):
    def test_a_joining_node_gives_no_vote_and_no_prevote(self):
        joining = node(True)
        self.assertEqual(joining.receive(1000.0, "b", PreVote(1, "b", 0, 0)), [])
        self.assertEqual(joining.receive(1000.0, "b", RequestVote(1, "b", 0, 0)), [])
        self.assertEqual((joining.term, joining.voted_for), (0, None), "it did not even take the term: it has nothing to say about it")
        ordinary = node(False)
        self.assertEqual(len(ordinary.receive(1000.0, "b", RequestVote(1, "b", 0, 0))), 1, "the same request is answered by a node that is not joining")

    def test_a_joining_node_does_not_stand_for_election(self):
        joining = node(True)
        sent = []
        for now in range(0, 20000, 10):
            sent += joining.tick(float(now))
        self.assertEqual(sent, [])
        self.assertEqual((joining.role, joining.term), (raft.FOLLOWER, 0))
        self.assertTrue(joining.joining)

    def test_a_node_that_is_not_joining_stands_when_it_hears_no_leader(self):
        ordinary = node(False)
        sent = []
        for now in range(0, 3000, 10):
            sent += ordinary.tick(float(now))
        self.assertTrue(any(isinstance(m, PreVote) for _, m in sent))

    def test_it_keeps_following_the_leader_while_it_joins(self):
        joining = node(True)
        out = joining.receive(10.0, "b", AppendEntries(1, "b", 0, 0, (Entry(1, None),), 0, True, 5.0))
        self.assertEqual(len(out), 1)
        self.assertEqual((joining.term, joining.leader_id, joining.last_index()), (1, "b", 1))
        self.assertTrue(joining.joining, "one frame does not make it current: it has not applied what the leader committed")

    def test_it_stops_joining_when_it_is_fresh_and_takes_its_vote_in_the_term_to_be_for_the_leader(self):
        storage = Storage()
        joining = node(True, storage)
        joining.receive(10.0, "b", AppendEntries(1, "b", 0, 0, (Entry(1, None),), 1, True, 5.0))
        joining.tick(11.0)
        self.assertFalse(joining.joining)
        self.assertEqual((joining.term, joining.voted_for), (1, "b"))
        self.assertEqual(storage.hard[-1], (1, "b"), "the vote is durable before anything else depends on it")
        # A second candidate in the same term gets nothing: the node may have promised that term before it lost its memory.
        out = joining.receive(12.0, "c", RequestVote(1, "c", 1, 1))
        self.assertTrue(all(not m.granted for _, m in out))

    def test_what_the_node_took_from_the_leader_is_not_overwritten_by_a_vote_it_already_had(self):
        storage = Storage()
        joining = node(True, storage)
        joining.voted_for = "c"  # the node had a vote in the term for itself (a restart with a partly written disk)
        joining.receive(10.0, "b", AppendEntries(0, "b", 0, 0, (), 0, True, 5.0))
        joining._finish_joining()
        self.assertEqual(joining.voted_for, "c")


class StoreRulesTest(unittest.TestCase):
    def test_the_node_core_reads_what_it_is_from_the_files(self):
        from p18.core import node as nodemod

        files = MemFileStore()
        founder, _ = recover(files, Meta("n0", "g"))
        config = nodemod.NodeConfig("g", "n0", ("n1", "n2"), boot_ms=1, raft=Config(), bootstrap=False)
        self.assertFalse(nodemod.NodeCore(config, founder.store, lambda lo, hi: lo).joining, "the configuration says nothing about files that exist")

        blank, _ = recover(MemFileStore(), Meta("n0", "g"), joining=True)
        core = nodemod.NodeCore(config, blank.store, lambda lo, hi: lo)
        self.assertTrue(core.joining)
        self.assertTrue(core.raft.joining)


class GroupOfOneTest(unittest.TestCase):
    def test_a_node_with_no_peers_is_never_joining(self):
        """No leader could bring it up to date: it would wait for ever."""
        from p18.core import node as nodemod

        blank, _ = recover(MemFileStore(), Meta("n0", "g"), joining=True)
        core = nodemod.NodeCore(nodemod.NodeConfig("g", "n0", (), boot_ms=1, raft=Config()), blank.store, lambda lo, hi: lo)
        self.assertFalse(core.joining)
        self.assertFalse(core.raft.joining)

    def test_the_runtime_starts_a_group_of_one_as_a_founder_whatever_the_configuration_says(self):
        from p18.adapters.runtime import NodeRuntime
        from p18.core import node as nodemod

        runtime = NodeRuntime.recover(nodemod.NodeConfig("g", "n0", (), boot_ms=1, raft=Config()), MemFileStore(), None)
        self.assertFalse(runtime._core.joining)
        self.assertFalse(runtime._core.storage.meta.joining)


def stable_group(seed):
    sim = NodeSim(3, seed=seed)
    assert sim.run_until(lambda: sim.leader() is not None and all(sim.regime_of(i) == "fresh" for i in sim.ids), 15000)
    return sim


class LostDiskTest(unittest.TestCase):
    """The scenario of the audit: a majority acknowledged an entry, one of the two nodes that held it lost its disk and the other was down."""

    def scenario(self, seed):
        sim = stable_group(seed)
        first = sim.leader()
        isolated, replaced = [i for i in sim.ids if i != first]
        sim.partition([[isolated], [first, replaced]])
        sim.run_for(200)
        outcome = submit(sim, first, create(ZONE), "z-lost-disk")
        self.assertEqual(outcome.status, "accepted", "the entry was acknowledged by a majority")
        sim.crash(first)
        sim.crash(replaced)
        sim.files[replaced] = FaultyFileStore(MemFileStore())  # the operator puts a new disk under the same name
        sim.saved[replaced] = raft.Restored()
        sim.partition(None)
        sim.restart(replaced)
        sim.run_for(15000)
        return sim, first, isolated, replaced

    def test_a_node_with_a_new_disk_cannot_help_elect_a_leader_that_lacks_what_was_acknowledged(self):
        for seed in (1, 2, 3):
            with self.subTest(seed=seed):
                sim, first, isolated, replaced = self.scenario(seed)
                self.assertEqual(sim.violations, [])
                self.assertIsNone(sim.leader(), "two nodes are up, but one of them is joining and the other is behind: nobody may lead")
                self.assertTrue(sim.read(replaced)["joining"])
                sim.restart(first)  # the node that holds the entry returns
                self.assertTrue(sim.run_until(lambda: sim.leader() is not None and all(sim.regime_of(i) == "fresh" for i in sim.ids), 20000))
                self.assertEqual(sim.violations, [])
                self.assertFalse(sim.read(replaced)["joining"], "a leader brought it up to date")
                for i in sim.ids:
                    self.assertIn(ZONE, sim.nodes[i].state.zones(), "%s holds the acknowledged entry" % i)

    def test_the_end_of_the_joining_is_durable_and_a_restart_does_not_start_it_again(self):
        sim, first, isolated, replaced = self.scenario(4)
        sim.restart(first)
        self.assertTrue(sim.run_until(lambda: sim.leader() is not None and not sim.read(replaced)["joining"], 20000))
        meta = recover(sim.files[replaced], Meta(replaced, sim.cluster))[0].store.meta
        self.assertFalse(meta.joining)
        sim.crash(replaced)
        sim.restart(replaced)
        self.assertFalse(sim.read(replaced)["joining"])

    def test_a_node_that_restarts_with_its_files_is_not_joining(self):
        sim = stable_group(5)
        victim = next(i for i in sim.ids if i != sim.leader())
        sim.crash(victim)
        sim.restart(victim)
        self.assertFalse(sim.read(victim)["joining"])
        self.assertTrue(sim.run_until(lambda: all(sim.regime_of(i) == "fresh" for i in sim.ids), 15000))


if __name__ == "__main__":
    unittest.main()
