"""Validation spike of ADR 0001 (section 8.1): the replication core in a deterministic simulator.

Set P18_SEEDS to run more seeds in the sweeps, for example `P18_SEEDS=300`.
"""
import os
import unittest

from p18.adapters.simcluster import Sim, run_chaos
from p18.adapters.storage_mem import MemFileStore
from p18.core.raft import (EXPIRED, FRESH, LEADER, STALE, AppendEntries, AppendReply, Config, Entry, PreVoteReply, RaftNode, Restored, VoteReply,
                           FOLLOWER)

SEEDS = int(os.environ.get("P18_SEEDS", "20"))


def settle(sim, ms=3000):
    sim.run_for(ms)
    leaders = sim.leaders()
    assert len(leaders) == 1, f"expected one leader, got {leaders}"
    return leaders[0]


class ScenarioTest(unittest.TestCase):
    def test_leader_is_elected_and_writes_commit_everywhere(self):
        sim = Sim(3, seed=7)
        leader = settle(sim)
        for _ in range(5):
            sim.propose(leader)
            sim.run_for(150)
        sim.run_for(500)
        self.assertEqual(sim.violations, [])
        applied = {sim.nodes[i].last_applied for i in sim.ids}
        self.assertEqual(applied, {6})  # the no-op of the term and five commands
        self.assertTrue(all(sim.nodes[i].regime(sim.local(i)) == FRESH for i in sim.ids))

    def test_committed_entries_survive_a_leader_crash(self):
        sim = Sim(3, seed=11)
        leader = settle(sim)
        for _ in range(4):
            sim.propose(leader)
            sim.run_for(100)
        sim.run_for(300)
        before = dict(sim.committed)
        sim.crash(leader)
        sim.run_for(6000)
        new_leader = sim.leaders()
        self.assertEqual(len(new_leader), 1)
        self.assertNotEqual(new_leader[0], leader)
        for index, entry in before.items():
            self.assertEqual(sim.nodes[new_leader[0]].log[index - 1], entry)
        sim.propose(new_leader[0])
        sim.run_for(500)
        sim.restart(leader)
        sim.run_for(3000)
        self.assertEqual({sim.nodes[i].last_applied for i in sim.ids}, {sim.max_commit})
        self.assertEqual(sim.violations, [])

    def test_cut_off_follower_goes_stale_then_expired_and_does_not_disturb_the_leader(self):
        sim = Sim(3, seed=5, config=Config(stale_window_ms=3000))
        leader = settle(sim)
        term = sim.nodes[leader].term
        lonely = next(i for i in sim.ids if i != leader)
        sim.partition([[lonely], [i for i in sim.ids if i != lonely]])
        sim.run_for(800)
        node = sim.nodes[lonely]
        self.assertEqual(node.regime(sim.local(lonely)), STALE)
        sim.run_for(4000)
        self.assertEqual(node.regime(sim.local(lonely)), EXPIRED)
        self.assertEqual(node.term, term, "Pre-Vote: a cut-off node must not raise the term")
        sim.partition(None)
        sim.run_for(3000)
        self.assertEqual(sim.leaders(), [leader])
        self.assertEqual(sim.nodes[leader].term, term, "the leader was not deposed on the return")
        self.assertEqual(node.regime(sim.local(lonely)), FRESH)
        self.assertEqual(sim.violations, [])

    def test_deposed_leader_stops_being_fresh_and_loses_its_uncommitted_entries(self):
        sim = Sim(5, seed=3)
        leader = settle(sim)
        sim.propose(leader)
        sim.run_for(300)
        follower = next(i for i in sim.ids if i != leader)
        sim.partition([[leader, follower], [i for i in sim.ids if i not in (leader, follower)]])
        stranded = sim.propose(leader)  # appended, can never commit on this side
        self.assertIsNotNone(stranded)
        sim.run_for(600)
        self.assertNotEqual(sim.nodes[leader].regime(sim.local(leader)), FRESH)
        self.assertNotEqual(sim.nodes[follower].regime(sim.local(follower)), FRESH)
        sim.run_for(4000)
        majority = [i for i in sim.leaders() if i not in (leader, follower)]
        self.assertEqual(len(majority), 1)
        sim.propose(majority[0])
        sim.run_for(500)
        sim.partition(None)
        sim.run_for(4000)
        self.assertEqual({sim.nodes[i].last_applied for i in sim.ids}, {sim.max_commit})
        self.assertEqual(sim.log_of(leader), sim.log_of(majority[0]), "the stranded entry was replaced")
        self.assertEqual(sim.violations, [])


class NullStorage:
    """For the tests that give Raft its state directly and read nothing back."""

    def save_hard_state(self, term, voted_for):
        pass

    def replace_log_suffix(self, from_index, entries):
        pass


class RestoredStateTest(unittest.TestCase):
    """The node reads its state back (DS-03 6.5) and gives it to Raft, which never reads the disk."""

    LOG = (Entry(1, None), Entry(1, b'{"c":1}'), Entry(2, None), Entry(2, b'{"c":2}'))

    def node(self, restored=Restored()):
        self.applied = []
        return RaftNode("a", ["b", "c"], Config(), NullStorage(), rand=lambda low, high: low,
                        apply=lambda index, entry: self.applied.append((index, entry)), restored=restored)

    def test_a_new_node_starts_empty(self):
        node = self.node()
        self.assertEqual((node.term, node.voted_for, node.log), (0, None, []))
        self.assertEqual((node.commit_index, node.last_applied), (0, 0))

    def test_term_vote_and_log_come_from_the_restored_state(self):
        node = self.node(Restored(term=2, voted_for="b", log=self.LOG))
        self.assertEqual((node.term, node.voted_for, node.log), (2, "b", list(self.LOG)))
        self.assertEqual((node.commit_index, node.last_applied), (0, 0))

    def test_entries_already_applied_are_not_applied_again(self):
        node = self.node(Restored(term=2, voted_for="b", log=self.LOG, applied=2))
        self.assertEqual((node.commit_index, node.last_applied), (2, 2))
        node.receive(0, "b", AppendEntries(term=2, leader="b", prev_index=4, prev_term=2, entries=(),
                                           commit=4, ready=True, sent_at=0))
        self.assertEqual(self.applied, [(3, self.LOG[2]), (4, self.LOG[3])])

    def test_applied_entries_must_be_in_the_log(self):
        with self.assertRaises(AssertionError):
            self.node(Restored(term=2, log=self.LOG[:1], applied=2))


class LeaderTimersTest(unittest.TestCase):
    """Two timers, not one. After ``stepdown_ms`` without the acknowledgement of a majority the leader stops counting as current and stops granting
    leases; after ``quorum_ms`` it gives up the role. A pause of the loop of a few hundred ms used to cost an election."""

    CFG = Config()  # heartbeat 100, election 1000 to 2000, lease 300, stepdown 300: quorum_ms is 800

    def leader(self):
        node = RaftNode("a", ["b", "c"], self.CFG, NullStorage(), rand=lambda low, high: low, apply=lambda index, entry: None)
        node.tick(0.0)
        out = node.tick(float(self.CFG.election_min_ms))
        self.assertEqual(out[0][1].term, 1)  # PreVote
        node.receive(1000.0, "b", PreVoteReply(0, 1, True))
        node.receive(1000.0, "b", VoteReply(1, True))
        self.assertEqual(node.role, LEADER)
        node.receive(1005.0, "b", AppendReply(1, True, 1, 1000.0, 0))  # b holds the no-op of the term: it commits
        self.assertTrue(node.is_fresh(1005.0))
        return node

    def test_the_default_gives_up_the_role_at_four_fifths_of_the_election_timeout(self):
        self.assertEqual(Config().quorum_ms, 800)
        self.assertEqual(Config(election_min_ms=250, election_max_ms=500, stepdown_ms=60, lease_ms=60).quorum_ms, 200)
        self.assertEqual(Config(stepdown_ms=300, election_min_ms=360, lease_ms=30).quorum_ms, 300, "never below the time a leader counts as current")
        self.assertEqual(Config(quorum_timeout_ms=450).quorum_ms, 450)

    def test_a_pause_longer_than_the_freshness_window_does_not_cost_the_role(self):
        node = self.leader()
        node.tick(1450.0)  # the loop was away for 450 ms: no heartbeat went out, no acknowledgement is newer than 1000
        self.assertEqual(node.role, LEADER, "an election is not the answer to a pause that ends by itself")
        self.assertFalse(node.is_fresh(1450.0), "but the leader cannot prove it is current, and says so")
        node.tick(1460.0)
        node.receive(1470.0, "b", AppendReply(1, True, 1, 1450.0, 0))  # the heartbeat of the first tick back is acknowledged
        self.assertTrue(node.is_fresh(1470.0))
        self.assertEqual(node.role, LEADER)

    def test_a_leader_with_no_majority_for_quorum_ms_gives_up_the_role(self):
        node = self.leader()
        node.tick(1000.0 + self.CFG.quorum_ms - 1)
        self.assertEqual(node.role, LEADER)
        node.tick(1000.0 + self.CFG.quorum_ms + 1)
        self.assertEqual(node.role, FOLLOWER)
        self.assertIsNone(node.leader_id)

    def test_a_leader_that_is_not_current_sends_heartbeats_that_do_not_make_a_follower_fresh(self):
        """What keeps S + L + mu below the election timeout: the leases a deposed leader can still extend end with stepdown_ms, not with quorum_ms."""
        node = self.leader()
        heartbeat = [m for dst, m in node.tick(1100.0) if dst == "c"][0]
        self.assertTrue(heartbeat.ready, "within stepdown_ms of the acknowledgement of b")
        late = [m for dst, m in node.tick(1000.0 + self.CFG.stepdown_ms + 150.0) if dst == "c"][0]
        self.assertFalse(late.ready)
        self.assertEqual(node.role, LEADER)
        follower = RaftNode("c", ["a", "b"], self.CFG, NullStorage(), rand=lambda low, high: low, apply=lambda index, entry: None)
        follower.receive(1100.0, "a", heartbeat)
        self.assertEqual(follower.regime(1100.0), FRESH)
        follower.receive(1200.0, "a", late)
        self.assertNotEqual(follower.regime(1200.0), FRESH, "the lease it holds is not enough: the leader says it cannot prove it is current")

    def test_a_configuration_that_cannot_work_is_refused_and_a_poor_one_is_advised_against(self):
        self.assertEqual(Config(quorum_timeout_ms=0).problems(), ["quorum_timeout_ms must be a whole number above zero, or none"])
        self.assertTrue(any("quorum_timeout_ms" in text for text in Config(quorum_timeout_ms=100).problems()), "Q below S: the leader gives up the role before it stops counting as current")
        self.assertTrue(any("quorum_timeout_ms" in text for text in Config(quorum_timeout_ms=1200).problems()), "Q not below the shortest election timeout")
        self.assertTrue(any("quorum_timeout_ms" in text for text in Config(quorum_timeout_ms=1000).problems()), "Q equal to it is not below it")
        self.assertEqual(Config(quorum_timeout_ms=300).problems(), [], "Q equal to S is allowed")
        self.assertEqual(Config(quorum_timeout_ms=999).problems(), [])
        self.assertEqual(Config().problems(), [])
        self.assertEqual(Config().advice(), [])


class LeaderKnowledgeTest(unittest.TestCase):
    """A follower names its leader only while it hears it (DS-02 5.2): after the minimum election timeout it says it does not know."""

    def follower(self):
        node = RaftNode("c", ["a", "b"], Config(), NullStorage(), rand=lambda low, high: high, apply=lambda index, entry: None)
        node.receive(100.0, "a", AppendEntries(1, "a", 0, 0, (Entry(1, None),), 1, True, 90.0))
        self.assertEqual(node.leader_id, "a")
        return node

    def test_the_leader_is_named_while_it_is_heard_and_forgotten_after_the_minimum_election_timeout(self):
        node = self.follower()
        node.tick(100.0 + Config().election_min_ms - 1)
        self.assertEqual(node.leader_id, "a")
        node.tick(100.0 + Config().election_min_ms)
        self.assertIsNone(node.leader_id)
        self.assertEqual(node.role, FOLLOWER, "this is not yet an election: its own timeout is later")

    def test_the_leader_is_named_again_when_it_comes_back(self):
        node = self.follower()
        node.tick(100.0 + Config().election_min_ms + 50)
        self.assertIsNone(node.leader_id)
        node.receive(1200.0, "a", AppendEntries(1, "a", 1, 1, (), 1, True, 1190.0))
        self.assertEqual(node.leader_id, "a")


class SweepTest(unittest.TestCase):
    """Criteria 1 to 3 of ADR 0001, section 8.1, over many seeded runs."""

    def check(self, seeds, **kwargs):
        for seed in seeds:
            result = run_chaos(seed, **kwargs)
            self.assertEqual(result.violations, [], f"seed {seed}")
            self.assertTrue(result.live, f"seed {seed}: no leader or no commit after the faults stopped")
            self.assertLess(result.recovery_ms, 10 * 2000, f"seed {seed}: liveness took too long")
            self.assertGreater(result.committed, 0, f"seed {seed}")

    def test_three_nodes(self):
        self.check(range(1, 1 + SEEDS))

    def test_five_nodes(self):
        self.check(range(1, 1 + max(5, SEEDS // 2)), n=5)

    def test_clock_drift_of_two_percent(self):
        self.check(range(1, 1 + max(5, SEEDS // 2)), drift=0.02)


class LyingDisk(MemFileStore):
    """A disk whose flush returns without making anything durable."""

    def flush(self, path):
        pass


class CheckerHasTeethTest(unittest.TestCase):
    """The checks must fail when the timing rule of DS-02 or the write rule of DS-03 is broken."""

    def test_a_disk_that_ignores_flush_is_caught(self):
        # Entries acknowledged but not durable are lost in a power cut. The restarted node
        # reads back less than it had (DS-03 6.3).
        found = []
        for seed in range(1, 6):
            try:
                found += run_chaos(seed, disk=LyingDisk, chaos_ms=20000, heal_ms=5000).violations
            except AssertionError:  # Raft refused to overwrite an entry it knew was committed
                found.append("raft assertion")
        self.assertTrue(any("durability" in text for text in found), "no lost write found with a lying disk")

    def test_a_leader_that_never_steps_down_is_caught(self):
        found = [run_chaos(seed, n=5, config=Config(stepdown_ms=10 ** 9), chaos_ms=20000, heal_ms=5000).violations
                 for seed in range(1, 9)]
        self.assertTrue(any(found), "no violation found with step-down disabled")

    def test_a_lease_longer_than_the_election_timeout_is_caught(self):
        found = [run_chaos(seed, n=5, config=Config(lease_ms=1500), chaos_ms=20000, heal_ms=5000).violations
                 for seed in range(1, 15)]
        self.assertTrue(any(found), "no violation found with a 1500 ms lease")


if __name__ == "__main__":
    unittest.main()
