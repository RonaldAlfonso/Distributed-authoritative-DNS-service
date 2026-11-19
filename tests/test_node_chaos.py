"""Whole nodes under random faults, with administrators that retry (docs/testing/test-plan.md, invariants and scenarios)."""
import os
import unittest
from unittest import mock

from p18.adapters.nodesim import NodeSim, run_chaos
from p18.core import ops
from p18.core.codec import A, SOA, TYPE_A
from p18.core.dedup import DedupTable
from p18.core.names import parse_name

SEEDS = int(os.environ.get("P18_SEEDS", "30"))


def n(text):
    return parse_name(text)[0]


class ChaosSweepTest(unittest.TestCase):
    def sweep(self, size, key, label):
        bad, dead, committed = [], [], 0
        for seed in range(SEEDS):
            r = run_chaos(seed, size, chaos_ms=25000, heal_ms=20000, key=key)
            committed += r.committed
            if r.violations:
                bad.append((seed, r.violations[:2]))
            if not r.live:
                dead.append(seed)
        self.assertEqual(bad, [], "%s: safety violations" % label)
        self.assertEqual(dead, [], "%s: the group did not recover" % label)
        self.assertGreater(committed, 100 * SEEDS // 4, "%s: the runs committed almost nothing" % label)

    def test_three_nodes(self):
        self.sweep(3, None, "3 nodes")

    def test_five_nodes_with_authenticated_frames(self):
        self.sweep(5, b"cluster-key-for-tests-0123456789", "5 nodes with MAC")

    def test_the_same_seed_gives_the_same_run(self):
        one, two = run_chaos(7, 3, chaos_ms=15000, heal_ms=10000), run_chaos(7, 3, chaos_ms=15000, heal_ms=10000)
        self.assertEqual((one.committed, one.final, one.frames, one.recovery_ms), (two.committed, two.final, two.frames, two.recovery_ms))

    def test_the_runs_use_retries_rejections_and_leader_changes(self):
        outcomes, elections = {}, 0
        for seed in range(8):
            r = run_chaos(seed, 3, chaos_ms=20000, heal_ms=15000)
            elections += r.elections
            for value in r.final.values():
                outcomes[value.split(":")[0]] = outcomes.get(value.split(":")[0], 0) + 1
        self.assertGreater(outcomes.get("accepted", 0), 50)
        self.assertGreater(outcomes.get("rejected", 0), 50)
        self.assertGreater(elections, 8 * 2)  # more than the first election of each run


class CheckerHasTeethTest(unittest.TestCase):
    def test_without_deduplication_a_retry_takes_effect_twice_and_the_checker_says_so(self):
        with mock.patch.object(DedupTable, "get", lambda self, op_id: None):
            results = [run_chaos(seed, 3, chaos_ms=20000, heal_ms=15000) for seed in range(8)]
        messages = [v for r in results for v in r.violations]
        self.assertTrue(any("exactly once" in v for v in messages), messages[:3])

    def test_a_node_whose_zones_drift_is_caught_when_it_applies_the_next_entry(self):
        sim = NodeSim(3, seed=3)
        assert sim.run_until(lambda: sim.leader() is not None and all(sim.nodes[i].raft.is_fresh(sim.local(i)) for i in sim.ids), 10000)
        leader = sim.leader()
        zone = n("example.com.")
        create = ops.make_create_zone(zone, SOA(n("ns1.example.com."), n("a.example.com."), 1, 1, 1, 1, 1), 300, [n("ns1.example.com.")], 300)[0]
        req = sim.admin(leader, create, "z")
        sim.run_until(lambda: bool(sim.outcomes(req)), 3000)
        sim.run_for(500)
        self.assertEqual(sim.violations, [])
        victim = next(i for i in sim.ids if i != leader)
        state = sim.nodes[victim].state
        put = ops.make_put(n("www.example.com."), TYPE_A, 60, [A(b"\x0a\x00\x00\x01")])[0]
        state._zones = {**state._zones, zone: state._zones[zone].with_rrset(__import__("p18.core.zone", fromlist=["make_rrset"]).make_rrset(n("rogue.example.com."), TYPE_A, 60, (A(b"\x06\x06\x06\x06"),))[0])[0]}
        req = sim.admin(leader, ops.make_put_rrset(zone, put)[0], "p")
        sim.run_until(lambda: bool(sim.outcomes(req)), 3000)
        sim.run_for(500)
        self.assertTrue(any("state machine safety" in v for v in sim.violations), sim.violations)


if __name__ == "__main__":
    unittest.main()
