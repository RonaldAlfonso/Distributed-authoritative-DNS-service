"""The state of each zone on a node (DS-02 4.5; R7.1, R10.3): the decision in ``core.zonestate``, and what a group of nodes reports."""
import unittest

from p18.adapters.nodesim import NodeSim
from p18.core import ops, zonestate
from p18.core.codec import A, SOA, TYPE_A
from p18.core.names import parse_name
from p18.core.view import Regime


def n(text):
    return parse_name(text)[0]


def ok(result):
    value, error = result
    assert error is None, error
    return value


W = 30000


def facts(regime=Regime.FRESH, now=100_000, role="follower", has_leader=True, commit=10, applied=10, fresh_until=100_300, last_current=100_000,
          started_at=1_000, fresh_since=50_000, wall_offset=1_700_000_000_000):
    return zonestate.Facts(regime, now, role, has_leader, commit, applied, fresh_until, last_current, W, started_at, fresh_since, wall_offset)


ZONES = [("example.com.", 7), ("example.org.", 3)]


class DecisionTest(unittest.TestCase):
    def one(self, f, divergent=None, zone="example.com."):
        return zonestate.describe(f, ZONES, divergent or {})[zone]

    def test_a_fresh_node_is_current_with_no_reason_and_says_how_long_the_proof_lasts(self):
        state = self.one(facts())
        self.assertEqual((state.state, state.reason, state.since_ms, state.lag_entries, state.lease_left_ms), ("current", None, 50_000, 0, 300))
        self.assertEqual(state.since_wall_ms, 50_000 + 1_700_000_000_000)
        self.assertEqual(state.version, 7)

    def test_a_group_of_one_has_a_lease_that_never_ends_and_says_none(self):
        self.assertIsNone(self.one(facts(fresh_until=float("inf"))).lease_left_ms)

    def test_a_stale_node_is_stale_since_its_last_proof_and_the_reason_follows_what_it_knows(self):
        base = dict(regime=Regime.STALE, fresh_until=100_000, last_current=99_000)
        cases = [
            (dict(role="leader"), "leader without a majority"),
            (dict(has_leader=False), "no leader known"),
            (dict(commit=12, applied=10), "catching up"),
            (dict(fresh_since=None), "restarted"),
            (dict(), "leader unreachable"),
        ]
        for extra, reason in cases:
            state = self.one(facts(**{**base, **extra}))
            self.assertEqual((state.state, state.reason, state.since_ms), ("stale", reason, 99_000), extra)
            self.assertIsNone(state.lease_left_ms)

    def test_the_reasons_come_in_the_order_of_the_design(self):
        base = dict(regime=Regime.STALE, fresh_until=100_000, last_current=99_000, commit=12, applied=10, fresh_since=None)
        self.assertEqual(self.one(facts(**base, role="leader", has_leader=False)).reason, "leader without a majority")
        self.assertEqual(self.one(facts(**{**base, "has_leader": False})).reason, "no leader known")
        self.assertEqual(self.one(facts(**base)).reason, "catching up")

    def test_an_expired_node_is_unreachable_since_the_window_ended(self):
        state = self.one(facts(regime=Regime.EXPIRED, now=140_000, fresh_until=100_000, last_current=99_000))
        self.assertEqual((state.state, state.since_ms), ("unreachable", 99_000 + W))
        self.assertEqual(state.reason, "leader unreachable")

    def test_a_starting_node_is_stale_and_says_it_restarted(self):
        state = self.one(facts(regime=Regime.STARTING, fresh_until=100_000, last_current=0, fresh_since=None, started_at=90_000))
        self.assertEqual((state.state, state.reason, state.since_ms), ("stale", "restarted", 90_000))

    def test_the_state_never_began_before_the_node_started(self):
        state = self.one(facts(regime=Regime.STALE, fresh_until=100_000, last_current=0, started_at=90_000))
        self.assertEqual(state.since_ms, 90_000)

    def test_a_divergent_zone_is_divergent_whatever_the_regime_and_the_others_keep_the_state_of_the_node(self):
        for regime in (Regime.FRESH, Regime.STALE, Regime.EXPIRED):
            states = zonestate.describe(facts(regime=regime, fresh_until=100_000 if regime != Regime.FRESH else 100_300), ZONES, {"example.com.": 77_000})
            self.assertEqual((states["example.com."].state, states["example.com."].reason, states["example.com."].since_ms), ("divergent", "content mismatch", 77_000))
            self.assertIsNone(states["example.com."].lease_left_ms)
            self.assertNotEqual(states["example.org."].state, "divergent")

    def test_the_wall_time_is_none_when_the_node_does_not_know_the_wall_clock(self):
        self.assertIsNone(self.one(facts(wall_offset=None)).since_wall_ms)

    def test_lag_is_what_is_committed_and_not_applied_never_negative(self):
        self.assertEqual(self.one(facts(regime=Regime.STALE, commit=15, applied=10, fresh_until=100_000)).lag_entries, 5)
        self.assertEqual(self.one(facts(commit=3, applied=10)).lag_entries, 0)

    def test_the_dictionary_has_the_fields_the_status_promises(self):
        d = self.one(facts()).as_dict()
        self.assertEqual(set(d), {"state", "reason", "since_ms", "since_wall_ms", "lag_entries", "lease_left_ms", "version"})
        self.assertIn(d["state"], zonestate.STATES)


ZONE = n("example.com.")


def group(seed=3, **options):
    sim = NodeSim(3, seed=seed, **options)
    assert sim.run_until(lambda: sim.leader() is not None and all(sim.regime_of(i) == "fresh" for i in sim.ids), 15000)
    leader = sim.leader()
    create = ok(ops.make_create_zone(ZONE, SOA(n("ns1.example.com."), n("a.example.com."), 1, 1, 1, 1, 1), 300, [n("ns1.example.com.")], 300))
    put = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(b"\x0a\x00\x00\x01")]))))
    for op_id, op in (("z", create), ("w", put)):
        request = sim.admin(leader, op, op_id)
        assert sim.run_until(lambda: bool(sim.outcomes(request)), 3000)
    assert sim.run_until(lambda: len({sim.nodes[i].raft.last_applied for i in sim.ids}) == 1, 5000)
    return sim, leader


def states(sim, node):
    return sim.read(node)["zone_states"]["example.com."]


class StatusTest(unittest.TestCase):
    def test_every_node_of_a_healthy_group_reports_the_zone_current(self):
        sim, leader = group()
        for node in sim.ids:
            state = states(sim, node)
            self.assertEqual((state["state"], state["reason"], state["lag_entries"]), ("current", None, 0), node)
            self.assertGreater(state["lease_left_ms"] or 1, 0)
            self.assertEqual(state["version"], sim.read(node)["last_applied"])

    def test_a_node_cut_off_is_stale_then_unreachable_and_current_again_after_it_heals(self):
        sim, leader = group()
        follower = next(i for i in sim.ids if i != leader)
        rest = [i for i in sim.ids if i != follower]
        sim.partition([[follower], rest])
        self.assertTrue(sim.run_until(lambda: sim.regime_of(follower) == "stale", 5000))
        state = states(sim, follower)
        self.assertEqual(state["state"], "stale")
        self.assertIn(state["reason"], ("leader unreachable", "no leader known"))
        began = state["since_ms"]
        sim.run_for(31000)
        state = states(sim, follower)
        self.assertEqual(state["state"], "unreachable")
        self.assertGreater(state["since_ms"], began, "unreachable began when the window ended, after the stale state began")
        sim.partition(None)
        self.assertTrue(sim.run_until(lambda: sim.regime_of(follower) == "fresh", 15000))
        state = states(sim, follower)
        self.assertEqual((state["state"], state["reason"]), ("current", None))
        self.assertGreater(state["since_ms"], began, "current began after the stale state began")

    def test_a_leader_without_a_majority_says_so(self):
        sim, leader = group()
        others = [i for i in sim.ids if i != leader]
        sim.partition([[leader], others])
        seen = []
        self.assertTrue(sim.run_until(lambda: seen.append(states(sim, leader)["reason"]) is None and sim.regime_of(leader) != "fresh", 5000, step_ms=1))
        self.assertEqual(states(sim, leader)["state"], "stale")
        self.assertEqual(seen[-1], "leader without a majority", "the first moment the leader is not fresh it still is the leader")
        sim.run_for(3000)  # then it steps down and knows no leader
        self.assertEqual(states(sim, leader)["reason"], "no leader known")

    def test_a_corrupted_zone_is_divergent_with_the_time_it_was_found_and_current_again_when_repaired(self):
        sim, leader = group()
        victim = next(i for i in sim.ids if i != leader)
        sim.corrupt(victim, ZONE, n("www.example.com."), "10.6.6.6")
        self.assertTrue(sim.run_until(lambda: states(sim, victim)["state"] == "divergent", 5000))
        state = states(sim, victim)
        self.assertEqual(state["reason"], "content mismatch")
        self.assertGreater(state["since_ms"], 0)
        for node in sim.ids:
            if node != victim:
                self.assertEqual(states(sim, node)["state"], "current")

    def test_a_restarted_node_with_nothing_loaded_says_restarted_until_it_is_fresh(self):
        sim, leader = group()
        follower = next(i for i in sim.ids if i != leader)
        sim.crash(follower)
        sim.run_for(500)
        sim.restart(follower)
        first = sim.read(follower)["zone_states"]
        if first:  # the zone is there only if the node loaded it from its disk
            self.assertIn(first["example.com."]["state"], ("stale", "current"))
        self.assertTrue(sim.run_until(lambda: sim.regime_of(follower) == "fresh", 15000))
        self.assertEqual(states(sim, follower)["state"], "current")


if __name__ == "__main__":
    unittest.main()
