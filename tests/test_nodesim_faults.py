"""The fault primitives of the node simulator: what the scenario runner will rely on."""
import unittest

from p18.adapters.nodesim import NodeSim
from p18.core import ops, raft
from p18.core.codec import A, SOA, TYPE_A, TYPE_SOA
from p18.core.names import parse_name


def n(text):
    return parse_name(text)[0]


def ok(result):
    value, error = result
    assert error is None, error
    return value


ZONE = n("example.com.")


def stable(seed=3, **kw):
    sim = NodeSim(3, seed=seed, **kw)
    assert sim.run_until(lambda: sim.leader() is not None and all(sim.regime_of(i) == "fresh" for i in sim.ids), 15000)
    leader = sim.leader()
    create = ok(ops.make_create_zone(ZONE, SOA(n("ns1.example.com."), n("a.example.com."), 1, 1, 1, 1, 1), 300, [n("ns1.example.com.")], 300))
    put = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(b"\x0a\x00\x00\x01")]))))
    for op_id, op in (("z", create), ("w", put)):
        req = sim.admin(leader, op, op_id)
        assert sim.run_until(lambda: bool(sim.outcomes(req)), 3000)
    assert sim.run_until(lambda: len({sim.nodes[i].raft.last_applied for i in sim.ids}) == 1, 5000)
    return sim, leader


class StatusTest(unittest.TestCase):
    def test_the_status_says_how_far_the_log_and_the_commit_reach(self):
        sim, leader = stable()
        for node in sim.ids:
            status = sim.read(node)
            self.assertEqual(status["last_index"], len(sim.nodes[node].raft.log))
            self.assertGreaterEqual(status["last_index"], status["commit_index"])
            self.assertGreaterEqual(status["commit_index"], status["last_applied"])


class QueryTest(unittest.TestCase):
    def test_a_query_records_what_a_harness_needs(self):
        sim, leader = stable()
        seen = sim.query(leader, "www.example.com.")
        self.assertEqual((seen["node"], seen["regime"], seen["rcode"], seen["aa"], seen["ede"]), (leader, "fresh", 0, True, None))
        self.assertEqual(seen["answers"][0].rdata, A(b"\x0a\x00\x00\x01"))
        soa = sim.query(leader, "example.com.", TYPE_SOA)
        self.assertEqual(soa["serial"], sim.nodes[leader].state.zones()[ZONE].version)
        self.assertEqual(sim.query(leader, "nope.example.com.")["rcode"], 3)

    def test_an_expired_node_answers_servfail_with_the_extended_error_and_a_node_that_is_down_answers_nothing(self):
        sim, leader = stable(config=raft.Config(stale_window_ms=1500))
        victim = next(i for i in sim.ids if i != leader)
        sim.partition([[victim], [i for i in sim.ids if i != victim]])
        sim.run_for(3500)
        seen = sim.query(victim, "www.example.com.")
        self.assertEqual((seen["regime"], seen["rcode"], seen["aa"], seen["ede"]), ("expired", 2, False, 24))
        sim.crash(victim)
        self.assertIsNone(sim.query(victim, "www.example.com."))
        self.assertIsNone(sim.regime_of(victim))


class PauseTest(unittest.TestCase):
    def test_a_paused_process_answers_nothing_does_not_run_and_takes_the_waiting_frames_on_resume(self):
        sim, leader = stable()
        victim = next(i for i in sim.ids if i != leader)
        sim.pause(victim)
        self.assertIsNone(sim.query(victim, "www.example.com."))
        applied = sim.nodes[victim].raft.last_applied
        req = sim.admin(leader, ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("b.example.com."), TYPE_A, 60, [A(b"\x0a\x00\x00\x02")])))), "w2")
        sim.run_until(lambda: bool(sim.outcomes(req)), 3000)
        sim.run_for(500)
        self.assertEqual(sim.nodes[victim].raft.last_applied, applied)  # it did not run
        sim.resume(victim)
        self.assertTrue(sim.run_until(lambda: sim.nodes[victim].raft.last_applied == sim.nodes[leader].raft.last_applied, 5000))

    def test_a_heartbeat_that_waited_in_a_paused_process_does_not_make_it_fresh(self):
        """The finding of the first chaos run on Ray: a follower paused for seconds takes the heartbeats that queued up when it wakes.
        Handled with the time they arrived they have expired; handled with the time they are taken they make the node claim Fresh
        with data it has not updated for the whole pause."""
        def run(arrival_stamps):
            sim, leader = stable(arrival_stamps=arrival_stamps)
            follower = next(i for i in sim.ids if i != leader)
            sim.pause(follower)
            for k in range(3):
                put = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(bytes([10, 0, 1, k]))]))))
                req = sim.admin(leader, put, "more-%d" % k)
                self.assertTrue(sim.run_until(lambda: bool(sim.outcomes(req)), 2000))
            sim.run_for(3000)
            sim.resume(follower)
            sim.run_for(50)
            return [v for v in sim.violations if "lease" in v]

        self.assertEqual(run(True), [])
        self.assertTrue(run(False), "the check should find the old way of taking a frame")

    def test_a_paused_leader_finds_on_waking_that_it_has_no_majority_and_does_not_claim_to_be_fresh(self):
        """SC-11: the clock of a stopped process keeps running, so on waking its acknowledgements are old."""
        sim, old = stable(seed=5)
        sim.pause(old)
        rest = [i for i in sim.ids if i != old]
        self.assertTrue(sim.run_until(lambda: sim.leader() in rest, 12000))
        sim.resume(old)
        sim.run_for(30)  # a few ticks
        self.assertNotEqual(sim.regime_of(old), "fresh")  # not on the strength of acknowledgements it got before the pause
        self.assertTrue(sim.run_until(lambda: all(sim.regime_of(i) == "fresh" for i in sim.ids) and len(sim.leaders()) == 1, 15000))
        self.assertEqual(sim.violations, [])


class DriftAndCorruptTest(unittest.TestCase):
    def test_changing_the_drift_does_not_make_the_clock_jump(self):
        sim, _ = stable()
        before = sim.local("n1")
        sim.set_drift("n1", 1.05)
        self.assertAlmostEqual(sim.local("n1"), before, places=6)
        sim.run_for(1000)
        sim.set_drift("n1", 0.95)
        mid = sim.local("n1")
        sim.run_for(1000)
        self.assertAlmostEqual(sim.local("n1") - mid, 950, delta=1)

    def test_a_corrupted_zone_is_marked_divergent_and_answers_servfail_for_it(self):
        sim, leader = stable()
        victim = next(i for i in sim.ids if i != leader)
        sim.corrupt(victim, ZONE, n("www.example.com."), "10.6.6.6")
        sim.run_for(400)
        seen = sim.query(victim, "www.example.com.")
        self.assertEqual((seen["rcode"], seen["ede"]), (2, 24))
        self.assertEqual(sim.query(leader, "www.example.com.")["answers"][0].rdata, A(b"\x0a\x00\x00\x01"))


if __name__ == "__main__":
    unittest.main()


class CrashAtTest(unittest.TestCase):
    """SC-07 in the node simulator: the power goes off at a named point, and the node comes back from what its disk held."""

    def write(self, sim, leader, k):
        put = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(bytes([10, 1, 0, k]))]))))
        return sim.admin(leader, put, "w-%d" % k)

    def test_each_point_takes_the_node_down_and_it_comes_back_with_nothing_invented(self):
        for point in ("before_log_flush", "after_log_flush", "after_commit", "after_apply"):
            with self.subTest(point):
                sim, leader = stable(seed=4)
                victim = leader if point != "after_commit" else next(i for i in sim.ids if i != leader)
                sim.crash_at(victim, point)
                self.write(sim, leader, 1)
                self.assertTrue(sim.run_until(lambda: not sim.is_up(victim), 3000), "the power did not go off at %s" % point)
                sim.run_for(500)
                sim.restart(victim)
                self.assertTrue(sim.is_up(victim))
                self.assertTrue(sim.run_until(lambda: len(sim.leaders()) == 1 and all(sim.regime_of(i) == "fresh" for i in sim.ids), 15000))
                self.assertEqual(sim.violations, [])

    def test_after_apply_the_client_hears_nothing_and_the_retry_has_one_effect(self):
        sim, leader = stable(seed=4)
        sim.crash_at(leader, "after_apply")
        req = self.write(sim, leader, 7)
        self.assertEqual(sim.outcomes(req), [])  # the leader applied the change and the power went off before it answered
        rest = [i for i in sim.ids if i != leader]
        self.assertTrue(sim.run_until(lambda: sim.leader() in rest, 12000))
        put = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(bytes([10, 1, 0, 7]))]))))
        final = None
        for _ in range(20):  # a new leader refuses until it has committed an entry of its own term: the client asks again
            again = sim.admin(sim.leader(), put, "w-7")
            self.assertTrue(sim.run_until(lambda: bool(sim.outcomes(again)), 3000))
            final = sim.outcomes(again)[-1]
            if final.status == "accepted":
                break
            sim.run_for(200)
        self.assertEqual((final.status, final.duplicate), ("accepted", True))  # the first run applied it: this is the recorded outcome
        self.assertEqual(sim.violations, [])  # exactly once is one of the checks

    def test_a_point_that_does_not_exist_is_refused(self):
        sim, _ = stable()
        with self.assertRaises(ValueError):
            sim.crash_at("n0", "somewhere")

    def test_a_trap_does_not_survive_a_crash(self):
        sim, leader = stable(seed=4)
        victim = next(i for i in sim.ids if i != leader)
        sim.crash_at(victim, "before_log_flush")
        sim.crash(victim)
        sim.restart(victim)
        self.write(sim, leader, 1)
        sim.run_for(2000)
        self.assertTrue(sim.is_up(victim))


class DamageDiskTest(unittest.TestCase):
    """SC-09 in the node simulator: the files of a stopped node are damaged and it starts or refuses, as DS-03 6.5 says."""

    def stopped(self, seed=4):
        sim, leader = stable(seed=seed)
        victim = next(i for i in sim.ids if i != leader)
        sim.crash(victim)
        return sim, victim

    def test_a_cut_last_record_is_cut_off_and_the_node_starts(self):
        sim, victim = self.stopped()
        sim.damage_disk(victim, "cut_last_record")
        sim.restart(victim)
        self.assertTrue(sim.is_up(victim))
        self.assertEqual((sim.start_errors, sim.violations), ([], []))
        self.assertTrue(sim.run_until(lambda: sim.regime_of(victim) == "fresh", 10000))

    def test_a_wiped_disk_starts_a_node_that_joins_and_stops_joining_when_a_leader_has_brought_it_up_to_date(self):
        sim, victim = self.stopped()
        sim.damage_disk(victim, "wipe_all")
        self.assertEqual(sim.files[victim].inner.list(""), [])
        sim.restart(victim)
        self.assertTrue(sim.is_up(victim))
        self.assertTrue(sim.read(victim)["joining"])
        self.assertTrue(sim.run_until(lambda: sim.regime_of(victim) == "fresh", 10000))
        self.assertTrue(sim.run_until(lambda: not sim.read(victim)["joining"], 100), "the next tick after it is fresh")
        self.assertEqual((sim.start_errors, sim.violations), ([], []))

    def test_the_other_damages_make_the_node_refuse_with_a_reason_and_say_so(self):
        for how, code in (("flip_byte", "damaged_log"), ("delete_hardstate", "damaged_hardstate")):
            with self.subTest(how):
                sim, victim = self.stopped()
                sim.damage_disk(victim, how)
                sim.restart(victim)
                self.assertFalse(sim.is_up(victim))
                self.assertEqual([(e["node"], e["code"]) for e in sim.start_errors], [(victim, code)])
                self.assertIn(code, sim.read(victim)["stopped"])  # the status view gives the reason (R7)
                self.assertIsNone(sim.query(victim, "www.example.com."))  # nobody answers from damaged data
                self.assertEqual(sim.violations, [])  # the damage was asked for: refusing is the right answer
                sim.run_for(3000)
                self.assertFalse(sim.is_up(victim))

    def test_a_node_that_cannot_start_for_a_reason_nobody_caused_is_a_violation(self):
        sim, victim = self.stopped()
        sim.files[victim].inner.remove("hardstate")  # damaged behind the simulator's back
        sim.restart(victim)
        self.assertTrue(any("cannot start" in v for v in sim.violations))
        self.assertEqual(sim.start_errors, [])

    def test_the_files_of_a_running_node_are_not_damaged_and_there_is_no_snapshot_to_damage_yet(self):
        sim, leader = stable()
        with self.assertRaises(ValueError):
            sim.damage_disk(leader, "flip_byte")
        sim.crash(leader)
        with self.assertRaises(ValueError):
            sim.damage_disk(leader, "damage_snapshot")  # nothing writes a snapshot yet
        with self.assertRaises(ValueError):
            sim.damage_disk(leader, "burn")


class FailingDiskTest(unittest.TestCase):
    """SC-13 in the node simulator: a write that fails stops the node, which says why and lets its data expire."""

    def test_a_node_whose_disk_fails_stops_with_the_reason_and_goes_stale_then_expired(self):
        sim, leader = stable(seed=4, config=raft.Config(stale_window_ms=3000))
        victim = next(i for i in sim.ids if i != leader)
        sim.fail_after(victim, 1)
        for k in range(3):
            put = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(bytes([10, 3, 0, k]))]))))
            req = sim.admin(leader, put, "f-%d" % k)
            self.assertTrue(sim.run_until(lambda: bool(sim.outcomes(req)), 3000))
        self.assertEqual([s["node"] for s in sim.stops], [victim])
        self.assertIn("disk failure", sim.stops[0]["reason"])
        self.assertIn("disk failure", sim.read(victim)["stopped"])  # the status view says why
        sim.run_for(600)  # the lease it still held runs out
        self.assertEqual(sim.regime_of(victim), "stale")
        sim.run_for(3500)
        self.assertEqual(sim.regime_of(victim), "expired")
        self.assertEqual(sim.query(victim, "www.example.com.")["rcode"], 2)
        self.assertEqual(sim.violations, [])  # the failure was asked for
        self.assertEqual(sim.regime_of(leader), "fresh")  # the others go on

    def test_a_node_that_stops_when_nobody_made_its_disk_fail_is_a_violation(self):
        sim, leader = stable(seed=4)
        victim = next(i for i in sim.ids if i != leader)
        sim.files[victim].fail_after(0)  # behind the simulator's back
        put = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(b"\x0a\x03\x00\x01")]))))
        req = sim.admin(leader, put, "g")
        sim.run_until(lambda: bool(sim.outcomes(req)), 3000)
        self.assertTrue(any("stopped" in v for v in sim.violations))
        self.assertEqual(sim.stops, [])

    def test_a_node_that_is_killed_and_started_again_is_whole(self):
        sim, leader = stable(seed=4)
        victim = next(i for i in sim.ids if i != leader)
        sim.fail_after(victim, 0)
        put = ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n("www.example.com."), TYPE_A, 60, [A(b"\x0a\x03\x00\x02")]))))
        req = sim.admin(leader, put, "h")
        sim.run_until(lambda: bool(sim.outcomes(req)), 3000)
        sim.crash(victim)
        sim.restart(victim)
        self.assertNotIn(victim, sim.stopped)
        self.assertTrue(sim.run_until(lambda: sim.regime_of(victim) == "fresh", 15000))
