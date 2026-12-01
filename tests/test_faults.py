"""The faults inside a node (docs/testing/test-plan.md section 7): each command changes what it says, a bad command changes nothing,
and a group of runtimes that are told to partition, pause or corrupt behaves as the scenarios expect."""
import time
import unittest

from p18.adapters.faults import DriftClock, Faults
from p18.adapters.noanswer import NoAnswer
from p18.adapters.runtime import monotonic_ms
from p18.core import raft
from p18.core.view import Regime, regime

from tests.test_runtime import Cluster, create, put, wait_for


class Recorder:
    def __init__(self):
        self.sent = []

    def send(self, dst, frame):
        self.sent.append((dst, frame))


def faulty(seed=1):
    faults = Faults(monotonic_ms, seed)
    inner = Recorder()
    return faults, faults.wrap_transport(inner), inner


class TransportTest(unittest.TestCase):
    def test_by_default_every_frame_goes_through(self):
        _, net, inner = faulty()
        for i in range(10):
            net.send("n1", b"x%d" % i)
        self.assertEqual(len(inner.sent), 10)

    def test_a_blocked_peer_gets_nothing_and_the_others_do(self):
        faults, net, inner = faulty()
        self.assertTrue(faults.apply({"do": "block", "peers": ["n1"]})["ok"])
        net.send("n1", b"a")
        net.send("n2", b"b")
        self.assertEqual(inner.sent, [("n2", b"b")])
        faults.apply({"do": "heal"})
        net.send("n1", b"c")
        self.assertEqual(len(inner.sent), 2)

    def test_loss_drops_about_the_rate(self):
        faults, net, inner = faulty()
        faults.apply({"do": "loss", "rate": 0.3})
        for _ in range(2000):
            net.send("n1", b"x")
        self.assertTrue(1100 < len(inner.sent) < 1700, len(inner.sent))
        faults.apply({"do": "loss", "rate": 1})
        before = len(inner.sent)
        net.send("n1", b"x")
        self.assertEqual(len(inner.sent), before)

    def test_duplicates_send_twice(self):
        faults, net, inner = faulty()
        faults.apply({"do": "duplicate", "rate": 1})
        net.send("n1", b"x")
        self.assertEqual(len(inner.sent), 2)

    def test_delay_holds_a_frame_and_can_reorder(self):
        faults, net, inner = faulty()
        faults.apply({"do": "delay", "min": 40, "max": 60})
        start = time.monotonic()
        net.send("n1", b"x")
        self.assertEqual(inner.sent, [])
        self.assertTrue(wait_for(lambda: len(inner.sent) == 1, 2.0))
        self.assertGreaterEqual(time.monotonic() - start, 0.035)
        faults.apply({"do": "delay", "min": 0, "max": 0})
        net.send("n1", b"y")
        self.assertEqual(len(inner.sent), 2)

    def test_a_paused_node_sends_nothing(self):
        faults, net, inner = faulty()
        faults.apply({"do": "pause"})
        net.send("n1", b"x")
        self.assertEqual(inner.sent, [])
        faults.apply({"do": "resume"})
        net.send("n1", b"x")
        self.assertEqual(len(inner.sent), 1)

    def test_the_same_seed_drops_the_same_frames(self):
        runs = []
        for _ in range(2):
            faults, net, inner = faulty(seed=5)
            faults.apply({"do": "loss", "rate": 0.5})
            for i in range(50):
                net.send("n1", b"%d" % i)
            runs.append(inner.sent)
        self.assertEqual(runs[0], runs[1])


class ClockTest(unittest.TestCase):
    def test_a_clock_that_drifts_does_not_jump(self):
        t = [1000.0]
        clock = DriftClock(lambda: t[0])
        t[0] = 1100.0
        before = clock()
        clock.set_rate(2.0)
        self.assertAlmostEqual(clock(), before, places=6)
        t[0] = 1200.0
        self.assertAlmostEqual(clock() - before, 200.0, places=6)
        clock.set_rate(0.5)
        t[0] = 1300.0
        self.assertAlmostEqual(clock() - before, 250.0, places=6)


class CommandTest(unittest.TestCase):
    def test_a_bad_command_says_why_and_changes_nothing(self):
        faults, net, _ = faulty()
        for command in (None, [], {}, {"do": "explode"}, {"do": "loss"}, {"do": "loss", "rate": 2}, {"do": "loss", "rate": "x"}, {"do": "loss", "rate": True},
                        {"do": "delay", "min": 5, "max": 1}, {"do": "delay", "min": -1, "max": 1}, {"do": "delay", "min": 0, "max": 10 ** 9},
                        {"do": "drift", "rate": 5}, {"do": "block"}, {"do": "block", "peers": "n1"}, {"do": "block", "peers": [1]},
                        {"do": "corrupt", "zone": "example.com.", "name": "www.example.com.", "value": "1.1.1.1"}):
            with self.subTest(command=command):
                answer = faults.apply(command)
                self.assertFalse(answer["ok"])
                self.assertIn("error", answer)
        self.assertEqual((net.blocked, net.loss, net.delay, faults.clock.rate, faults.paused), (frozenset(), 0.0, (0, 0), 1.0, False))

    def test_the_state_comes_back_with_every_answer(self):
        faults, _, _ = faulty()
        answer = faults.apply({"do": "loss", "rate": 0.25})
        self.assertEqual((answer["ok"], answer["loss"]), (True, 0.25))

    def test_reset_removes_every_fault(self):
        faults, net, _ = faulty()
        for command in ({"do": "block", "peers": ["n1"]}, {"do": "loss", "rate": 0.5}, {"do": "duplicate", "rate": 0.5}, {"do": "delay", "min": 1, "max": 2},
                        {"do": "drift", "rate": 1.5}, {"do": "pause"}):
            faults.apply(command)
        faults.apply({"do": "reset"})
        self.assertEqual((net.blocked, net.loss, net.duplicate, net.delay, faults.clock.rate, faults.paused), (frozenset(), 0.0, 0.0, (0, 0), 1.0, False))

    def test_a_node_without_faults_refuses_them(self):
        from p18.adapters.runtime import NodeRuntime
        from p18.adapters.storage_mem import MemFileStore
        from p18.core import node as nodemod
        from tests.test_runtime import FAST

        runtime = NodeRuntime.recover(nodemod.NodeConfig("c", "n0", (), boot_ms=1, raft=FAST, bootstrap=True), MemFileStore(), Recorder())
        self.assertFalse(runtime.fault({"do": "pause"})["ok"])


class FaultyGroup(Cluster):
    def build(self, node_id, **options):
        return super().build(node_id, faults=Faults(monotonic_ms, seed=hash(node_id) & 0xFFFF), **options)

    def partition(self, groups):
        for group in groups:
            for node_id in group:
                self.runtimes[node_id].fault({"do": "block", "peers": [i for i in self.ids if i not in group]})

    def heal(self):
        for runtime in self.runtimes.values():
            runtime.fault({"do": "heal"})


class GroupTest(unittest.TestCase):
    def setUp(self):
        self.c = FaultyGroup(3).start()
        self.addCleanup(self.c.stop)
        self.assertTrue(wait_for(lambda: self.c.leader() and self.c.fresh()), "no stable leader")
        leader = self.c.leader()
        self.assertEqual(self.c.runtimes[leader].admin(create(), "z").code, "applied")
        self.assertEqual(self.c.runtimes[leader].admin(put("www.example.com.", 1), "w").code, "applied")
        self.assertTrue(wait_for(lambda: len({r._core.raft.last_applied for r in self.c.runtimes.values()}) == 1))

    def regime_of(self, node_id):
        runtime = self.c.runtimes[node_id]
        return regime(runtime.view, runtime._clock())

    def test_a_partition_made_of_blocks_cuts_both_ways_and_heals(self):
        c = self.c
        old = c.leader()
        rest = [i for i in c.ids if i != old]
        c.partition([[old], rest])
        self.assertTrue(wait_for(lambda: c.leader() in rest and c.fresh(rest), 15.0), "the majority did not elect a leader")
        self.assertTrue(wait_for(lambda: self.regime_of(old) is not Regime.FRESH, 5.0))
        self.assertTrue(wait_for(lambda: c.runtimes[old]._core.raft.role != raft.LEADER, 5.0), "the cut-off leader did not step down")
        c.heal()
        self.assertTrue(wait_for(lambda: c.fresh() and len({r._core.raft.last_applied for r in c.runtimes.values()}) == 1, 15.0))

    def test_a_paused_node_neither_answers_nor_leads_and_catches_up_after(self):
        c = self.c
        leader = c.leader()
        follower = next(i for i in c.ids if i != leader)
        c.runtimes[follower].fault({"do": "pause"})
        with self.assertRaises(Exception):
            c.dig(follower, "www.example.com.")  # no answer: the socket times out
        with self.assertRaises(NoAnswer):  # a paused node answers nothing: the read says so, it does not say "not found"
            c.runtimes[follower].read("status", timeout=0.3)
        self.assertEqual(c.runtimes[leader].admin(put("www.example.com.", 2), "w2").code, "applied")  # two of three still commit
        c.runtimes[follower].fault({"do": "resume"})
        self.assertTrue(wait_for(lambda: c.runtimes[follower]._core.raft.last_applied == c.runtimes[leader]._core.raft.last_applied, 10.0))
        self.assertEqual(c.dig(follower, "www.example.com.").answers[0].rdata.address, bytes([10, 0, 0, 2]))

    def test_a_paused_leader_steps_down_when_it_wakes(self):
        c = self.c
        old = c.leader()
        rest = [i for i in c.ids if i != old]
        c.runtimes[old].fault({"do": "pause"})
        self.assertTrue(wait_for(lambda: c.leader() in rest and c.fresh(rest), 15.0))
        c.runtimes[old].fault({"do": "resume"})
        self.assertTrue(wait_for(lambda: c.runtimes[old]._core.raft.role != raft.LEADER, 5.0))
        self.assertTrue(wait_for(lambda: c.fresh(), 15.0))

    def test_a_corrupted_record_makes_its_zone_servfail_on_that_node_only(self):
        c = self.c
        leader = c.leader()
        victim = next(i for i in c.ids if i != leader)
        answer = c.runtimes[victim].fault({"do": "corrupt", "zone": "example.com.", "name": "www.example.com.", "value": "10.9.9.9"})
        self.assertTrue(answer["ok"], answer)
        self.assertTrue(wait_for(lambda: c.dig(victim, "www.example.com.").header.rcode == 2, 10.0), "the divergence was not found")
        for node_id in c.ids:
            if node_id != victim:
                self.assertEqual(c.dig(node_id, "www.example.com.").header.rcode, 0)

    def test_corrupting_what_is_not_there_is_an_error(self):
        answer = self.c.runtimes["n0"].fault({"do": "corrupt", "zone": "other.test.", "name": "www.other.test.", "value": "1.1.1.1"})
        self.assertFalse(answer["ok"])
        answer = self.c.runtimes["n0"].fault({"do": "corrupt", "zone": "example.com.", "name": "www.example.com.", "value": "not an address"})
        self.assertFalse(answer["ok"])

    def test_a_drifting_clock_moves_the_regime_of_that_node(self):
        c = self.c
        victim = next(i for i in c.ids if i != c.leader())
        before = c.runtimes[victim]._clock()
        c.runtimes[victim].fault({"do": "drift", "rate": 2.0})
        time.sleep(0.3)
        self.assertGreater(c.runtimes[victim]._clock() - before, 450)  # 300 ms of real time pass as about 600 ms


if __name__ == "__main__":
    unittest.main()
