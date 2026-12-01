"""The leader appends at most ``max_write_rate`` operations a second, so that no ID is forgotten while a signed request that carries it can be repeated.

The table of operation IDs keeps the last 100 000 by log order. A signed request is accepted for 300 s either side of the clock, so a copy of it can arrive
up to 600 s after the operation was appended (DS-03 8.4). Without a limit on the rate, a group that writes more than 100 000 / 600 = 166 operations a second
forgets an ID inside that time, and the copy is applied a second time (C4 broken). With the limit the table always keeps more than the window needs.
"""
import unittest

from p18.adapters.nodesim import NodeSim
from p18.adapters.storage_mem import MemFileStore
from p18.core import auth, node as nodemod, raft
from p18.core.dedup import CAP
from p18.core.state import ReplicatedState
from p18.core.store import Meta, recover

from tests.test_group_commit import stable, writes
from tests.test_node import a, create, put
from p18.core.codec import TYPE_A

WALL = 1_700_000_000_000


class SimTest(unittest.TestCase):
    def test_the_operations_past_the_burst_are_refused_and_are_not_in_the_log(self):
        sim, leader = stable_with(rate=10, burst=20)
        last = sim.nodes[leader].raft.last_index()
        ids = sim.admin_many(leader, writes(30))
        outcomes = [sim.outcomes(r)[0] for r in ids if sim.outcomes(r)]
        refused = [o for o in outcomes if o.status == "refused"]
        self.assertEqual({(o.status, o.code) for o in refused}, {("refused", "rate_limited")})
        self.assertEqual(len(refused), 30 - 19, "the bucket holds 20 and the zone took one")
        self.assertEqual(sim.nodes[leader].raft.last_index(), last + 19, "what was refused was not appended")
        self.assertEqual(sim.nodes[leader].counters[("admin_write_limited", ())], 11)
        self.assertEqual(sim.violations, [])

    def test_the_bucket_fills_again_at_the_rate(self):
        sim, leader = stable_with(rate=10, burst=20)
        sim.admin_many(leader, writes(40))
        sim.run_for(2000)  # 20 more tokens
        ids = sim.admin_many(leader, writes(30, prefix="later"))
        self.assertTrue(sim.run_until(lambda: all(sim.outcomes(r) for r in ids), 3000))
        statuses = [sim.outcomes(r)[0].status for r in ids]
        self.assertEqual((statuses.count("accepted"), statuses.count("refused")), (20, 10))

    def test_a_repeated_request_is_not_charged_and_gets_its_recorded_answer(self):
        sim, leader = stable_with(rate=10, burst=20)
        first = sim.admin_many(leader, writes(19))
        self.assertTrue(sim.run_until(lambda: all(sim.outcomes(r) for r in first), 3000))
        again = sim.admin_many(leader, writes(19))  # the bucket is empty: the same IDs and contents are answered from the table
        outcomes = [sim.outcomes(r)[0] for r in again]
        self.assertEqual({(o.status, o.duplicate) for o in outcomes}, {("accepted", True)})

    def test_a_follower_does_not_spend_the_bucket(self):
        sim, leader = stable_with(rate=10, burst=20)
        follower = next(i for i in sim.ids if i != leader)
        ids = sim.admin_many(follower, writes(30))
        self.assertEqual({sim.outcomes(r)[0].code for r in ids}, {"not_leader"})
        self.assertEqual(len(sim.admin_many(leader, writes(10, prefix="b"))), 10)
        self.assertEqual(sim.nodes[leader].counters[("admin_write_limited", ())], 0)


def stable_with(rate, burst, seed=3):
    sim = NodeSim(3, seed=seed, max_write_rate=rate, write_burst=burst)
    from tests.test_node import settle, submit

    settle(sim)
    leader = sim.leader()
    assert submit(sim, leader, create(), "zone").status == "accepted"
    assert sim.run_until(lambda: len({sim.nodes[i].raft.last_applied for i in sim.ids}) == 1, 5000)
    return sim, leader


class WindowTest(unittest.TestCase):
    """A scaled-down table and rate: the same arithmetic as the real ones, a thousand times faster to run."""

    CAP, RATE, BURST = 3100, 5, 5

    def core(self, rate):
        config = nodemod.NodeConfig("sim", "n0", (), boot_ms=1, raft=raft.Config(heartbeat_ms=10, election_min_ms=100, election_max_ms=200, lease_ms=30, stepdown_ms=30),
                                    bootstrap=True, max_write_rate=rate, write_burst=self.BURST)
        recovered, _ = recover(MemFileStore(), Meta("n0", "sim"))
        core = nodemod.NodeCore(config, recovered.store, lambda lo, hi: lo, state=ReplicatedState(cap=self.CAP))
        now = 0.0
        core.start(now, WALL)
        while not (core.raft.role == raft.LEADER and core.raft.commit_index >= core.raft.term_start_index):
            now += 20.0
            core.handle(nodemod.Tick(now, WALL + now))
        return core, now

    def run_at_full_speed(self, core, now, seconds):
        """Every second ask for four times what the limit allows. Returns [(time, op id)] of what was appended and the first ID forgotten before its window ended."""
        window_s = 2 * auth.TIME_WINDOW_S
        appended, forgotten, req = [], None, 0
        start = now
        for second in range(seconds):
            now = start + second * 1000.0
            core.handle(nodemod.Tick(now, WALL + now))
            batch = []
            for k in range(4 * self.RATE):
                req += 1
                batch.append(nodemod.AdminRequest(now, req, "admin", "id-%d" % req, put("h%d.example.com." % req, TYPE_A, 60, a("10.%d.%d.%d" % (req // 65536 % 256, req // 256 % 256, req % 256))), WALL + int(now)))
            replies = [x for x in core.handle(nodemod.AdminBatch(now, tuple(batch))) if isinstance(x, nodemod.AdminReply)]
            for reply in replies:
                if reply.outcome.status != "refused":
                    appended.append((now, "id-%d" % reply.req_id))
            while appended and now - appended[0][0] >= window_s * 1000.0 and forgotten is None:
                _, op_id = appended.pop(0)
                if core.state.lookup(op_id) is None:
                    forgotten = op_id
                    break
            if forgotten is not None:
                break
        return appended, forgotten

    def test_with_the_limit_no_id_is_forgotten_while_a_copy_of_its_request_is_valid(self):
        core, now = self.core(rate=self.RATE)
        self.assertLess(nodemod.write_window_operations(self.RATE, self.BURST), self.CAP)
        # the zone does not exist, so every put is Rejected: a rejected operation takes an ID as well
        _, forgotten = self.run_at_full_speed(core, now, 2 * auth.TIME_WINDOW_S + 100)
        self.assertIsNone(forgotten)
        self.assertGreater(core.counters[("admin_write_limited", ())], 0)

    def test_without_the_limit_the_same_load_forgets_an_ID_inside_the_window(self):
        core, now = self.core(rate=None)
        _, forgotten = self.run_at_full_speed(core, now, 2 * auth.TIME_WINDOW_S + 100)
        self.assertIsNotNone(forgotten, "this is what the limit is for")


class ConfigurationTest(unittest.TestCase):
    def build(self, **options):
        config = nodemod.NodeConfig("sim", "n0", (), boot_ms=1, raft=raft.Config(), bootstrap=True, **options)
        recovered, _ = recover(MemFileStore(), Meta("n0", "sim"))
        return nodemod.NodeCore(config, recovered.store, lambda lo, hi: lo)

    def test_the_defaults_leave_the_table_more_than_the_window_needs(self):
        self.build()
        self.assertLess(nodemod.write_window_operations(100, 1000), CAP)

    def test_a_rate_the_table_cannot_cover_does_not_start(self):
        with self.assertRaises(ValueError) as caught:
            self.build(max_write_rate=200)
        self.assertIn("table of operation IDs", str(caught.exception))

    def test_no_limit_is_allowed_and_nonsense_is_not(self):
        self.build(max_write_rate=None)
        for options in ({"max_write_rate": 0}, {"write_burst": 0}, {"max_write_rate": 1.5}):
            with self.assertRaises(ValueError, msg=str(options)):
                self.build(**options)


if __name__ == "__main__":
    unittest.main()
