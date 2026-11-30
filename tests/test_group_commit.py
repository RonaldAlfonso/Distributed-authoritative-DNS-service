"""Group commit: the administrative requests the loop finds waiting together are decided one by one but written to the log once and sent once.

Before, every request was its own write to disk and its own frame to each peer, and every frame carried the whole suffix of the log that no
peer had acknowledged yet: with 100 requests in flight the leader sent about 80 times the entries the clients had asked for.
"""
import unittest

from p18.adapters.nodesim import NodeSim
from p18.core import msg, node as nodemod, raft
from p18.core.codec import TYPE_A

from tests.test_node import ZONE, a, create, put, settle, submit


def stable(seed=3):
    sim = NodeSim(3, seed=seed)
    settle(sim)
    leader = sim.leader()
    assert submit(sim, leader, create(), "zone").status == "accepted"
    assert sim.run_until(lambda: len({sim.nodes[i].raft.last_applied for i in sim.ids}) == 1, 5000)
    return sim, leader


def writes(count, prefix="w"):
    return [(put("%s%d.example.com." % (prefix, i), TYPE_A, 60, a("10.0.%d.%d" % (i // 250, i % 250 + 1))), "%s-%d" % (prefix, i)) for i in range(count)]


class CountingStore:
    """Wraps what the leader's raft writes to, counting the writes of the log."""

    def __init__(self, inner):
        self.inner, self.suffix_writes = inner, []

    def replace_log_suffix(self, from_index, entries):
        self.suffix_writes.append((from_index, len(entries)))
        return self.inner.replace_log_suffix(from_index, entries)

    def __getattr__(self, name):
        return getattr(self.inner, name)


class GroupCommitTest(unittest.TestCase):
    def test_a_batch_is_one_write_of_the_log_and_one_frame_to_each_peer(self):
        sim, leader = stable()
        raft_node = sim.nodes[leader].raft
        raft_node.storage = CountingStore(raft_node.storage)
        shipped = []
        original = sim._send

        def spy(src, dst, frame, original=original):
            envelope, error = msg.decode_frame(frame, sim.cluster, sim.key)
            if error is None and src == leader and isinstance(envelope.message, msg.AppendEntries) and envelope.message.entries:
                shipped.append((dst, len(envelope.message.entries)))
            original(src, dst, frame)

        sim._send = spy
        ids = sim.admin_many(leader, writes(20))
        self.assertEqual(raft_node.storage.suffix_writes, [(raft_node.last_index() - 19, 20)], "one write, for the twenty entries")
        self.assertEqual(sorted(shipped), [(i, 20) for i in sorted(sim.ids) if i != leader], "one frame to each peer, with the twenty entries")
        self.assertTrue(sim.run_until(lambda: all(sim.outcomes(r) for r in ids), 3000))
        self.assertEqual([sim.outcomes(r)[0].status for r in ids], ["accepted"] * 20)
        self.assertEqual(sorted(o.index for o in (sim.outcomes(r)[0] for r in ids)), list(range(raft_node.last_index() - 19, raft_node.last_index() + 1)))
        self.assertEqual(sim.nodes[leader].counters[("admin_batch", ())], 2, "the zone and the twenty")
        self.assertEqual(sim.violations, [])

    def test_every_node_ends_with_the_same_state_as_if_the_requests_had_come_alone(self):
        sim, leader = stable(seed=5)
        ids = sim.admin_many(leader, writes(30))
        self.assertTrue(sim.run_until(lambda: all(sim.outcomes(r) for r in ids), 3000))
        self.assertTrue(sim.run_until(lambda: len({sim.nodes[i].raft.last_applied for i in sim.ids}) == 1, 3000))
        zones = {i: sim.nodes[i].state.zones()[ZONE].version for i in sim.ids}
        self.assertEqual(len(set(zones.values())), 1)
        self.assertEqual(sim.violations, [])

    def test_the_decisions_inside_a_batch_are_those_of_requests_that_came_alone(self):
        sim, leader = stable()
        first = writes(1, "dup")[0]
        again_same = first  # the same ID and the same request, in the same batch: it is already being appended
        again_other = (put("other.example.com.", TYPE_A, 60, a("10.9.9.9")), first[1])  # the same ID with another request
        fine = writes(1, "fine")[0]
        ids = sim.admin_many(leader, [first, again_same, again_other, fine])
        self.assertTrue(sim.run_until(lambda: all(sim.outcomes(r) for r in ids), 3000))
        got = [(sim.outcomes(r)[0].status, sim.outcomes(r)[0].code) for r in ids]
        self.assertEqual(got[0][0], "accepted")
        self.assertEqual(got[1], ("unknown", "unknown"))
        self.assertEqual(got[2], ("refused", "id_reused"))
        self.assertEqual(got[3][0], "accepted")
        self.assertEqual(sim.nodes[leader].counters[("admin_appended", ())], 3, "the zone, the first and the fine one: the others never reached the log")

    def test_a_retry_after_the_batch_gets_the_recorded_outcome(self):
        sim, leader = stable()
        batch = writes(5)
        ids = sim.admin_many(leader, batch)
        self.assertTrue(sim.run_until(lambda: all(sim.outcomes(r) for r in ids), 3000))
        retry = sim.admin_many(leader, batch[:2])
        outcomes = [sim.outcomes(r)[0] for r in retry]
        self.assertTrue(all(o.duplicate and o.status == "accepted" for o in outcomes))

    def test_a_follower_refuses_the_whole_batch_and_says_where_the_leader_is(self):
        sim, leader = stable()
        follower = next(i for i in sim.ids if i != leader)
        ids = sim.admin_many(follower, writes(3))
        for r in ids:
            outcome = sim.outcomes(r)[0]
            self.assertEqual((outcome.status, outcome.code, outcome.leader), ("refused", "not_leader", leader))

    def test_a_group_of_one_answers_every_request_of_a_batch(self):
        from p18.adapters.storage_mem import MemFileStore
        from p18.core.store import Meta, recover

        config = nodemod.NodeConfig("sim", "n0", (), boot_ms=1, raft=raft.Config(heartbeat_ms=10, election_min_ms=100, election_max_ms=200, lease_ms=30, stepdown_ms=30), bootstrap=True)
        recovered, _ = recover(MemFileStore(), Meta("n0", "sim"))
        core = nodemod.NodeCore(config, recovered.store, lambda lo, hi: lo)
        now = 0.0
        core.start(now, 1_700_000_000_000)
        while not (core.raft.role == raft.LEADER and core.raft.commit_index >= core.raft.term_start_index):
            now += 20.0
            core.handle(nodemod.Tick(now, 1_700_000_000_000 + now))
        requests = tuple(nodemod.AdminRequest(now, i, "admin", "op%d" % i, op, 1_700_000_000_000) for i, op in enumerate([create()] + [p for p, _ in writes(4)]))
        replies = [x for x in core.handle(nodemod.AdminBatch(now, requests)) if isinstance(x, nodemod.AdminReply)]
        self.assertEqual(sorted(x.req_id for x in replies), [0, 1, 2, 3, 4])
        self.assertEqual({x.outcome.status for x in replies}, {"accepted"}, "the entries commit and apply inside the one write")


class DigestsOnHeartbeatsTest(unittest.TestCase):
    def test_the_zone_hashes_ride_on_the_heartbeats_and_not_on_the_frames_that_carry_entries(self):
        sim, leader = stable()
        seen = {"heartbeat": [], "entries": []}
        original = sim._send

        def spy(src, dst, frame, original=original):
            envelope, error = msg.decode_frame(frame, sim.cluster, sim.key)
            if error is None and src == leader and isinstance(envelope.message, msg.AppendEntries):
                seen["entries" if envelope.message.entries else "heartbeat"].append(len(envelope.message.digests))
            original(src, dst, frame)

        sim._send = spy
        ids = sim.admin_many(leader, writes(3))
        sim.run_for(500)
        self.assertTrue(all(sim.outcomes(r) for r in ids))
        self.assertTrue(seen["entries"] and seen["heartbeat"])
        self.assertEqual(set(seen["entries"]), {0})
        self.assertEqual(set(seen["heartbeat"]), {1}, "one zone")


if __name__ == "__main__":
    unittest.main()
