"""The life of an operation in the logs of the nodes (R10.2): the same operation ID on every record, so that one change can be followed across nodes."""
import unittest

from p18.adapters.jsonl_sink import JsonlSink
from p18.adapters.nodesim import NodeSim
from p18.core import ops
from p18.core.codec import A, SOA, TYPE_A
from p18.core.names import parse_name


def n(text):
    return parse_name(text)[0]


def ok(result):
    value, error = result
    assert error is None, error
    return value


ZONE = n("example.com.")


def group(seed=3):
    sim = NodeSim(3, seed=seed, sink_factory=lambda node, clock: JsonlSink(clock=clock))
    assert sim.run_until(lambda: sim.leader() is not None and all(sim.regime_of(i) == "fresh" for i in sim.ids), 15000)
    return sim, sim.leader()


def create_zone():
    return ok(ops.make_create_zone(ZONE, SOA(n("ns1.example.com."), n("a.example.com."), 1, 1, 1, 1, 1), 300, [n("ns1.example.com.")], 300))


def put(name, last):
    return ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n(name), TYPE_A, 60, [A(bytes([10, 0, 0, last]))]))))


def submit(sim, node, op, op_id):
    request = sim.admin(node, op, op_id)
    assert sim.run_until(lambda: bool(sim.outcomes(request)), 3000)
    assert sim.run_until(lambda: len({sim.nodes[i].raft.last_applied for i in sim.ids}) == 1, 5000)
    return sim.outcomes(request)[0]


def of(sim, node, op_id, stage=None):
    return [r for r in sim.sinks[node].records if r.get("event") == "op" and r["op_id"] == op_id and (stage is None or r["stage"] == stage)]


class OperationLogTest(unittest.TestCase):
    def test_a_write_is_followed_from_the_leader_to_every_node_by_its_id(self):
        sim, leader = group()
        submit(sim, leader, create_zone(), "z1")
        outcome = submit(sim, leader, put("www.example.com.", 1), "w1")
        appended, replied = of(sim, leader, "w1", "appended"), of(sim, leader, "w1", "replied")
        self.assertEqual((len(appended), len(replied)), (1, 1))
        index = appended[0]["index"]
        self.assertEqual((replied[0]["status"], replied[0]["code"], replied[0]["index"]), ("accepted", outcome.code, index))
        for node in sim.ids:
            applied = of(sim, node, "w1", "applied")
            self.assertEqual(len(applied), 1, node)
            self.assertEqual((applied[0]["index"], applied[0]["accepted"], applied[0]["version"]), (index, True, outcome.version), node)
        self.assertLessEqual(appended[0]["t"], of(sim, leader, "w1", "applied")[0]["t"])
        for node in sim.ids:
            if node != leader:
                self.assertEqual(of(sim, node, "w1", "appended"), [], "only the leader appends")

    def test_the_record_of_a_rejected_write_says_so(self):
        sim, leader = group()
        submit(sim, leader, create_zone(), "z1")
        other = ok(ops.make_put_rrset(n("other.test."), ok(ops.make_put(n("www.other.test."), TYPE_A, 60, [A(b"\x0a\x00\x00\x01")]))))
        submit(sim, leader, other, "bad")
        for node in sim.ids:
            applied = of(sim, node, "bad", "applied")
            self.assertEqual([(a["accepted"], a["code"]) for a in applied], [(False, applied[0]["code"])], node)
            self.assertFalse(applied[0]["accepted"])
        self.assertEqual(of(sim, leader, "bad", "replied")[0]["status"], "rejected")

    def test_a_refusal_by_a_follower_is_logged_with_the_id_and_does_not_appear_as_appended(self):
        sim, leader = group()
        follower = next(i for i in sim.ids if i != leader)
        request = sim.admin(follower, create_zone(), "z-f")
        self.assertTrue(sim.run_until(lambda: bool(sim.outcomes(request)), 3000))
        replied = of(sim, follower, "z-f")
        self.assertEqual([(r["stage"], r["status"], r["code"]) for r in replied], [("replied", "refused", "not_leader")])
        for node in sim.ids:
            self.assertEqual(of(sim, node, "z-f", "appended") + of(sim, node, "z-f", "applied"), [], node)

    def test_a_repeated_id_is_answered_again_and_appended_once(self):
        sim, leader = group()
        submit(sim, leader, create_zone(), "z1")
        submit(sim, leader, put("www.example.com.", 1), "w1")
        again = submit(sim, leader, put("www.example.com.", 1), "w1")
        self.assertTrue(again.duplicate)
        self.assertEqual(len(of(sim, leader, "w1", "appended")), 1)
        self.assertEqual(len(of(sim, leader, "w1", "replied")), 2)
        for node in sim.ids:
            self.assertEqual(len(of(sim, node, "w1", "applied")), 1, node)

    def test_the_records_carry_no_operation_content(self):
        sim, leader = group()
        submit(sim, leader, create_zone(), "z1")
        submit(sim, leader, put("secret-name.example.com.", 9), "w1")
        for node in sim.ids:
            text = str(sim.sinks[node].records)
            self.assertNotIn("secret-name", text)
            self.assertNotIn("10.0.0.9", text)


if __name__ == "__main__":
    unittest.main()
