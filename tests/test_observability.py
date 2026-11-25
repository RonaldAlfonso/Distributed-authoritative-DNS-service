"""The metrics of a node and what the event files of a run give (A6; R10.1 to R10.3)."""
import io
import json
import os
import sys
import tempfile
import unittest

from p18.adapters import observability
from p18.adapters.jsonl_sink import JsonlSink
from p18.adapters.nodesim import NodeSim
from p18.core import ops
from p18.core.codec import A, SOA, TYPE_A
from p18.core.names import parse_name

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_admin_auth_http import KEYS, READER, ROOT, BLIND, without  # noqa: E402
from test_admin_http import CREATE, call, put  # noqa: E402
from test_runtime import Cluster, wait_for  # noqa: E402
from p18.core import auth  # noqa: E402


def n(text):
    return parse_name(text)[0]


STATUS = {
    "node": "n1", "role": "leader", "term": 4, "leader": "n1", "regime": "fresh", "starting": False,
    "commit_index": 12, "last_index": 12, "last_applied": 12, "base": 5, "last_snapshot": 5, "recovery_ms": 230,
    "replication": {"n2": {"match_index": 12, "lag_entries": 0}, "n3": {"match_index": 9, "lag_entries": 3}},
    "zone_states": {"example.com.": {"state": "current", "reason": None, "since_ms": 1000, "since_wall_ms": 5000, "lag_entries": 0, "lease_left_ms": 250, "version": 12}},
    "counters": {"operation,code=applied": 3, "operation,code=no_such_zone": 1, "admin_reply,code=applied,status=accepted": 3,
                 "admin_reply,code=not_leader,status=refused": 2, "admin_reply,code=no_such_zone,status=rejected": 1, "frame_sent,type=AppendEntries": 99},
}
STATS = {
    "boot_ms": 777, "inbox_dropped": 1, "inbox_high_water": 9, "outbound_dropped": 2, "send_errors": 3, "admin_rate_limited": 4,
    "queues": {"inbox_now": 0, "inbox_bound": 1024, "admin_now": 0, "admin_bound": 256, "outbound_now": {"n2": 0}},
    "dns": {"rcodes": {0: 90, 3: 6, 5: 4}, "aa_answers": 95, "udp_received": 80, "tcp_queries": 20, "udp_queue_full": 2, "tcp_rejected": 1},
    "disk": {"flushes": 7, "flush_ms_total": 3.5},
}


class ShapeTest(unittest.TestCase):
    def setUp(self):
        self.doc = observability.shape(STATUS, STATS, 123456)

    def test_the_state_of_the_node_and_the_log_are_copied_from_the_status(self):
        d = self.doc
        self.assertEqual((d["schema"], d["node"], d["time_ms"], d["boot_ms"]), (1, "n1", 123456, 777))
        self.assertEqual((d["role"], d["term"], d["leader"], d["regime"], d["starting"]), ("leader", 4, "n1", "fresh", False))
        self.assertEqual((d["commit_index"], d["last_index"], d["last_applied"], d["log_base"], d["last_snapshot"], d["recovery_ms"]), (12, 12, 12, 5, 5, 230))

    def test_the_lag_of_each_follower_and_the_state_of_each_zone_are_there(self):
        self.assertEqual(self.doc["replication"]["n3"], {"match_index": 9, "lag_entries": 3})
        self.assertEqual(self.doc["zones"]["example.com."]["state"], "current")

    def test_queries_are_counted_by_name_of_rcode_with_the_share_answered_with_authority(self):
        q = self.doc["queries"]
        self.assertEqual(q["by_rcode"], {"NOERROR": 90, "NXDOMAIN": 6, "REFUSED": 4})
        self.assertEqual((q["answered"], q["aa"], q["aa_share"], q["udp"], q["tcp"], q["shed"]), (100, 95, 0.95, 80, 20, 3))

    def test_the_share_is_none_and_not_a_division_by_zero_when_nothing_was_answered(self):
        doc = observability.shape(STATUS, {**STATS, "dns": {}}, 1)
        self.assertEqual((doc["queries"]["answered"], doc["queries"]["aa_share"]), (0, None))

    def test_operations_are_counted_by_outcome_and_the_requests_by_status(self):
        o = self.doc["operations"]
        self.assertEqual(o["applied_by_code"], {"applied": 3, "no_such_zone": 1})
        self.assertEqual(o["answered_by_status"], {"accepted": 3, "refused": 2, "rejected": 1})

    def test_the_runtime_numbers_and_the_disk_are_there_and_the_disk_only_when_it_is_metered(self):
        r = self.doc["runtime"]
        self.assertEqual((r["inbox_dropped"], r["inbox_high_water"], r["outbound_dropped"], r["send_errors"], r["admin_rate_limited"]), (1, 9, 2, 3, 4))
        self.assertEqual(r["queues"]["admin_bound"], 256)
        self.assertEqual(self.doc["disk"]["flushes"], 7)
        stats = dict(STATS)
        del stats["disk"]
        self.assertNotIn("disk", observability.shape(STATUS, stats, 1))

    def test_an_unknown_rcode_has_a_name_and_the_document_is_json(self):
        doc = observability.shape(STATUS, {**STATS, "dns": {"rcodes": {9: 1}}}, 1)
        self.assertEqual(doc["queries"]["by_rcode"], {"RCODE9": 1})
        json.dumps(doc)

    def test_a_follower_has_no_replication_to_report(self):
        doc = observability.shape({**STATUS, "role": "follower", "replication": {}}, STATS, 1)
        self.assertEqual(doc["replication"], {})


class OpenEndpointTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = Cluster(3, admin_host="127.0.0.1").start()
        assert wait_for(lambda: cls.cluster.leader() and cls.cluster.fresh()), "no stable leader"
        cls.leader_id = cls.cluster.leader()
        leader = cls.cluster.runtimes[cls.leader_id]
        assert call(leader, "POST", "/v1/ops", {"id": "z1", "op": CREATE})[0] == 200
        assert call(leader, "POST", "/v1/ops", {"id": "w1", "op": put("www", "192.0.2.1")})[0] == 200
        assert call(leader, "POST", "/v1/ops", {"id": "bad1", "op": {**put("www", "192.0.2.1"), "zone": "nope.test."}})[0] in (200, 404, 409, 422)
        for node in cls.cluster.ids:
            assert wait_for(lambda: cls.cluster.dig(node, "www.example.com.").header.rcode == 0)
            cls.cluster.dig(node, "missing.example.com.")
            cls.cluster.dig(node, "www.nowhere.test.")

    @classmethod
    def tearDownClass(cls):
        cls.cluster.stop()

    def metrics(self, node):
        status, body = call(self.cluster.runtimes[node], "GET", "/v1/metrics")
        self.assertEqual(status, 200, body)
        return body

    def test_the_leader_reports_its_role_the_lag_of_both_followers_and_what_it_applied(self):
        m = self.metrics(self.leader_id)
        self.assertEqual((m["role"], m["regime"], m["starting"]), ("leader", "fresh", False))
        self.assertEqual(sorted(m["replication"]), sorted(i for i in self.cluster.ids if i != self.leader_id))
        self.assertTrue(wait_for(lambda: all(v["lag_entries"] == 0 for v in self.metrics(self.leader_id)["replication"].values())))
        self.assertGreaterEqual(m["operations"]["applied_by_code"].get("applied", 0), 2)
        self.assertGreaterEqual(m["operations"]["answered_by_status"].get("accepted", 0), 2)

    def test_every_node_reports_the_zone_current_and_the_time_it_took_to_recover(self):
        for node in self.cluster.ids:
            m = self.metrics(node)
            self.assertEqual(m["zones"]["example.com."]["state"], "current", node)
            self.assertIsNotNone(m["recovery_ms"], node)
            self.assertEqual(m["last_applied"], m["commit_index"], node)

    def test_the_queries_answered_are_counted_by_rcode_and_the_share_with_authority_is_high(self):
        for node in self.cluster.ids:
            q = self.metrics(node)["queries"]
            self.assertGreaterEqual(q["by_rcode"].get("NOERROR", 0), 1, node)
            self.assertGreaterEqual(q["by_rcode"].get("NXDOMAIN", 0), 1, node)
            self.assertGreaterEqual(q["by_rcode"].get("REFUSED", 0), 1, node)
            self.assertEqual(q["answered"], sum(q["by_rcode"].values()))
            self.assertGreater(q["aa_share"], 0.5)
            self.assertLess(q["aa_share"], 1.0, "a REFUSED for a name the node does not serve has no AA")

    def test_a_follower_has_no_replication_and_the_document_changes_between_two_reads(self):
        follower = next(i for i in self.cluster.ids if i != self.leader_id)
        first = self.metrics(follower)
        self.assertEqual(first["replication"], {})
        self.cluster.dig(follower, "www.example.com.")
        second = self.metrics(follower)
        self.assertGreater(second["queries"]["answered"], first["queries"]["answered"])


class SignedEndpointTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = Cluster(3, admin_host="127.0.0.1", admin_keys=KEYS).start()
        assert wait_for(lambda: cls.cluster.leader() and cls.cluster.fresh()), "no stable leader"
        cls.runtime = cls.cluster.runtimes[cls.cluster.leader()]
        assert ROOT.post(cls.runtime, "zone-1", CREATE).status == 200

    @classmethod
    def tearDownClass(cls):
        cls.cluster.stop()

    def test_a_reader_gets_the_metrics_and_the_answer_is_signed(self):
        reply = READER.get(self.runtime, "/v1/metrics")
        self.assertEqual(reply.status, 200)
        self.assertEqual(reply.body["schema"], observability.SCHEMA)
        self.assertTrue(READER.verified(reply))

    def test_no_signature_is_401_and_a_key_with_no_read_grant_is_403(self):
        self.assertEqual(ROOT.get(self.runtime, "/v1/metrics", change=without(auth.HEADER_SIGNATURE)).status, 401)
        reply = BLIND.get(self.runtime, "/v1/metrics")
        self.assertEqual((reply.status, reply.body["code"]), (403, "forbidden"))

    def test_the_metrics_do_not_carry_a_key_or_zone_content(self):
        text = json.dumps(READER.get(self.runtime, "/v1/metrics").body)
        for secret in ("a1" * 32, "c3" * 32, "root-1", "reader-1", "192.0.2"):
            self.assertNotIn(secret, text)


def sim_group():
    sim = NodeSim(3, seed=5, sink_factory=lambda node, clock: JsonlSink(clock=clock))
    assert sim.run_until(lambda: sim.leader() is not None and all(sim.regime_of(i) == "fresh" for i in sim.ids), 15000)
    leader = sim.leader()
    create = ops.make_create_zone(n("example.com."), SOA(n("ns1.example.com."), n("a.example.com."), 1, 1, 1, 1, 1), 300, [n("ns1.example.com.")], 300)[0]
    for k, op in enumerate([create] + [ops.make_put_rrset(n("example.com."), ops.make_put(n("w%d.example.com." % i), TYPE_A, 60, [A(bytes([10, 0, 0, i]))])[0])[0] for i in range(1, 6)]):
        request = sim.admin(leader, op, "op-%d" % k)
        assert sim.run_until(lambda: bool(sim.outcomes(request)), 3000)
    assert sim.run_until(lambda: len({sim.nodes[i].raft.last_applied for i in sim.ids}) == 1, 5000)
    return sim, leader


def records_of(sim):
    return [r for node in sim.ids for r in sim.sinks[node].records]


class RunEventsTest(unittest.TestCase):
    def test_the_propagation_delay_is_computed_by_node_from_the_events_alone(self):
        sim, leader = sim_group()
        result = observability.propagation(records_of(sim))
        self.assertEqual(result["operations"], 6)
        self.assertEqual(sorted(result["by_node"]), sorted(sim.ids))
        for node, row in result["by_node"].items():
            self.assertEqual(row["count"], 6, node)
            self.assertLessEqual(row["p50"], row["p99"])
            self.assertLessEqual(row["p99"], row["max"])
        self.assertLessEqual(result["by_node"][leader]["max"], max(r["max"] for r in result["by_node"].values()))

    def test_the_life_of_one_operation_is_followed_across_the_nodes_in_time_order(self):
        sim, leader = sim_group()
        life = observability.trace(records_of(sim), "op-3")
        self.assertEqual(life[0]["stage"], "appended")
        self.assertEqual(life[0]["node"], leader)
        self.assertEqual(sorted(r["node"] for r in life if r["stage"] == "applied"), sorted(sim.ids))
        self.assertEqual([r["stage"] for r in life if r["node"] == leader and r["stage"] == "replied"], ["replied"])
        self.assertEqual([r["t"] for r in life], sorted(r["t"] for r in life))
        self.assertEqual(observability.trace(records_of(sim), "no-such-op"), [])

    def test_known_delays_come_out_as_they_went_in_and_rejected_and_repeated_ones_do_not_count(self):
        def rec(stage, node, t, op="a", **extra):
            return {"event": "op", "stage": stage, "node": node, "t": t, "op_id": op, **extra}

        records = [rec("appended", "n1", 1000), rec("applied", "n1", 1010, accepted=True), rec("applied", "n2", 1040, accepted=True),
                   rec("applied", "n2", 9999, accepted=True),  # applied again after a restart
                   rec("appended", "n1", 2000, op="b"), rec("applied", "n1", 2005, op="b", accepted=False),  # rejected
                   rec("applied", "n3", 3000, op="orphan", accepted=True),  # no appended record
                   {"event": "role", "t": 5}, {"event": "op", "stage": "applied", "op_id": 7, "t": 1}]
        result = observability.propagation(records)
        self.assertEqual(result["operations"], 2)
        self.assertEqual(result["by_node"], {"n1": {"count": 1, "p50": 10, "p95": 10, "p99": 10, "max": 10},
                                             "n2": {"count": 1, "p50": 40, "p95": 40, "p99": 40, "max": 40}})

    def test_an_operation_lost_with_a_leader_and_sent_again_counts_from_the_append_that_committed(self):
        records = [{"event": "op", "stage": "appended", "node": "n1", "t": 100, "op_id": "a"},   # the leader that lost it
                   {"event": "op", "stage": "appended", "node": "n2", "t": 900, "op_id": "a"},   # the new leader
                   {"event": "op", "stage": "applied", "node": "n2", "t": 930, "op_id": "a", "accepted": True},
                   {"event": "op", "stage": "applied", "node": "n3", "t": 950, "op_id": "a", "accepted": True}]
        by_node = observability.propagation(records)["by_node"]
        self.assertEqual((by_node["n2"]["max"], by_node["n3"]["max"]), (30, 50))

    def test_a_clock_that_runs_backwards_never_gives_a_negative_delay(self):
        records = [{"event": "op", "stage": "appended", "node": "n1", "t": 100, "op_id": "a"},
                   {"event": "op", "stage": "applied", "node": "n2", "t": 90, "op_id": "a", "accepted": True}]
        self.assertEqual(observability.propagation(records)["by_node"]["n2"]["max"], 0)


class StatusOfTheCoreTest(unittest.TestCase):
    def test_the_replication_lag_is_the_leaders_and_a_node_that_stepped_down_reports_none(self):
        sim, leader = sim_group()
        replication = sim.read(leader)["replication"]
        self.assertEqual(sorted(replication), sorted(i for i in sim.ids if i != leader))
        self.assertTrue(all(v["lag_entries"] == 0 and v["match_index"] == sim.read(leader)["last_index"] for v in replication.values()))
        sim.partition([[leader], [i for i in sim.ids if i != leader]])
        self.assertTrue(sim.run_until(lambda: sim.read(leader)["role"] != "leader", 5000))
        self.assertEqual(sim.read(leader)["replication"], {})

    def test_a_follower_that_has_not_applied_everything_is_behind_by_the_difference_in_the_leaders_view(self):
        sim, leader = sim_group()
        slow = next(i for i in sim.ids if i != leader)
        sim.partition([[slow], [i for i in sim.ids if i != slow]])
        for k in range(3):
            op = ops.make_put_rrset(n("example.com."), ops.make_put(n("late%d.example.com." % k), TYPE_A, 60, [A(b"\x0a\x00\x01\x01")])[0])[0]
            request = sim.admin(leader, op, "late-%d" % k)
            self.assertTrue(sim.run_until(lambda: bool(sim.outcomes(request)), 3000))
        status = sim.read(leader)
        self.assertEqual(status["replication"][slow]["lag_entries"], 3)
        sim.partition(None)
        self.assertTrue(sim.run_until(lambda: sim.read(leader)["replication"][slow]["lag_entries"] == 0, 10000))


class CommandTest(unittest.TestCase):
    def files(self, sim):
        directory = tempfile.mkdtemp(prefix="p18-obs-")
        self.addCleanup(lambda: [os.remove(os.path.join(directory, f)) for f in os.listdir(directory)] and os.rmdir(directory))
        paths = []
        for node in sim.ids:
            path = os.path.join(directory, "events-%s.jsonl" % node)
            with open(path, "w", encoding="utf-8") as handle:
                for record in sim.sinks[node].records:
                    handle.write(json.dumps(record) + "\n")
                handle.write('{"event": "op", "stage": "app')  # half a line: the node was killed
            paths.append(path)
        return paths

    def test_the_command_prints_the_propagation_and_skips_a_half_written_line(self):
        sim, _ = sim_group()
        out = io.StringIO()
        self.assertEqual(observability.main(self.files(sim), out), 0)
        result = json.loads(out.getvalue())
        self.assertEqual(result["operations"], 6)
        self.assertEqual(sorted(result["by_node"]), sorted(sim.ids))

    def test_the_command_prints_one_operation_and_says_when_there_is_none(self):
        sim, _ = sim_group()
        paths = self.files(sim)
        out = io.StringIO()
        self.assertEqual(observability.main(["--op", "op-2"] + paths, out), 0)
        lines = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertTrue(lines and all(r["op_id"] == "op-2" for r in lines))
        self.assertEqual(observability.main(["--op", "nope"] + paths, io.StringIO()), 1)

    def test_a_missing_file_is_exit_status_2(self):
        self.assertEqual(observability.main(["/no/such/events.jsonl"], io.StringIO()), 2)


if __name__ == "__main__":
    unittest.main()
