"""End to end on Ray: real actors, real processes, real UDP and the real `dig`.

Needs Ray, which the system Python of this project does not have. Run it with the interpreter that does:

    PYTHONPATH=src ~/.venvs/p18-ray/bin/python -m unittest tests.test_ray_cluster

Without Ray every test here is skipped.
"""
import importlib.util
import io
import json
import os
import shutil
import subprocess
import tempfile
import time
import unittest
import urllib.error
import urllib.request

from p18.adapters import admin_keys
from p18.adapters.admin_client import AdminClient, read_credentials
from p18.core import ops, raft
from p18.core.codec import A, SOA, TYPE_A
from p18.core.names import parse_name

HAS_RAY = importlib.util.find_spec("ray") is not None
FAST = raft.Config(heartbeat_ms=20, election_min_ms=500, election_max_ms=1000, lease_ms=100, stepdown_ms=100, stale_window_ms=5000)
ZONE = parse_name("example.com.")[0]


def n(text):
    return parse_name(text)[0]


def ok(result):
    value, error = result
    assert error is None, error
    return value


def create():
    return ok(ops.make_create_zone(ZONE, SOA(n("ns1.example.com."), n("admin.example.com."), 1, 3600, 600, 86400, 120), 300, [n("ns1.example.com.")], 300))


def put(name, octet):
    return ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n(name), TYPE_A, 60, [A(bytes([10, 0, 0, octet]))]))))


def safe_stats(cluster, node_id):
    """The stats of a node, or None while its actor is down or restarting."""
    try:
        return cluster.stats(node_id)
    except Exception:
        return None


def restarted_and_fresh(cluster, node_id, boot_before):
    """The node runs in a new process (its boot time changed) and says it is fresh."""
    stats = safe_stats(cluster, node_id)
    status = cluster.status(node_id)
    return stats is not None and status is not None and stats["boot_ms"] != boot_before and status["regime"] == "fresh"


def dig(port, name, qtype="A"):
    """The answer lines of the real dig, or an empty string if it got none."""
    done = subprocess.run(["dig", "@127.0.0.1", "-p", str(port), "+short", "+tries=1", "+time=2", name, qtype], capture_output=True, text=True)
    return done.stdout.strip()


@unittest.skipUnless(HAS_RAY, "Ray is not installed")
class RayCase(unittest.TestCase):
    size = 3
    key = None
    durable = False  # True: the nodes keep their term, vote and log in files, so a restart reads them back
    admin_http = False  # True: every node also serves the administrative HTTP endpoint
    admin_keys_file = None  # a key file: the endpoint takes signed requests only
    faults = False  # True: every node takes fault commands (a test cluster for failure scenarios)

    @classmethod
    def setUpClass(cls):
        from p18.adapters.cluster import RayCluster

        cls.data_dir = tempfile.mkdtemp(prefix="p18-ray-") if cls.durable else None
        cls.cluster = RayCluster(cls.size, raft_config=FAST, key=cls.key, data_dir=cls.data_dir, admin=cls.admin_http,
                                 admin_keys=cls.admin_keys_file, faults=cls.faults).start()
        cls.leader = cls.cluster.wait_for_leader(40)
        assert cls.leader is not None, "no leader"
        assert cls.cluster.wait_until(cls.cluster.all_fresh, 20), "nodes did not become fresh"
        cls.boots = {i: cls.cluster.stats(i)["boot_ms"] for i in cls.cluster.ids}

    @classmethod
    def tearDownClass(cls):
        cls.cluster.shutdown()
        if cls.data_dir:
            shutil.rmtree(cls.data_dir, ignore_errors=True)

    def same_zones(self, ids=None):
        reads = [self.cluster.ray.get(self.cluster.actors[i].read.remote("zones"), timeout=5) for i in (ids or self.cluster.ids)]
        return len({repr(r) for r in reads}) == 1


@unittest.skipUnless(HAS_RAY, "Ray is not installed")
class PortTakenTest(unittest.TestCase):
    """The ports of a node are free when they are chosen, but another process may take one before the actor binds it. The node is then given new ports
    and started again, so that a start does not fail for a race that is not the fault of anyone (it was seen in a machine with many ports in use)."""

    def test_a_node_whose_dns_port_was_taken_is_started_on_another_port_and_the_group_works(self):
        import socket

        from p18.adapters.cluster import RayCluster, free_ports

        held_udp, held_tcp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM), socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.addCleanup(held_udp.close)
        self.addCleanup(held_tcp.close)
        held_udp.bind(("127.0.0.1", 0))
        taken = held_udp.getsockname()[1]
        held_tcp.bind(("127.0.0.1", taken))
        held_tcp.listen(1)
        free = free_ports(2)
        cluster = RayCluster(3, cluster="porttaken", raft_config=FAST, dns_ports=[taken] + free)
        try:
            cluster.start()
            self.assertNotEqual(cluster.dns_port("n0"), taken, "the node got new ports")
            self.assertEqual(cluster.dns_port("n1"), free[0], "the others kept theirs")
            self.assertTrue(cluster.wait_until(lambda: cluster.leader() is not None and cluster.all_fresh(), 30))
            self.assertEqual(cluster.status("n0")["regime"], "fresh")
        finally:
            cluster.shutdown()

    def test_an_error_that_is_not_a_taken_port_is_not_hidden(self):
        from p18.adapters.cluster import RayCluster

        cluster = RayCluster(3, cluster="notaport", raft_config=FAST)
        cluster.PORT_TRIES = 2
        original = cluster._create

        class Broken:
            class ping:
                @staticmethod
                def remote():
                    raise RuntimeError("some other failure")

        try:
            cluster.start = lambda timeout=60.0: None
            cluster.actors = {i: Broken() for i in cluster.ids}
            with self.assertRaises(RuntimeError):
                cluster._wait_for_actors(2.0)
        finally:
            cluster._create = original


class HealthyClusterTest(RayCase):
    def test_a_node_not_started_for_fault_injection_refuses_fault_commands(self):
        answer = self.cluster.fault(self.cluster.ids[0], {"do": "pause"})
        self.assertFalse(answer["ok"])
        self.assertIn("fault injection", answer["error"])

    def test_a_change_made_on_the_leader_is_answered_by_dig_on_every_node(self):
        c = self.cluster
        self.assertEqual(c.admin(self.leader, create(), "zone-1").code, "applied")
        outcome = c.admin(self.leader, put("www.example.com.", 1), "rec-1")
        self.assertEqual((outcome.status, outcome.code), ("accepted", "applied"))
        for node_id in c.ids:
            self.assertTrue(c.wait_until(lambda: dig(c.dns_port(node_id), "www.example.com") == "10.0.0.1", 10), node_id)
        self.assertTrue(c.wait_until(self.same_zones, 10))

    def test_a_follower_refuses_a_write_and_names_the_leader(self):
        follower = next(i for i in self.cluster.ids if i != self.leader)
        outcome = self.cluster.admin(follower, put("x.example.com.", 9), "to-follower")
        self.assertEqual((outcome.status, outcome.code, outcome.leader), ("refused", "not_leader", self.leader))

    def test_a_retry_with_the_same_id_is_not_applied_twice(self):
        c = self.cluster
        c.admin(self.leader, create(), "zone-1")
        first = c.admin(self.leader, put("retry.example.com.", 5), "retry-1")
        again = c.admin(self.leader, put("retry.example.com.", 5), "retry-1")
        self.assertEqual((again.status, again.code, again.duplicate, again.index), (first.status, first.code, True, first.index))

    def test_every_node_reports_fresh_with_the_same_version(self):
        statuses = self.cluster.statuses()
        self.assertEqual({s["regime"] for s in statuses.values()}, {"fresh"})
        self.assertEqual(len({s["last_applied"] for s in statuses.values()}), 1)
        self.assertEqual({s["role"] for s in statuses.values()}, {"leader", "follower"})

    def test_frames_flow_between_actors_and_nothing_is_dropped(self):
        c = self.cluster

        def sent():
            return sum(v for k, v in c.stats(self.leader)["node"].items() if k.startswith("frame_sent"))

        self.assertTrue(c.wait_until(lambda: sent() > 100, 10), "the leader sends heartbeats about every 20 ms to each follower")
        stats = c.stats(self.leader)
        self.assertEqual(stats["boot_ms"], self.boots[self.leader], "the leader actor was restarted by Ray during the test")
        self.assertEqual(stats.get("outbound_dropped", 0) + stats.get("inbox_dropped", 0) + stats.get("send_errors", 0), 0)

    def test_a_write_becomes_visible_on_the_followers_quickly(self):
        c = self.cluster
        c.admin(self.leader, create(), "zone-1")
        started = time.monotonic()
        c.admin(self.leader, put("fast.example.com.", 7), "fast-1")
        follower = next(i for i in c.ids if i != self.leader)
        self.assertTrue(c.wait_until(lambda: dig(c.dns_port(follower), "fast.example.com") == "10.0.0.7", 5, step=0.02))
        self.assertLess(time.monotonic() - started, 3.0)

    @unittest.skipUnless(shutil.which("dig"), "dig is not installed")
    def test_dig_gets_nxdomain_and_refused_like_a_single_server(self):
        port = self.cluster.dns_port(self.leader)
        self.cluster.admin(self.leader, create(), "zone-1")
        out = subprocess.run(["dig", "@127.0.0.1", "-p", str(port), "+noall", "+comments", "+tries=1", "nope.example.com", "A"], capture_output=True, text=True).stdout
        self.assertIn("status: NXDOMAIN", out)
        out = subprocess.run(["dig", "@127.0.0.1", "-p", str(port), "+noall", "+comments", "+tries=1", "www.other.org", "A"], capture_output=True, text=True).stdout
        self.assertIn("status: REFUSED", out)


class LeaderFailureTest(RayCase):
    durable = True

    def test_killing_the_leader_loses_nothing_and_the_node_comes_back_with_its_log_from_disk(self):
        c = self.cluster
        old = self.leader
        self.assertEqual(c.admin(old, create(), "zone-1").code, "applied")
        op = put("keep.example.com.", 3)
        self.assertEqual(c.admin(old, op, "req-1").code, "applied")
        rest = [i for i in c.ids if i != old]
        self.assertTrue(c.wait_until(lambda: all(dig(c.dns_port(i), "keep.example.com") == "10.0.0.3" for i in rest), 10))
        boot_before = c.stats(old)["boot_ms"]

        c.kill(old)  # the process dies; Ray starts the actor again, on the same files
        self.assertTrue(c.wait_until(lambda: c.leader() in rest, 30), "no new leader among the survivors")
        new = c.leader()
        self.assertTrue(c.wait_until(lambda: c.all_fresh(rest), 20))

        again = c.admin(new, op, "req-1")  # the administrator never saw the answer, so it asks again
        self.assertEqual((again.status, again.code, again.duplicate), ("accepted", "applied", True))
        self.assertEqual(c.admin(new, put("after.example.com.", 4), "req-2").code, "applied")  # the group still takes writes

        self.assertTrue(c.wait_until(lambda: restarted_and_fresh(c, old, boot_before), 40), "the restarted node never became fresh")
        stats = c.stats(old)
        self.assertGreaterEqual(stats["recovered_entries"], 3, "the restarted node should have read its log back from disk")
        self.assertGreaterEqual(c.status(old)["term"], 1)  # and its term, not a blank 0
        self.assertTrue(c.wait_until(lambda: self.same_zones(), 20))
        self.assertEqual(dig(c.dns_port(old), "keep.example.com"), "10.0.0.3")
        self.assertEqual(dig(c.dns_port(old), "after.example.com"), "10.0.0.4")


class BlankRestartTest(RayCase):
    """Without a data directory the disk is in memory: a restarted node starts blank and is refilled by the leader."""

    def test_a_follower_without_files_comes_back_blank_and_catches_up(self):
        c = self.cluster
        self.assertEqual(c.admin(self.leader, create(), "zone-1").code, "applied")
        self.assertEqual(c.admin(self.leader, put("blank.example.com.", 8), "rec-1").code, "applied")
        follower = next(i for i in c.ids if i != self.leader)
        self.assertTrue(c.wait_until(lambda: dig(c.dns_port(follower), "blank.example.com") == "10.0.0.8", 10))
        boot_before = c.stats(follower)["boot_ms"]
        c.kill(follower)
        self.assertTrue(c.wait_until(lambda: restarted_and_fresh(c, follower, boot_before), 40))
        self.assertEqual(c.stats(follower)["recovered_entries"], 0)  # nothing was on disk
        self.assertTrue(c.wait_until(lambda: dig(c.dns_port(follower), "blank.example.com") == "10.0.0.8", 20))

    def test_a_kill_is_a_crash_and_the_old_process_answers_nothing_after_it(self):
        """``ray.kill`` is asynchronous (calls sent right after it were served by the old process); ``RayCluster.kill`` ends the worker with SIGKILL."""
        c = self.cluster
        follower = next(i for i in c.ids if i != self.leader)
        boot_before = c.stats(follower)["boot_ms"]
        c.kill(follower)
        for _ in range(20):  # calls sent at once, as the experiment did
            try:
                stats = c.stats(follower)
            except Exception:
                continue  # the actor is unavailable: what a crash looks like
            self.assertNotEqual(stats["boot_ms"], boot_before, "the old process answered after the kill")
        self.assertTrue(c.wait_until(lambda: restarted_and_fresh(c, follower, boot_before), 40))


def http(port, method, path, body=None):
    request = urllib.request.Request("http://127.0.0.1:%d%s" % (port, path), data=None if body is None else json.dumps(body).encode(), method=method)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


class AdminApiTest(RayCase):
    """The administrative endpoint, on a real Ray group: write through HTTP, read through the real dig."""

    admin_http = True

    def test_a_zone_made_over_http_is_answered_by_dig_on_every_node(self):
        c = self.cluster
        port = c.admin_port(self.leader)
        status, body = http(port, "POST", "/v1/ops", {"id": "z1", "op": {
            "kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"],
            "soa": {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}}})
        self.assertEqual((status, body["code"]), (200, "applied"))
        status, body = http(port, "POST", "/v1/ops", {"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.7"]}})
        self.assertEqual((status, body["status"]), (200, "accepted"))
        for node_id in c.ids:
            self.assertTrue(c.wait_until(lambda: dig(c.dns_port(node_id), "www.example.com") == "192.0.2.7", 10), node_id)
        follower = next(i for i in c.ids if i != self.leader)
        status, body = http(c.admin_port(follower), "POST", "/v1/ops", {"id": "r2", "op": {"kind": "delete_zone", "zone": "example.com."}})
        self.assertEqual((status, body["code"], body["leader"]), (421, "not_leader", self.leader))
        status, zone = http(c.admin_port(follower), "GET", "/v1/zones/example.com.")
        self.assertEqual((status, zone["regime"]), (200, "fresh"))
        self.assertEqual({r["name"]: r["rdata"] for r in zone["records"] if r["type"] == "A"}, {"www.example.com.": ["192.0.2.7"]})
        status, state = http(c.admin_port(follower), "GET", "/v1/ops/r1")
        self.assertEqual((status, state["status"]), (200, "accepted"))


    def test_the_metrics_of_each_node_come_over_http_with_the_lag_of_the_followers_on_the_leader(self):
        c = self.cluster
        for node_id in c.ids:
            status, m = http(c.admin_port(node_id), "GET", "/v1/metrics")
            self.assertEqual(status, 200, node_id)
            self.assertEqual((m["schema"], m["node"], m["regime"]), (1, node_id, "fresh"))
            self.assertEqual(m["role"] == "leader", node_id == self.leader)
            self.assertIsNotNone(m["recovery_ms"])
            self.assertEqual(sorted(m["replication"]) if m["role"] == "leader" else m["replication"],
                             sorted(i for i in c.ids if i != node_id) if m["role"] == "leader" else {})
            self.assertIn("queues", m["runtime"])


class SignedAdminApiTest(RayCase):
    """The administrative endpoint with a key file made by the tool, on a real Ray group: signed requests only."""

    @classmethod
    def setUpClass(cls):
        cls.keys_dir = tempfile.mkdtemp(prefix="p18-keys-")
        cls.admin_keys_file = os.path.join(cls.keys_dir, "admin-keys.json")
        credentials = os.path.join(cls.keys_dir, "root-1.json")
        code = admin_keys.main(["add", "--file", cls.admin_keys_file, "--principal", "root", "--key-id", "root-1",
                                "--grant", "*=read,write,zone_admin", "--credentials", credentials],
                               io.StringIO(), io.StringIO())
        assert code == 0, "the key tool failed"
        super().setUpClass()

    @classmethod
    def tearDownClass(cls):
        super().tearDownClass()
        shutil.rmtree(cls.keys_dir, ignore_errors=True)

    def client(self, node_id):
        with open(os.path.join(self.keys_dir, "root-1.json"), "rb") as handle:
            (key_id, secret), _ = read_credentials(handle.read())
        return AdminClient("127.0.0.1", self.cluster.admin_port(node_id), key_id, secret)

    def test_a_signed_write_is_taken_and_an_unsigned_one_is_not(self):
        c = self.cluster
        soa = {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}
        answer, error = self.client(self.leader).submit("z1", {
            "kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"], "soa": soa})
        self.assertIsNone(error)
        self.assertEqual((answer.status, answer.body["code"]), (200, "applied"))
        put = {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 60,
               "rdata": ["192.0.2.7"]}
        status, body = http(c.admin_port(self.leader), "POST", "/v1/ops", {"id": "r1", "op": put})
        self.assertEqual((status, body["code"]), (401, "unauthenticated"))
        follower = next(i for i in c.ids if i != self.leader)
        self.assertTrue(c.wait_until(lambda: self.client(follower).operation("z1")[0].status == 200, 10))
        self.assertEqual(self.client(follower).operation("z1")[0].body["principal"], "root")


class FaultInjectionTest(RayCase):
    """The faults of docs/testing/test-plan.md section 7, sent to real actors with ``fault``."""

    faults = True

    def setUp(self):
        c = self.cluster
        self.leader = c.wait_for_leader(20)
        self.assertEqual(c.admin(self.leader, create(), "z-%d" % time.monotonic_ns()).status in ("accepted", "rejected"), True)

    def tearDown(self):
        c = self.cluster
        for node_id in c.ids:
            c.fault(node_id, {"do": "reset"})
        self.assertTrue(c.wait_until(lambda: c.all_fresh() and c.leader() is not None, 30), "the group did not recover after the test")

    def test_a_command_that_makes_no_sense_is_answered_with_an_error(self):
        answer = self.cluster.fault(self.cluster.ids[0], {"do": "explode"})
        self.assertFalse(answer["ok"])
        self.assertIn("error", answer)

    def test_a_partition_of_blocks_isolates_the_old_leader_and_heals(self):
        c = self.cluster
        old = c.wait_for_leader(20)
        rest = [i for i in c.ids if i != old]
        c.partition([[old], rest])
        self.assertTrue(c.wait_until(lambda: c.leader() in rest and c.all_fresh(rest), 20), "the majority did not elect a leader")
        self.assertTrue(c.wait_until(lambda: c.status(old)["regime"] != "fresh", 5))
        self.assertTrue(c.wait_until(lambda: c.status(old)["role"] != "leader", 5), "the cut-off leader did not step down")
        c.heal()
        self.assertTrue(c.wait_until(lambda: c.all_fresh() and self.same_zones(), 20))

    def test_a_paused_node_is_silent_and_catches_up_when_it_resumes(self):
        c = self.cluster
        leader = c.wait_for_leader(20)
        follower = next(i for i in c.ids if i != leader)
        self.assertTrue(c.fault(follower, {"do": "pause"})["ok"])
        self.assertIn("no servers could be reached", dig(c.dns_port(follower), "www.example.com"))  # no answer at all, not even SERVFAIL
        self.assertEqual(c.admin(leader, put("www.example.com.", 9), "pw-%d" % time.monotonic_ns()).code, "applied")
        self.assertTrue(c.fault(follower, {"do": "resume"})["ok"])
        self.assertTrue(c.wait_until(lambda: dig(c.dns_port(follower), "www.example.com") == "10.0.0.9", 15))


class CorruptedRecordTest(RayCase):
    """Apart from the other fault tests: a corrupted record is not repaired by ``reset``, so this group is not reused."""

    faults = True

    def test_a_corrupted_record_is_found_and_answered_with_servfail_by_dig(self):
        c = self.cluster
        leader = c.wait_for_leader(20)
        self.assertIn(c.admin(leader, create(), "z-corrupt").status, ("accepted", "rejected"))
        self.assertEqual(c.admin(leader, put("www.example.com.", 5), "cw-%d" % time.monotonic_ns()).code, "applied")
        victim = next(i for i in c.ids if i != leader)
        self.assertTrue(c.wait_until(lambda: dig(c.dns_port(victim), "www.example.com") == "10.0.0.5", 10))
        self.assertTrue(c.fault(victim, {"do": "corrupt", "zone": "example.com.", "name": "www.example.com.", "value": "10.9.9.9"})["ok"])
        self.assertTrue(c.wait_until(lambda: c.status(victim)["divergent"] == ["example.com."], 10), "the node did not find the divergence")
        self.assertEqual(dig(c.dns_port(victim), "www.example.com"), "")  # SERVFAIL has no answer line
        self.assertEqual(dig(c.dns_port(leader), "www.example.com"), "10.0.0.5")


class AuthenticatedClusterTest(RayCase):
    key = b"a-cluster-key-for-the-test-0123456"

    def test_frames_with_a_mac_replicate_like_any_other(self):
        c = self.cluster
        self.assertEqual(c.admin(self.leader, create(), "zone-1").code, "applied")
        follower = next(i for i in c.ids if i != self.leader)
        self.assertTrue(c.wait_until(lambda: c.status(follower)["zones"] != [], 10))
        stats = c.stats(follower)
        self.assertEqual(sum(v for k, v in stats["node"].items() if k.startswith("frame_dropped")), 0)


if __name__ == "__main__":
    unittest.main()
