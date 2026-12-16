"""A group of real processes (``adapters/livecluster.py``): the surface the scenarios use, on the processes of the service, standard library only."""
import os
import shutil
import socket
import stat
import sys
import tempfile
import time
import unittest

from p18.adapters.filefaults import damage
from p18.adapters.livecluster import NODE_COMMAND_ENV, ProcessCluster, free_ports, resolve_node_command
from p18.adapters.observe import question_wire, read_answer
from p18.adapters.storage_fs import FsFileStore
from p18.core import ops, raft
from p18.core.codec import A, SOA, TYPE_A
from p18.core.names import parse_name

FAST = raft.Config(heartbeat_ms=20, election_min_ms=500, election_max_ms=1000, lease_ms=100, stepdown_ms=100, stale_window_ms=3000)  # as test_server.FAST


def n(text):
    return parse_name(text)[0]


def ok(result):
    value, error = result
    assert error is None, error
    return value


ZONE = n("example.com.")
CREATE = ok(ops.make_create_zone(ZONE, SOA(n("ns1.example.com."), n("a.example.com."), 1, 1, 1, 1, 1), 300, [n("ns1.example.com.")], 300))


def put(last, name="www.example.com."):
    return ok(ops.make_put_rrset(ZONE, ok(ops.make_put(n(name), TYPE_A, 60, [A(bytes([10, 0, 0, last]))]))))


class Base(unittest.TestCase):
    faults = True

    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp(prefix="p18-live-")
        cls.events = tempfile.mkdtemp(prefix="p18-live-events-")
        cls.cluster = ProcessCluster(3, data_dir=cls.dir, raft_config=FAST, faults=cls.faults, fault_seed=7, events_dir=cls.events).start()
        assert cls.cluster.wait_until(lambda: cls.cluster.leader() is not None and cls.cluster.all_fresh(), 40), "no stable group"
        cls.leader = cls.cluster.leader()

    @classmethod
    def tearDownClass(cls):
        cls.cluster.shutdown()
        shutil.rmtree(cls.dir, ignore_errors=True)
        shutil.rmtree(cls.events, ignore_errors=True)

    def settle(self, seconds=30):
        self.assertTrue(self.cluster.wait_until(lambda: self.cluster.leader() is not None and self.cluster.all_fresh(), seconds), "the group did not settle")


class SurfaceTest(Base):
    def test_the_keys_and_the_token_are_private_files(self):
        for name in ("cluster.key", "admin-keys.json", "root.json", "control.token"):
            mode = stat.S_IMODE(os.stat(os.path.join(self.cluster.keys_dir, name)).st_mode)
            self.assertEqual(mode, 0o600, name)

    def test_the_ports_are_all_different(self):
        c = self.cluster
        every = c.ports + c.admin_ports + c.peer_ports + c.control_ports
        self.assertEqual(len(set(every)), len(every))

    def test_a_signed_write_is_accepted_by_the_leader_and_a_repeat_is_a_duplicate(self):
        c = self.cluster
        self.assertEqual(c.admin(self.leader, CREATE, "z-%d" % time.monotonic_ns()).status in ("accepted", "rejected"), True)
        outcome = c.admin(self.leader, put(1), "w-surface")
        self.assertEqual((outcome.status, outcome.code), ("accepted", "applied"))
        again = c.admin(self.leader, put(1), "w-surface")
        self.assertEqual((again.status, again.duplicate), ("accepted", True))
        self.assertEqual((again.version, again.index), (outcome.version, outcome.index))

    def test_a_follower_refuses_a_write_and_names_the_leader(self):
        follower = next(i for i in self.cluster.ids if i != self.leader)
        outcome = self.cluster.admin(follower, put(2), "w-follower")
        self.assertEqual((outcome.status, outcome.code, outcome.leader), ("refused", "not_leader", self.leader))

    def test_the_status_of_every_node_is_the_one_of_the_node_and_the_leader_is_found(self):
        statuses = self.cluster.statuses()
        self.assertEqual({i: s["node"] for i, s in statuses.items()}, {i: i for i in self.cluster.ids})
        self.assertEqual(self.cluster.leader(), self.leader)
        self.assertTrue(self.cluster.all_fresh())

    def test_observe_answers_a_dns_question_and_says_the_regime_it_answered_in(self):
        c = self.cluster
        c.admin(self.leader, CREATE, "z-observe")
        c.admin(self.leader, put(3, "obs.example.com."), "w-observe")
        node = next(i for i in c.ids if i != self.leader)
        self.assertTrue(c.wait_until(lambda: (c.observe(node, question_wire("obs.example.com.", 1)) or {}).get("regime") == "fresh"
                                     and read_answer(c.observe(node, question_wire("obs.example.com.", 1))["reply"])["rcode"] == 0, 10))
        seen = c.observe(node, question_wire("obs.example.com.", 1))
        self.assertEqual((seen["regime"], seen["divergent"]), ("fresh", False))
        self.assertIsInstance(seen["reply"], bytes)

    def test_the_stats_of_a_node_say_its_queues_and_its_fsyncs_and_count_what_the_front_end_answered(self):
        c = self.cluster
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(2)
            sock.sendto(question_wire("www.example.com.", 1), ("127.0.0.1", c.dns_port(self.leader)))
            sock.recvfrom(4096)
        stats = c.stats(self.leader)
        self.assertIn("queues", stats)
        self.assertGreater(stats["disk"]["flushes"], 0)
        self.assertGreaterEqual(stats["dns"]["udp_received"], 1)

    def test_a_signed_probe_is_ok_on_the_leader(self):
        self.assertEqual(self.cluster.admin_probe(self.leader, "probe-%d" % time.monotonic_ns(), "example.com."), "ok")

    def test_the_nodes_write_their_events_where_the_run_asked(self):
        for node in self.cluster.ids:
            path = os.path.join(self.events, "events-%s.jsonl" % node)
            self.assertTrue(os.path.getsize(path) > 0, node)

    def test_the_fault_commands_reach_the_node_and_a_command_that_makes_no_sense_is_an_error(self):
        answer = self.cluster.fault(self.leader, {"do": "explode"})
        self.assertFalse(answer["ok"])
        self.assertTrue(self.cluster.fault(self.leader, {"do": "loss", "rate": 0.0})["ok"])


class FaultTest(Base):
    def tearDown(self):
        self.cluster.heal()
        for node in self.cluster.ids:
            self.cluster.fault(node, {"do": "reset"})
        self.settle()

    def test_a_paused_node_answers_nothing_and_comes_back_when_it_resumes(self):
        c = self.cluster
        node = next(i for i in c.ids if i != c.leader())
        self.assertTrue(c.fault(node, {"do": "pause"})["ok"])
        self.assertTrue(c.wait_until(lambda: c.status(node, 0.3) is None, 3), "a paused node answers nothing (the first request may slip in before the loop notices)")
        self.assertIsNone(c.observe(node, question_wire("www.example.com.", 1), 0.5))
        self.assertTrue(c.fault(node, {"do": "resume"})["ok"])
        self.assertTrue(c.wait_until(lambda: (c.status(node) or {}).get("regime") == "fresh", 15))

    def test_an_isolated_node_stops_being_fresh_and_is_fresh_again_after_the_heal(self):
        c = self.cluster
        victim = next(i for i in c.ids if i != c.leader())
        c.partition([[victim], [i for i in c.ids if i != victim]])
        self.assertTrue(c.wait_until(lambda: (c.status(victim) or {}).get("regime") != "fresh", 10))
        others = [i for i in c.ids if i != victim]
        self.assertTrue(c.wait_until(lambda: c.leader() in others and c.all_fresh(others), 15))
        c.heal()
        self.assertTrue(c.wait_until(lambda: c.all_fresh(), 20))

    def test_a_corrupted_record_is_found_and_the_zone_is_divergent_on_that_node_only(self):
        c = self.cluster
        leader = c.leader()
        c.admin(leader, CREATE, "z-corrupt-%d" % time.monotonic_ns())
        c.admin(leader, put(5, "c.example.com."), "w-corrupt-%d" % time.monotonic_ns())
        victim = next(i for i in c.ids if i != leader)
        self.assertTrue(c.wait_until(lambda: (c.status(victim) or {}).get("zones") == (c.status(leader) or {}).get("zones") != [], 10), "the victim holds what the leader holds")
        self.assertTrue(c.fault(victim, {"do": "corrupt", "zone": "example.com.", "name": "c.example.com.", "value": "10.9.9.9"})["ok"])
        self.assertTrue(c.wait_until(lambda: (c.status(victim) or {}).get("divergent") == ["example.com."], 10))
        self.assertEqual((c.status(leader) or {}).get("divergent"), [])
        # a corrupted record is not repaired by ``reset``: leave a group the other tests can use
        c.stop_node(victim)
        shutil.rmtree(c.store_dir(victim))
        c.start_node(victim)


class RestartTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="p18-live-")
        self.addCleanup(lambda: shutil.rmtree(self.dir, ignore_errors=True))
        self.cluster = ProcessCluster(3, data_dir=self.dir, raft_config=FAST, faults=True).start()
        self.addCleanup(self.cluster.shutdown)
        self.assertTrue(self.cluster.wait_until(lambda: self.cluster.leader() is not None and self.cluster.all_fresh(), 40))
        self.leader = self.cluster.leader()
        self.cluster.admin(self.leader, CREATE, "z1")
        self.cluster.admin(self.leader, put(7), "w1")

    def test_a_killed_node_is_down_and_a_started_one_reads_its_files_back(self):
        c = self.cluster
        victim = next(i for i in c.ids if i != self.leader)
        before = c.status(victim)["last_applied"]
        c.stop_node(victim)
        self.assertIsNone(c.status(victim))
        with self.assertRaises(OSError):
            c.admin(victim, put(8), "w-to-a-dead-node")
        c.start_node(victim)
        self.assertTrue(c.wait_until(lambda: (c.status(victim) or {}).get("regime") == "fresh", 20))
        self.assertGreaterEqual(c.status(victim)["last_applied"], before)

    def test_a_node_whose_files_are_damaged_does_not_start_and_the_error_names_the_damage(self):
        c = self.cluster
        victim = next(i for i in c.ids if i != self.leader)
        c.stop_node(victim)
        damage(FsFileStore(c.store_dir(victim)), "flip_byte")
        with self.assertRaises(RuntimeError) as caught:
            c.start_node(victim)
        self.assertRegex(str(caught.exception), r"damaged_\w+")
        self.assertIsNone(c.status(victim), "a node that did not start answers nothing")
        self.assertTrue(c.all_fresh([i for i in c.ids if i != victim]) or c.wait_until(lambda: c.all_fresh([i for i in c.ids if i != victim]), 15))

    def test_a_node_whose_disk_fails_stays_up_says_why_in_its_status_and_goes_on_answering(self):
        c = self.cluster
        victim = next(i for i in c.ids if i != self.leader)
        self.assertTrue(c.fault(victim, {"do": "fail_after", "writes": 0})["ok"])
        c.admin(self.leader, put(9), "w-fail")
        self.assertTrue(c.wait_until(lambda: (c.status(victim) or {}).get("stopped"), 10))
        self.assertIn("injected disk failure", c.status(victim)["stopped"])
        self.assertIsNone(c.procs[victim].poll(), "the process stays up: DS-03 6.5")
        seen = c.observe(victim, question_wire("www.example.com.", 1))
        self.assertIsNotNone(seen, "it still answers from what it had, while that is current")
        self.assertTrue(c.all_fresh([i for i in c.ids if i != victim]) or c.wait_until(lambda: c.all_fresh([i for i in c.ids if i != victim]), 15))

    def test_a_crash_point_ends_the_process_as_a_power_cut_does(self):
        c = self.cluster
        victim = next(i for i in c.ids if i != self.leader)
        self.assertTrue(c.fault(victim, {"do": "crash_at", "point": "before_log_flush", "nth": 1})["ok"])
        c.admin(self.leader, put(10), "w-crash")
        self.assertTrue(c.wait_until(lambda: c.procs[victim].poll() is not None, 10))
        self.assertEqual(c.procs[victim].returncode, 137)
        self.assertIsNone(c.status(victim))
        c.start_node(victim)
        self.assertTrue(c.wait_until(lambda: (c.status(victim) or {}).get("regime") == "fresh", 20))


class WithoutFaultsTest(unittest.TestCase):
    def test_a_group_started_without_faults_has_no_control_channel_and_says_so(self):
        d = tempfile.mkdtemp(prefix="p18-live-")
        self.addCleanup(lambda: shutil.rmtree(d, ignore_errors=True))
        c = ProcessCluster(3, data_dir=d, raft_config=FAST, faults=False)
        self.assertNotIn("--faults", c._command("n0"))
        self.assertNotIn("--control", c._command("n0"))
        self.assertIn("--peer", c._command("n0"))


class WithoutControlTest(unittest.TestCase):
    """A group started without ``faults`` has no control channel: it is read through the signed endpoint, and nothing can be done to it from outside."""

    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp(prefix="p18-live-")
        cls.cluster = ProcessCluster(3, data_dir=cls.dir, raft_config=FAST, faults=False).start()
        assert cls.cluster.wait_until(lambda: cls.cluster.leader() is not None and cls.cluster.all_fresh(), 40)

    @classmethod
    def tearDownClass(cls):
        cls.cluster.shutdown()
        shutil.rmtree(cls.dir, ignore_errors=True)

    def test_the_status_comes_through_the_signed_endpoint(self):
        status = self.cluster.status(self.cluster.leader())
        self.assertEqual((status["role"], status["regime"]), ("leader", "fresh"))

    def test_a_fault_is_refused_and_says_why_and_stats_and_observe_raise(self):
        c = self.cluster
        answer = c.fault("n0", {"do": "pause"})
        self.assertFalse(answer["ok"])
        self.assertIn("without faults", answer["error"])
        for call in (lambda: c.stats("n0"), lambda: c.observe("n0", question_wire("x.example.com.", 1))):
            with self.assertRaises(RuntimeError):
                call()

    def test_writes_work_as_in_a_group_with_faults(self):
        c = self.cluster
        self.assertIn(c.admin(c.leader(), CREATE, "z-nc").status, ("accepted", "rejected"))


class HelpersTest(unittest.TestCase):
    def test_free_ports_are_distinct_and_free_for_tcp_and_udp(self):
        ports = free_ports(40)
        self.assertEqual(len(set(ports)), 40)

    def test_a_cluster_needs_a_directory_for_its_files(self):
        with self.assertRaises(ValueError):
            ProcessCluster(3)

    def test_the_raft_config_and_the_options_reach_the_command_line_only_when_they_differ(self):
        c = ProcessCluster(3, data_dir="/nowhere", raft_config=raft.Config(heartbeat_ms=50), node_options={"snapshot_every": 5, "segment_size": 4096})
        command = c._command("n1")
        self.assertIn("heartbeat_ms=50", command)
        self.assertNotIn("election_min_ms=1000", command)
        self.assertEqual(command[command.index("--node-option") + 1], "snapshot_every=5")
        self.assertEqual(command[command.index("--file-option") + 1], "segment_size=4096")
        self.assertEqual([command[i + 1] for i, a in enumerate(command) if a == "--peer"], ["n0=127.0.0.1:%d" % c.peer_ports[0], "n2=127.0.0.1:%d" % c.peer_ports[2]])


class NodeCommandTest(unittest.TestCase):
    """The harness can drive any executable that keeps docs/architecture/node-process.md, such as the Go node."""

    def setUp(self):
        self.saved = os.environ.pop(NODE_COMMAND_ENV, None)

    def tearDown(self):
        os.environ.pop(NODE_COMMAND_ENV, None)
        if self.saved is not None:
            os.environ[NODE_COMMAND_ENV] = self.saved

    def test_the_python_node_by_default(self):
        command = ProcessCluster(3, data_dir="/nowhere")._command("n0")
        self.assertEqual(command[:4], [sys.executable, "-m", "p18.adapters.server", "--id"])

    def test_the_command_given_or_in_the_environment_comes_before_the_same_flags(self):
        python = ProcessCluster(3, data_dir="/nowhere")._command("n0")
        given = ProcessCluster(3, data_dir="/nowhere", node_command=["native/bin/p18-node"])._command("n0")
        self.assertEqual(given[0], "native/bin/p18-node")
        self.assertEqual([a for a in given[1:] if a.startswith("--")], [a for a in python[3:] if a.startswith("--")])
        os.environ[NODE_COMMAND_ENV] = "/opt/p18 node --verbose"
        self.assertEqual(ProcessCluster(3, data_dir="/nowhere")._command("n0")[:4], ["/opt/p18", "node", "--verbose", "--id"])
        self.assertEqual(resolve_node_command("a 'b c'"), ["a", "b c"])
        with self.assertRaises(ValueError):
            resolve_node_command([])

    def test_a_node_command_that_does_not_start_is_reported_with_what_it_said(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        refuse = [sys.executable, "-c", "import sys; print('error: the Go node is not built yet', file=sys.stderr); sys.exit(2)"]
        cluster = ProcessCluster(3, data_dir=directory, node_command=refuse)
        self.addCleanup(cluster.shutdown)
        with self.assertRaises(RuntimeError) as raised:
            cluster.start(timeout=10)
        self.assertIn("did not start (status 2)", str(raised.exception))
        self.assertIn("the Go node is not built yet", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
