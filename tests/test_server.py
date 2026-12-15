"""``python -m p18.adapters.server``: three real processes on the loopback address, talking over TCP, with signed administration.

Nothing here uses Ray or Docker: this is the node of the container, run as a process. It is the test that the service works as a set of
independent processes, which is what the Docker deployment is made of.
"""
import io
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from p18.adapters import admin_keys, server
from p18.adapters.admin_client import AdminClient, read_credentials
from p18.core.codec import CLASS_IN, Header, Message, Question, decode_message, encode_message
from p18.core.names import parse_name

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
FAST = ["--raft", "heartbeat_ms=20", "--raft", "election_min_ms=500", "--raft", "election_max_ms=1000", "--raft", "lease_ms=100", "--raft", "stepdown_ms=100",
        "--raft", "stale_window_ms=3000"]  # short timers that keep the rules of raft.Config (S + L below E_min, Q below E_min)
SOA = {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}


def free_ports(count):
    """Ports free for TCP and UDP at once."""
    out, held = [], []
    while len(out) < count:
        tcp = socket.socket()
        tcp.bind(("127.0.0.1", 0))
        port = tcp.getsockname()[1]
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            udp.bind(("127.0.0.1", port))
        except OSError:
            tcp.close()
            udp.close()
            continue
        held += [tcp, udp]
        out.append(port)
    for s in held:
        s.close()
    return out


def wait_for(condition, seconds=20.0, step=0.1):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            if condition():
                return True
        except Exception:
            pass
        time.sleep(step)
    return False


def dig(port, name):
    wire, _ = encode_message(Message(Header(id=7), (Question(parse_name(name)[0], 1, CLASS_IN),)))
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(1.0)
        sock.sendto(wire, ("127.0.0.1", port))
        return decode_message(sock.recvfrom(4096)[0])[0]


class Group:
    """Three server processes with the files in a temporary directory."""

    def __init__(self, size=3):
        self.dir = tempfile.mkdtemp(prefix="p18-server-")
        self.ids = ["n%d" % (i + 1) for i in range(size)]
        ports = free_ports(size * 3)
        self.peer = dict(zip(self.ids, ports[0:size]))
        self.dns = dict(zip(self.ids, ports[size:2 * size]))
        self.admin = dict(zip(self.ids, ports[2 * size:]))
        self.cluster_key = os.path.join(self.dir, "cluster.key")
        fd = os.open(self.cluster_key, os.O_WRONLY | os.O_CREAT, 0o600)
        os.write(fd, os.urandom(32).hex().encode())
        os.close(fd)
        self.keys = os.path.join(self.dir, "admin-keys.json")
        self.credentials = os.path.join(self.dir, "root.json")
        code = admin_keys.main(["add", "--file", self.keys, "--principal", "root", "--key-id", "root-1", "--grant", "*=read,write,zone_admin",
                                "--credentials", self.credentials], io.StringIO(), io.StringIO())
        assert code == 0
        self.procs, self.logs = {}, []

    def args(self, node, extra=()):
        a = ["--id", node, "--data", os.path.join(self.dir, node), "--cluster-key-file", self.cluster_key, "--admin-keys", self.keys,
             "--peer-listen", "127.0.0.1:%d" % self.peer[node], "--dns", "127.0.0.1:%d" % self.dns[node], "--admin", "127.0.0.1:%d" % self.admin[node],
             "--cluster", "t"] + FAST
        for other in self.ids:
            if other != node:
                a += ["--peer", "%s=127.0.0.1:%d" % (other, self.peer[other])]
        return a + list(extra)

    def start(self, node, extra=()):
        log = open(os.path.join(self.dir, node + ".out"), "ab")
        self.logs.append(log)
        self.procs[node] = subprocess.Popen([sys.executable, "-m", "p18.adapters.server"] + self.args(node, extra), stdout=log, stderr=subprocess.STDOUT,
                                            env={"PYTHONPATH": SRC, "PATH": os.environ.get("PATH", "")})
        return self.procs[node]

    def start_all(self):
        for node in self.ids:
            self.start(node, ("--bootstrap",))  # the first start of a new group: every node is a founder (DS-03 6.5); a node started again is not
        return self

    def client(self, node):
        with open(self.credentials, "rb") as handle:
            (key_id, secret), _ = read_credentials(handle.read())
        return AdminClient("127.0.0.1", self.admin[node], key_id, secret, timeout=3)

    def status(self, node):
        answer, error = self.client(node).status()
        return answer.body if answer is not None and answer.status == 200 else None

    def leader(self):
        for node in self.ids:
            if self.procs[node].poll() is None:
                status = self.status(node)
                if status and status["role"] == "leader" and status["regime"] == "fresh":
                    return node
        return None

    def output(self, node):
        with open(os.path.join(self.dir, node + ".out"), "rb") as handle:
            return handle.read().decode("utf-8", "replace")

    def stop(self):
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.send_signal(signal.SIGKILL)
                proc.wait()
        for log in self.logs:
            log.close()
        shutil.rmtree(self.dir, ignore_errors=True)


class ProcessGroupTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.group = Group().start_all()
        assert wait_for(lambda: cls.group.leader() is not None), "no leader\n" + "\n".join(cls.group.output(n) for n in cls.group.ids)

    @classmethod
    def tearDownClass(cls):
        cls.group.stop()

    def setUp(self):
        self.g = self.group

    def test_a_change_made_on_the_leader_is_answered_by_dig_on_every_process(self):
        g = self.g
        leader = g.client(g.leader())
        answer, error = leader.submit("z1", {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"], "soa": SOA})
        self.assertIsNone(error)
        self.assertEqual((answer.status, answer.body["code"]), (200, "applied"))
        answer, error = leader.submit("r1", {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.7"]})
        self.assertEqual((answer.status, answer.body["status"]), (200, "accepted"))
        for node in g.ids:
            self.assertTrue(wait_for(lambda: dig(g.dns[node], "www.example.com.").header.rcode == 0), node)
            reply = dig(g.dns[node], "www.example.com.")
            self.assertTrue(reply.header.aa)
            self.assertEqual(reply.answers[0].rdata.address, bytes([192, 0, 2, 7]))

    def test_a_request_without_a_signature_is_refused_and_a_follower_refuses_a_write(self):
        g = self.g
        leader = g.leader()
        follower = next(n for n in g.ids if n != leader)
        import http.client
        conn = http.client.HTTPConnection("127.0.0.1", g.admin[leader], timeout=3)
        conn.request("GET", "/v1/status")
        self.assertEqual(conn.getresponse().status, 401)
        conn.close()
        answer, _ = g.client(follower).submit("nope", {"kind": "delete_zone", "zone": "example.com."})
        self.assertEqual((answer.status, answer.body["code"]), (421, "not_leader"))

    def test_the_status_of_each_node_says_the_same_leader_and_the_zone_is_current(self):
        g = self.g
        leader = g.leader()
        for node in g.ids:
            self.assertTrue(wait_for(lambda: g.status(node)["leader"] == leader and g.status(node)["regime"] == "fresh"), node)

    def test_the_events_go_to_a_file_and_to_standard_output(self):
        g = self.g
        for node in g.ids:
            with open(os.path.join(g.dir, node, "events.jsonl"), encoding="utf-8") as handle:
                events = [json.loads(line) for line in handle if line.strip()]
            self.assertTrue(any(e["event"] == "role" for e in events), node)
            self.assertIn('"event": "ready"', g.output(node))
            self.assertIn('"event": "role"', g.output(node))


class RestartTest(unittest.TestCase):
    def test_a_process_killed_with_sigkill_comes_back_with_its_data_and_catches_up(self):
        g = Group().start_all()
        self.addCleanup(g.stop)
        self.assertTrue(wait_for(lambda: g.leader() is not None))
        leader = g.client(g.leader())
        self.assertEqual(leader.submit("z1", {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"], "soa": SOA})[0].status, 200)
        victim = next(n for n in g.ids if n != g.leader())
        self.assertTrue(wait_for(lambda: dig(g.dns[victim], "example.com.").header.rcode in (0,)))
        g.procs[victim].send_signal(signal.SIGKILL)
        g.procs[victim].wait()
        answer, _ = leader.submit("r1", {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.9"]})
        self.assertEqual(answer.status, 200, "two of three are a majority")
        g.start(victim)
        self.assertTrue(wait_for(lambda: g.status(victim) is not None and g.status(victim)["regime"] == "fresh", 30), g.output(victim))
        self.assertTrue(wait_for(lambda: dig(g.dns[victim], "www.example.com.").header.rcode == 0, 20))
        self.assertGreater(g.status(victim)["zones"][0][1], 0)

    def test_a_node_away_while_the_group_compacts_its_log_catches_up_by_snapshot_over_tcp(self):
        small = ["--node-option", "snapshot_every=5", "--node-option", "log_keep=2"]
        g = Group()
        self.addCleanup(g.stop)
        for node in g.ids:
            g.start(node, small + ["--bootstrap"])
        self.assertTrue(wait_for(lambda: g.leader() is not None))
        leader = g.client(g.leader())
        self.assertEqual(leader.submit("z1", {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"], "soa": SOA})[0].status, 200)
        victim = next(n for n in g.ids if n != g.leader())
        g.procs[victim].send_signal(signal.SIGKILL)
        g.procs[victim].wait()
        for k in range(30):
            answer, _ = leader.submit("w%d" % k, {"kind": "put_rrset", "zone": "example.com.", "name": "h%d" % k, "type": "A", "ttl": 60, "rdata": ["192.0.2.%d" % (k + 1)]})
            self.assertEqual(answer.status, 200, k)
        g.start(victim, small)
        self.assertTrue(wait_for(lambda: dig(g.dns[victim], "h29.example.com.").header.rcode == 0, 40), g.output(victim))
        with open(os.path.join(g.dir, victim, "events.jsonl"), encoding="utf-8") as handle:
            events = [json.loads(line)["event"] for line in handle if line.strip()]
        self.assertIn("snapshot_installed", events, "the leader had compacted the entries the node needed")

    def test_the_leader_killed_is_replaced_and_the_group_goes_on_serving_writes(self):
        g = Group().start_all()
        self.addCleanup(g.stop)
        self.assertTrue(wait_for(lambda: g.leader() is not None))
        old = g.leader()
        self.assertEqual(g.client(old).submit("z1", {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"], "soa": SOA})[0].status, 200)
        g.procs[old].send_signal(signal.SIGKILL)
        g.procs[old].wait()
        self.assertTrue(wait_for(lambda: g.leader() not in (None, old), 30))
        answer, _ = g.client(g.leader()).submit("r2", {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.5"]})
        self.assertEqual((answer.status, answer.body["status"]), (200, "accepted"))

    def test_sigterm_stops_a_node_with_status_0_and_frees_its_ports(self):
        g = Group().start_all()
        self.addCleanup(g.stop)
        self.assertTrue(wait_for(lambda: g.leader() is not None))
        node = g.ids[0]
        g.procs[node].send_signal(signal.SIGTERM)
        self.assertEqual(g.procs[node].wait(timeout=10), 0)
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", g.admin[node]))

    def test_a_new_group_with_no_founder_elects_nobody(self):
        """Without ``--bootstrap`` a node with no files is joining a group that lives (DS-03 6.5), and it does not vote until a leader has brought it
        up to date. A group in which every node is joining has nobody to do that: it must not elect a leader with an empty log."""
        g = Group()
        self.addCleanup(g.stop)
        for node in g.ids:
            g.start(node)
        self.assertTrue(wait_for(lambda: all(g.status(n) is not None for n in g.ids), 20), "the processes did not start")
        time.sleep(3.0)  # three times the longest election timeout of FAST
        self.assertIsNone(g.leader())

    def test_a_node_whose_files_are_damaged_does_not_start_and_says_why(self):
        g = Group()
        self.addCleanup(g.stop)
        g.start_all()
        self.assertTrue(wait_for(lambda: g.leader() is not None))
        victim = g.ids[0]
        g.procs[victim].send_signal(signal.SIGKILL)
        g.procs[victim].wait()
        store = os.path.join(g.dir, victim, "store")
        os.remove(os.path.join(store, "meta"))  # the identity of the node is gone: the files cannot be trusted as its own
        proc = g.start(victim)
        self.assertEqual(proc.wait(timeout=20), 1)
        self.assertIn("does not start", g.output(victim))


class ArgumentsTest(unittest.TestCase):
    def run_server(self, *args):
        return subprocess.run([sys.executable, "-m", "p18.adapters.server", *args], capture_output=True, text=True, timeout=20,
                              env={"PYTHONPATH": SRC, "PATH": os.environ.get("PATH", "")})

    def test_a_bad_peer_a_missing_key_and_a_key_others_can_read_are_exit_status_2_with_the_reason(self):
        d = tempfile.mkdtemp(prefix="p18-args-")
        self.addCleanup(lambda: shutil.rmtree(d, ignore_errors=True))
        bad = self.run_server("--id", "n1", "--data", d, "--no-cluster-key", "--peer", "n2")
        self.assertEqual(bad.returncode, 2)
        self.assertIn("--peer", bad.stderr)
        nokey = self.run_server("--id", "n1", "--data", d)
        self.assertEqual(nokey.returncode, 2)
        self.assertIn("--cluster-key-file is required", nokey.stderr)
        key = os.path.join(d, "k")
        with open(key, "w") as handle:
            handle.write("ab" * 32)
        os.chmod(key, 0o644)
        readable = self.run_server("--id", "n1", "--data", d, "--cluster-key-file", key)
        self.assertEqual(readable.returncode, 2)
        self.assertIn("can be read by others", readable.stderr)

    def test_the_cluster_key_file_must_be_hexadecimal_and_long_enough(self):
        d = tempfile.mkdtemp(prefix="p18-key-")
        self.addCleanup(lambda: shutil.rmtree(d, ignore_errors=True))
        for text, why in (("zz" * 32, "not hexadecimal"), ("ab" * 8, "32 to 64 bytes"), ("", "32 to 64 bytes")):
            path = os.path.join(d, "k")
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            os.write(fd, text.encode())
            os.close(fd)
            with self.assertRaises(ValueError) as caught:
                server.read_cluster_key(path)
            self.assertIn(why, str(caught.exception))
        with self.assertRaises(ValueError):
            server.read_cluster_key(os.path.join(d, "missing"))

    def test_the_options_are_checked_by_name(self):
        with self.assertRaises(ValueError):
            server._pairs(["bogus=1"], "--raft", {"heartbeat_ms"})
        with self.assertRaises(ValueError):
            server._pairs(["heartbeat_ms=x"], "--raft", {"heartbeat_ms"})
        self.assertEqual(server._pairs(["heartbeat_ms=50"], "--raft", {"heartbeat_ms"}), {"heartbeat_ms": 50})


if __name__ == "__main__":
    unittest.main()
