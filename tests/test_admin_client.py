"""The signing client, its failover across a group, and the key tool of the administrative interface (A4, A13; DS-03 7.1, 8.2, 8.3).

The client runs against a group of three nodes that read a key file made by the tool, and against a fake node that
answers with a missing, wrong or replayed signature, which no real node ever sends. The failover runs against nodes that
answer what a test scripts (signed right), a node that never answers, and a port where nothing listens; then against three
real nodes, one of which fails.
"""
import io
import json
import os
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from p18.adapters import admin_keys
from p18.adapters.admin_client import AdminClient, FailoverClient, Node, main, parse_node, read_credentials
from p18.core import auth

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_admin_http import CREATE, put  # noqa: E402
from test_runtime import Cluster, wait_for  # noqa: E402

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")


def run_tool(*argv):
    out, err = io.StringIO(), io.StringIO()
    code = admin_keys.main(list(argv), out, err)
    return code, out.getvalue(), err.getvalue()


def mode(path):
    return stat.S_IMODE(os.stat(path).st_mode)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class KeyDocumentTest(unittest.TestCase):
    def test_a_grant_is_written_zone_equals_permissions(self):
        self.assertEqual(admin_keys.parse_grant("example.com.=read,write"),
                         ({"zone": "example.com.", "allow": ["read", "write"]}, None))
        self.assertEqual(admin_keys.parse_grant("*=read")[0], {"zone": "*", "allow": ["read"]})
        for text in ("example.com.", "=read", "example.com.=", ""):
            self.assertIsNotNone(admin_keys.parse_grant(text)[1], text)

    def test_a_second_key_for_a_known_identity_keeps_its_grants(self):
        grant = {"zone": "example.com.", "allow": ["write"]}
        first, error = admin_keys.add_key(admin_keys.EMPTY, "alice", "alice-1", "11" * 32, [grant])
        self.assertIsNone(error)
        second, error = admin_keys.add_key(first, "alice", "alice-2", "22" * 32, [])
        self.assertIsNone(error)
        keys = {"alice-1": "11" * 32, "alice-2": "22" * 32}
        self.assertEqual(second["identities"], [{"principal": "alice", "keys": keys, "grants": [grant]}])
        self.assertEqual(admin_keys.EMPTY["identities"], [])  # the input is never changed

    def test_what_add_and_remove_refuse(self):
        grant = {"zone": "*", "allow": ["read"]}
        alice, _ = admin_keys.add_key(admin_keys.EMPTY, "alice", "alice-1", "11" * 32, [grant])
        cases = [
            (admin_keys.add_key(alice, "bob", "alice-1", "22" * 32, [grant]), "already in the file"),
            (admin_keys.add_key(alice, "bob", "bob-1", "22" * 32, []), "new identity"),
            (admin_keys.add_key(alice, "alice", "alice-2", "22" * 32, [grant]), "does not change its grants"),
            (admin_keys.add_key(alice, "bob", "bob-1", "11" * 32, [grant]), "same secret"),
            (admin_keys.add_key(alice, "bob", "bob 1", "22" * 32, [grant]), "key ID"),
            (admin_keys.add_key(alice, "bob", "bob-1", "22" * 32, [{"zone": "x", "allow": ["read"]}]), "final dot"),
            (admin_keys.remove_key(alice, "alice-1"), "last key"),
            (admin_keys.remove_key(alice, "carol-1"), "no key"),
        ]
        for (document, error), words in cases:
            with self.subTest(words):
                self.assertIsNone(document)
                self.assertIn(words, error)


class KeyToolTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.file = os.path.join(self.directory.name, "admin-keys.json")

    def path(self, name):
        return os.path.join(self.directory.name, name)

    def add(self, principal, key_id, *grants):
        return run_tool("add", "--file", self.file, "--principal", principal, "--key-id", key_id,
                        *[a for g in grants for a in ("--grant", g)], "--credentials", self.path(key_id + ".json"))

    def test_add_writes_both_files_for_the_owner_only_and_never_prints_the_secret(self):
        code, out, err = self.add("alice", "alice-1", "example.com.=read,write")
        self.assertEqual((code, err), (0, ""))
        self.assertEqual((mode(self.file), mode(self.path("alice-1.json"))), (0o600, 0o600))
        with open(self.path("alice-1.json"), "rb") as handle:
            (key_id, secret), error = read_credentials(handle.read())
        with open(self.file, "rb") as handle:
            keys, error = auth.read_keys(handle.read())
        self.assertIsNone(error)
        self.assertEqual(keys.lookup("alice-1")[0], secret)
        self.assertEqual(keys.lookup("alice-1")[1].principal, "alice")
        self.assertNotIn(secret.hex(), out)
        self.assertFalse(os.path.exists(self.file + ".tmp"))

    def test_each_key_gets_its_own_random_secret(self):
        self.add("alice", "alice-1", "*=read")
        self.add("alice", "alice-2")
        with open(self.file, "rb") as handle:
            keys, _ = auth.read_keys(handle.read())
        self.assertNotEqual(keys.lookup("alice-1")[0], keys.lookup("alice-2")[0])

    def test_replacing_a_key_adds_the_new_one_then_removes_the_old_one(self):
        self.add("alice", "alice-1", "*=read")
        self.add("alice", "alice-2")
        code, _, err = run_tool("remove", "--file", self.file, "--key-id", "alice-1")
        self.assertEqual((code, err), (0, ""))
        with open(self.file, "rb") as handle:
            keys, _ = auth.read_keys(handle.read())
        self.assertEqual(keys.key_ids(), ("alice-2",))
        self.assertEqual(mode(self.file), 0o600)

    def test_a_refused_change_leaves_the_files_as_they_were(self):
        self.add("alice", "alice-1", "*=read")
        with open(self.file, "rb") as handle:
            before = handle.read()
        cases = [
            (run_tool("add", "--file", self.file, "--principal", "bob", "--key-id", "alice-1", "--grant", "*=read",
                      "--credentials", self.path("bob-1.json")), "already in the file"),  # a key ID used twice
            (self.add("bob", "bob-1", "*=nothing"), "unknown permission"),
            (self.add("bob", "bob-1", "nonsense"), "a grant is"),
            (run_tool("remove", "--file", self.file, "--key-id", "alice-1"), "last key"),
        ]
        for (code, out, err), words in cases:
            with self.subTest(words):
                self.assertEqual(code, 1)
                self.assertIn(words, err)
        with open(self.file, "rb") as handle:
            self.assertEqual(handle.read(), before)
        self.assertFalse(os.path.exists(self.path("bob-1.json")))

    def test_credentials_are_never_overwritten(self):
        self.add("alice", "alice-1", "*=read")
        with open(self.path("alice-1.json"), "rb") as handle:
            before = handle.read()
        os.rename(self.path("alice-1.json"), self.path("kept.json"))
        os.rename(self.path("kept.json"), self.path("alice-2.json"))  # a file already where the new key would go
        code, _, err = self.add("alice", "alice-2")
        self.assertEqual(code, 1)
        self.assertIn("never overwritten", err)
        with open(self.path("alice-2.json"), "rb") as handle:
            self.assertEqual(handle.read(), before)

    def test_a_temporary_file_left_by_a_crash_does_not_make_the_files_readable(self):
        for name in ("admin-keys.json.tmp", "alice-1.json.tmp"):
            with open(self.path(name), "w") as handle:
                handle.write("left by a crash")
            os.chmod(self.path(name), 0o644)
        self.assertEqual(self.add("alice", "alice-1", "*=read")[0], 0)
        self.assertEqual((mode(self.file), mode(self.path("alice-1.json"))), (0o600, 0o600))
        self.assertFalse(os.path.exists(self.path("alice-1.json.tmp")))

    def test_a_damaged_key_file_is_not_touched(self):
        with open(self.file, "w") as handle:
            handle.write('{"format": 1, "identities": [{"principal": "x"}]}')
        code, _, err = self.add("alice", "alice-1", "*=read")
        self.assertEqual(code, 1)
        self.assertIn("missing", err)


class NodeArgumentTest(unittest.TestCase):
    """``--node HOST:PORT``: str.isdigit() is true for "\u00b2" and for digits of other scripts, which int() then refuses with a ValueError."""

    def run_main(self, node):
        from p18.adapters.admin_client import main

        out, err = io.StringIO(), io.StringIO()
        return main(["--node", node, "--credentials", "/nonexistent", "status"], out, err), err.getvalue()

    def test_a_port_that_is_not_ascii_digits_is_refused_with_the_usage_message(self):
        for node in ("127.0.0.1:\u00b2", "127.0.0.1:\u0663\u0663", "127.0.0.1:\uff18\uff10", "127.0.0.1:", "127.0.0.1:8x", ":80", "127.0.0.1"):
            with self.subTest(node=node):
                code, err = self.run_main(node)
                self.assertEqual(code, 2)
                self.assertIn("--node is HOST:PORT", err)

    def test_a_good_port_gets_as_far_as_the_credentials(self):
        code, err = self.run_main("127.0.0.1:8800")
        self.assertEqual(code, 2)
        self.assertIn("credentials", err)  # the node argument was accepted; the file is what is missing


class ClientTest(unittest.TestCase):
    """The client against three nodes that read a key file made by the tool."""

    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.TemporaryDirectory()
        cls.file = os.path.join(cls.directory.name, "admin-keys.json")
        for principal, key_id, grant in (("root", "root-1", "*=read,write,zone_admin"),
                                         ("reader", "reader-1", "example.com.=read")):
            code, _, err = run_tool("add", "--file", cls.file, "--principal", principal, "--key-id", key_id,
                                    "--grant", grant, "--credentials", cls.credentials(key_id))
            assert code == 0, err
        with open(cls.file, "rb") as handle:
            keys, _ = auth.read_keys(handle.read())
        cls.cluster = Cluster(3, admin_host="127.0.0.1", admin_keys=keys).start()
        assert wait_for(lambda: cls.cluster.leader() and cls.cluster.fresh()), "no stable leader"
        answer, error = cls.client("root-1").submit("zone-1", CREATE)
        assert error is None and answer.status == 200, (answer, error)

    @classmethod
    def tearDownClass(cls):
        cls.cluster.stop()
        cls.directory.cleanup()

    @classmethod
    def credentials(cls, key_id):
        return os.path.join(cls.directory.name, key_id + ".json")

    @classmethod
    def client(cls, key_id, runtime=None, **options):
        with open(cls.credentials(key_id), "rb") as handle:
            (found, secret), _ = read_credentials(handle.read())
        host, port = (runtime or cls.cluster.runtimes[cls.cluster.leader()]).admin_address
        return AdminClient(host, port, found, secret, **options)

    def test_a_write_and_the_reads_come_back_verified(self):
        root = self.client("root-1")
        answer, error = root.submit("www-1", put("www", "192.0.2.1"))
        self.assertIsNone(error)
        self.assertEqual((answer.status, answer.body["code"]), (200, "applied"))
        again, _ = root.submit("www-1", put("www", "192.0.2.1"))
        self.assertEqual((again.status, again.body["duplicate"]), (200, True))  # a retry is safe
        state, _ = root.operation("www-1")
        self.assertEqual((state.body["status"], state.body["principal"]), ("accepted", "root"))
        self.assertEqual(root.status()[0].body["role"], "leader")
        self.assertEqual([z["zone"] for z in root.zones()[0].body["zones"]], ["example.com."])
        self.assertEqual(root.zone("example.com.")[0].body["zone"], "example.com.")

    def test_a_refusal_for_a_signed_request_is_a_verified_answer(self):
        answer, error = self.client("reader-1").submit("reader-1", put("x", "192.0.2.2"))
        self.assertIsNone(error)
        self.assertEqual((answer.status, answer.body["code"]), (403, "forbidden"))
        late, error = self.client("reader-1", clock=lambda: time.time() - 600).status()
        self.assertIsNone(error)
        self.assertEqual((late.status, late.body["code"]), (401, "bad_time"))

    def test_a_wrong_secret_gets_no_answer_it_can_trust(self):
        client = self.client("reader-1")
        forged = AdminClient(client.host, client.port, "reader-1", b"\x07" * 32)
        answer, error = forged.status()
        self.assertIsNone(answer)
        self.assertIn("status 401", error)
        self.assertIn("not signed", error)

    def test_a_request_over_the_limit_is_never_sent(self):
        client = AdminClient("127.0.0.1", free_port(), "root-1", b"\x01" * 32)  # nothing listens there
        answer, error = client.call("POST", "/v1/ops", b"x" * (256 * 1024 + 1))
        self.assertIsNone(answer)
        self.assertIn("more than", error)
        self.assertIn("no answer", client.status()[1])

    def test_the_command_line(self):
        host, port = self.cluster.runtimes[self.cluster.leader()].admin_address
        operation = os.path.join(self.directory.name, "op.json")
        with open(operation, "w") as handle:
            json.dump(put("cli", "192.0.2.3"), handle)
        env = dict(os.environ, PYTHONPATH=SRC)

        def cli(key_id, *argv):
            return subprocess.run([sys.executable, "-m", "p18.adapters.admin_client", "--node", "%s:%d" % (host, port),
                                   "--credentials", self.credentials(key_id), *argv],
                                  env=env, capture_output=True, text=True, timeout=60)

        done = cli("root-1", "submit", "cli-1", "@" + operation)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(json.loads(done.stdout)["code"], "applied")
        self.assertEqual(json.loads(cli("reader-1", "op", "cli-1").stdout)["principal"], "root")
        refused = cli("reader-1", "submit", "cli-2", "@" + operation)
        self.assertEqual((refused.returncode, json.loads(refused.stdout)["code"]), (1, "forbidden"))
        bad = os.path.join(self.directory.name, "bad.json")
        with open(bad, "w") as handle:
            handle.write('{"key_id": "root-1", "secret": "not hex"}')
        broken = subprocess.run([sys.executable, "-m", "p18.adapters.admin_client", "--node", "%s:%d" % (host, port),
                                 "--credentials", bad, "status"], env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual(broken.returncode, 2)
        self.assertIn("secret", broken.stderr)


class FakeNode:
    """An HTTP server that answers every request with ``answer(request_signature)``: ``(status, body, signature)``."""

    def __init__(self, answer):
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                status, body, signature = answer(self.headers.get(auth.HEADER_SIGNATURE))
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                if signature is not None:
                    self.send_header(auth.HEADER_RESPONSE_SIGNATURE, signature)
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        owner.port = self.server.server_address[1]

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


class ForgedAnswerTest(unittest.TestCase):
    """What only a node that does not hold the key, or someone on the path, would send."""

    SECRET = b"\x05" * 32
    BODY = b'{"code":"applied","status":"accepted"}'

    def signed(self, request_signature, status, body, secret=None):
        return auth.response_signature(secret or self.SECRET, request_signature, status, body)

    def ask(self, answer):
        node = FakeNode(answer)
        self.addCleanup(node.stop)
        return AdminClient("127.0.0.1", node.port, "root-1", self.SECRET).status()

    def test_a_right_signature_is_believed(self):
        answer, error = self.ask(lambda sig: (200, self.BODY, self.signed(sig, 200, self.BODY)))
        self.assertIsNone(error)
        self.assertEqual(answer.body["status"], "accepted")

    def test_a_missing_wrong_or_replayed_signature_is_never_an_answer(self):
        earlier = auth.request_signature(self.SECRET, "GET", "/v1/status", "1700000000", "root-1", b"")
        cases = {
            "not signed": lambda sig: (200, self.BODY, None),
            "wrong signature": lambda sig: (200, self.BODY, "ab" * 32),
            "under another key": lambda sig: (200, self.BODY, self.signed(sig, 200, self.BODY, b"\x06" * 32)),
            "for another request": lambda sig: (200, self.BODY, self.signed(earlier, 200, self.BODY)),
            "for another status": lambda sig: (200, self.BODY, self.signed(sig, 409, self.BODY)),
            "for another body": lambda sig: (200, self.BODY, self.signed(sig, 200, b"{}")),
            "not ASCII": lambda sig: (200, self.BODY, chr(0xE9) * 64),
        }
        for label, answer in cases.items():
            with self.subTest(label):
                found, error = self.ask(answer)
                self.assertIsNone(found)
                self.assertIn("cannot be trusted", error)

    def test_a_signed_answer_that_is_not_json_is_an_error(self):
        found, error = self.ask(lambda sig: (200, b"<html>", self.signed(sig, 200, b"<html>")))
        self.assertIsNone(found)
        self.assertIn("not JSON", error)


class CredentialsTest(unittest.TestCase):
    def test_a_credentials_file_holds_exactly_a_key_id_and_a_secret(self):
        self.assertEqual(read_credentials(b'{"key_id": "a-1", "secret": "' + b"11" * 32 + b'"}'),
                         (("a-1", b"\x11" * 32), None))
        for data, words in [(b"{", "not JSON"), (b"[]", "exactly"), (b'{"key_id": "a-1"}', "exactly"),
                            (b'{"key_id": "a 1", "secret": "' + b"11" * 32 + b'"}', "key_id"),
                            (b'{"key_id": "a-1", "secret": "' + b"AB" * 32 + b'"}', "secret")]:
            with self.subTest(data=data):
                found, error = read_credentials(data)
                self.assertIsNone(found)
                self.assertIn(words, error)


# --- failover across a group (A13) ------------------------------------------------------------------

SECRET = b"\x05" * 32
OP = {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 300, "rdata": ["192.0.2.1"]}
APPLIED = (200, {"status": "accepted", "code": "applied", "version": 4, "index": 9})
NO_LEADER = (503, {"status": "refused", "code": "no_leader"})
UNKNOWN = (504, {"status": "unknown", "code": "unknown"})


def not_leader(leader):
    return 421, {"status": "refused", "code": "not_leader", "leader": leader}


def dead_ports(count):
    """Ports where nothing listens: a connection is refused at once, as to a node whose process has died."""
    sockets = [socket.socket() for _ in range(count)]
    for sock in sockets:
        sock.bind(("127.0.0.1", 0))
    ports = [sock.getsockname()[1] for sock in sockets]
    for sock in sockets:
        sock.close()
    return ports


class ScriptedNode:
    """A node that signs its answers right and answers each request with ``script(method, path, body)``: ``(status, body)``. It
    keeps the requests it got, as ``(method, path, body)``."""

    def __init__(self, script, secret=SECRET):
        self.requests = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def answer(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                owner.requests.append((self.command, self.path, body))
                status, document = script(self.command, self.path, body)
                raw = json.dumps(document).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Length", str(len(raw)))
                self.send_header(auth.HEADER_RESPONSE_SIGNATURE,
                                 auth.response_signature(secret, self.headers.get(auth.HEADER_SIGNATURE), status, raw))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = answer

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        # shutdown() waits for the loop to look again: the default of 0.5 s, for each of the many nodes the tests make
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        self.port = self.server.server_address[1]

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


class SilentNode:
    """A node that takes connections and never answers, as a paused process does: the kernel completes the handshake."""

    def __init__(self):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]

    def stop(self):
        self.sock.close()


class FakeTime:
    """The clock of the deadline and the waits: a wait moves it on at once, and is written down."""

    def __init__(self):
        self.now, self.waits = 1000.0, []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.waits.append(seconds)
        self.now += seconds


class FailoverTest(unittest.TestCase):
    """Each rule of the failover, against nodes that answer what the test says."""

    def scripted(self, *answers):
        """A node that gives these answers in turn, and the last one for ever after."""
        answers = list(answers)
        node = ScriptedNode(lambda method, path, body: answers.pop(0) if len(answers) > 1 else answers[0])
        self.addCleanup(node.stop)
        return node

    def silent(self):
        node = SilentNode()
        self.addCleanup(node.stop)
        return node

    def group(self, *members, **options):
        """A client of these nodes, given as ``(id, node)``: a ScriptedNode, a SilentNode, a FakeNode, or a port where nothing listens."""
        nodes = [Node(node_id, "127.0.0.1", member if isinstance(member, int) else member.port) for node_id, member in members]
        self.time = FakeTime()
        options.setdefault("timeout", 2.0)
        return FailoverClient(nodes, "root-1", SECRET, sleep=self.time.sleep, monotonic=self.time.monotonic, **options)

    def tried(self, client):
        return [node.id for node, _ in client.attempts]

    def test_a_write_follows_not_leader_to_the_node_it_names(self):
        n1, n2, n3 = self.scripted(not_leader("n3")), self.scripted(not_leader("n3")), self.scripted(APPLIED)
        client = self.group(("n1", n1), ("n2", n2), ("n3", n3))
        answer, error = client.submit("w-1", OP)
        self.assertIsNone(error)
        self.assertEqual((answer.status, answer.body["code"]), (200, "applied"))
        self.assertEqual(client.attempts, [(client.nodes[1], "answered 421 not_leader, the leader is n3"),
                                           (client.nodes[0], "answered 200 applied")])
        self.assertEqual(n2.requests, [])  # the named leader is asked next, not the next node of the list
        self.assertEqual(n1.requests, n3.requests)  # the same ID and the same content
        self.assertEqual(json.loads(n3.requests[0][2]), {"id": "w-1", "op": OP})
        self.assertEqual(self.time.waits, [])
        client.operation("w-1")  # the node that decided the write is asked first now: the leader is never behind
        self.assertEqual((n3.requests[-1][:2], len(n1.requests)), (("GET", "/v1/ops/w-1"), 1))

    def test_a_node_that_does_not_answer_is_left_for_the_next_and_asked_last(self):
        dead, = dead_ports(1)
        n3 = self.scripted(APPLIED)
        client = self.group(("n1", dead), ("n2", self.silent()), ("n3", n3), timeout=0.3)
        answer, error = client.submit("w-2", OP)
        self.assertEqual((answer.status, error), (200, None))
        self.assertEqual(self.tried(client), ["n1", "n2", "n3"])
        self.assertIn("no answer", client.attempts[0][1])
        self.assertIn("did not answer", client.attempts[1][1])
        self.assertEqual([node.id for node in client.nodes], ["n3", "n1", "n2"])
        self.assertEqual(json.loads(n3.requests[0][2])["id"], "w-2")  # the write whose answer was lost goes on with its ID

    def test_no_leader_and_unknown_are_tried_again_after_a_wait_with_the_same_id(self):
        n1 = self.scripted(NO_LEADER, UNKNOWN, (200, dict(APPLIED[1], duplicate=True)))
        client = self.group(("n1", n1))
        answer, error = client.submit("w-3", OP)
        self.assertEqual((answer.status, answer.body["duplicate"]), (200, True))
        self.assertEqual(self.time.waits, [0.25, 0.5])
        self.assertEqual(len(n1.requests), 3)
        self.assertEqual(len({body for _, _, body in n1.requests}), 1)  # three attempts, one body

    def test_an_answer_another_node_would_repeat_is_final(self):
        for status, code in [(409, "if_version_mismatch"), (409, "id_reused"), (403, "forbidden"), (401, "bad_time"),
                             (401, "unauthenticated"), (400, "malformed")]:
            with self.subTest(code=code):
                n1, n2 = self.scripted((status, {"status": "refused", "code": code})), self.scripted(APPLIED)
                answer, error = self.group(("n1", n1), ("n2", n2)).submit("w-4", OP)
                self.assertEqual((answer.status, answer.body["code"], error), (status, code, None))
                self.assertEqual((n2.requests, self.time.waits), ([], []))

    def test_an_answer_that_cannot_be_trusted_is_never_believed_and_the_next_node_is_asked(self):
        forged = FakeNode(lambda signature: (200, b'{"node": "n1", "role": "leader"}', None))
        self.addCleanup(forged.stop)
        client = self.group(("n1", forged), ("n2", self.scripted((200, {"node": "n2", "role": "follower"}))))
        answer, error = client.status()
        self.assertEqual((answer.body["node"], error), ("n2", None))
        self.assertIn("cannot be trusted", client.attempts[0][1])

    def test_a_read_goes_to_the_first_node_that_can_answer(self):
        busy = self.scripted((503, {"error": "the node did not answer"}))
        stopped = self.scripted((503, {"status": "refused", "code": "not_ready", "detail": "the node has stopped: the loop failed"}))
        n3 = self.scripted((200, {"node": "n3", "zones": []}))
        client = self.group(("n1", busy), ("n2", stopped), ("n3", n3))
        self.assertEqual(client.zones()[0].body["node"], "n3")
        self.assertEqual(client.attempts[0][1], "answered 503 the node did not answer")
        self.assertEqual(client.status()[0].body["node"], "n3")
        self.assertEqual((len(busy.requests), len(stopped.requests), len(n3.requests)), (1, 1, 2))  # the nodes that could not answer went last
        self.assertEqual(self.time.waits, [])

    def test_a_named_leader_that_just_failed_is_not_asked_again_in_the_same_round(self):
        dead, = dead_ports(1)
        n3 = self.scripted(APPLIED)
        client = self.group(("n1", dead), ("n2", self.scripted(not_leader("n1"))), ("n3", n3))
        self.assertEqual(client.submit("w-5", OP)[0].status, 200)
        self.assertEqual(self.tried(client), ["n1", "n2", "n3"])
        self.assertEqual([node.id for node in client.nodes], ["n3", "n2", "n1"])  # and it stays last

    def test_two_nodes_that_name_each_other_are_asked_once_each_before_the_wait(self):
        n1, n2 = self.scripted(not_leader("n2")), self.scripted(not_leader("n1"), APPLIED)  # each has an old view, as in an election
        client = self.group(("n1", n1), ("n2", n2))
        self.assertEqual(client.submit("w-11", OP)[0].status, 200)
        self.assertEqual((self.tried(client), self.time.waits), (["n1", "n2", "n1", "n2"], [0.25]))

    def test_the_node_that_took_a_write_is_asked_first_next_time(self):
        n1, n2 = self.scripted((429, {"status": "refused", "code": "rate_limited"})), self.scripted(UNKNOWN, APPLIED)
        client = self.group(("n1", n1), ("n2", n2))
        answer, _ = client.submit("w-9", OP)
        self.assertEqual(answer.status, 200)
        self.assertEqual((len(n1.requests), self.time.waits), (1, [0.25]))  # after the Unknown, the leader was asked first
        n1, n2 = self.scripted(NO_LEADER), self.scripted(APPLIED)
        client = self.group(("n1", n1), ("n2", n2))
        client.submit("w-10", OP)
        self.assertEqual([node.id for node in client.nodes], ["n2", "n1"])

    def test_a_leader_named_by_an_id_the_client_does_not_know_is_not_followed(self):
        n2 = self.scripted(APPLIED)
        client = self.group((None, self.scripted(not_leader("n9"))), (None, n2))
        self.assertEqual(client.submit("w-6", OP)[0].status, 200)
        self.assertEqual(len(n2.requests), 1)

    def test_a_follower_given_alone_says_at_once_which_node_leads(self):
        follower = self.scripted(not_leader("n2"))
        answer, error = self.group(("n1", follower)).submit("w-12", OP)  # --node with one address, as before failover
        self.assertEqual((answer.status, answer.body["leader"], error), (421, "n2", None))
        self.assertEqual((len(follower.requests), self.time.waits), (1, []))  # no wait can make n2 one of the nodes given
        dead, = dead_ports(1)
        answer, error = self.group(("n3", dead), ("n1", follower), deadline=1.0).submit("w-13", OP)  # n3 may come back, and lead
        self.assertEqual((answer.status, error, self.time.waits), (421, None, [0.25, 0.5]))

    def test_at_the_deadline_it_gives_the_last_answer_it_could_trust(self):
        n1 = self.scripted(NO_LEADER)
        client = self.group(("n1", n1), deadline=3.0)
        answer, error = client.submit("w-7", OP)
        self.assertEqual((answer.status, answer.body["code"], error), (503, "no_leader", None))
        self.assertEqual(self.time.waits, [0.25, 0.5, 1.0])  # a wait of 2 s more would pass the deadline
        self.assertEqual(len(n1.requests), 4)

    def test_at_the_deadline_with_no_answer_it_says_what_each_node_said(self):
        first, second = dead_ports(2)
        client = self.group(("n1", first), ("n2", second), deadline=1.0)
        answer, error = client.status()
        self.assertIsNone(answer)
        self.assertIn("no node gave an answer that can be trusted", error)
        self.assertIn("n1 (127.0.0.1:%d): no answer" % first, error)
        self.assertIn("n2 (127.0.0.1:%d): no answer" % second, error)
        self.assertEqual(self.time.waits, [0.25, 0.5])

    def test_a_request_no_node_could_take_is_refused_at_once(self):
        n1 = self.scripted(APPLIED)
        client = self.group(("n1", n1))
        answer, error = client.submit("w-8", dict(OP, rdata=["x" * (256 * 1024)]))
        self.assertIsNone(answer)
        self.assertIn("more than", error)
        self.assertEqual((n1.requests, self.time.waits, client.attempts), ([], [], []))


class NodeListTest(unittest.TestCase):
    def test_a_node_is_host_port_or_id_host_port(self):
        self.assertEqual(parse_node("127.0.0.1:8800"), (Node(None, "127.0.0.1", 8800), None))
        self.assertEqual(parse_node("n1=10.0.0.1:8801"), (Node("n1", "10.0.0.1", 8801), None))
        self.assertEqual(parse_node("n2=[::1]:8802"), (Node("n2", "::1", 8802), None))
        self.assertEqual((str(Node("n2", "::1", 8802)), str(Node(None, "h", 1))), ("n2 ([::1]:8802)", "h:1"))
        for text in ("n1=", "=127.0.0.1:80", "n1=127.0.0.1", "127.0.0.1:0", "127.0.0.1:65536", "n1=127.0.0.1:8x"):
            with self.subTest(text=text):
                node, why = parse_node(text)
                self.assertIsNone(node)
                self.assertIn("--node is HOST:PORT or ID=HOST:PORT", why)

    def test_a_node_given_twice_is_refused(self):
        for nodes in ([], [Node("n1", "h", 1), Node("n1", "h", 2)], [Node("n1", "h", 1), Node("n2", "h", 1)],
                      [Node(None, "h", 1), Node(None, "h", 1)]):
            with self.subTest(nodes=nodes), self.assertRaises(ValueError):
                FailoverClient(nodes, "root-1", SECRET)

    def test_the_command_line_refuses_a_bad_list_of_nodes_or_times(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        credentials = os.path.join(directory.name, "root-1.json")
        with open(credentials, "w") as handle:
            json.dump({"key_id": "root-1", "secret": SECRET.hex()}, handle)
        for argv, words in [(["--node", "n1=127.0.0.1:1", "--node", "n1=127.0.0.1:2"], "given twice"),
                            (["--node", "127.0.0.1:1", "--deadline", "0"], "--deadline"),
                            (["--node", "127.0.0.1:1", "--deadline", "inf"], "--deadline"),
                            (["--node", "127.0.0.1:1", "--timeout", "nan"], "--timeout")]:
            with self.subTest(argv=argv):
                err = io.StringIO()
                self.assertEqual(main(argv + ["--credentials", credentials, "status"], io.StringIO(), err), 2)
                self.assertIn(words, err.getvalue())


class FailoverClusterTest(unittest.TestCase):
    """The failover against three real nodes, one of which fails."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        keys_file = os.path.join(directory.name, "admin-keys.json")
        self.credentials = os.path.join(directory.name, "root-1.json")
        code, _, err = run_tool("add", "--file", keys_file, "--principal", "root", "--key-id", "root-1",
                                "--grant", "*=read,write,zone_admin", "--credentials", self.credentials)
        self.assertEqual(code, 0, err)
        with open(keys_file, "rb") as handle:
            keys, _ = auth.read_keys(handle.read())
        with open(self.credentials, "rb") as handle:
            (self.key_id, self.secret), _ = read_credentials(handle.read())
        self.cluster = Cluster(3, admin_host="127.0.0.1", admin_keys=keys).start()
        self.addCleanup(self.cluster.stop)
        self.assertTrue(wait_for(lambda: self.cluster.leader() and self.cluster.fresh()), "no stable leader")

    def nodes(self, first):
        """The nodes of the group, ``first`` first."""
        return [Node(i, *self.cluster.runtimes[i].admin_address) for i in [first] + [i for i in self.cluster.ids if i != first]]

    def test_a_write_given_to_a_follower_reaches_the_leader(self):
        leader = self.cluster.leader()
        follower = next(i for i in self.cluster.ids if i != leader)
        client = FailoverClient(self.nodes(follower), self.key_id, self.secret)
        answer, error = client.submit("zone-1", CREATE)
        self.assertIsNone(error)
        self.assertEqual((answer.status, answer.body["code"]), (200, "applied"))
        self.assertEqual([node.id for node, _ in client.attempts], [follower, leader])
        self.assertEqual(client.attempts[0][1], "answered 421 not_leader, the leader is %s" % leader)

    def test_a_write_goes_through_when_the_leader_has_failed(self):
        old = self.cluster.leader()
        client = FailoverClient(self.nodes(old), self.key_id, self.secret, deadline=30.0)
        self.assertEqual(client.submit("zone-1", CREATE)[0].status, 200)
        self.cluster.runtimes[old].stop()  # the leader fails, and its endpoint closes with it
        answer, error = client.submit("www-1", put("www", "192.0.2.1"))
        self.assertIsNone(error, client.attempts)
        self.assertEqual((answer.status, answer.body["code"]), (200, "applied"), client.attempts)
        self.assertEqual(client.attempts[0][0].id, old)
        self.assertIn("no answer", client.attempts[0][1])
        new = client.nodes[0].id
        self.assertNotEqual(new, old)
        self.assertEqual(new, self.cluster.leader())
        state, _ = client.operation("www-1")
        self.assertEqual((state.status, state.body["status"], state.body["principal"]), (200, "accepted", "root"))

    def test_the_command_line_with_the_whole_group(self):
        leader = self.cluster.leader()
        follower = next(i for i in self.cluster.ids if i != leader)
        argv = []
        for node in self.nodes(follower):
            argv += ["--node", "%s=%s:%d" % (node.id, node.host, node.port)]
        done = subprocess.run([sys.executable, "-m", "p18.adapters.admin_client", *argv, "--credentials", self.credentials,
                               "submit", "zone-1", json.dumps(CREATE)],
                              env=dict(os.environ, PYTHONPATH=SRC), capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(json.loads(done.stdout)["code"], "applied")
        self.assertIn("%s: answered 421 not_leader, the leader is %s" % (self.nodes(follower)[0], leader), done.stderr)
        self.assertIn("%s: answered 200 applied" % [n for n in self.nodes(follower) if n.id == leader][0], done.stderr)


if __name__ == "__main__":
    unittest.main()
