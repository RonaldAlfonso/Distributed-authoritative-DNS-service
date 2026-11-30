"""The signing client and the key tool of the administrative interface (A4; DS-03 8.2, 8.3).

The client runs against a group of three nodes that read a key file made by the tool, and against a fake node that
answers with a missing, wrong or replayed signature, which no real node ever sends.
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
from p18.adapters.admin_client import AdminClient, read_credentials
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


if __name__ == "__main__":
    unittest.main()
