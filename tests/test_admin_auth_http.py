"""Signed requests at the administrative endpoint (A4; DS-03 sections 7.1 and 8.2 to 8.4; test plan SEC-01 to SEC-08).

A group of three nodes on the in-process network, each with the same key file. The client below signs as one key and
can change what it sends after signing, as a man in the middle would.
"""
import http.client
import json
import os
import socket
import sys
import tempfile
import time
import unittest

from p18.adapters.admin_http import AdminHttp, load_keys
from p18.core import auth

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_admin_http import CREATE, put  # noqa: E402
from test_runtime import Cluster, wait_for  # noqa: E402

SECRETS = {"root-1": "a1" * 32, "writer-1": "b2" * 32, "reader-1": "c3" * 32, "other-1": "d4" * 32,
           "blind-1": "e5" * 32}
DOCUMENT = {"format": 1, "identities": [
    {"principal": "root", "keys": {"root-1": SECRETS["root-1"]},
     "grants": [{"zone": "*", "allow": ["read", "write", "zone_admin"]}]},
    {"principal": "writer", "keys": {"writer-1": SECRETS["writer-1"]},
     "grants": [{"zone": "example.com.", "allow": ["read", "write"]}]},
    {"principal": "reader", "keys": {"reader-1": SECRETS["reader-1"]},
     "grants": [{"zone": "example.com.", "allow": ["read"]}]},
    {"principal": "other", "keys": {"other-1": SECRETS["other-1"]},
     "grants": [{"zone": "other.test.", "allow": ["read", "write", "zone_admin"]}]},
    {"principal": "blind", "keys": {"blind-1": SECRETS["blind-1"]},
     "grants": [{"zone": "example.com.", "allow": ["write"]}]},
]}
KEYS, _ = auth.read_keys(json.dumps(DOCUMENT).encode())


class Reply:
    def __init__(self, status, body, raw, answer_signature, sent):
        self.status, self.body, self.raw, self.answer_signature, self.sent = status, body, raw, answer_signature, sent


def send(runtime, method, path, data, headers):
    """One HTTP request with exactly these bytes and headers."""
    host, port = runtime.admin_address
    connection = http.client.HTTPConnection(host, port, timeout=10)
    try:
        connection.request(method, path, body=data if method == "POST" else None, headers=headers)
        response = connection.getresponse()
        raw = response.read()
        return response.status, json.loads(raw), raw, response.getheader(auth.HEADER_RESPONSE_SIGNATURE)
    finally:
        connection.close()


class Client:
    def __init__(self, key_id, secret=None):
        self.key_id, self.secret = key_id, bytes.fromhex(secret or SECRETS[key_id])

    def request(self, runtime, method, path, body=None, at=None, change=None):
        """Sign and send. ``change(headers, data)`` returns what is really sent, after signing."""
        data = b"" if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode())
        when = str(int(time.time()) if at is None else at)
        signature = auth.request_signature(self.secret, method, path, when, self.key_id, data)
        headers = {auth.HEADER_KEY: self.key_id, auth.HEADER_TIME: when, auth.HEADER_SIGNATURE: signature}
        if change is not None:
            headers, data = change(headers, data)
        status, answer, raw, answer_signature = send(runtime, method, path, data, headers)
        return Reply(status, answer, raw, answer_signature, (method, path, data, headers))

    def post(self, runtime, op_id, op, **options):
        return self.request(runtime, "POST", "/v1/ops", {"id": op_id, "op": op}, **options)

    def get(self, runtime, path, **options):
        return self.request(runtime, "GET", path, **options)

    def verified(self, reply):
        """Whether the answer carries the right signature for the request that was signed."""
        signature = reply.sent[3].get(auth.HEADER_SIGNATURE)
        expected = auth.response_signature(self.secret, signature, reply.status, reply.raw)
        return reply.answer_signature == expected


ROOT, WRITER, READER, OTHER, BLIND = (Client(k) for k in ("root-1", "writer-1", "reader-1", "other-1", "blind-1"))


def without(*names):
    return lambda headers, data: ({k: v for k, v in headers.items() if k not in names}, data)


class SignedEndpointTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = Cluster(3, admin_host="127.0.0.1", admin_keys=KEYS).start()
        assert wait_for(lambda: cls.cluster.leader() and cls.cluster.fresh()), "no stable leader"
        reply = ROOT.post(cls.leader(), "zone-1", CREATE)
        assert reply.status == 200, reply.body

    @classmethod
    def tearDownClass(cls):
        cls.cluster.stop()

    @classmethod
    def leader(cls):
        return cls.cluster.runtimes[cls.cluster.leader()]

    def state_of(self, op_id):
        return ROOT.get(self.leader(), "/v1/ops/" + op_id).body

    def assertRefused(self, reply, status, code, signed_for=None):
        """Refused with this status and code. The answer is signed for ``signed_for``, the client that sent the
        request, or not signed at all when it is None."""
        self.assertEqual((reply.status, reply.body["status"], reply.body["code"]), (status, "refused", code))
        if signed_for is None:
            self.assertIsNone(reply.answer_signature)
        else:
            self.assertTrue(signed_for.verified(reply))

    def test_a_signed_write_is_applied_under_its_principal_and_the_answer_is_signed(self):
        reply = WRITER.post(self.leader(), "w-1", put("w1", "192.0.2.1"))
        self.assertEqual((reply.status, reply.body["code"]), (200, "applied"))
        self.assertTrue(WRITER.verified(reply))
        self.assertFalse(ROOT.verified(reply))  # signed under the writer's key, not another
        state = self.state_of("w-1")
        self.assertEqual((state["status"], state["principal"]), ("accepted", "writer"))

    def test_a_request_with_no_signature_is_401_and_changes_nothing(self):
        # SEC-01
        reply = WRITER.post(self.leader(), "unsigned-1", put("u1", "192.0.2.2"), change=without(
            auth.HEADER_KEY, auth.HEADER_TIME, auth.HEADER_SIGNATURE))
        self.assertRefused(reply, 401, "unauthenticated")
        self.assertNotIn("detail", reply.body)  # nothing about which check failed
        self.assertRefused(READER.get(self.leader(), "/v1/status", change=without(auth.HEADER_SIGNATURE)), 401,
                           "unauthenticated")
        self.assertEqual(self.state_of("unsigned-1")["status"], "not_found")

    def test_a_wrong_signature_or_an_unknown_key_is_401(self):
        # SEC-02
        forged = Client("writer-1", SECRETS["root-1"])
        self.assertRefused(forged.post(self.leader(), "forged-1", put("f1", "192.0.2.3")), 401, "unauthenticated")
        stranger = Client("carol-1", "f6" * 32)
        self.assertRefused(stranger.get(self.leader(), "/v1/status"), 401, "unauthenticated")
        self.assertEqual(self.state_of("forged-1")["status"], "not_found")

    def test_a_body_changed_after_signing_is_401_and_changes_nothing(self):
        # SEC-03
        def swap(headers, data):
            return headers, data.replace(b"192.0.2.4", b"192.0.2.66")

        reply = WRITER.post(self.leader(), "swapped-1", put("s1", "192.0.2.4"), change=swap)
        self.assertRefused(reply, 401, "unauthenticated")
        self.assertEqual(self.state_of("swapped-1")["status"], "not_found")

    def test_a_time_ten_minutes_off_is_401_bad_time_with_a_signed_answer(self):
        # SEC-04
        reply = WRITER.post(self.leader(), "late-1", put("l1", "192.0.2.5"), at=int(time.time()) - 600)
        self.assertRefused(reply, 401, "bad_time", signed_for=WRITER)
        self.assertEqual(self.state_of("late-1")["status"], "not_found")

    def test_the_same_signed_request_twice_is_the_recorded_outcome_and_one_entry(self):
        # SEC-05: a replay inside the window meets the deduplication table.
        first = WRITER.post(self.leader(), "replay-1", put("r1", "192.0.2.6"))
        self.assertEqual(first.status, 200)
        applied = self.leader()._core.raft.last_applied
        method, path, data, headers = first.sent
        status, again, _, _ = send(self.leader(), method, path, data, headers)
        self.assertEqual((status, again["duplicate"], again["index"]), (200, True, first.body["index"]))
        self.assertEqual(self.leader()._core.raft.last_applied, applied)

    def test_a_write_to_a_zone_with_no_grant_is_403(self):
        # SEC-06
        reply = WRITER.post(self.leader(), "elsewhere-1", put("x1", "192.0.2.7") | {"zone": "other.test."})
        self.assertRefused(reply, 403, "forbidden", signed_for=WRITER)
        self.assertIn("writer has no write grant on zone other.test.", reply.body["detail"])
        self.assertEqual(self.state_of("elsewhere-1")["status"], "not_found")

    def test_an_identity_with_read_only_cannot_write_but_can_read(self):
        # SEC-07
        self.assertRefused(READER.post(self.leader(), "reader-1", put("x2", "192.0.2.8")), 403, "forbidden",
                           signed_for=READER)
        for path in ("/v1/status", "/v1/zones", "/v1/zones/example.com.", "/v1/ops/zone-1"):
            with self.subTest(path):
                reply = READER.get(self.leader(), path)
                self.assertEqual(reply.status, 200, reply.body)
                self.assertTrue(READER.verified(reply))

    def test_creating_or_deleting_a_zone_needs_zone_admin(self):
        self.assertRefused(WRITER.post(self.leader(), "drop-1", {"kind": "delete_zone", "zone": "example.com."}),
                           403, "forbidden", signed_for=WRITER)
        self.assertRefused(WRITER.post(self.leader(), "make-1", dict(CREATE, zone="example.org.")), 403, "forbidden",
                           signed_for=WRITER)

    def test_reads_need_a_read_grant(self):
        self.assertRefused(OTHER.get(self.leader(), "/v1/zones/example.com."), 403, "forbidden", signed_for=OTHER)
        self.assertEqual(OTHER.get(self.leader(), "/v1/zones/other.test.").status, 404)  # allowed: it does not exist
        for path in ("/v1/status", "/v1/zones", "/v1/ops/zone-1"):
            with self.subTest(path):
                self.assertRefused(BLIND.get(self.leader(), path), 403, "forbidden", signed_for=BLIND)

    def test_a_signed_client_learns_what_is_wrong_with_its_request(self):
        reply = WRITER.request(self.leader(), "POST", "/v1/ops", b'{"id":"bad-1","op":{"kind":"nothing"}}')
        self.assertRefused(reply, 400, "malformed", signed_for=WRITER)
        self.assertIn("detail", reply.body)

    def test_a_body_that_is_too_large_is_413_before_anything_is_read(self):
        # SEC-08
        host, port = self.leader().admin_address
        with socket.create_connection((host, port), timeout=5) as sock:
            sock.sendall(b"POST /v1/ops HTTP/1.0\r\nContent-Length: 300000\r\n\r\n")  # no headers, no body
            data = sock.recv(4096)
        self.assertIn(b" 413 ", data.split(b"\r\n")[0])
        self.assertNotIn(auth.HEADER_RESPONSE_SIGNATURE.encode(), data)

    def test_with_a_key_file_the_endpoint_may_listen_on_any_address(self):
        server = AdminHttp(self.leader(), host="0.0.0.0", keys=KEYS)
        server.stop()


class KeyFileTest(unittest.TestCase):
    """The key file a node reads when it starts."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = os.path.join(directory.name, "admin-keys.json")
        with open(self.path, "w") as handle:
            json.dump(DOCUMENT, handle)

    def load(self, mode):
        os.chmod(self.path, mode)
        return load_keys(self.path)

    def test_a_file_for_the_owner_only_is_read(self):
        for mode in (0o600, 0o400):
            keys, error = self.load(mode)
            self.assertIsNone(error)
            self.assertEqual(keys.key_ids(), KEYS.key_ids())

    def test_a_file_the_group_or_others_may_read_is_refused(self):
        for mode in (0o644, 0o640, 0o604, 0o660):
            with self.subTest(mode="%o" % mode):
                keys, error = self.load(mode)
                self.assertIsNone(keys)
                self.assertIn("must be 0600", error)
                self.assertIn(self.path, error)

    def test_a_missing_or_wrong_file_is_refused_with_its_path(self):
        self.assertIn(self.path + ".none", load_keys(self.path + ".none")[1])
        with open(self.path, "w") as handle:
            handle.write('{"format": 2, "identities": []}')
        keys, error = self.load(0o600)
        self.assertIsNone(keys)
        self.assertIn("unknown version", error)

    def test_the_ray_spec_carries_the_path(self):
        from p18.adapters.ray_node import make_spec

        spec = make_spec("p18", "n0", ["n1"], "127.0.0.1", 5300, admin_keys=self.path)
        self.assertEqual(spec["admin_keys"], self.path)
        self.assertIsNone(make_spec("p18", "n0", ["n1"], "127.0.0.1", 5300)["admin_keys"])


if __name__ == "__main__":
    unittest.main()
