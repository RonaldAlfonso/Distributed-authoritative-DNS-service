"""The encoded body of ``GET /v1/zones/{zone}`` is kept (admin_http, ``_zone_body``).

A zone of ten thousand records costs tens of milliseconds to build as a dictionary and to encode, on a worker thread that holds the interpreter lock,
and eight pollers at once made the leader miss its heartbeats. The runtime here is a stub that holds one zone, so what is under test is the endpoint.
"""
import json
import socket
import threading
import time
import unittest
from unittest import mock

from p18.adapters import admin_http
from p18.adapters.admin_client import AdminClient
from p18.adapters.admin_http import AdminHttp
from p18.core import admin, auth
from p18.core.masterfile import load_zone
from p18.core.names import parse_name

ZONE_TEXT = ("$ORIGIN example.com.\n$TTL 300\n@ SOA ns1 admin 1 3600 600 86400 120\n@ NS ns1\nns1 A 192.0.2.53\n"
             + "".join("host%d A 10.0.%d.%d\n" % (i, i // 256, i % 256) for i in range(200)))
APEX = parse_name("example.com.")[0]


def make_zone(version=1, extra=None):
    zone, error = load_zone(ZONE_TEXT + (extra or ""), version=version)
    assert error is None, error
    return zone


class StubRuntime:
    stopped_reason = None

    def __init__(self, zone):
        self.zone, self.regime, self.status_answers = zone, "fresh", True

    def read(self, what="status", zone=None, timeout=5.0, op_id=None):
        if what == "status":
            return {"regime": self.regime, "zones": []} if self.status_answers else None
        if what == "zone":
            return self.zone if zone == self.zone.apex else None
        return None


def fetch(address, path="/v1/zones/example.com."):
    with socket.create_connection(address, timeout=5.0) as sock:
        sock.sendall(b"GET " + path.encode() + b" HTTP/1.0\r\n\r\n")
        data = b""
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    return int(head.split(b" ", 2)[1]), body


class ZoneCacheTest(unittest.TestCase):
    def make(self, **options):
        self.runtime = StubRuntime(make_zone())
        self.http = AdminHttp(self.runtime, "127.0.0.1", 0, **options)
        self.http.start()
        self.addCleanup(self.http.stop)
        self.builds = []
        real = admin.zone_json
        self.delay = 0.0

        def spy(zone, regime):
            self.builds.append((zone.version, regime))
            time.sleep(self.delay)
            return real(zone, regime)

        patcher = mock.patch.object(admin_http.admin, "zone_json", side_effect=spy)
        patcher.start()
        self.addCleanup(patcher.stop)
        return self.http.address

    def test_the_same_zone_is_encoded_once_and_the_bytes_are_the_same(self):
        address = self.make()
        first = fetch(address)
        second = fetch(address)
        self.assertEqual(first[0], 200)
        self.assertEqual(first, second)
        self.assertEqual(self.builds, [(1, "fresh")])

    def test_the_body_has_the_fields_and_values_of_zone_json_and_is_compact(self):
        address = self.make()
        status, body = fetch(address)
        expected = admin.zone_json(self.runtime.zone, "fresh")
        self.assertEqual(json.loads(body), expected)
        self.assertEqual(set(expected), {"zone", "version", "hash", "regime", "records"})
        self.assertEqual(body, json.dumps(expected, sort_keys=True, separators=(",", ":")).encode() + b"\n")
        self.assertNotIn(b"\n", body[:-1])  # no indentation: one line

    def test_a_zone_with_a_new_version_a_new_content_or_another_regime_is_a_new_body(self):
        address = self.make()
        _, base = fetch(address)
        self.runtime.zone = make_zone(version=2)
        _, newer = fetch(address)
        self.assertEqual(json.loads(newer)["version"], 2)
        self.runtime.zone = make_zone(version=2, extra="extra A 192.0.2.9\n")  # the same version, other content: the hash tells it apart
        _, other = fetch(address)
        self.assertNotEqual(other, newer)
        self.assertIn("extra.example.com.", [r["name"] for r in json.loads(other)["records"]])
        self.runtime.regime = "stale"
        _, stale = fetch(address)
        self.assertEqual(json.loads(stale)["regime"], "stale")
        self.assertEqual(len(self.builds), 4)
        self.runtime.regime = "fresh"
        self.runtime.zone = make_zone(version=1)
        self.assertEqual(fetch(address)[1], base)  # the first body is still kept, and is the same
        self.assertEqual(len(self.builds), 4)

    def test_the_cache_is_bounded_and_drops_the_one_used_longest_ago(self):
        address = self.make()
        for version in range(1, admin_http.ZONE_CACHE_ENTRIES + 3):
            self.runtime.zone = make_zone(version=version)
            fetch(address)
        self.assertEqual(len(self.http._zone_cache), admin_http.ZONE_CACHE_ENTRIES)
        built = len(self.builds)
        self.runtime.zone = make_zone(version=admin_http.ZONE_CACHE_ENTRIES + 2)
        fetch(address)  # the newest is kept
        self.assertEqual(len(self.builds), built)
        self.runtime.zone = make_zone(version=1)
        fetch(address)  # the oldest was dropped
        self.assertEqual(len(self.builds), built + 1)

    def test_readers_who_come_at_once_build_the_body_once(self):
        address = self.make(workers=8)
        self.delay = 0.3  # long enough for every reader to be waiting when the first one builds
        results = []

        def reader():
            results.append(fetch(address))

        threads = [threading.Thread(target=reader) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(len(results), 8)
        self.assertEqual({status for status, _ in results}, {200})
        self.assertEqual(len({body for _, body in results}), 1)
        self.assertEqual(self.builds, [(1, "fresh")])

    def test_a_missing_zone_is_404_and_a_node_that_does_not_answer_is_503(self):
        address = self.make()
        status, body = fetch(address, "/v1/zones/other.test.")
        self.assertEqual((status, json.loads(body)), (404, {"zone": "other.test.", "status": "not_found", "regime": "fresh"}))
        self.runtime.status_answers = False
        status, body = fetch(address)
        self.assertEqual((status, json.loads(body)), (503, {"error": "the node did not answer"}))
        self.assertEqual(self.builds, [])

    def test_the_other_answers_are_still_indented(self):
        address = self.make()
        status, body = fetch(address, "/v1/zones/..bad")
        self.assertEqual(status, 400)
        self.assertIn(b'\n "', body)  # indent=1, as before


class SignedZoneTest(unittest.TestCase):
    """The answer is signed over its exact bytes, so a body that comes from the cache must carry a signature that verifies."""

    SECRET = "ab" * 32

    def test_the_client_verifies_the_signature_of_a_cached_body_every_time(self):
        keys, error = auth.read_keys(json.dumps({"format": 1, "identities": [
            {"principal": "reader", "keys": {"reader-1": self.SECRET}, "grants": [{"zone": "example.com.", "allow": ["read"]}]}]}).encode())
        self.assertIsNone(error)
        runtime = StubRuntime(make_zone())
        http = AdminHttp(runtime, "127.0.0.1", 0, keys=keys)
        http.start()
        self.addCleanup(http.stop)
        client = AdminClient(*http.address, "reader-1", bytes.fromhex(self.SECRET))
        with mock.patch.object(admin_http.admin, "zone_json", wraps=admin.zone_json) as spy:
            bodies = []
            for _ in range(3):
                answer, why = client.zone("example.com.")  # the client refuses an answer whose signature is not for these very bytes
                self.assertIsNone(why)
                self.assertEqual(answer.status, 200)
                bodies.append(answer.body)
            self.assertEqual(spy.call_count, 1)
        self.assertEqual(bodies[0], bodies[1])
        self.assertEqual(bodies[0]["zone"], "example.com.")

    def test_a_body_changed_on_the_way_does_not_verify(self):
        keys, _ = auth.read_keys(json.dumps({"format": 1, "identities": [
            {"principal": "reader", "keys": {"reader-1": self.SECRET}, "grants": [{"zone": "example.com.", "allow": ["read"]}]}]}).encode())
        runtime = StubRuntime(make_zone())
        http = AdminHttp(runtime, "127.0.0.1", 0, keys=keys)
        http.start()
        self.addCleanup(http.stop)
        secret = bytes.fromhex(self.SECRET)
        when = str(int(time.time()))
        signature = auth.request_signature(secret, "GET", "/v1/zones/example.com.", when, "reader-1", b"")
        with socket.create_connection(http.address, timeout=5.0) as sock:
            sock.sendall(("GET /v1/zones/example.com. HTTP/1.0\r\n%s: reader-1\r\n%s: %s\r\n%s: %s\r\n\r\n" % (
                auth.HEADER_KEY, auth.HEADER_TIME, when, auth.HEADER_SIGNATURE, signature)).encode())
            data = b""
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                data += chunk
        head, _, body = data.partition(b"\r\n\r\n")
        signed = [line.split(b": ", 1)[1].decode() for line in head.split(b"\r\n") if line.lower().startswith(auth.HEADER_RESPONSE_SIGNATURE.lower().encode())][0]
        self.assertEqual(signed, auth.response_signature(secret, signature, 200, body))
        self.assertNotEqual(signed, auth.response_signature(secret, signature, 200, body.replace(b"example", b"exampLe", 1)))


if __name__ == "__main__":
    unittest.main()
