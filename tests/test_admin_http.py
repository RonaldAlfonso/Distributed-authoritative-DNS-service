import json
import os
import random
import socket
import sys
import time
import unittest
import urllib.error
import urllib.request

from p18.adapters import admin_http
from p18.adapters.admin_http import AdminHttp
from p18.adapters.localnet import LocalNet
from p18.adapters.noanswer import NoAnswer
from p18.adapters.runtime import NodeRuntime
from p18.adapters.storage_mem import MemFileStore
from p18.core import node as nodemod, raft
from p18.core.codec import A, TYPE_A

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_runtime import FAST, Cluster, wait_for  # noqa: E402

CREATE = {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"],
          "soa": {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}}


def put(name, address, **extra):
    return {"kind": "put_rrset", "zone": "example.com.", "name": name, "type": "A", "ttl": 60, "rdata": [address], **extra}


def call(runtime, method, path, body=None, raw=None):
    """One HTTP request to the administrative endpoint of a runtime. Returns (status, decoded JSON)."""
    host, port = runtime.admin_address
    data = raw if raw is not None else (None if body is None else json.dumps(body).encode())
    request = urllib.request.Request("http://%s:%d%s" % (host, port, path), data=data, method=method)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


def post(runtime, op_id, op):
    return call(runtime, "POST", "/v1/ops", {"id": op_id, "op": op})


class HttpCase(unittest.TestCase):
    def setUp(self):
        self.cluster = Cluster(3, admin_host="127.0.0.1").start()
        self.addCleanup(self.cluster.stop)
        self.assertTrue(wait_for(lambda: self.cluster.leader() and self.cluster.fresh()), "no stable leader")
        self.leader = self.cluster.runtimes[self.cluster.leader()]
        self.followers = [r for i, r in self.cluster.runtimes.items() if i != self.cluster.leader()]


class WritesTest(HttpCase):
    def test_a_zone_is_created_and_a_record_is_added_and_dns_answers_it_on_every_node(self):
        status, body = post(self.leader, "create-1", CREATE)
        self.assertEqual((status, body["status"], body["code"]), (200, "accepted", "applied"))
        status, body = post(self.leader, "www-1", put("www", "192.0.2.7"))
        self.assertEqual((status, body["code"], body["version"]), (200, "applied", body["index"]))
        for node_id in self.cluster.ids:
            self.assertTrue(wait_for(lambda: self.cluster.dig(node_id, "www.example.com.").header.rcode == 0), node_id)
            self.assertEqual(self.cluster.dig(node_id, "www.example.com.").answers[0].rdata, A(bytes([192, 0, 2, 7])))

    def test_a_follower_answers_421_and_names_the_leader(self):
        status, body = post(self.followers[0], "x-1", CREATE)
        self.assertEqual((status, body["status"], body["code"], body["leader"]), (421, "refused", "not_leader", self.cluster.leader()))

    def test_a_retry_is_200_and_marked_as_a_duplicate_and_changes_nothing(self):
        post(self.leader, "create-1", CREATE)
        first = post(self.leader, "www-1", put("www", "192.0.2.7"))[1]
        status, again = post(self.leader, "www-1", put("www", "192.0.2.7"))
        self.assertEqual((status, again["duplicate"], again["index"]), (200, True, first["index"]))
        self.assertEqual(call(self.leader, "GET", "/v1/status")[1]["last_applied"], first["index"])

    def test_the_same_id_with_other_content_is_409_id_reused(self):
        post(self.leader, "create-1", CREATE)
        post(self.leader, "www-1", put("www", "192.0.2.7"))
        status, body = post(self.leader, "www-1", put("www", "192.0.2.8"))
        self.assertEqual((status, body["code"]), (409, "id_reused"))

    def test_an_operation_that_breaks_a_rule_is_409_with_the_code(self):
        post(self.leader, "create-1", CREATE)
        post(self.leader, "www-1", put("www", "192.0.2.7"))
        status, body = post(self.leader, "bad-1", {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "CNAME", "ttl": 60, "rdata": ["x"]})
        self.assertEqual((status, body["status"], body["code"]), (409, "rejected", "cname_conflict"))
        status, body = post(self.leader, "bad-2", {"kind": "batch", "zone": "example.com.", "items": [
            {"kind": "put_rrset", "name": "ok", "type": "A", "ttl": 60, "rdata": ["10.0.0.1"]}, {"kind": "put_rrset", "name": "*", "type": "A", "ttl": 60, "rdata": ["10.0.0.2"]}]})
        self.assertEqual((status, body["code"]), (409, "wildcard_name"))
        self.assertIn("item 1", body["detail"])

    def test_if_version_is_honored(self):
        post(self.leader, "create-1", CREATE)
        version = post(self.leader, "www-1", put("www", "192.0.2.7"))[1]["version"]
        status, body = post(self.leader, "www-2", put("www", "192.0.2.8", if_version=version - 1))
        self.assertEqual((status, body["code"]), (409, "version_mismatch"))
        status, body = post(self.leader, "www-3", put("www", "192.0.2.8", if_version=version))
        self.assertEqual((status, body["code"]), (200, "applied"))


class ReadsTest(HttpCase):
    def setUp(self):
        super().setUp()
        post(self.leader, "create-1", CREATE)
        post(self.leader, "www-1", put("www", "192.0.2.7"))
        self.assertTrue(wait_for(lambda: all(r._core.raft.last_applied >= 3 for r in self.cluster.runtimes.values())))

    def test_the_state_of_an_operation_from_any_node(self):
        for runtime in self.cluster.runtimes.values():
            status, body = call(runtime, "GET", "/v1/ops/www-1")
            self.assertEqual((status, body["status"], body["code"]), (200, "accepted", "applied"))
        status, body = call(self.leader, "GET", "/v1/ops/nobody")
        self.assertEqual((status, body["status"]), (404, "not_found"))

    def test_a_node_that_cannot_answer_is_not_a_node_without_the_operation(self):
        """A 404 on ``/v1/ops/{id}`` says the operation was never accepted, and a client that reads it may send the change again under another
        ID. A node that is busy or slow must say "not known now": 503 with Retry-After, on every read that can say "not found"."""
        def no_answer(*args, **kwargs):
            raise NoAnswer("the queue of the node is full")

        self.leader.read = no_answer  # the instance, not the class: the other nodes still answer
        for path in ("/v1/ops/www-1", "/v1/ops/nobody", "/v1/zones/example.com.", "/v1/zones/other.test.", "/v1/zones", "/v1/status"):
            host, port = self.leader.admin_address
            with self.assertRaises(urllib.error.HTTPError, msg=path) as caught:
                urllib.request.urlopen("http://%s:%d%s" % (host, port, path), timeout=10)
            error = caught.exception
            self.assertEqual(error.code, 503, path)
            self.assertEqual(error.headers["Retry-After"], "1", path)
            self.assertEqual(json.loads(error.read()), {"error": "the node did not answer"}, path)
        self.assertEqual(call(self.followers[0], "GET", "/v1/ops/nobody")[0], 404)  # a node that answers still says so

    def test_the_list_of_zones_and_the_content_of_one(self):
        status, body = call(self.followers[0], "GET", "/v1/zones")
        self.assertEqual((status, body["regime"], [z["zone"] for z in body["zones"]]), (200, "fresh", ["example.com."]))
        status, zone = call(self.followers[0], "GET", "/v1/zones/example.com.")
        self.assertEqual((status, zone["zone"], zone["regime"]), (200, "example.com.", "fresh"))
        records = {(r["name"], r["type"]): r["rdata"] for r in zone["records"]}
        self.assertEqual(records[("www.example.com.", "A")], ["192.0.2.7"])
        self.assertEqual(records[("example.com.", "NS")], ["ns1.example.com."])
        self.assertEqual(zone["version"], body["zones"][0]["version"])
        status, missing = call(self.leader, "GET", "/v1/zones/other.test.")
        self.assertEqual((status, missing["status"]), (404, "not_found"))

    def test_the_status_of_a_node(self):
        status, body = call(self.leader, "GET", "/v1/status")
        self.assertEqual((status, body["role"], body["regime"], body["divergent"], body["starting"]), (200, "leader", "fresh", [], False))
        self.assertGreaterEqual(body["last_applied"], 3)
        self.assertEqual(body["zones"][0][0], "example.com.")

    def test_a_node_that_is_cut_off_still_answers_reads_with_its_regime(self):
        victim = next(i for i in self.cluster.ids if i != self.cluster.leader())
        self.cluster.net.isolate(victim)
        runtime = self.cluster.runtimes[victim]
        self.assertTrue(wait_for(lambda: call(runtime, "GET", "/v1/status")[1]["regime"] != "fresh", 5.0))
        status, zone = call(runtime, "GET", "/v1/zones/example.com.")
        self.assertEqual((status, zone["regime"]), (200, "stale"))  # administration works in every regime


class BadRequestsTest(HttpCase):
    def test_what_is_wrong_with_the_request_is_a_4xx_with_a_reason(self):
        cases = [
            ("not json", b"{nope", 400), ("a list", b"[1]", 400), ("a float", b'{"id":"a","op":{"kind":"delete_zone","zone":"x.test.","if_version":1.5}}', 400),
            ("a duplicate key", b'{"id":"a","id":"b","op":{}}', 400), ("NaN", b'{"id":"a","op":NaN}', 400),
            ("an unknown field", b'{"id":"a","op":{"kind":"delete_zone","zone":"x.test.","x":1}}', 400),
            ("no id", b'{"op":{"kind":"delete_zone","zone":"x.test."}}', 400), ("empty", b"", 400), ("not UTF-8", b'{"id":"\xff"}', 400),
        ]
        for label, raw, expected in cases:
            with self.subTest(label):
                status, body = call(self.leader, "POST", "/v1/ops", raw=raw)
                self.assertEqual((status, body["code"]), (expected, "malformed"))

    def test_routes_and_methods(self):
        self.assertEqual(call(self.leader, "GET", "/")[0], 404)
        self.assertEqual(call(self.leader, "GET", "/v2/status")[0], 404)
        self.assertEqual(call(self.leader, "GET", "/v1/nothing")[0], 404)
        self.assertEqual(call(self.leader, "POST", "/v1/status", body={})[0], 404)
        self.assertEqual(call(self.leader, "PUT", "/v1/ops", body={})[0], 405)
        self.assertEqual(call(self.leader, "DELETE", "/v1/ops/x")[0], 405)
        self.assertEqual(call(self.leader, "GET", "/v1/ops/a%20b")[0], 400)
        self.assertEqual(call(self.leader, "GET", "/v1/zones/bad..name")[0], 400)

    def test_a_body_that_is_too_large_is_413_without_reading_it(self):
        host, port = self.leader.admin_address
        with socket.create_connection((host, port), timeout=5) as sock:
            sock.sendall(b"POST /v1/ops HTTP/1.0\r\nContent-Length: 300000\r\n\r\n")  # and no body at all
            data = sock.recv(4096)
        self.assertIn(b" 413 ", data.split(b"\r\n")[0])

    def test_a_post_without_a_length_is_400(self):
        host, port = self.leader.admin_address
        with socket.create_connection((host, port), timeout=5) as sock:
            sock.sendall(b"POST /v1/ops HTTP/1.0\r\n\r\n")
            self.assertIn(b" 400 ", sock.recv(4096).split(b"\r\n")[0])

    def test_a_pile_of_random_requests_never_gives_a_server_error(self):
        rng = random.Random(8)
        seeds = [{"id": "r1", "op": put("www", "10.0.0.1")}, {"id": "r2", "op": CREATE}, {"id": "r3", "op": {"kind": "delete_zone", "zone": "example.com."}}]
        junk = [None, 0, -1, "", "zz", [], {}, [1], "10.0.0.1", 1.5, True, "a b"]
        statuses = set()
        for i in range(200):
            body = json.loads(json.dumps(rng.choice(seeds)))
            target = body["op"] if rng.random() < 0.8 else body
            if target:
                target[rng.choice(sorted(target))] = rng.choice(junk)
            status, _ = call(self.leader, "POST", "/v1/ops", body=body)
            statuses.add(status)
        self.assertFalse({s for s in statuses if s >= 500} - {503}, statuses)  # 503 only if there is no leader at that moment
        self.assertIn(400, statuses)

    def test_a_slow_client_is_cut_off_and_does_not_hold_the_server(self):
        original = admin_http.SOCKET_TIMEOUT_S
        admin_http.SOCKET_TIMEOUT_S = 0.5
        try:
            runtime = self.cluster.runtimes[self.cluster.ids[0]]
            server = AdminHttp(runtime, port=0)
            server.start()
            self.addCleanup(server.stop)
        finally:
            admin_http.SOCKET_TIMEOUT_S = original
        host, port = server.address
        slow = socket.create_connection((host, port), timeout=5)
        self.addCleanup(slow.close)
        slow.sendall(b"POST /v1/ops HTTP/1.0\r\nContent-Length: 50\r\n\r\n{")  # promises 50 bytes, sends one
        request = urllib.request.Request("http://%s:%d/v1/status" % (host, port))
        with urllib.request.urlopen(request, timeout=5) as response:  # another client is served meanwhile
            self.assertEqual(response.status, 200)
        started = time.monotonic()
        slow.settimeout(5)
        slow.recv(4096)  # the server gives up on it
        self.assertLess(time.monotonic() - started, 3.0)


# What the test of sixteen writers runs on. FAST has stepdown_ms=60 and a lease of 60 ms, so on a machine that is busy with something else a leader that
# is a few tens of milliseconds late legitimately steps down, and the test then measures the machine and not the endpoint (it failed on the code before the
# pool of workers too, under load). The timings here are those of a group that is slow on purpose: the heartbeat is still frequent, but an election needs
# 800 ms of silence and a leader waits 200 ms for a majority before it steps down.
TOLERANT = raft.Config(heartbeat_ms=20, election_min_ms=800, election_max_ms=1600, lease_ms=120, stepdown_ms=200, stale_window_ms=5000)


class BackpressureTest(HttpCase):
    """EXP-6 found that a thread for each request let sixteen writers starve the loop of the leader until it lost the leadership."""

    def test_sixteen_writers_at_once_are_all_accepted_and_the_leader_keeps_leading(self):
        import threading
        self.cluster.stop()  # the group of setUp has the tight timing of FAST: this test builds its own, with timing that a loaded machine can keep
        self.cluster = Cluster(3, admin_host="127.0.0.1", raft_config=TOLERANT).start()
        self.addCleanup(self.cluster.stop)
        self.assertTrue(wait_for(lambda: self.cluster.leader() and self.cluster.fresh()), "no stable leader")
        self.leader = self.cluster.runtimes[self.cluster.leader()]
        post(self.leader, "create-1", CREATE)
        term = call(self.leader, "GET", "/v1/status")[1]["term"]
        threads_before, results = threading.active_count(), []

        def writer(k):
            for j in range(10):
                results.append(post(self.leader, "w-%d-%d" % (k, j), put("h%d-%d" % (k, j), "10.0.%d.%d" % (k, j)))[0])

        writers = [threading.Thread(target=writer, args=(k,)) for k in range(16)]
        for w in writers:
            w.start()
        most = 0
        while any(w.is_alive() for w in writers):
            most = max(most, threading.active_count() - threads_before)
            time.sleep(0.01)
        self.assertEqual(sorted(set(results)), [200])
        self.assertEqual(len(results), 160)
        self.assertLessEqual(most, 16 + 4, "the 16 test threads and a few, and not a thread for each request")
        self.assertEqual(call(self.leader, "GET", "/v1/status")[1]["term"], term, "no election happened under the load")

    def test_the_runtime_reports_what_the_endpoint_served(self):
        post(self.leader, "create-1", CREATE)
        stats = self.leader.stats()["admin_http"]
        self.assertGreaterEqual(stats["served"], 1)
        self.assertEqual(stats["overloaded"], 0)

    def test_a_full_queue_is_429_rate_limited_in_the_shape_of_every_refusal(self):
        import threading
        runtime = SafetyTest.runtime(self)
        release = threading.Event()
        server = AdminHttp(runtime, port=0, workers=1, queue_size=1)
        server._server._handler = lambda request: (release.wait(10), admin_http.httpserve.Response(200, [], b"{}"))[1]
        server.start()
        port = server.address[1]
        try:
            sockets = []

            def hold():
                sockets.append(socket.create_connection(("127.0.0.1", port)))
                sockets[-1].sendall(b"GET /v1/status HTTP/1.0\r\n\r\n")

            held = [threading.Thread(target=hold) for _ in range(2)]
            held[0].start()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and server.stats()["in_flight"] != 1:
                time.sleep(0.01)
            held[1].start()
            while time.monotonic() < deadline and server.stats()["queued"] != 1:
                time.sleep(0.01)
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                sock.sendall(b"GET /v1/status HTTP/1.0\r\n\r\n")
                answer = sock.recv(4096)
            self.assertTrue(answer.startswith(b"HTTP/1.0 429 "), answer[:40])
            self.assertIn(b"rate_limited", answer)
            self.assertIn(b"Retry-After: 1\r\n", answer)
            self.assertEqual(server.stats()["overloaded"], 1)
        finally:
            release.set()
            server.stop()
            for sock in sockets:
                sock.close()


class RetryAfterTest(unittest.TestCase):
    def test_the_answers_that_say_not_now_say_how_long_to_wait_and_the_others_do_not(self):
        for status in (429, 503):
            with self.subTest(status):
                self.assertIn(("Retry-After", "1"), AdminHttp._response(status, {"code": "no_leader"}).headers)
        for status in (200, 400, 401, 403, 404, 409, 413, 421):
            with self.subTest(status):
                self.assertNotIn("Retry-After", [name for name, _ in AdminHttp._response(status, {}).headers])


class SafetyTest(unittest.TestCase):
    def runtime(self):
        config = nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=1, raft=FAST, bootstrap=True)
        return NodeRuntime.recover(config, MemFileStore(), LocalNet().transport("n0"))

    def test_without_a_key_file_only_the_loopback_address_is_accepted(self):
        # With no key file there is no authentication; with one, any address (tests/test_admin_auth_http.py).
        runtime = self.runtime()
        for host in ("0.0.0.0", "192.168.1.5", "::"):
            with self.assertRaises(ValueError):
                AdminHttp(runtime, host=host)
        AdminHttp(runtime, host="127.0.0.1").stop()

    def test_stopping_right_after_starting_never_blocks(self):
        """http.server's own shutdown() can wait for ever when it is called before the serving loop has begun."""
        import threading

        def cycle():
            for _ in range(60):
                server = AdminHttp(self.runtime(), port=0)
                server.start()
                server.stop()

        worker = threading.Thread(target=cycle, daemon=True)
        worker.start()
        worker.join(30)
        self.assertFalse(worker.is_alive(), "start followed by stop blocked")

    def test_stopping_frees_the_port(self):
        server = AdminHttp(self.runtime(), port=0)
        port = server.address[1]
        server.start()
        server.stop()
        again = AdminHttp(self.runtime(), port=port)
        again.stop()


if __name__ == "__main__":
    unittest.main()
