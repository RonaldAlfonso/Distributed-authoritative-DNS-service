"""The HTTP server and the HTTP client of the administrative interface, on real sockets (``adapters/httpserve.py``, ``adapters/httpclient.py``)."""
import socket
import threading
import time
import unittest

from p18.adapters import httpclient
from p18.adapters.httpserve import HttpServer, Response


def raw(port, data, read_until_close=True, timeout=5.0, shutdown=False):
    """Send bytes as they are and return what comes back until the server closes."""
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.sendall(data)
        if shutdown:
            sock.shutdown(socket.SHUT_WR)
        out = b""
        while True:
            try:
                chunk = sock.recv(65536)
            except socket.timeout:
                break
            if not chunk:
                break
            out += chunk
        return out


def status_of(answer):
    return int(answer.split(b" ", 2)[1]) if answer.startswith(b"HTTP/") else None


def echo(request):
    length = int(request.headers.get("Content-Length") or 0)
    body = request.rfile.read(length) if length else b""
    return Response(200, [("Content-Type", "text/plain"), ("X-Seen", "%s %s" % (request.command, request.path))], body)


class Served:
    def __init__(self, handler=echo, **options):
        self.server = HttpServer("127.0.0.1", 0, handler, **options)

    def __enter__(self):
        self.server.start()
        self.port = self.server.address[1]
        return self

    def __exit__(self, *exc):
        self.server.stop()


class ServingTest(unittest.TestCase):
    def test_a_get_and_a_post_with_a_body_come_back_with_the_status_the_headers_and_the_body(self):
        with Served() as s:
            reply, why = httpclient.call("127.0.0.1", s.port, "POST", "/v1/ops?x=1", [("X-A", "b")], b'{"k": "v"}')
            self.assertIsNone(why)
            self.assertEqual((reply.status, reply.body, reply.headers.get("x-seen")), (200, b'{"k": "v"}', "POST /v1/ops?x=1"))
            reply, why = httpclient.call("127.0.0.1", s.port, "GET", "/v1/status")
            self.assertEqual((reply.status, reply.body, reply.headers.get("x-seen")), (200, b"", "GET /v1/status"))

    def test_the_standard_library_client_reads_what_the_server_says(self):
        import http.client
        with Served() as s:
            connection = http.client.HTTPConnection("127.0.0.1", s.port, timeout=5)
            connection.request("POST", "/x", body=b"hello", headers={"Content-Type": "text/plain"})
            answer = connection.getresponse()
            self.assertEqual((answer.status, answer.read(), answer.getheader("Content-Length")), (200, b"hello", "5"))
            connection.close()

    def test_a_body_larger_than_one_read_arrives_whole(self):
        body = bytes(range(256)) * 2000
        with Served() as s:
            reply, why = httpclient.call("127.0.0.1", s.port, "POST", "/", body=body)
            self.assertEqual(reply.body, body)

    def test_the_body_is_not_read_unless_the_handler_reads_it(self):
        with Served(lambda request: Response(413, [], b"too big\n")) as s:
            reply, _ = httpclient.call("127.0.0.1", s.port, "POST", "/", body=b"x" * 100000)
            self.assertEqual(reply.status, 413)

    def test_an_answer_that_is_given_before_the_body_is_read_still_reaches_a_client_that_is_sending_it(self):
        with Served(lambda request: Response(413, [], b"too big\n")) as s:
            with socket.create_connection(("127.0.0.1", s.port), timeout=5) as sock:
                sock.sendall(b"POST / HTTP/1.0\r\nContent-Length: 300000\r\n\r\n" + b"x" * 300000)
                out = b""
                while True:
                    chunk = sock.recv(4096)  # a reset here is the failure: the answer was destroyed by closing with unread bytes
                    if not chunk:
                        break
                    out += chunk
            self.assertEqual(status_of(out), 413)

    def test_expect_100_continue_is_answered_when_the_handler_reads_and_not_before(self):
        with Served() as s:
            with socket.create_connection(("127.0.0.1", s.port), timeout=5) as sock:
                sock.sendall(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n")
                self.assertTrue(sock.recv(100).startswith(b"HTTP/1.1 100 Continue\r\n\r\n"))
                sock.sendall(b"hello")
                out = b""
                while True:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    out += chunk
                self.assertEqual((status_of(out), out.endswith(b"hello")), (200, True))
        with Served(lambda request: Response(401, [], b"no\n")) as s:
            out = raw(s.port, b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n")
            self.assertNotIn(b"100 Continue", out)
            self.assertEqual(status_of(out), 401)

    def test_a_body_that_is_shorter_than_it_says_gives_the_handler_what_came(self):
        seen = []

        def handler(request):
            seen.append(request.rfile.read(10))
            return Response(200)

        with Served(handler, timeout=1.0) as s:
            raw(s.port, b"POST / HTTP/1.0\r\nContent-Length: 10\r\n\r\nabc", shutdown=True)
        self.assertEqual(seen, [b"abc"])

    def test_the_peer_address_is_given_to_the_handler(self):
        seen = []
        with Served(lambda request: (seen.append(request.client_address), Response(200))[1]) as s:
            httpclient.call("127.0.0.1", s.port, "GET", "/")
        self.assertEqual(seen[0][0], "127.0.0.1")


class RefusalTest(unittest.TestCase):
    def test_what_is_not_valid_http_gets_the_status_that_says_why_and_the_handler_never_runs(self):
        called = []
        with Served(lambda request: (called.append(1), Response(200))[1]) as s:
            for data, status in ((b"garbage\r\n\r\n", 400), (b"GET / HTTP/2\r\n\r\n", 505), (b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n", 501),
                                 (b"GET / HTTP/1.0\r\nA: 1\r\nA: 2\r\n\r\n", 400), (b"GET / HTTP/1.0\nHost: x\r\n\r\n", 400), (b"POST / HTTP/1.0\r\nContent-Length: -3\r\n\r\n", 400),
                                 (b"GET /" + b"a" * 3000 + b" HTTP/1.0\r\n\r\n", 414), (b"POST / HTTP/1.1\r\nExpect: gold\r\n\r\n", 417)):
                answer = raw(s.port, data)
                self.assertEqual(status_of(answer), status, data[:40])
                self.assertIn(b'"error"', answer)
            self.assertEqual(called, [])
            self.assertEqual(s.server.stats()["refused"], 8)

    def test_a_head_over_the_limit_is_431_without_reading_all_of_it(self):
        with Served() as s:
            self.assertEqual(status_of(raw(s.port, b"GET / HTTP/1.0\r\nX: " + b"a" * 40000)), 431)

    def test_a_head_that_never_ends_is_408_after_the_timeout_and_counted(self):
        with Served(timeout=0.5) as s:
            started = time.monotonic()
            with socket.create_connection(("127.0.0.1", s.port), timeout=5) as sock:
                sock.sendall(b"GET / HTT")
                answer = sock.recv(4096)
            self.assertEqual(status_of(answer), 408)
            self.assertLess(time.monotonic() - started, 2.0)
            self.assertEqual(s.server.stats()["timeouts"], 1)

    def test_a_client_that_sends_a_byte_at_a_time_is_cut_off_at_the_same_deadline(self):
        with Served(timeout=0.6) as s:
            started = time.monotonic()
            with socket.create_connection(("127.0.0.1", s.port), timeout=5) as sock:
                answer = b""
                try:
                    for byte in b"GET / HTTP/1.0\r\nX-Slow: " + b"a" * 200:
                        sock.sendall(bytes([byte]))
                        time.sleep(0.05)
                except OSError:
                    pass
                sock.settimeout(2)
                try:
                    answer = sock.recv(4096)
                except OSError:
                    pass
            self.assertEqual(status_of(answer) if answer else 408, 408)
            self.assertLess(time.monotonic() - started, 3.0)

    def test_a_connection_that_closes_without_a_word_is_not_an_error(self):
        with Served() as s:
            socket.create_connection(("127.0.0.1", s.port)).close()
            time.sleep(0.2)
            self.assertEqual(s.server.stats()["refused"], 0)
            self.assertEqual(httpclient.call("127.0.0.1", s.port, "GET", "/")[0].status, 200)

    def test_a_handler_that_raises_is_500_and_the_worker_serves_the_next_one(self):
        def handler(request):
            if request.path == "/boom":
                raise RuntimeError("bug")
            return Response(200, [], b"fine")

        with Served(handler, workers=1) as s:
            self.assertEqual(httpclient.call("127.0.0.1", s.port, "GET", "/boom")[0].status, 500)
            self.assertEqual(httpclient.call("127.0.0.1", s.port, "GET", "/ok")[0].body, b"fine")
            self.assertEqual(s.server.stats()["failed_handlers"], 1)

    def test_a_reply_cannot_be_split_by_a_header_value_from_the_handler(self):
        with Served(lambda request: Response(200, [("X-A", "1\r\nSet-Cookie: x=1")], b"b")) as s:
            reply, _ = httpclient.call("127.0.0.1", s.port, "GET", "/")
            self.assertNotIn("Set-Cookie", reply.headers)
            self.assertEqual(reply.body, b"b")


class BackpressureTest(unittest.TestCase):
    def test_no_more_than_the_workers_run_at_once_and_the_rest_wait_their_turn(self):
        lock, running, most = threading.Lock(), [0], [0]

        def handler(request):
            with lock:
                running[0] += 1
                most[0] = max(most[0], running[0])
            time.sleep(0.05)
            with lock:
                running[0] -= 1
            return Response(200, [], b"ok")

        with Served(handler, workers=3, queue_size=64) as s:
            results = []

            def one():
                results.append(httpclient.call("127.0.0.1", s.port, "GET", "/", timeout=20)[0].status)

            threads = [threading.Thread(target=one) for _ in range(30)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(30)
            self.assertEqual(results, [200] * 30)
            self.assertLessEqual(most[0], 3)
            self.assertEqual(s.server.stats()["served"], 30)
            self.assertEqual(s.server.stats()["overloaded"], 0)

    def test_a_full_queue_gets_429_at_once_and_is_counted_and_the_waiting_are_served_after(self):
        release = threading.Event()

        def handler(request):
            release.wait(10)
            return Response(200, [], b"done")

        with Served(handler, workers=1, queue_size=2) as s:
            results, lock = [], threading.Lock()

            def one():
                reply, _ = httpclient.call("127.0.0.1", s.port, "GET", "/", timeout=20)
                with lock:
                    results.append(reply.status)

            threads = [threading.Thread(target=one) for _ in range(8)]
            for t in threads:
                t.start()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and s.server.stats()["overloaded"] < 5:
                time.sleep(0.02)
            self.assertEqual(s.server.stats()["overloaded"], 5, "one is served, two wait, five are turned away")
            self.assertEqual(s.server.stats()["in_flight"], 1)
            self.assertEqual(s.server.stats()["queued"], 2)
            release.set()
            for t in threads:
                t.join(10)
            self.assertEqual(sorted(results), [200] * 3 + [429] * 5)

    def test_the_answer_to_a_full_queue_is_the_one_the_owner_asked_for(self):
        release = threading.Event()
        with Served(lambda request: (release.wait(10), Response(200))[1], workers=1, queue_size=1, overload=lambda: Response(503, [("Retry-After", "1")], b"busy")) as s:
            blockers = [threading.Thread(target=lambda: httpclient.call("127.0.0.1", s.port, "GET", "/", timeout=20)) for _ in range(2)]

            def wait_for(key, value):
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline and s.server.stats()[key] != value:
                    time.sleep(0.01)

            blockers[0].start()
            wait_for("in_flight", 1)  # the first is being served, so that the second finds the worker busy and waits in the queue
            blockers[1].start()
            wait_for("queued", 1)
            reply, _ = httpclient.call("127.0.0.1", s.port, "GET", "/")
            self.assertEqual((reply.status, reply.body, reply.headers.get("retry-after")), (503, b"busy", "1"))
            release.set()
            for t in blockers:
                t.join(10)

    def test_many_connections_at_once_use_no_more_threads_than_the_pool(self):
        release = threading.Event()
        before = threading.active_count()
        with Served(lambda request: (release.wait(10), Response(200))[1], workers=4, queue_size=8) as s:
            socks = []
            try:
                for _ in range(60):
                    try:
                        sock = socket.create_connection(("127.0.0.1", s.port), timeout=5)
                        sock.sendall(b"GET / HTTP/1.0\r\n\r\n")
                        socks.append(sock)
                    except OSError:
                        break
                time.sleep(0.5)
                self.assertLessEqual(threading.active_count() - before, 4 + 1 + 1, "the workers, the acceptor and no more")
            finally:
                release.set()
                for sock in socks:
                    sock.close()

    def test_stop_closes_the_connections_that_wait_and_frees_the_port(self):
        release = threading.Event()
        server = HttpServer("127.0.0.1", 0, lambda request: (release.wait(0.3), Response(200))[1], workers=1, queue_size=4, timeout=2.0)
        server.start()
        port = server.address[1]
        waiting = [socket.create_connection(("127.0.0.1", port)) for _ in range(3)]
        for sock in waiting:
            sock.sendall(b"GET / HTTP/1.0\r\n\r\n")
        time.sleep(0.2)
        started = time.monotonic()
        server.stop()
        self.assertLess(time.monotonic() - started, 5.0)
        for sock in waiting:
            sock.close()
        again = HttpServer("127.0.0.1", port, echo)  # the port is free again
        again.stop()

    def test_a_server_that_was_never_started_can_be_stopped_and_so_can_one_stopped_twice(self):
        server = HttpServer("127.0.0.1", 0, echo)
        server.stop()
        server.stop()

    def test_a_pool_or_a_queue_of_zero_is_refused(self):
        for options in ({"workers": 0}, {"queue_size": 0}):
            with self.assertRaises(ValueError):
                HttpServer("127.0.0.1", 0, echo, **options)


class ClientTest(unittest.TestCase):
    """The client against servers that misbehave: it answers with the reason, never raises, and never waits longer than it was told."""

    def serve_once(self, script):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)

        def run():
            conn, _ = listener.accept()
            try:
                conn.settimeout(3)
                conn.recv(65536)
                script(conn)
            except OSError:
                pass
            finally:
                conn.close()
                listener.close()

        threading.Thread(target=run, daemon=True).start()
        return listener.getsockname()[1]

    def test_nobody_listening(self):
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        reply, why = httpclient.call("127.0.0.1", port, "GET", "/", timeout=2)
        self.assertIsNone(reply)
        self.assertIn("no answer", why)

    def test_a_server_that_closes_without_an_answer(self):
        port = self.serve_once(lambda conn: None)
        reply, why = httpclient.call("127.0.0.1", port, "GET", "/", timeout=3)
        self.assertEqual((reply, "closed" in why), (None, True))

    def test_a_server_that_does_not_speak_http(self):
        port = self.serve_once(lambda conn: conn.sendall(b"SSH-2.0-OpenSSH_9.6\r\n\r\n"))
        reply, why = httpclient.call("127.0.0.1", port, "GET", "/", timeout=3)
        self.assertEqual(reply, None)
        self.assertIn("not HTTP", why)

    def test_a_server_that_says_nothing_is_waited_for_no_longer_than_the_timeout(self):
        port = self.serve_once(lambda conn: time.sleep(2))
        started = time.monotonic()
        reply, why = httpclient.call("127.0.0.1", port, "GET", "/", timeout=0.5)
        self.assertEqual(reply, None)
        self.assertLess(time.monotonic() - started, 1.5)

    def test_a_body_that_stops_before_its_length_is_an_error_not_a_short_body(self):
        port = self.serve_once(lambda conn: conn.sendall(b"HTTP/1.0 200 OK\r\nContent-Length: 10\r\n\r\nabc"))
        reply, why = httpclient.call("127.0.0.1", port, "GET", "/", timeout=3)
        self.assertEqual(reply, None)
        self.assertIn("cut", why)

    def test_a_body_without_a_length_is_read_until_the_server_closes(self):
        port = self.serve_once(lambda conn: conn.sendall(b"HTTP/1.0 200 OK\r\n\r\nall of it"))
        reply, why = httpclient.call("127.0.0.1", port, "GET", "/", timeout=3)
        self.assertEqual((reply.status, reply.body), (200, b"all of it"))

    def test_bytes_after_the_length_are_not_part_of_the_body(self):
        port = self.serve_once(lambda conn: conn.sendall(b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nokEXTRA"))
        self.assertEqual(httpclient.call("127.0.0.1", port, "GET", "/", timeout=3)[0].body, b"ok")

    def test_an_answer_larger_than_the_limit_is_an_error(self):
        port = self.serve_once(lambda conn: conn.sendall(b"HTTP/1.0 200 OK\r\n\r\n" + b"x" * 5000))
        reply, why = httpclient.call("127.0.0.1", port, "GET", "/", timeout=3, max_response=1000)
        self.assertEqual(reply, None)
        self.assertIn("longer", why)

    def test_a_head_that_never_ends_is_an_error(self):
        port = self.serve_once(lambda conn: conn.sendall(b"HTTP/1.0 200 OK\r\nX: " + b"a" * 40000))
        reply, why = httpclient.call("127.0.0.1", port, "GET", "/", timeout=3)
        self.assertEqual(reply, None)
        self.assertIn("too long", why)


if __name__ == "__main__":
    unittest.main()
