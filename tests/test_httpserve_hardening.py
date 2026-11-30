"""What the HTTP server does against clients that do not behave (audit findings D3, D4 and D5): connections that say nothing, an accept that fails,
and requests refused before the handler that nobody recorded."""
import errno
import selectors
import socket
import threading
import time
import unittest
from unittest import mock

from p18.adapters import httpserve
from p18.adapters.admin_http import AdminHttp
from p18.adapters.audit_log import PATH, AuditLog
from p18.adapters.storage_mem import MemFileStore


def ok_handler(request):
    return httpserve.Response(200, [("Content-Type", "text/plain")], b"ok\n")


def get(address, timeout=3.0):
    with socket.create_connection(address, timeout=timeout) as sock:
        sock.sendall(b"GET /x HTTP/1.0\r\n\r\n")
        data = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                return data
            data += chunk


def served(server):
    return b"200 OK" in get(server.address)


class IdleConnectionsTest(unittest.TestCase):
    def make(self, **options):
        server = httpserve.HttpServer("127.0.0.1", 0, ok_handler, **options)
        server.start()
        self.addCleanup(server.stop)
        self.idle = []
        self.addCleanup(lambda: [s.close() for s in self.idle])
        return server

    def hold(self, server, count):
        for _ in range(count):
            self.idle.append(socket.create_connection(server.address, timeout=3.0))

    def test_connections_that_say_nothing_do_not_take_the_workers(self):
        """Eight idle connections from one address used to hold the eight workers for the whole head timeout, and a signed request got no answer."""
        server = self.make(workers=2, queue_size=4, timeout=10.0, head_timeout=5.0)
        self.hold(server, 20)  # ten times the workers
        time.sleep(0.3)
        started = time.monotonic()
        self.assertTrue(served(server))
        self.assertLess(time.monotonic() - started, 1.0, "a request waited for the idle ones")
        self.assertGreaterEqual(server.stats()["pending"], 20)

    def test_an_idle_connection_is_cut_off_at_the_head_timeout_and_its_place_is_free_again(self):
        server = self.make(workers=2, queue_size=4, head_timeout=0.4, max_per_address=2)
        self.hold(server, 2)
        time.sleep(0.2)
        self.hold(server, 1)  # over the share of the address
        self.idle[2].settimeout(2.0)
        self.assertIn(b"429", self.idle[2].recv(4096))
        time.sleep(0.5)  # the first two have run out of time
        self.assertIn(b"408", self.idle[0].recv(4096))
        self.assertTrue(served(server), "the place was not given back")
        self.assertEqual(server.stats()["pending"], 0)

    def test_one_address_cannot_fill_the_table_for_the_others(self):
        server = self.make(workers=2, queue_size=4, max_per_address=3, max_pending=10)
        self.hold(server, 3)
        time.sleep(0.2)
        refused = socket.create_connection(server.address, timeout=3.0)
        self.idle.append(refused)
        self.assertIn(b"429", refused.recv(4096))
        self.assertEqual(server.stats()["refused_per_address"], 1)

    def test_a_request_sent_a_byte_at_a_time_is_still_served_if_it_finishes_in_time(self):
        server = self.make(workers=1, queue_size=2, head_timeout=3.0)
        with socket.create_connection(server.address, timeout=3.0) as sock:
            for byte in b"GET /x HTTP/1.0\r\n\r\n":
                sock.sendall(bytes([byte]))
                time.sleep(0.01)
            self.assertIn(b"200 OK", sock.recv(4096))


class _Door:
    """The listening socket, with an accept that fails a number of times first."""

    def __init__(self, real, errors):
        self._real, self.errors = real, list(errors)

    def accept(self):
        if self.errors:
            raise OSError(self.errors.pop(0), "injected")
        return self._real.accept()

    def __getattr__(self, name):
        return getattr(self._real, name)


class AcceptFailureTest(unittest.TestCase):
    def test_an_accept_that_fails_is_counted_and_tried_again(self):
        """The thread that accepts used to end on any OSError, and the node went on with its port dead."""
        server = httpserve.HttpServer("127.0.0.1", 0, ok_handler)
        real = server._listener
        server._listener = _Door(real, [errno.EMFILE, errno.ENFILE, errno.ECONNABORTED])
        server.start()
        self.addCleanup(server.stop)
        # The selector watches the real socket; a connection makes it readable, the injected errors come first, and the retry succeeds.
        deadline = time.monotonic() + 5.0
        reply = b""
        while time.monotonic() < deadline and b"200 OK" not in reply:
            try:
                reply = get(real.getsockname()[:2], timeout=1.0)
            except OSError:
                reply = b""
        self.assertIn(b"200 OK", reply, "the door stayed shut after the failures")
        self.assertGreaterEqual(server.stats()["accept_errors"], 3)

    def test_a_closed_listener_still_ends_the_thread(self):
        server = httpserve.HttpServer("127.0.0.1", 0, ok_handler)
        server.start()
        server.stop()
        self.assertFalse(server._acceptor.is_alive())


class IoThreadCatchAllTest(unittest.TestCase):
    """Whatever one turn of the io thread raises is counted, reported and gone past. An exception that ended the thread left the port bound and dead."""

    def make(self, handler=ok_handler, **options):
        self.errors = []
        server = httpserve.HttpServer("127.0.0.1", 0, handler, on_error=lambda where, failure: self.errors.append((where, type(failure).__name__)), **options)
        server.start()
        self.addCleanup(server.stop)
        return server

    def wait_for(self, condition, seconds=3.0):
        end = time.monotonic() + seconds
        while time.monotonic() < end and not condition():
            time.sleep(0.01)
        return condition()

    def test_an_overload_callback_that_raises_does_not_stop_the_server(self):
        calls = []

        def overload():
            calls.append(1)
            raise RuntimeError("a bug in the callback")

        server = self.make(overload=overload, max_per_address=1)
        idle = socket.create_connection(server.address, timeout=3.0)
        self.addCleanup(idle.close)
        self.assertTrue(self.wait_for(lambda: server.stats()["pending"] == 1))
        turned_away = socket.create_connection(server.address, timeout=3.0)  # over the share of the address: the callback is called, and raises
        self.addCleanup(turned_away.close)
        self.assertTrue(self.wait_for(lambda: server.stats()["io_errors"] == 1))
        turned_away.settimeout(2.0)
        self.assertEqual(turned_away.recv(1), b"")  # its socket was closed, not left open for ever
        self.assertTrue(server._acceptor.is_alive())
        idle.close()
        self.assertTrue(self.wait_for(lambda: server.stats()["pending"] == 0))
        self.assertTrue(served(server), "the server stopped serving after the callback raised")
        self.assertEqual(self.errors, [("http.io", "RuntimeError")])

    def test_a_register_that_fails_closes_the_connection_and_the_next_one_is_served(self):
        real = selectors.DefaultSelector
        failing = [True]

        class Flaky(real):
            def register(self, fileobj, events, data=None):
                if data is True and failing[0]:
                    failing[0] = False
                    raise OSError(errno.ENOMEM, "injected")
                return super().register(fileobj, events, data)

        with mock.patch.object(httpserve.selectors, "DefaultSelector", Flaky):
            server = self.make()
            lost = socket.create_connection(server.address, timeout=3.0)
            self.addCleanup(lost.close)
            lost.settimeout(2.0)
            self.assertEqual(lost.recv(1), b"")
            self.assertTrue(self.wait_for(lambda: server.stats()["io_errors"] == 1))  # counted just after the socket is closed
            self.assertTrue(served(server))
        self.assertEqual(self.errors, [("http.io", "OSError")])

    def test_a_read_that_raises_closes_that_connection_only(self):
        server = self.make()
        real, failing = server._read_ready, [True]

        def read_ready(selector, sock, pending, per_host):
            if failing[0]:
                failing[0] = False
                raise RuntimeError("a bug")
            return real(selector, sock, pending, per_host)

        server._read_ready = read_ready
        victim = socket.create_connection(server.address, timeout=3.0)
        self.addCleanup(victim.close)
        other = socket.create_connection(server.address, timeout=3.0)
        self.addCleanup(other.close)
        victim.sendall(b"GET /x HTTP/1.0\r\n\r\n")
        victim.settimeout(2.0)
        try:
            self.assertEqual(victim.recv(1), b"")
        except ConnectionResetError:  # closed with its request unread: the system resets it, which is as closed as it gets
            pass
        other.sendall(b"GET /x HTTP/1.0\r\n\r\n")
        other.settimeout(2.0)
        self.assertIn(b"200 OK", other.recv(4096))
        self.assertTrue(self.wait_for(lambda: server.stats()["io_errors"] == 1))
        self.assertEqual(server.stats()["pending"], 0)

    def test_a_handler_that_raises_is_reported_with_the_failure(self):
        def handler(request):
            raise ValueError("a bug in the handler")

        server = self.make(handler)
        self.assertIn(b"500", get(server.address))
        self.assertEqual(server.stats()["failed_handlers"], 1)
        self.assertEqual(self.errors, [("http.handler", "ValueError")])

    def test_a_refusal_hook_that_raises_is_reported_and_a_reporting_hook_that_raises_changes_nothing(self):
        def refusal(address, status, reason):
            raise RuntimeError("accounting broke")

        server = self.make(refusal=refusal)
        server.on_error = lambda where, failure: 1 / 0
        self.assertIn(b"505", get_raw(server.address, b"GET / HTTP/2.0\r\n\r\n"))
        self.assertTrue(served(server))
        self.assertEqual(server.stats()["failed_handlers"], 1)


def get_raw(address, raw, timeout=3.0):
    with socket.create_connection(address, timeout=timeout) as sock:
        sock.sendall(raw)
        data = b""
        while True:
            try:
                chunk = sock.recv(4096)
            except OSError:
                return data
            if not chunk:
                return data
            data += chunk


class RefusalsAreAccountedForTest(unittest.TestCase):
    class Runtime:
        stopped_reason = None

        def read(self, *args, **kwargs):
            return None

        def admin(self, *args, **kwargs):
            return None

    def make(self, keys=None):
        self.files = MemFileStore()
        self.audit = AuditLog(self.files, "n0")
        self.http = AdminHttp(self.Runtime(), "127.0.0.1", 0, audit=self.audit, keys=keys)
        self.http.start()
        self.addCleanup(self.http.stop)
        return self.http.address

    def records(self):
        import json

        return [json.loads(line) for line in (self.files.read(PATH) or b"").splitlines()]

    def send(self, address, raw):
        with socket.create_connection(address, timeout=3.0) as sock:
            sock.sendall(raw)
            try:
                return sock.recv(4096)
            except OSError:
                return b""

    def test_a_request_the_server_refuses_has_an_audit_record(self):
        address = self.make()
        for raw, status in ((b"GET / HTTP/2.0\r\n\r\n", 505), (b"POST /v1/ops HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n", 501),
                            (b"GET /" + b"a" * 5000 + b" HTTP/1.0\r\n\r\n", 414)):
            with self.subTest(status=status):
                before = len(self.records())
                self.assertIn(str(status).encode(), self.send(address, raw))
                self.assertEqual(len(self.records()) - before, 1)
                record = self.records()[-1]
                self.assertEqual((record["status"], record["outcome"], record["code"], record["remote"]), (status, "refused", "http_%d" % status, "127.0.0.1"))

    def test_a_flood_of_them_does_not_become_a_flood_of_records_and_says_how_many_were_left_out(self):
        from p18.adapters import admin_http

        address = self.make()
        count = 3 * admin_http.REFUSAL_AUDIT_PER_SECOND
        started = int(time.time())
        for _ in range(count):
            self.send(address, b"GET / HTTP/2.0\r\n\r\n")
        spent_seconds = int(time.time()) - started + 1
        self.assertLessEqual(len(self.records()), admin_http.REFUSAL_AUDIT_PER_SECOND * spent_seconds + spent_seconds)
        self.assertLess(len(self.records()), count)
        time.sleep(1.1)
        self.send(address, b"GET / HTTP/2.0\r\n\r\n")  # the next second: the record that says how many were left out comes first
        self.assertTrue(any(r["code"].startswith("not_recorded_") for r in self.records()))


if __name__ == "__main__":
    unittest.main()
