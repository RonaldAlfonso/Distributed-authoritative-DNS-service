import errno
import inspect
import os
import socket
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from p18.adapters import dns_frontend
from p18.adapters.dns_frontend import DnsFrontend, servfail
from p18.adapters import standalone
from p18.adapters.standalone import describe_interface, load_view, main, parse_listen
from p18.core.codec import (
    A,
    CLASS_IN,
    RCODE_FORMERR,
    RCODE_NOERROR,
    RCODE_NXDOMAIN,
    RCODE_REFUSED,
    RCODE_SERVFAIL,
    TYPE_A,
    Header,
    Message,
    Question,
    decode_message,
    encode_message,
)
from p18.core.masterfile import load_zone
from p18.core.names import parse_name
from p18.core.resolver import resolve
from p18.core.view import View


def _has_address(address):
    """On Linux the whole of 127.0.0.0/8 is the loopback; macOS has only 127.0.0.1 unless an alias is added."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.bind((address, 0))
        return True
    except OSError:
        return False
    finally:
        probe.close()


NEEDS_ALIAS = unittest.skipUnless(_has_address("127.0.0.2") and _has_address("127.5.5.5"),
                                  "127.0.0.2 is not a loopback address of this machine (on macOS: sudo ifconfig lo0 alias 127.0.0.2)")

ZONE = (
    "$ORIGIN example.com.\n$TTL 300\n@ SOA ns1 admin 1 3600 600 86400 120\n@ NS ns1\nns1 A 192.0.2.53\nwww A 192.0.2.1\n"
    + "".join("many A 10.0.%d.%d\n" % (i // 256, i % 256) for i in range(40))
)


def make_view():
    zone, error = load_zone(ZONE)
    assert error is None, error
    return View(zones={zone.apex: zone}, fresh_until=2**62, last_current=0, stale_window_ms=0)


VIEW = make_view()  # a view is immutable: build it once. A view source that rebuilds it per query is very slow


def query(name, qtype=TYPE_A, msg_id=0x4242):
    wire, error = encode_message(Message(Header(id=msg_id, rd=True), (Question(parse_name(name)[0], qtype, CLASS_IN),)))
    assert error is None, error
    return wire


def udp_ask(address, wire, timeout=2.0):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        sock.sendto(wire, address)
        data, source = sock.recvfrom(65535)
        return data, source


def tcp_read(sock):
    prefix = b""
    while len(prefix) < 2:
        chunk = sock.recv(2 - len(prefix))
        if not chunk:
            return None
        prefix += chunk
    size = int.from_bytes(prefix, "big")
    body = b""
    while len(body) < size:
        chunk = sock.recv(size - len(body))
        if not chunk:
            return None
        body += chunk
    return body


def tcp_send(sock, wire):
    sock.sendall(len(wire).to_bytes(2, "big") + wire)


class FrontendCase(unittest.TestCase):
    options = {}

    def setUp(self):
        self.view = make_view()
        self.gate = None
        self.frontend = DnsFrontend("127.0.0.1", 0, self.get_view, **self.options)
        self.frontend.start()
        self.address = self.frontend.address
        self.addCleanup(self.frontend.stop)

    def get_view(self):
        if self.gate is not None:
            self.gate.wait(10)
        return self.view

    def connect(self):
        sock = socket.create_connection(self.address, timeout=2.0)
        self.addCleanup(sock.close)
        return sock


class UdpTest(FrontendCase):
    def test_answer_equals_the_resolver_output_and_comes_from_the_queried_address(self):
        wire = query("www.example.com.")
        data, source = udp_ask(self.address, wire)
        self.assertEqual(data, resolve(self.view, 0, wire, True))
        self.assertEqual(source, self.address)
        message, _ = decode_message(data)
        self.assertEqual((message.header.rcode, message.header.aa, message.answers[0].rdata), (RCODE_NOERROR, True, A(bytes([192, 0, 2, 1]))))

    def test_negative_and_refused_answers(self):
        self.assertEqual(decode_message(udp_ask(self.address, query("nope.example.com."))[0])[0].header.rcode, RCODE_NXDOMAIN)
        self.assertEqual(decode_message(udp_ask(self.address, query("www.other.org."))[0])[0].header.rcode, RCODE_REFUSED)

    def test_large_answers_are_truncated(self):
        message, _ = decode_message(udp_ask(self.address, query("many.example.com."))[0])
        self.assertTrue(message.header.tc)
        self.assertEqual(message.answers, ())

    def test_malformed_datagrams(self):
        data, _ = udp_ask(self.address, b"\xab\xcd\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\xff")
        self.assertEqual(decode_message(data)[0].header.rcode, RCODE_FORMERR)
        with self.assertRaises(socket.timeout):
            udp_ask(self.address, b"\x00\x01\x02", timeout=0.4)  # too short for a header: no answer

    def test_many_clients_at_once(self):
        def one(i):
            data, _ = udp_ask(self.address, query("www.example.com.", msg_id=i))
            message, _ = decode_message(data)
            return message.header.id == i and message.header.rcode == RCODE_NOERROR

        with ThreadPoolExecutor(8) as pool:
            results = list(pool.map(one, range(400)))
        self.assertTrue(all(results))
        stats = self.frontend.stats()
        self.assertEqual(stats["udp_received"], 400)
        self.assertEqual(stats["rcodes"][RCODE_NOERROR], 400)


class UdpManyWorkersTest(FrontendCase):
    options = dict(udp_workers=4)

    def test_a_pool_of_workers_answers_every_query_once(self):
        def one(i):
            data, _ = udp_ask(self.address, query("www.example.com.", msg_id=i))
            message, _ = decode_message(data)
            return message.header.id == i and message.header.rcode == RCODE_NOERROR

        with ThreadPoolExecutor(8) as pool:
            self.assertTrue(all(pool.map(one, range(300))))
        self.assertEqual(self.frontend.stats()["udp_received"], 300)


class UdpOverloadTest(FrontendCase):
    options = dict(udp_workers=1, queue_size=2)

    def test_a_full_queue_is_answered_with_refused_at_once(self):
        self.gate = threading.Event()  # the only worker blocks on the first query it takes
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(sock.close)
        sock.settimeout(2.0)
        for i in range(10):
            sock.sendto(query("www.example.com.", msg_id=i), self.address)
        replies = []

        def collect(until):
            while until(replies):
                try:
                    data, _ = sock.recvfrom(4096)
                except socket.timeout:
                    return
                replies.append(decode_message(data)[0])

        # With the worker blocked, at most 1 query is in its hands and 2 in the queue.
        collect(lambda r: len(r) < 5)
        self.assertGreaterEqual(len(replies), 5)
        self.assertTrue(all(m.header.rcode == RCODE_REFUSED for m in replies))
        self.gate.set()
        collect(lambda r: len(r) < 10)
        self.assertEqual(len(replies), 10)  # every query got exactly one answer
        self.assertEqual(sorted(m.header.id for m in replies), list(range(10)))
        refused = [m for m in replies if m.header.rcode == RCODE_REFUSED]
        normal = [m for m in replies if m.header.rcode == RCODE_NOERROR]
        self.assertGreaterEqual(len(refused), 5)
        self.assertGreaterEqual(len(normal), 3)
        self.assertEqual(len(refused) + len(normal), 10)
        self.assertEqual(self.frontend.stats()["udp_queue_full"], len(refused))
        rcodes = self.frontend.stats()["rcodes"]
        self.assertEqual(rcodes.get(RCODE_REFUSED, 0), len(refused), "the answers shed by a full queue are not in the counts by RCODE")
        self.assertEqual(sum(rcodes.values()), 10)


class TcpTest(FrontendCase):
    options = dict(max_tcp=2, tcp_idle_s=0.6)

    def test_several_queries_on_one_connection_and_the_full_answer(self):
        sock = self.connect()
        for i, name in enumerate(("www.example.com.", "nope.example.com.", "many.example.com.")):
            tcp_send(sock, query(name, msg_id=100 + i))
            message, _ = decode_message(tcp_read(sock))
            self.assertEqual(message.header.id, 100 + i)
            self.assertFalse(message.header.tc)
        self.assertEqual(len(message.answers), 40)  # no 512-octet limit over TCP

    def test_a_message_sent_in_pieces(self):
        sock = self.connect()
        wire = query("www.example.com.")
        framed = len(wire).to_bytes(2, "big") + wire
        for i in range(0, len(framed), 5):
            sock.sendall(framed[i:i + 5])
            time.sleep(0.01)
        self.assertEqual(decode_message(tcp_read(sock))[0].header.rcode, RCODE_NOERROR)

    def test_an_idle_connection_is_closed(self):
        sock = self.connect()
        tcp_send(sock, query("www.example.com."))
        tcp_read(sock)
        started = time.monotonic()
        self.assertIsNone(tcp_read(sock))  # the server closes after tcp_idle_s
        self.assertLess(time.monotonic() - started, 2.0)

    def test_a_slow_message_is_closed_even_if_bytes_keep_coming(self):
        sock = self.connect()
        sock.sendall(b"\x00\x40")  # announces 64 octets, then only drips
        started = time.monotonic()
        try:
            while time.monotonic() - started < 3.0:
                sock.sendall(b"x")
                time.sleep(0.1)
        except OSError:
            pass
        self.assertLess(time.monotonic() - started, 2.0)

    def test_connections_beyond_the_limit_are_closed_at_once(self):
        first, second = self.connect(), self.connect()
        time.sleep(0.2)  # let the acceptor take both slots
        third = self.connect()
        third.settimeout(1.0)
        started = time.monotonic()
        self.assertEqual(third.recv(1), b"")
        self.assertLess(time.monotonic() - started, 0.5)
        tcp_send(first, query("www.example.com."))
        self.assertIsNotNone(tcp_read(first))
        self.assertEqual(self.frontend.stats()["tcp_rejected"], 1)
        first.close()
        second.close()
        time.sleep(0.3)
        fourth = self.connect()
        tcp_send(fourth, query("www.example.com."))
        self.assertIsNotNone(tcp_read(fourth))  # a slot is free again

    def test_a_zero_length_message_closes_the_connection(self):
        sock = self.connect()
        sock.sendall(b"\x00\x00")
        self.assertIsNone(tcp_read(sock))

    def test_a_stalled_tcp_client_does_not_delay_udp(self):
        stalled = self.connect()
        stalled.sendall(b"\x00\x30abc")  # half a message
        started = time.monotonic()
        data, _ = udp_ask(self.address, query("www.example.com."))
        self.assertLess(time.monotonic() - started, 0.3)
        self.assertEqual(decode_message(data)[0].header.rcode, RCODE_NOERROR)


class LifecycleTest(unittest.TestCase):
    def test_stop_releases_the_port_and_closes_connections(self):
        frontend = DnsFrontend("127.0.0.1", 0, lambda: VIEW)
        frontend.start()
        address = frontend.address
        sock = socket.create_connection(address, timeout=2.0)
        frontend.stop()
        sock.settimeout(1.0)
        self.assertEqual(sock.recv(1), b"")
        sock.close()
        with self.assertRaises(OSError):
            socket.create_connection(address, timeout=0.5)

    def test_a_failing_view_source_does_not_kill_the_service(self):
        calls = []

        def flaky():
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("boom")
            return VIEW

        frontend = DnsFrontend("127.0.0.1", 0, flaky)
        frontend.start()
        self.addCleanup(frontend.stop)
        data, _ = udp_ask(frontend.address, query("www.example.com."))  # the query that failed is answered with SERVFAIL, not left without a reply
        self.assertEqual(decode_message(data)[0].header.rcode, RCODE_SERVFAIL)
        data, _ = udp_ask(frontend.address, query("www.example.com."))
        self.assertEqual(decode_message(data)[0].header.rcode, RCODE_NOERROR)
        self.assertEqual(frontend.stats()["internal_errors"], 1)

    def test_binding_a_taken_port_fails(self):
        first = DnsFrontend("127.0.0.1", 0, lambda: VIEW)
        first.start()
        self.addCleanup(first.stop)
        with self.assertRaises(OSError):
            DnsFrontend("127.0.0.1", first.address[1], lambda: VIEW).start()


class ServfailTest(unittest.TestCase):
    def test_a_header_only_servfail_with_the_id_the_opcode_and_rd_of_the_query(self):
        wire = query("www.example.com.", msg_id=0x1234)
        reply = servfail(wire)
        message, _ = decode_message(reply)
        self.assertEqual(len(reply), 12)
        self.assertEqual((message.header.id, message.header.qr, message.header.rcode, message.header.rd), (0x1234, True, RCODE_SERVFAIL, True))
        self.assertEqual(message.questions, ())

    def test_no_reply_to_a_datagram_with_no_id_or_that_is_itself_a_response(self):
        self.assertIsNone(servfail(b""))
        self.assertIsNone(servfail(b"\x12"))
        self.assertEqual(servfail(b"\x12\x34"), b"\x12\x34\x80\x02" + bytes(8))  # an id and nothing more: still answered
        response = bytearray(query("www.example.com."))
        response[2] |= 0x80
        self.assertIsNone(servfail(bytes(response)))


class BrokenViewSourceTest(unittest.TestCase):
    """A view source that raises used to leave the query without a reply, and the exception was only counted."""

    def make(self, **options):
        self.errors = []
        self.broken = True

        def view():
            if self.broken:
                raise RuntimeError("boom")
            return VIEW

        frontend = DnsFrontend("127.0.0.1", 0, view, on_error=lambda where, failure: self.errors.append((where, type(failure).__name__, str(failure))), **options)
        frontend.start()
        self.addCleanup(frontend.stop)
        return frontend

    def test_udp_is_answered_with_servfail_and_the_error_is_reported(self):
        frontend = self.make()
        data, _ = udp_ask(frontend.address, query("www.example.com.", msg_id=7))
        message, _ = decode_message(data)
        self.assertEqual((message.header.id, message.header.rcode), (7, RCODE_SERVFAIL))
        self.assertEqual(self.errors, [("dns.resolve_udp", "RuntimeError", "boom")])
        self.assertEqual(frontend.stats()["rcodes"].get(RCODE_SERVFAIL), 1)  # it is an answer like any other, counted by RCODE

    def test_tcp_is_answered_with_servfail_and_the_connection_stays_usable(self):
        frontend = self.make()
        with socket.create_connection(frontend.address, timeout=2.0) as sock:
            tcp_send(sock, query("www.example.com.", msg_id=8))
            self.assertEqual(decode_message(tcp_read(sock))[0].header.rcode, RCODE_SERVFAIL)
            self.broken = False
            tcp_send(sock, query("www.example.com.", msg_id=9))
            self.assertEqual(decode_message(tcp_read(sock))[0].header.rcode, RCODE_NOERROR)
        self.assertEqual([where for where, _, _ in self.errors], ["dns.resolve_tcp"])

    def test_a_hook_that_raises_changes_nothing(self):
        frontend = DnsFrontend("127.0.0.1", 0, lambda: 1 / 0, on_error=lambda where, failure: 1 / 0)
        frontend.start()
        self.addCleanup(frontend.stop)
        data, _ = udp_ask(frontend.address, query("www.example.com."))
        self.assertEqual(decode_message(data)[0].header.rcode, RCODE_SERVFAIL)


class _Door:
    """A socket whose ``method`` fails with ``code`` while ``failing`` is set, and counts the calls that failed."""

    def __init__(self, real, method, code):
        self._real, self._method, self._code = real, method, code
        self.failing, self.failed = True, 0

    def __getattr__(self, name):
        target = getattr(self._real, name)
        if name != self._method:
            return target

        def call(*args):
            if self.failing:
                self.failed += 1
                time.sleep(0.001)  # a failing call that came back at once would be a spin without this: the point of the test is how often it is called
                raise OSError(self._code, "injected")
            return target(*args)
        return call


class _DoorFrontend(DnsFrontend):
    """A front end whose TCP listener, or UDP socket, is a ``_Door`` from the start."""

    def __init__(self, *args, door=None, **kwargs):
        super().__init__(*args, **kwargs)
        self._door_spec, self.door = door, None

    def _spawn(self, target, name):
        wrapped = {"dns-tcp-acceptor": "_tcp", "dns-udp-reader": "_udp"}.get(name)
        if wrapped is not None and self._door_spec is not None and self._door_spec[0] == wrapped:
            self.door = _Door(getattr(self, wrapped), self._door_spec[1], self._door_spec[2])
            setattr(self, wrapped, self.door)
        super()._spawn(target, name)


class FailingDoorTest(unittest.TestCase):
    """An accept or a receive that fails at once (no descriptors left) used to be tried again with no wait: a thread at 100% of a CPU."""

    def start(self, door):
        frontend = _DoorFrontend("127.0.0.1", 0, lambda: VIEW, door=door)
        frontend.start()
        self.addCleanup(frontend.stop)
        return frontend

    def test_a_failing_accept_backs_off_and_the_acceptor_recovers(self):
        frontend = self.start(("_tcp", "accept", errno.EMFILE))
        # The listener is readable only when someone connects, but accept() on a Python socket blocks up to its timeout, so the thread calls it all the time.
        time.sleep(0.8)
        door = frontend.door
        self.assertLess(door.failed, 12, "the acceptor did not wait between failures")  # 50, 100, 200, 400 ms...
        self.assertEqual(frontend.stats()["accept_errors"], door.failed)
        door.failing = False
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(frontend.address, timeout=2.0) as sock:
                    tcp_send(sock, query("www.example.com."))
                    self.assertEqual(decode_message(tcp_read(sock))[0].header.rcode, RCODE_NOERROR)
                    return
            except OSError:
                time.sleep(0.05)
        self.fail("the acceptor did not recover")

    def test_a_failing_receive_backs_off_and_the_reader_recovers(self):
        frontend = self.start(("_udp", "recvfrom", errno.EMFILE))
        time.sleep(0.8)
        door = frontend.door
        self.assertLess(door.failed, 12, "the reader did not wait between failures")
        self.assertEqual(frontend.stats()["recv_errors"], door.failed)
        door.failing = False
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline:
            try:
                data, _ = udp_ask(frontend.address, query("www.example.com."), timeout=0.5)
                self.assertEqual(decode_message(data)[0].header.rcode, RCODE_NOERROR)
                return
            except socket.timeout:
                pass
        self.fail("the reader did not recover")

    def test_a_listener_that_is_closed_ends_the_acceptor(self):
        frontend = self.start(("_tcp", "accept", errno.EBADF))
        time.sleep(0.3)
        acceptor = [t for t in frontend._threads if t.name == "dns-tcp-acceptor"][0]
        self.assertFalse(acceptor.is_alive())


class TcpLimitsTest(unittest.TestCase):
    def make(self, **options):
        self.errors = []
        frontend = DnsFrontend("127.0.0.1", 0, lambda: VIEW, on_error=lambda where, failure: self.errors.append((where, type(failure).__name__)), **options)
        frontend.start()
        self.addCleanup(frontend.stop)
        return frontend

    def connect(self, frontend, source="127.0.0.1"):
        sock = socket.create_connection(frontend.address, timeout=2.0, source_address=(source, 0))
        self.addCleanup(sock.close)
        return sock

    def test_the_defaults_are_small(self):
        parameters = inspect.signature(DnsFrontend).parameters
        self.assertEqual((parameters["max_tcp"].default, parameters["max_tcp_per_address"].default, parameters["tcp_first_byte_s"].default), (150, 16, 2.0))

    def test_the_share_of_an_ipv6_address_is_the_share_of_its_slash_64(self):
        cases = {"192.0.2.7": "192.0.2.7", "::ffff:192.0.2.7": "192.0.2.7", "2001:db8:1:2:aaaa::1": "2001:db8:1:2::/64",
                 "2001:db8:1:2:ffff:ffff::99": "2001:db8:1:2::/64", "2001:db8:1:3::1": "2001:db8:1:3::/64", "fe80::1%en0": "fe80::/64",
                 "not an address": "not an address"}
        for host, want in cases.items():
            self.assertEqual(dns_frontend.address_key(host), want, host)

    @NEEDS_ALIAS
    def test_an_address_over_its_share_is_closed_at_once_and_the_others_are_not_hurt(self):
        frontend = self.make(max_tcp=8, max_tcp_per_address=2)
        mine = [self.connect(frontend), self.connect(frontend)]
        time.sleep(0.2)  # let the acceptor take both
        third = self.connect(frontend)
        third.settimeout(1.0)
        started = time.monotonic()
        self.assertEqual(third.recv(1), b"")
        self.assertLess(time.monotonic() - started, 0.5)
        self.assertEqual(frontend.stats()["tcp_refused_per_address"], 1)
        self.assertEqual(frontend.stats().get("tcp_rejected", 0), 0)  # the node as a whole had room: it was the address
        other = self.connect(frontend, "127.0.0.2")  # another address has its own share
        tcp_send(other, query("www.example.com."))
        self.assertIsNotNone(tcp_read(other))
        tcp_send(mine[0], query("www.example.com."))
        self.assertIsNotNone(tcp_read(mine[0]))
        mine[0].close()
        time.sleep(0.3)
        again = self.connect(frontend)  # the place of the address was given back
        tcp_send(again, query("www.example.com."))
        self.assertIsNotNone(tcp_read(again))

    @NEEDS_ALIAS
    def test_idle_connections_of_one_address_do_not_close_tcp_for_the_others(self):
        frontend = self.make(max_tcp=4, max_tcp_per_address=2, tcp_first_byte_s=5.0)
        for _ in range(2):
            self.connect(frontend)  # the connections that say nothing
        for _ in range(10):
            self.connect(frontend)  # and the ones over the share
        time.sleep(0.2)
        other = self.connect(frontend, "127.0.0.2")
        tcp_send(other, query("www.example.com."))
        self.assertIsNotNone(tcp_read(other))

    def test_a_connection_that_sends_nothing_is_closed_after_the_first_byte_timeout(self):
        frontend = self.make(tcp_first_byte_s=0.3, tcp_idle_s=5.0)
        silent = self.connect(frontend)
        silent.settimeout(3.0)
        started = time.monotonic()
        self.assertEqual(silent.recv(1), b"")
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(frontend.stats().get("tcp_errors", 0), 0)

    def test_a_connection_that_has_sent_is_held_for_the_idle_time_not_the_first_byte_time(self):
        frontend = self.make(tcp_first_byte_s=0.3, tcp_idle_s=5.0)
        sock = self.connect(frontend)
        tcp_send(sock, query("www.example.com."))
        self.assertIsNotNone(tcp_read(sock))
        time.sleep(0.8)  # well beyond the first byte time
        tcp_send(sock, query("www.example.com."))
        self.assertIsNotNone(tcp_read(sock))

    def test_a_thread_that_cannot_be_started_costs_that_connection_and_not_the_acceptor(self):
        frontend = self.make(max_tcp=2, max_tcp_per_address=2)
        real = dns_frontend.threading
        failing = threading.Event()
        failing.set()

        class Shim:
            def __getattr__(self, name):
                return getattr(real, name)

            @staticmethod
            def Thread(*args, **kwargs):
                if failing.is_set() and kwargs.get("name") == "dns-tcp-conn":
                    return mock.Mock(start=mock.Mock(side_effect=RuntimeError("can't start new thread")))
                return real.Thread(*args, **kwargs)

        with mock.patch.object(dns_frontend, "threading", Shim()):
            for _ in range(6):  # more than max_tcp and the share: a place that was not given back would show
                victim = self.connect(frontend)
                victim.settimeout(2.0)
                self.assertEqual(victim.recv(1), b"")
            self.assertEqual(frontend.stats()["thread_start_errors"], 6)
            failing.clear()
            sock = self.connect(frontend)
            tcp_send(sock, query("www.example.com."))
            self.assertEqual(decode_message(tcp_read(sock))[0].header.rcode, RCODE_NOERROR)
        self.assertEqual([failure for failure in self.errors if failure == ("dns.tcp_acceptor", "RuntimeError")], [("dns.tcp_acceptor", "RuntimeError")] * 6)


class StandaloneTest(unittest.TestCase):
    def write(self, directory, name, text):
        path = os.path.join(directory, name)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(text)
        return path

    def test_load_view_reads_files_and_origins(self):
        with tempfile.TemporaryDirectory() as directory:
            full = self.write(directory, "a.zone", ZONE)
            bare = self.write(directory, "b.zone", "$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n")
            view = load_view([full, bare + "=second.org."])
        self.assertEqual(sorted(z.to_text() for z in view.zones), ["example.com.", "second.org."])
        self.assertGreater(view.fresh_until, 10**12)

    def test_load_view_reports_what_is_wrong(self):
        with tempfile.TemporaryDirectory() as directory:
            bad = self.write(directory, "bad.zone", "$ORIGIN x.test.\n$TTL 60\n@ NS ns1\n")
            good = self.write(directory, "good.zone", ZONE)
            cases = [([os.path.join(directory, "missing.zone")], "missing.zone"), ([bad], "soa_invalid"), ([good, good], "already loaded")]
            for specs, expected in cases:
                with self.subTest(expected):
                    with self.assertRaises(ValueError) as context:
                        load_view(specs)
                    self.assertIn(expected, str(context.exception))

    def test_a_bare_port_is_the_loopback_address_and_every_interface_must_be_asked_for(self):
        self.assertEqual(parse_listen("5300"), ("127.0.0.1", 5300))
        self.assertEqual(parse_listen("127.0.0.1:5300"), ("127.0.0.1", 5300))
        self.assertEqual(parse_listen("0.0.0.0:5300"), ("0.0.0.0", 5300))
        self.assertEqual(parse_listen(":5300"), ("", 5300))
        self.assertEqual(parse_listen("[::1]:5300"), ("::1", 5300))
        self.assertEqual(parse_listen("0"), ("127.0.0.1", 0))

    def test_a_listen_value_that_is_not_a_port_is_refused(self):
        for bad in ("", "abc", "127.0.0.1:", "127.0.0.1:99999", "127.0.0.1:\u00b2", "-1"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_listen(bad)

    def test_the_start_up_line_says_which_interface_is_used(self):
        self.assertEqual(describe_interface("127.0.0.1"), "interface 127.0.0.1")
        for wildcard in ("", "0.0.0.0", "::"):
            self.assertEqual(describe_interface(wildcard), "all interfaces")

    def test_main_with_a_bare_port_listens_on_the_loopback_address_only_and_says_so(self):
        import contextlib
        import io

        class Interrupted:
            def wait(self):
                raise KeyboardInterrupt

        class Shim:  # only the module of the launcher sees it: the front end needs the real Event
            Event = Interrupted

        with tempfile.TemporaryDirectory() as directory:
            zone = self.write(directory, "a.zone", ZONE)
            out = io.StringIO()
            with contextlib.redirect_stdout(out), mock.patch.object(standalone, "threading", Shim()):
                self.assertEqual(main(["--listen", "0", "--zone", zone]), 0)
        self.assertIn("127.0.0.1", out.getvalue())
        self.assertIn("interface 127.0.0.1", out.getvalue())
        self.assertNotIn("all interfaces", out.getvalue())

    def test_main_refuses_a_listen_value_that_is_not_a_port(self):
        import contextlib
        import io

        with tempfile.TemporaryDirectory() as directory, contextlib.redirect_stderr(io.StringIO()) as err:
            zone = self.write(directory, "a.zone", ZONE)
            self.assertEqual(main(["--listen", "host:abc", "--zone", zone]), 1)
        self.assertIn("--listen", err.getvalue())

    def test_main_refuses_a_bad_zone_without_starting(self):
        with tempfile.TemporaryDirectory() as directory:
            bad = self.write(directory, "bad.zone", "garbage here\n")
            self.assertEqual(main(["--listen", "127.0.0.1:0", "--zone", bad]), 1)


if __name__ == "__main__":
    unittest.main()
