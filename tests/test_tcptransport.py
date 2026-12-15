"""The inter-node transport over TCP (``adapters/tcptransport.py``): real sockets on the loopback address."""
import errno
import socket
import struct
import threading
import time
import unittest
from unittest import mock

from p18.adapters import tcptransport
from p18.adapters.tcptransport import PeerServer, TcpTransport


def wait_for(condition, seconds=5.0):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if condition():
            return True
        time.sleep(0.01)
    return condition()


def closed_by_peer(raw, seconds=2.0):
    """Whether the other end closed the connection (a clean close or a reset, as bytes it never read make it)."""
    raw.settimeout(seconds)
    try:
        return raw.recv(10) == b""
    except ConnectionResetError:
        return True


class Receiver:
    def __init__(self):
        self.frames = []
        self.lock = threading.Lock()

    def __call__(self, frame):
        with self.lock:
            self.frames.append(frame)

    def count(self):
        with self.lock:
            return len(self.frames)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TransportTest(unittest.TestCase):
    def setUp(self):
        self.received = Receiver()
        self.server = PeerServer("127.0.0.1", 0, self.received)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.port = self.server.address[1]
        self.transport = TcpTransport({"n2": ("127.0.0.1", self.port)})
        self.addCleanup(self.transport.stop)

    def test_frames_arrive_whole_and_in_order(self):
        frames = [bytes([i]) * (i + 1) for i in range(50)]
        for frame in frames:
            self.transport.send("n2", frame)
        self.assertTrue(wait_for(lambda: self.received.count() == 50))
        self.assertEqual(self.received.frames, frames)
        self.assertEqual(self.transport.stats()["sent"], 50)
        self.assertEqual(self.transport.stats()["connects"], 1, "one connection for all of them")

    def test_a_frame_as_large_as_a_message_can_be_arrives_whole(self):
        frame = bytes(range(256)) * ((tcptransport.msg.MAX_BODY + 100) // 256)
        self.transport.send("n2", frame)
        self.assertTrue(wait_for(lambda: self.received.count() == 1))
        self.assertEqual(self.received.frames[0], frame)

    def test_a_frame_above_the_limit_is_dropped_by_the_sender_and_nothing_is_sent(self):
        self.transport.send("n2", b"x" * (tcptransport.MAX_FRAME + 1))
        self.assertEqual(self.transport.stats()["dropped"], 1)
        self.assertEqual(self.transport.stats()["connects"], 0)

    def test_a_peer_that_is_not_known_is_a_dropped_frame_and_not_an_error(self):
        self.transport.send("n9", b"hello")
        self.assertEqual(self.transport.stats()["dropped"], 1)

    def test_send_never_raises_when_the_peer_is_down_and_connects_again_when_it_is_back(self):
        port = free_port()
        transport = TcpTransport({"n3": ("127.0.0.1", port)})
        self.addCleanup(transport.stop)
        transport.send("n3", b"lost")
        self.assertEqual((transport.stats()["dropped"], transport.stats()["connect_errors"]), (1, 1))
        transport.send("n3", b"also lost")  # inside the retry interval: no new try
        self.assertEqual(transport.stats()["connect_errors"], 1)
        received = Receiver()
        server = PeerServer("127.0.0.1", port, received)
        server.start()
        self.addCleanup(server.stop)
        time.sleep(tcptransport.RETRY_S + 0.05)
        transport.send("n3", b"found")
        self.assertTrue(wait_for(lambda: received.count() == 1))
        self.assertEqual(received.frames, [b"found"])

    def test_the_first_frame_after_a_peer_restarts_is_not_lost(self):
        # Found by the failure scenarios on real processes: a connection the peer closed was still used for the next frame, which was lost, and an election
        # reply is such a frame: the election waited for a whole timeout.
        self.transport.send("n2", b"one")
        self.assertTrue(wait_for(lambda: self.received.count() == 1))
        self.server.stop()
        time.sleep(0.1)  # the close reaches the sender
        received = Receiver()
        server = PeerServer("127.0.0.1", self.port, received)
        server.start()
        self.addCleanup(server.stop)
        self.transport.send("n2", b"first after the restart")  # one send, no retry loop
        self.assertTrue(wait_for(lambda: received.count() == 1, 2), "the frame was lost")
        self.assertEqual(received.frames, [b"first after the restart"])
        self.assertEqual(self.transport.stats()["connects"], 2)

    def test_a_peer_that_restarts_many_times_loses_no_frame_that_is_sent_after_it_is_back(self):
        got, current = [], self.server
        received = self.received
        for round_ in range(5):
            if round_:
                current.stop()  # the peer process ends: its connections close
                time.sleep(0.05)
                received = Receiver()
                current = PeerServer("127.0.0.1", self.port, received)  # and a new one starts on the same port
                current.start()
                self.addCleanup(current.stop)
            self.transport.send("n2", b"round %d" % round_)
            self.assertTrue(wait_for(lambda: received.count() == 1, 2), "round %d lost its frame" % round_)
            got.append(received.frames[0])
        self.assertEqual(got, [b"round %d" % k for k in range(5)])

    def test_an_idle_connection_is_usable_only_while_the_peer_keeps_it_open(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        self.addCleanup(listener.close)
        client = socket.create_connection(listener.getsockname())
        self.addCleanup(client.close)
        peer, _ = listener.accept()
        self.assertTrue(TcpTransport._usable(client))
        peer.close()
        time.sleep(0.05)
        self.assertFalse(TcpTransport._usable(client))
        self.assertFalse(TcpTransport._usable(socket.socket()), "a socket that is not connected is not usable")

    def test_a_peer_that_stays_down_costs_one_dropped_frame_and_the_retry_interval_still_holds(self):
        self.transport.send("n2", b"one")
        self.assertTrue(wait_for(lambda: self.received.count() == 1))
        self.server.stop()
        time.sleep(0.1)
        self.transport.send("n2", b"nobody home")
        self.assertEqual(self.transport.stats()["dropped"], 1)
        errors = self.transport.stats()["connect_errors"]
        self.transport.send("n2", b"still nobody")
        self.assertEqual(self.transport.stats()["connect_errors"], errors, "no new try inside the retry interval")

    def test_a_length_above_the_limit_closes_the_connection_and_a_new_one_still_works(self):
        with socket.create_connection(("127.0.0.1", self.port)) as raw:
            raw.sendall(struct.pack(">I", tcptransport.MAX_FRAME + 1) + b"junk")
            self.assertTrue(closed_by_peer(raw), "the server closed it")
        self.assertTrue(wait_for(lambda: self.server.stats()["closed_bad"] == 1))
        self.transport.send("n2", b"ok")
        self.assertTrue(wait_for(lambda: self.received.count() == 1))

    def test_a_zero_length_closes_the_connection(self):
        with socket.create_connection(("127.0.0.1", self.port)) as raw:
            raw.sendall(struct.pack(">I", 0))
            self.assertTrue(closed_by_peer(raw))
        self.assertEqual(self.received.count(), 0)

    def test_a_message_that_stops_half_way_is_closed_after_the_read_timeout_and_delays_no_one(self):
        old = tcptransport.READ_TIMEOUT_S
        tcptransport.READ_TIMEOUT_S = 0.3
        self.addCleanup(lambda: setattr(tcptransport, "READ_TIMEOUT_S", old))
        with socket.create_connection(("127.0.0.1", self.port)) as raw:
            raw.sendall(struct.pack(">I", 100) + b"half")
            self.transport.send("n2", b"fine")  # another connection, at the same time
            self.assertTrue(wait_for(lambda: self.received.count() == 1))
            self.assertTrue(closed_by_peer(raw, 3))
        self.assertEqual(self.received.frames, [b"fine"], "the half message was never delivered")

    def test_a_receiver_that_raises_does_not_end_the_connection(self):
        calls = []

        def deliver(frame):
            calls.append(frame)
            if frame == b"bad":
                raise RuntimeError("a bug")

        server = PeerServer("127.0.0.1", 0, deliver)
        server.start()
        self.addCleanup(server.stop)
        transport = TcpTransport({"x": ("127.0.0.1", server.address[1])})
        self.addCleanup(transport.stop)
        for frame in (b"bad", b"good"):
            transport.send("x", frame)
        self.assertTrue(wait_for(lambda: calls == [b"bad", b"good"]))

    def test_connections_beyond_the_limit_are_refused_and_the_others_keep_working(self):
        old = tcptransport.MAX_CONNECTIONS
        tcptransport.MAX_CONNECTIONS = 3
        self.addCleanup(lambda: setattr(tcptransport, "MAX_CONNECTIONS", old))
        held = [socket.create_connection(("127.0.0.1", self.port)) for _ in range(3)]
        self.addCleanup(lambda: [s.close() for s in held])
        self.assertTrue(wait_for(lambda: self.server.stats()["connections"] == 3))
        extra = socket.create_connection(("127.0.0.1", self.port))
        self.addCleanup(extra.close)
        self.assertTrue(closed_by_peer(extra))
        self.assertEqual(self.server.stats()["refused"], 1)
        held[0].sendall(struct.pack(">I", 2) + b"ok")
        self.assertTrue(wait_for(lambda: self.received.count() == 1))

    def test_stop_closes_the_connections_and_frees_the_port(self):
        self.transport.send("n2", b"x")
        self.assertTrue(wait_for(lambda: self.received.count() == 1))
        self.server.stop()
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", self.port))

    def test_many_senders_at_once_lose_no_frame(self):
        def sender(k):
            t = TcpTransport({"n2": ("127.0.0.1", self.port)})
            for i in range(100):
                t.send("n2", b"%d-%d" % (k, i))
            time.sleep(0.2)
            t.stop()

        threads = [threading.Thread(target=sender, args=(k,)) for k in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertTrue(wait_for(lambda: self.received.count() == 800))
        self.assertEqual(len(set(self.received.frames)), 800)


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


class HardeningTest(unittest.TestCase):
    """The acceptor and the threads of the receiving side go on after what used to end them, and what they catch is reported."""

    def make(self, deliver=None, **options):
        self.received = Receiver()
        self.errors = []
        server = PeerServer("127.0.0.1", 0, deliver or self.received, on_error=lambda where, failure: self.errors.append((where, type(failure).__name__)), **options)
        return server

    def start(self, server):
        server.start()
        self.addCleanup(server.stop)
        transport = TcpTransport({"n2": ("127.0.0.1", server.address[1])})
        self.addCleanup(transport.stop)
        return transport

    def test_an_accept_that_fails_is_counted_reported_and_tried_again(self):
        """The count of ``accept_errors`` was missing from the table of counters, so the first failed accept raised a KeyError that ended the acceptor."""
        server = self.make()
        server._listener = _Door(server._listener, [errno.EMFILE, errno.ENFILE, errno.ECONNABORTED])
        transport = self.start(server)
        transport.send("n2", b"hello")
        self.assertTrue(wait_for(lambda: self.received.count() == 1), "the acceptor did not recover")
        self.assertEqual(server.stats()["accept_errors"], 3)
        self.assertEqual([where for where, _ in self.errors], ["transport.accept"] * 3)

    def test_a_thread_that_cannot_be_started_costs_that_connection_and_not_the_acceptor(self):
        server = self.make()
        real = tcptransport.threading
        failing = threading.Event()
        failing.set()

        class Shim:
            def __getattr__(self, name):
                return getattr(real, name)

            @staticmethod
            def Thread(*args, **kwargs):
                if failing.is_set() and kwargs.get("name") == "p18-peer-conn":
                    return mock.Mock(start=mock.Mock(side_effect=RuntimeError("can't start new thread")))
                return real.Thread(*args, **kwargs)

        with mock.patch.object(tcptransport, "threading", Shim()):
            transport = self.start(server)
            lost = [socket.create_connection(server.address, timeout=2.0) for _ in range(3)]
            self.addCleanup(lambda: [s.close() for s in lost])
            for sock in lost:
                self.assertTrue(closed_by_peer(sock))
            self.assertEqual(server.stats()["thread_start_errors"], 3)
            self.assertEqual(server.stats()["connections"], 0)  # the places were given back
            failing.clear()
            transport.send("n2", b"after")
            self.assertTrue(wait_for(lambda: self.received.count() == 1))
        self.assertEqual(self.errors, [("transport.accept", "RuntimeError")] * 3)

    def test_a_receiver_that_raises_is_reported_and_a_hook_that_raises_changes_nothing(self):
        calls = []

        def deliver(frame):
            calls.append(frame)
            if frame == b"bad":
                raise RuntimeError("a bug")

        server = self.make(deliver)
        transport = self.start(server)
        transport.send("n2", b"bad")
        transport.send("n2", b"good")
        self.assertTrue(wait_for(lambda: calls == [b"bad", b"good"]))
        self.assertEqual(self.errors, [("transport.deliver", "RuntimeError")])
        server.on_error = lambda where, failure: 1 / 0
        transport.send("n2", b"bad")
        transport.send("n2", b"last")
        self.assertTrue(wait_for(lambda: calls == [b"bad", b"good", b"bad", b"last"]))

    def test_send_reports_what_it_could_not_catch_before_and_still_never_raises(self):
        errors = []
        transport = TcpTransport({"n2": ("127.0.0.1", 1)}, on_error=lambda where, failure: errors.append((where, str(failure))))
        with mock.patch.object(transport, "_connect", side_effect=ValueError("a bug in connect")):
            transport.send("n2", b"x")
        self.assertEqual(errors, [("transport.send", "a bug in connect")])
        self.assertEqual(transport.stats()["dropped"], 1)


if __name__ == "__main__":
    unittest.main()
