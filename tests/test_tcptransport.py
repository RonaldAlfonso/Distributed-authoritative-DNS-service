"""The inter-node transport over TCP (``adapters/tcptransport.py``): real sockets on the loopback address."""
import socket
import struct
import threading
import time
import unittest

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

    def test_a_peer_that_restarts_is_reached_again_after_one_lost_frame(self):
        self.transport.send("n2", b"one")
        self.assertTrue(wait_for(lambda: self.received.count() == 1))
        self.server.stop()
        received = Receiver()
        server = PeerServer("127.0.0.1", self.port, received)
        server.start()
        self.addCleanup(server.stop)
        deadline = time.monotonic() + 5
        while received.count() == 0 and time.monotonic() < deadline:
            self.transport.send("n2", b"again")
            time.sleep(0.1)
        self.assertGreaterEqual(received.count(), 1, "frames get through again once the peer is back")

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


if __name__ == "__main__":
    unittest.main()
