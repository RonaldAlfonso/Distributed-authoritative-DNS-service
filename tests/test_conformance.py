"""Behavior cases of the DNS conformance plan that need more than one message (docs/testing/test-plan.md section 4.1)."""
import os
import socket
import subprocess
import sys
import threading
import time
import unittest

from p18.adapters.dns_frontend import DnsFrontend
from p18.core.codec import RCODE_NOERROR, RCODE_REFUSED, TXT, A, decode_message
from p18.core.masterfile import load_zone
from p18.core.resolver import TYPE_ANY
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

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_frontend import VIEW, query, tcp_read, tcp_send, udp_ask


def view_with(text):
    zone, error = load_zone(text)
    assert error is None, error
    return View(zones={zone.apex: zone}, fresh_until=2**62, last_current=0, stale_window_ms=0)


class Dns32TwoQueriesOnOneConnection(unittest.TestCase):
    def test_same_answers_as_udp_with_two_octet_framing(self):
        frontend = DnsFrontend("127.0.0.1", 0, lambda: VIEW)
        frontend.start()
        self.addCleanup(frontend.stop)
        udp_reply, _ = udp_ask(frontend.address, query("www.example.com.", msg_id=1))
        with socket.create_connection(frontend.address, timeout=2.0) as sock:
            for msg_id in (1, 2):
                tcp_send(sock, query("www.example.com.", msg_id=msg_id))
                reply = tcp_read(sock)
                self.assertEqual(reply[2:], udp_reply[2:])  # everything but the id
                self.assertEqual(int.from_bytes(reply[:2], "big"), msg_id)


class Dns33HalfOpenTcp(unittest.TestCase):
    def test_udp_keeps_its_latency_while_a_tcp_client_stalls(self):
        frontend = DnsFrontend("127.0.0.1", 0, lambda: VIEW, tcp_idle_s=5.0)
        frontend.start()
        self.addCleanup(frontend.stop)
        stalled = [socket.create_connection(frontend.address, timeout=2.0) for _ in range(10)]
        for sock in stalled:
            self.addCleanup(sock.close)
            sock.sendall(b"\x00\x30ab")  # a length, a few octets, then silence
        slowest = 0.0
        for i in range(100):
            started = time.monotonic()
            data, _ = udp_ask(frontend.address, query("www.example.com.", msg_id=i))
            slowest = max(slowest, time.monotonic() - started)
            self.assertEqual(decode_message(data)[0].header.rcode, RCODE_NOERROR)
        self.assertLess(slowest, 0.05, "slowest UDP answer took %.1f ms" % (slowest * 1000))


@NEEDS_ALIAS
class Dns34ReplySource(unittest.TestCase):
    def ask_address(self, bind_host, destination, queries=1, **options):
        frontend = DnsFrontend(bind_host, 0, lambda: VIEW, **options)
        frontend.start()
        self.addCleanup(frontend.stop)
        sources = []
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(2.0)
            for i in range(queries):
                sock.sendto(query("www.example.com.", msg_id=i), (destination, frontend.address[1]))
            for _ in range(queries):
                _, source = sock.recvfrom(4096)
                sources.append(source)
        return frontend, sources, (destination, frontend.address[1])

    def test_a_node_bound_to_one_address_replies_from_it(self):
        _, sources, expected = self.ask_address("127.0.0.2", "127.0.0.2")
        self.assertEqual(sources, [expected])

    def test_a_node_bound_to_every_address_replies_from_the_queried_one(self):
        for destination in ("127.0.0.1", "127.0.0.2", "127.5.5.5"):
            with self.subTest(destination):
                frontend, sources, expected = self.ask_address("0.0.0.0", destination)
                self.assertTrue(frontend.pktinfo)
                self.assertEqual(sources, [expected])

    def test_the_refused_of_a_full_queue_also_leaves_from_the_queried_address(self):
        gate = threading.Event()
        frontend = DnsFrontend("0.0.0.0", 0, lambda: gate.wait(5) and VIEW, udp_workers=1, queue_size=1)
        frontend.start()
        self.addCleanup(frontend.stop)
        self.addCleanup(gate.set)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(2.0)
            for i in range(6):
                sock.sendto(query("www.example.com.", msg_id=i), ("127.0.0.2", frontend.address[1]))
            refused = []
            for _ in range(3):
                data, source = sock.recvfrom(4096)
                refused.append((decode_message(data)[0].header.rcode, source))
        self.assertTrue(all(code == RCODE_REFUSED and source == ("127.0.0.2", frontend.address[1]) for code, source in refused), refused)

    @unittest.skipUnless(socket.has_ipv6, "no IPv6")
    def test_an_ipv6_node_bound_to_every_address_answers(self):
        try:
            frontend = DnsFrontend("::", 0, lambda: VIEW)
            frontend.start()
        except OSError:
            self.skipTest("IPv6 is not usable here")
        self.addCleanup(frontend.stop)
        self.assertTrue(frontend.pktinfo)
        with socket.socket(socket.AF_INET6, socket.SOCK_DGRAM) as sock:
            sock.settimeout(2.0)
            sock.sendto(query("www.example.com."), ("::1", frontend.address[1]))
            data, source = sock.recvfrom(4096)
        self.assertEqual(decode_message(data)[0].header.rcode, RCODE_NOERROR)
        self.assertEqual(source[:2], ("::1", frontend.address[1]))


FLOODER = """
import socket, sys, time
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
query = bytes.fromhex(sys.argv[3])
end = time.monotonic() + float(sys.argv[2])
sent = 0
while time.monotonic() < end:
    sock.sendto(query, ("127.0.0.1", int(sys.argv[1])))
    sent += 1
print(sent)
"""


class Dns35Flood(unittest.TestCase):
    def test_a_flood_is_shed_and_the_service_stays_up_for_other_clients(self):
        """An unthrottled flood from another process, about 15 times what one node can answer.

        What holds: the reader keeps draining the socket, the full queue sheds the excess with REFUSED at once, most
        queries of another client are still answered, and the node is back to normal as soon as the flood stops.
        What cannot hold against any flood: the kernel drops datagrams when the socket buffer overflows, whoever sent
        them, so a few queries of the other client are lost too. The numbers are printed.
        """
        frontend = DnsFrontend("127.0.0.1", 0, lambda: VIEW, queue_size=64)
        frontend.start()
        self.addCleanup(frontend.stop)
        flood = subprocess.Popen([sys.executable, "-c", FLOODER, str(frontend.address[1]), "1.5", query("www.example.com.").hex()],
                                 stdout=subprocess.PIPE, text=True)
        self.addCleanup(flood.kill)
        time.sleep(0.2)
        outcomes, lost = [], 0
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(0.3)
            for i in range(40):
                sock.sendto(query("www.example.com.", msg_id=i), frontend.address)
                try:
                    outcomes.append(decode_message(sock.recvfrom(4096)[0])[0].header.rcode)
                except socket.timeout:
                    lost += 1
                time.sleep(0.02)
        sent = int(flood.communicate(timeout=10)[0])
        stats = frontend.stats()
        self.assertGreater(sent, 10000)
        self.assertGreater(stats["udp_received"], 3000, "the reader did not keep draining the socket")
        self.assertGreater(stats["udp_queue_full"], 0, "the full queue never shed anything")
        self.assertTrue(all(code in (RCODE_NOERROR, RCODE_REFUSED) for code in outcomes))
        self.assertGreaterEqual(len(outcomes), 20, "more than half of the legitimate queries were lost: %d of 40" % lost)
        time.sleep(0.5)
        data, _ = udp_ask(frontend.address, query("www.example.com."))
        self.assertEqual(decode_message(data)[0].header.rcode, RCODE_NOERROR)  # back to normal at once
        print("\n[DNS-35] flood sent %d datagrams, the frontend read %d and refused %d at a full queue; another client: %d NOERROR, %d REFUSED, %d lost of 40"
              % (sent, stats["udp_received"], stats["udp_queue_full"], outcomes.count(RCODE_NOERROR), outcomes.count(RCODE_REFUSED), lost))


class Dns41AtomicSwitch(unittest.TestCase):
    def test_no_client_sees_a_pair_of_records_from_two_states(self):
        """A and TXT of one name carry the same counter. The view is swapped as fast as possible while 8 clients ask ANY."""
        states = [
            view_with("$ORIGIN t.test.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\npair A 10.0.0.%d\npair TXT \"%d\"\n" % (n, n))
            for n in range(1, 21)
        ]
        current = [states[0]]
        stop = threading.Event()

        def swapper():
            i = 0
            while not stop.is_set():
                i = (i + 1) % len(states)
                current[0] = states[i]  # one reference replaced: the publication step of the node
                time.sleep(0.0005)

        frontend = DnsFrontend("127.0.0.1", 0, lambda: current[0])
        frontend.start()
        self.addCleanup(frontend.stop)
        thread = threading.Thread(target=swapper, daemon=True)
        thread.start()
        seen, failures = set(), []

        def client():
            for i in range(200):
                data, _ = udp_ask(frontend.address, query("pair.t.test.", TYPE_ANY, msg_id=i))
                message, _ = decode_message(data)
                values = {type(r.rdata): r.rdata for r in message.answers}
                a, txt = values[A], values[TXT]
                counter = a.address[3]
                if txt.strings != (str(counter).encode(),):
                    failures.append((a, txt))
                seen.add(counter)

        clients = [threading.Thread(target=client) for _ in range(8)]
        for c in clients:
            c.start()
        for c in clients:
            c.join()
        stop.set()
        thread.join()
        self.assertEqual(failures, [])
        self.assertGreater(len(seen), 3, "the swap was never observed, so the test proved nothing")


if __name__ == "__main__":
    unittest.main()
