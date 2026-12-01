"""The simulated clients (``adapters/clients.py``): against real front ends on the loopback, and against sockets that answer badly or not at all."""
import contextlib
import io
import json
import socket
import threading
import unittest

from p18.adapters import clients
from p18.adapters.clients import main, parse_node, run_clients
from p18.adapters.dns_frontend import DnsFrontend
from p18.core.codec import CLASS_IN, RCODE_REFUSED, TYPE_A, Header, Message, Question, decode_message, encode_message
from p18.core.masterfile import load_zone
from p18.core.names import parse_name
from p18.core.view import View

from tests.test_frontend import VIEW as BIG_VIEW

ZONE = ("$ORIGIN example.com.\n$TTL 300\n@ SOA ns1 admin 1 3600 600 86400 120\n@ NS ns1\nns1 A 192.0.2.53\nwww A 192.0.2.1\n"
        "three A 192.0.2.1\nthree A 192.0.2.2\nthree A 192.0.2.3\n")


def make_view():
    zone, error = load_zone(ZONE)
    assert error is None, error
    return View(zones={zone.apex: zone}, fresh_until=2**62, last_current=0, stale_window_ms=0)


VIEW = make_view()


def name(text):
    return parse_name(text)[0]


@contextlib.contextmanager
def frontend():
    node = DnsFrontend("127.0.0.1", 0, lambda: VIEW)
    node.start()
    try:
        yield node.address
    finally:
        node.stop()


class FakeNode(threading.Thread):
    """A UDP socket whose answer to every datagram is made by ``reply(data)``; None means no answer."""

    def __init__(self, reply, via=None):
        """``via``: another socket to send the answers from, to answer from an address that was not asked."""
        super().__init__(daemon=True)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.1)
        self.address = self.sock.getsockname()
        self._reply, self._halt, self._via = reply, threading.Event(), via
        self.received = 0

    def run(self):
        while not self._halt.is_set():
            try:
                data, source = self.sock.recvfrom(4096)
            except OSError:
                continue
            self.received += 1
            answer = self._reply(data)
            if answer is not None:
                (self._via or self.sock).sendto(answer, source)

    def close(self):
        self._halt.set()
        self.join(2)
        self.sock.close()


@contextlib.contextmanager
def fake(reply, via=None):
    node = FakeNode(reply, via)
    node.start()
    try:
        yield node
    finally:
        node.close()


def run(nodes, names=("www.example.com.",), **kw):
    kw.setdefault("clients", 3)
    kw.setdefault("seconds", 0.6)
    return run_clients(nodes, [name(n) for n in names], **kw)


class ParseNodeTest(unittest.TestCase):
    def test_a_node_is_host_and_port_or_a_bare_port_on_the_loopback(self):
        self.assertEqual(parse_node("10.0.0.5:5300"), ("10.0.0.5", 5300))
        self.assertEqual(parse_node("5300"), ("127.0.0.1", 5300))
        self.assertEqual(parse_node("[::1]:53"), ("::1", 53))

    def test_what_is_not_a_node_is_refused(self):
        for bad in ("", ":5300", "host:", "host:0", "host:65536", "host:x", "abc", "-5"):
            with self.assertRaises(ValueError, msg=bad):
                parse_node(bad)


class AgainstRealFrontEndsTest(unittest.TestCase):
    def test_every_question_is_answered_and_counted_by_node_and_in_all(self):
        with frontend() as a, frontend() as b:
            result = run([a, b])
        self.assertGreater(result["all"]["sent"], 20)
        self.assertEqual(result["all"]["answered"], result["all"]["sent"])
        self.assertEqual((result["all"]["timeouts"], result["all"]["malformed"], result["all"]["wrong"]), (0, 0, 0))
        self.assertEqual(result["all"]["rcodes"], {"NOERROR": result["all"]["sent"]})
        self.assertEqual(len(result["nodes"]), 2)
        for label, summary in result["nodes"].items():
            self.assertGreater(summary["sent"], 5, "the questions go round the nodes: " + label)
        self.assertEqual(sum(s["sent"] for s in result["nodes"].values()), result["all"]["sent"])
        self.assertIsNotNone(result["all"]["p99_ms"])
        self.assertTrue(clients.succeeded(result))

    def test_a_name_that_does_not_exist_is_an_answer_and_is_counted_as_nxdomain(self):
        with frontend() as a:
            result = run([a], names=("nothing.example.com.",))
        self.assertEqual(result["all"]["rcodes"], {"NXDOMAIN": result["all"]["sent"]})
        self.assertTrue(clients.succeeded(result))

    def test_the_questions_go_round_the_names(self):
        with frontend() as a:
            result = run([a], names=("www.example.com.", "nothing.example.com."), clients=2)
        rcodes = result["all"]["rcodes"]
        self.assertGreater(rcodes["NOERROR"], 5)
        self.assertGreater(rcodes["NXDOMAIN"], 5)

    def test_expect_accepts_the_data_that_the_zone_holds(self):
        with frontend() as a:
            result = run([a], expect=["192.0.2.1"])
        self.assertEqual(result["all"]["wrong"], 0)
        self.assertTrue(clients.succeeded(result))

    def test_expect_flags_an_answer_with_other_data_as_wrong(self):
        with frontend() as a:
            result = run([a], expect=["203.0.113.9"])
        self.assertEqual(result["all"]["wrong"], result["all"]["sent"])
        self.assertFalse(clients.succeeded(result))

    def test_expect_flags_a_name_that_does_not_exist_as_wrong(self):
        with frontend() as a:
            result = run([a], names=("nothing.example.com.",), expect=["192.0.2.1"])
        self.assertEqual(result["all"]["wrong"], result["all"]["sent"])

    def test_expect_takes_a_set_of_records_in_any_order(self):
        with frontend() as a:
            first = run([a], names=("three.example.com.",), expect=["192.0.2.1", "192.0.2.2", "192.0.2.3"])
            second = run([a], names=("three.example.com.",), expect=["192.0.2.3", "192.0.2.2", "192.0.2.1"])
            short = run([a], names=("three.example.com.",), expect=["192.0.2.1", "192.0.2.2"])
        self.assertEqual((first["all"]["wrong"], second["all"]["wrong"]), (0, 0))
        self.assertEqual(short["all"]["wrong"], short["all"]["sent"])

    def test_a_rate_holds_the_clients_back(self):
        with frontend() as a:
            result = run([a], clients=4, seconds=1.0, qps=100)
        self.assertGreater(result["all"]["sent"], 40)
        self.assertLess(result["all"]["sent"], 160, "without the rate they ask thousands of times")


class AgainstBadNodesTest(unittest.TestCase):
    def test_a_node_that_does_not_answer_gives_timeouts_and_one_that_does_not_hide_it(self):
        with frontend() as good, fake(lambda data: None) as silent:
            result = run([good, silent.address], timeout=0.1, seconds=0.8)
        silent_label = "%s:%d" % silent.address
        self.assertGreater(result["nodes"][silent_label]["timeouts"], 0)
        self.assertEqual(result["nodes"][silent_label]["answered"], 0)
        self.assertEqual(result["all"]["timeouts"], result["nodes"][silent_label]["timeouts"])
        self.assertFalse(clients.succeeded(result))

    def test_an_answer_that_is_not_a_dns_message_is_malformed(self):
        with fake(lambda data: data[:2] + b"\x80") as node:  # the ID and one more octet
            result = run([node.address])
        self.assertEqual(result["all"]["malformed"], result["all"]["sent"])
        self.assertEqual(result["all"]["answered"], 0)
        self.assertFalse(clients.succeeded(result))

    def test_an_answer_to_another_question_is_malformed(self):
        def other_question(data):
            message, _ = decode_message(data)
            wire, _ = encode_message(Message(Header(id=message.header.id, qr=True), (Question(name("else.example.com."), TYPE_A, CLASS_IN),)))
            return wire

        with fake(other_question) as node:
            result = run([node.address])
        self.assertEqual(result["all"]["malformed"], result["all"]["sent"])

    def test_a_refused_that_is_only_a_header_is_how_a_node_sheds_load_and_is_counted_as_refused(self):
        def shed(data):
            wire, _ = encode_message(Message(Header(id=int.from_bytes(data[:2], "big"), qr=True, rcode=RCODE_REFUSED)))
            return wire

        with fake(shed) as node:
            result = run([node.address])
        self.assertEqual(result["all"]["rcodes"], {"REFUSED": result["all"]["sent"]})
        self.assertEqual(result["all"]["malformed"], 0)

    def test_an_answer_with_another_id_is_not_the_answer(self):
        def wrong_id(data):
            return bytes([data[0] ^ 0xFF, data[1]]) + data[2:]

        with fake(wrong_id) as node:
            result = run([node.address], timeout=0.1, seconds=0.5)
        self.assertEqual(result["all"]["answered"], 0)
        self.assertEqual(result["all"]["malformed"], 0)
        self.assertEqual(result["all"]["timeouts"], result["all"]["sent"])

    def test_an_answer_from_another_address_is_not_the_answer(self):
        other = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        other.bind(("127.0.0.1", 0))
        self.addCleanup(other.close)

        def right_answer(data):
            message, _ = decode_message(data)
            wire, _ = encode_message(Message(Header(id=message.header.id, qr=True), message.questions))
            return wire

        with fake(right_answer, via=other) as node:  # well formed, with the right ID, but it comes from the port of another socket
            result = run([node.address], timeout=0.1, seconds=0.4)
        self.assertEqual(result["all"]["answered"], 0)
        self.assertEqual(result["all"]["timeouts"], result["all"]["sent"])

    def test_a_set_of_records_too_big_for_a_udp_answer_comes_truncated_and_is_wrong_for_expect(self):
        # 40 records do not fit the 512 octets of a UDP answer without EDNS, and these clients do not retry over TCP.
        node = DnsFrontend("127.0.0.1", 0, lambda: BIG_VIEW)
        node.start()
        self.addCleanup(node.stop)
        result = run([node.address], names=("many.example.com.",), expect=["10.0.0.%d" % i for i in range(40)])
        self.assertEqual(result["all"]["wrong"], result["all"]["sent"])


class CommandTest(unittest.TestCase):
    def call(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stderr(err):
            code = main(list(argv), out=out)
        return code, out.getvalue(), err.getvalue()

    def test_it_prints_the_table_and_exits_zero_when_everything_was_answered(self):
        with frontend() as a:
            code, out, _ = self.call("--node", "%s:%d" % a, "--name", "www.example.com.", "--clients", "2", "--seconds", "0.5", "--expect", "192.0.2.1")
        self.assertEqual(code, 0)
        self.assertIn("127.0.0.1:%d" % a[1], out)
        self.assertIn("all", out)
        self.assertIn("2 clients", out)

    def test_it_exits_one_and_says_so_when_an_answer_is_wrong(self):
        with frontend() as a:
            code, out, _ = self.call("--node", "%s:%d" % a, "--name", "www.example.com.", "--clients", "2", "--seconds", "0.5", "--expect", "203.0.113.9")
        self.assertEqual(code, 1)
        self.assertIn("wrong one", out)

    def test_json_is_the_result_and_a_bare_port_is_the_loopback(self):
        with frontend() as a:
            code, out, _ = self.call("--node", str(a[1]), "--name", "www.example.com.", "--clients", "2", "--seconds", "0.5", "--json")
        result = json.loads(out)
        self.assertEqual(code, 0)
        self.assertEqual(set(result), {"clients", "seconds", "qps_achieved", "nodes", "all"})
        self.assertEqual(list(result["nodes"]), ["127.0.0.1:%d" % a[1]])

    def test_a_query_type_is_chosen_with_type(self):
        with frontend() as a:
            code, out, _ = self.call("--node", str(a[1]), "--name", "example.com.", "--type", "SOA", "--clients", "1", "--seconds", "0.4", "--expect",
                                     "ns1.example.com. admin.example.com. 1 3600 600 86400 120")
        self.assertEqual(code, 0, out)

    def test_arguments_that_cannot_be_used_exit_two_and_say_why(self):
        cases = (
            (("--node", "abc"), "--node"),
            (("--node", "5300", "--name", "a..b."), "--name"),
            (("--node", "5300", "--clients", "0"), "--clients"),
            (("--node", "5300", "--clients", "1000"), "--clients"),
            (("--node", "5300", "--seconds", "0"), "--seconds"),
            (("--node", "5300", "--qps", "-1"), "--qps"),
            (("--node", "5300", "--name", "a.example.", "--name", "b.example.", "--expect", "1.2.3.4"), "--expect"),
            (("--node", "5300", "--node", "127.0.0.1:5300"), "twice"),
        )
        for argv, word in cases:
            code, out, err = self.call(*argv)
            self.assertEqual(code, 2, argv)
            self.assertIn(word, err, argv)
            self.assertEqual(out, "", argv)

    def test_a_node_name_that_cannot_be_found_exits_two(self):
        code, _, err = self.call("--node", "no-such-host.invalid:5300", "--seconds", "0.2")
        self.assertEqual(code, 2)
        self.assertIn("cannot find", err)


if __name__ == "__main__":
    unittest.main()
