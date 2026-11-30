"""No lost exceptions: every catch-all of the adapters passes what it caught to ``on_error(where, failure)``, and a node writes it to its sink."""
import socket
import tempfile
import threading
import time
import unittest

from p18.adapters import errorhook
from p18.adapters.faults import Faults
from p18.adapters.jsonl_sink import JsonlSink
from p18.adapters.ray_node import RayTransport, zone_argument
from p18.adapters.runtime import NodeRuntime, _Outbound
from p18.adapters.storage_mem import MemFileStore
from p18.core import node as nodemod, raft
from p18.core.codec import CLASS_IN, RCODE_SERVFAIL, TYPE_A, Header, Message, Question, decode_message, encode_message
from p18.core.names import parse_name
from p18.ports.sink import NullSink

FAST = raft.Config(heartbeat_ms=10, election_min_ms=250, election_max_ms=500, lease_ms=60, stepdown_ms=60, stale_window_ms=2000)


class Sink(NullSink):
    def __init__(self):
        self.records = []
        self.lock = threading.Lock()

    def log(self, record):
        with self.lock:
            self.records.append(record)

    def errors(self):
        with self.lock:
            return [r for r in self.records if r.get("event") == "error"]


def wait_for(condition, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if condition():
            return True
        time.sleep(0.01)
    return condition()


def raises(depth):
    if depth:
        raises(depth - 1)
    raise KeyError("x" * 500)


def deep_failure():
    """An exception with a traceback of more than six lines."""
    try:
        raises(10)
    except KeyError as failure:
        return failure


class ReportTest(unittest.TestCase):
    def test_a_hook_that_raises_never_raises_out_of_report(self):
        errorhook.report(lambda where, failure: 1 / 0, "http.handler", ValueError("x"))
        errorhook.report(None, "http.handler", ValueError("x"))

    def test_the_hook_gets_where_and_the_exception_itself(self):
        got = []
        failure = ValueError("x")
        errorhook.report(lambda where, f: got.append((where, f)), "dns.udp_worker", failure)
        self.assertEqual(got, [("dns.udp_worker", failure)])


class SinkReporterTest(unittest.TestCase):
    def test_the_record_has_the_fields_the_node_writes(self):
        sink = Sink()
        errorhook.SinkReporter(sink, "n3")("http.handler", deep_failure())
        (record,) = sink.records
        self.assertEqual(set(record), {"event", "node", "where", "error", "message", "trace"})
        self.assertEqual((record["event"], record["node"], record["where"], record["error"]), ("error", "n3", "http.handler", "KeyError"))
        self.assertEqual(len(record["message"]), 300)  # str(failure)[:300]
        self.assertEqual(len(record["trace"].splitlines()), 6)
        self.assertTrue(record["trace"].splitlines()[-1].startswith("KeyError"))

    def test_a_defect_that_fails_on_every_request_writes_a_bounded_number_of_lines_and_says_how_many_were_left_out(self):
        sink, now = Sink(), [10.0]
        reporter = errorhook.SinkReporter(sink, "n0", clock=lambda: now[0], budget=5)
        for _ in range(50):
            reporter("dns.udp_worker", ValueError("again"))
        self.assertEqual((len(sink.records), reporter.reported, reporter.suppressed), (5, 5, 45))
        now[0] = 11.0
        reporter("dns.udp_worker", ValueError("again"))
        self.assertEqual(sink.records[-1]["left_out"], 45)  # the next line says how many came between
        reporter("dns.udp_worker", ValueError("again"))
        self.assertNotIn("left_out", sink.records[-1])


class RuntimeWiringTest(unittest.TestCase):
    """A node passes its own hook to its threads, and what they catch reaches its sink."""

    def build(self, sink, **options):
        config = nodemod.NodeConfig("local", "n0", (), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = NodeRuntime.recover(config, MemFileStore(), None, sink=sink, **options)
        runtime.start()
        self.addCleanup(runtime.stop)
        self.assertTrue(wait_for(lambda: runtime._core.raft.role == raft.LEADER))
        return runtime

    def test_a_query_that_the_resolver_cannot_answer_gets_servfail_and_an_error_event(self):
        sink = Sink()
        runtime = self.build(sink, dns_host="127.0.0.1")
        runtime._view = object()  # not a view: resolve raises
        wire, _ = encode_message(Message(Header(id=7, rd=True), (Question(parse_name("www.example.com.")[0], TYPE_A, CLASS_IN),)))
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(2.0)
            sock.sendto(wire, runtime.dns_address)
            reply, _ = sock.recvfrom(4096)
        self.assertEqual(decode_message(reply)[0].header.rcode, RCODE_SERVFAIL)
        self.assertTrue(wait_for(lambda: sink.errors()))
        record = sink.errors()[0]
        self.assertEqual((record["node"], record["where"], record["error"]), ("n0", "dns.resolve_udp", "AttributeError"))
        self.assertTrue(record["message"])
        self.assertTrue(record["trace"])
        self.assertEqual(runtime.stats()["errors"]["reported"], 1)

    def test_a_transport_that_raises_is_reported_by_the_thread_that_sends(self):
        sink = Sink()

        class Broken:
            def send(self, dst, frame):
                raise RuntimeError("the network is gone")

        config = nodemod.NodeConfig("local", "n0", ("n1",), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = NodeRuntime.recover(config, MemFileStore(), Broken(), sink=sink)
        runtime.start()
        self.addCleanup(runtime.stop)
        self.assertTrue(wait_for(lambda: sink.errors()))  # the node asks for a vote, and the send raises
        self.assertEqual((sink.errors()[0]["where"], sink.errors()[0]["error"], sink.errors()[0]["message"]), ("runtime.send", "RuntimeError", "the network is gone"))
        self.assertGreaterEqual(runtime.stats()["send_errors"], 1)

    def test_a_request_that_fails_in_the_admin_endpoint_is_reported(self):
        import urllib.error
        import urllib.request

        sink = Sink()
        runtime = self.build(sink, admin_host="127.0.0.1")
        runtime.read = lambda *args, **kwargs: 1 / 0
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen("http://%s:%d/v1/status" % runtime.admin_address, timeout=5)
        self.assertEqual(caught.exception.code, 500)
        self.assertTrue(wait_for(lambda: sink.errors()))
        self.assertEqual((sink.errors()[0]["where"], sink.errors()[0]["error"]), ("admin.handler", "ZeroDivisionError"))

    def test_the_stats_show_the_events_the_sink_could_not_write(self):
        with tempfile.TemporaryDirectory() as directory:
            sink = JsonlSink(directory + "/events.jsonl")
            runtime = self.build(sink)
            self.assertEqual(runtime.stats()["sink_write_errors"], 0)
            sink.close()  # from now on every event is lost
            sink.log({"event": "x"})
            self.assertEqual(runtime.stats()["sink_write_errors"], 1)

    def test_a_sink_without_stats_adds_nothing(self):
        runtime = self.build(Sink())
        self.assertNotIn("sink_write_errors", runtime.stats())


class FaultsTest(unittest.TestCase):
    def test_a_transport_that_raises_behind_the_delay_line_is_reported_not_swallowed(self):
        seen = []

        class Broken:
            def send(self, dst, frame):
                raise RuntimeError("the inner transport broke")

        faults = Faults(time.monotonic, on_error=lambda where, failure: seen.append((where, str(failure))))
        transport = faults.wrap_transport(Broken())
        self.assertTrue(faults.apply({"do": "delay", "min": 5, "max": 5})["ok"])
        transport.send("n1", b"frame")
        self.assertTrue(wait_for(lambda: seen))
        self.assertEqual(seen, [("faults.delay_line", "the inner transport broke")])

    def test_the_runtime_gives_its_hook_to_a_faults_that_has_none(self):
        faults = Faults(time.monotonic)
        config = nodemod.NodeConfig("local", "n0", (), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = NodeRuntime.recover(config, MemFileStore(), None, faults=faults)
        self.assertEqual(faults.on_error, runtime.report_error)
        own = lambda where, failure: None  # noqa: E731
        other = Faults(time.monotonic, on_error=own)
        NodeRuntime.recover(config, MemFileStore(), None, faults=other)
        self.assertIs(other.on_error, own)  # one that had its own keeps it


class RayTransportTest(unittest.TestCase):
    """The transport made of calls to the actors, without Ray: a fake that fails to find the peer."""

    class FakeRay:
        def __init__(self):
            self.found = False
            self.sent = []

        def get_actor(self, name, namespace=None):
            if not self.found:
                raise ValueError("Failed to look up actor %r" % name)
            ray = self

            class Handle:
                class deliver:
                    @staticmethod
                    def remote(frame):
                        ray.sent.append(frame)

            return Handle

    def test_a_peer_that_cannot_be_found_is_reported_once_and_again_after_a_good_send(self):
        ray, seen = self.FakeRay(), []
        transport = RayTransport(ray, "g", on_error=lambda where, failure: seen.append((where, type(failure).__name__)))
        for _ in range(5):
            transport.send("n1", b"x")  # the frame is lost, as on any network, and it does not raise
        self.assertEqual(seen, [("ray.send", "ValueError")])
        ray.found = True
        transport.send("n1", b"y")
        self.assertEqual(ray.sent, [b"y"])
        ray.found = False
        transport._handles.clear()
        transport.send("n1", b"z")
        self.assertEqual(len(seen), 2)  # the peer came back and went away again: that is news

    def test_no_hook_and_a_hook_that_raises_change_nothing(self):
        ray = self.FakeRay()
        RayTransport(ray, "g").send("n1", b"x")
        RayTransport(ray, "g", on_error=lambda where, failure: 1 / 0).send("n1", b"x")


class ZoneArgumentTest(unittest.TestCase):
    """``NodeActor.read(zone=...)`` turned a name that does not parse into ``None``, which a caller reads as 'the zone is not there'."""

    def test_no_zone_asked_for(self):
        self.assertEqual(zone_argument(None), (None, None))
        self.assertEqual(zone_argument(""), (None, None))

    def test_a_good_name_is_parsed(self):
        name, error = zone_argument("example.com.")
        self.assertEqual((name.to_text(), error), ("example.com.", None))

    def test_a_bad_name_is_an_error_and_not_a_missing_zone(self):
        for bad in ("a..b", "x" * 70 + ".com.", "a\\", "\ud800.com.", 5):
            with self.subTest(bad=bad):
                name, error = zone_argument(bad)
                self.assertIsNone(name)
                self.assertTrue(error)


class OutboundHookTest(unittest.TestCase):
    def test_the_failure_of_a_send_is_given_to_the_hook_besides_being_counted(self):
        seen, counted = [], []

        class Broken:
            def send(self, dst, frame):
                raise RuntimeError("boom")

        out = _Outbound("n1", Broken(), 8, lambda: counted.append(1), lambda: None, lambda where, failure: seen.append((where, str(failure))))
        out.start()
        frame = bytes([0, 0, 0, 0, 0, 1]) + b"x"
        out.put(frame)
        self.assertTrue(wait_for(lambda: seen))
        out.stop()
        self.assertEqual((counted, seen), ([1], [("runtime.send", "boom")]))


if __name__ == "__main__":
    unittest.main()
