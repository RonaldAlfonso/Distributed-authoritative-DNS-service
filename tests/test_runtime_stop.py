"""A node that stops says so (DS-03 6.5, R7): whatever ends the loop, the status view answers with the reason, what was waiting for the loop is
told at once, and the administrative interface does not answer with facts it no longer has."""
import json
import threading
import time
import unittest
import urllib.error
import urllib.request

from p18.adapters.noanswer import NoAnswer
from p18.adapters.runtime import NodeRuntime
from p18.adapters.storage_mem import MemFileStore
from p18.core import node as nodemod, raft
from p18.core.codec import A, SOA, TYPE_A
from p18.core.names import parse_name
from p18.ports.sink import NullSink
from p18.core import ops

FAST = raft.Config(heartbeat_ms=10, election_min_ms=250, election_max_ms=500, lease_ms=60, stepdown_ms=60, stale_window_ms=2000)


class Sink(NullSink):
    def __init__(self):
        self.records = []

    def log(self, record):
        self.records.append(record)


def n(text):
    return parse_name(text)[0]


def create():
    value, error = ops.make_create_zone(n("example.com."), SOA(n("ns1.example.com."), n("admin.example.com."), 1, 3600, 600, 86400, 120), 300, [n("ns1.example.com.")], 300)
    assert error is None
    return value


def wait_for(condition, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if condition():
            return True
        time.sleep(0.01)
    return condition()


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=5) as reply:
            return reply.status, json.loads(reply.read())
    except urllib.error.HTTPError as failure:
        return failure.code, json.loads(failure.read())


class StoppedNodeTest(unittest.TestCase):
    def start(self, break_with=KeyError("zone")):
        self.sink = Sink()
        config = nodemod.NodeConfig("local", "n0", (), boot_ms=1, raft=FAST, bootstrap=True)
        self.runtime = NodeRuntime.recover(config, MemFileStore(), None, sink=self.sink, dns_host="127.0.0.1", admin_host="127.0.0.1")
        self.addCleanup(self.runtime.stop)
        self.runtime.start()
        self.assertTrue(wait_for(lambda: self.runtime._core.raft.role == raft.LEADER))
        self.assertEqual(self.runtime.admin(create(), "z").status, "accepted")
        if break_with is not None:
            real = self.runtime._core.handle

            def broken(event):
                if isinstance(event, nodemod.Tick):
                    raise break_with  # a defect that the core does not know: not an AssertionError, a ValueError or an OSError
                return real(event)

            self.runtime._core.handle = broken
        return f"http://{self.runtime.admin_address[0]}:{self.runtime.admin_address[1]}"

    def test_a_defect_that_ends_the_loop_is_reported_and_not_silent(self):
        base = self.start()
        self.assertTrue(wait_for(lambda: self.runtime.stopped_reason is not None), "the loop ended and nobody said so")
        self.assertIn("KeyError", self.runtime.stopped_reason)
        self.assertTrue(any(r.get("event") == "stop" for r in self.sink.records))
        status, body = get(base + "/v1/status")
        self.assertEqual(status, 200)
        self.assertIn("KeyError", body["stopped"])
        self.assertIsNone(body["role"])

    def test_the_same_when_the_core_itself_stops(self):
        base = self.start(break_with=None)
        self.runtime._core.state.digests = lambda: (_ for _ in ()).throw(OverflowError("int too big to convert"))  # what a poisoned zone did
        self.runtime.read("status")  # builds the zone states, which asks for the digests
        self.assertTrue(wait_for(lambda: self.runtime.stopped_reason is not None))
        self.assertIn("OverflowError", self.runtime.stopped_reason)

    def test_a_write_after_the_stop_is_refused_at_once(self):
        self.start()
        self.assertTrue(wait_for(lambda: self.runtime.stopped_reason is not None))
        started = time.monotonic()
        outcome = self.runtime.admin(create(), "late", timeout=10.0)
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertEqual((outcome.status, outcome.code), ("refused", "not_ready"))
        self.assertIn("stopped", outcome.detail)

    def test_what_was_waiting_when_the_loop_ended_is_told(self):
        self.start(break_with=None)
        results = []
        blocked = threading.Event()
        real = self.runtime._core.handle

        def hang_then_die(event):
            if isinstance(event, (nodemod.AdminRequest, nodemod.AdminBatch)):
                blocked.set()
                time.sleep(0.2)
                raise KeyError("while handling a request")
            return real(event)

        self.runtime._core.handle = hang_then_die
        worker = threading.Thread(target=lambda: results.append(self.runtime.admin(create(), "in-flight", timeout=10.0)))
        started = time.monotonic()
        worker.start()
        worker.join(5.0)
        self.assertFalse(worker.is_alive(), "the caller was left waiting for its full timeout")
        self.assertLess(time.monotonic() - started, 3.0)
        self.assertEqual(results[0].status, "unknown")  # it may have been appended: the ID resolves it
        self.assertIn("stopped", results[0].detail)

    def test_the_administrative_interface_does_not_answer_with_facts_it_no_longer_has(self):
        base = self.start()
        self.assertTrue(wait_for(lambda: self.runtime.stopped_reason is not None))
        for path in ("/v1/ops/z", "/v1/zones", "/v1/zones/example.com."):
            with self.subTest(path):
                status, body = get(base + path)
                self.assertEqual((status, body["code"]), (503, "not_ready"), body)
        status, body = get(base + "/v1/metrics")
        self.assertEqual(status, 200)
        self.assertIn("stopped", body)


class CleanStopTest(unittest.TestCase):
    """After ``stop()`` a node answers at once that it has stopped, as one that an error stopped does. It used to leave a caller waiting for the whole of
    its timeout, and ``stop()`` before ``start()`` raised."""

    def build(self, **options):
        config = nodemod.NodeConfig("local", "n0", (), boot_ms=1, raft=FAST, bootstrap=True)
        self.files = MemFileStore()
        runtime = NodeRuntime.recover(config, self.files, None, **options)
        self.addCleanup(runtime.stop)
        return runtime

    def started(self, **options):
        runtime = self.build(**options)
        runtime.start()
        self.assertTrue(wait_for(lambda: runtime._core.raft.role == raft.LEADER))
        return runtime

    def test_stop_before_start_does_not_raise_and_can_be_repeated(self):
        runtime = self.build(dns_host="127.0.0.1", admin_host="127.0.0.1")
        runtime.stop()
        runtime.stop()
        self.assertEqual(runtime.stopped_reason, "stopped")

    def test_a_write_after_a_clean_stop_is_refused_at_once(self):
        runtime = self.started()
        self.assertEqual(runtime.admin(create(), "before").status, "accepted")
        runtime.stop()
        started = time.monotonic()
        outcome = runtime.admin(create(), "after", timeout=10.0)
        self.assertLess(time.monotonic() - started, 1.0, "the caller waited for its timeout")
        self.assertEqual((outcome.status, outcome.code), ("refused", "not_ready"))
        self.assertIn("stopped", outcome.detail)

    def test_a_read_after_a_clean_stop_answers_at_once(self):
        runtime = self.started()
        runtime.stop()
        started = time.monotonic()
        status = runtime.read("status", timeout=10.0)
        self.assertEqual((status["node"], status["role"], status["stopped"]), ("n0", None, "stopped"))
        with self.assertRaises(NoAnswer):  # a stopped node knows nothing about a zone or an operation, and says so: it does not say "not found"
            runtime.read("zone", parse_name("example.com.")[0], timeout=10.0)
        with self.assertRaises(NoAnswer):
            runtime.read("op", op_id="x", timeout=10.0)
        self.assertLess(time.monotonic() - started, 1.0, "a read waited for its timeout")

    def test_a_read_waiting_when_the_node_stops_is_not_a_missing_operation(self):
        """The stop completes the waiting futures with None, which is also how the loop says "there is no such operation"."""
        runtime = self.build()  # created and not started: nobody answers the read
        outcome = []

        def ask():
            try:
                outcome.append(runtime.read("op", op_id="x", timeout=10.0))
            except NoAnswer as error:
                outcome.append(error)

        thread = threading.Thread(target=ask)
        started = time.monotonic()
        thread.start()
        while not runtime._futures and time.monotonic() - started < 5:
            time.sleep(0.01)
        runtime.stop()
        thread.join(5)
        self.assertLess(time.monotonic() - started, 5.0, "the read waited for its timeout")
        self.assertEqual(len(outcome), 1)
        self.assertIsInstance(outcome[0], NoAnswer)

    def test_a_fault_after_a_clean_stop_answers_at_once_and_does_not_claim_success(self):
        from p18.adapters.faults import Faults

        runtime = self.started(faults=Faults(lambda: time.monotonic() * 1000.0))
        runtime.stop()
        started = time.monotonic()
        answer = runtime.fault({"do": "corrupt", "zone": "example.com.", "name": "www.example.com.", "value": "192.0.2.1"}, timeout=10.0)
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertFalse(answer["ok"])
        self.assertIn("stopped", answer["error"])

    def test_what_is_waiting_when_the_node_is_stopped_is_told_at_once(self):
        runtime = self.build()  # never started: nobody takes the requests, so they wait until the stop
        results = {}
        calls = {
            "admin": lambda: runtime.admin(create(), "waiting", timeout=10.0),
            "read": lambda: runtime.read("status", timeout=10.0),
            "fault": lambda: runtime._in_loop(lambda: None, 10.0),
        }
        threads = [threading.Thread(target=lambda name=name: results.__setitem__(name, calls[name]())) for name in calls]
        for thread in threads:
            thread.start()
        time.sleep(0.3)  # they are all waiting now
        self.assertEqual(results, {})
        started = time.monotonic()
        runtime.stop()
        for thread in threads:
            thread.join(5.0)
        self.assertLess(time.monotonic() - started, 3.0, "the callers were left waiting for their timeouts")
        self.assertEqual(results["admin"].status, "unknown")  # it may have been appended: the ID resolves it
        self.assertIn("stopped", results["admin"].detail)
        self.assertIn("stopped", results["fault"])

    def test_a_node_on_the_file_system_gives_its_descriptors_back_when_it_stops(self):
        import tempfile

        from p18.adapters.storage_fs import FsFileStore

        with tempfile.TemporaryDirectory() as directory:
            files = FsFileStore(directory + "/node")
            config = nodemod.NodeConfig("local", "n0", (), boot_ms=1, raft=FAST, bootstrap=True)
            runtime = NodeRuntime.recover(config, files, None)
            runtime.start()
            self.addCleanup(runtime.stop)
            self.assertTrue(wait_for(lambda: runtime._core.raft.role == raft.LEADER))
            self.assertEqual(runtime.admin(create(), "z").status, "accepted")
            self.assertGreater(files.open_descriptors(), 0)  # the segment of the log is open for appending
            runtime.stop()
            self.assertEqual(files.open_descriptors(), 0)

    def test_a_node_that_an_error_stopped_keeps_its_reason(self):
        runtime = self.started()
        runtime._fatal(KeyError("a defect"))
        runtime.stop()
        self.assertIn("KeyError", runtime.stopped_reason)

    def test_a_fault_that_returns_nothing_is_still_a_success_on_a_running_node(self):
        from p18.adapters.faults import Faults

        runtime = self.started(faults=Faults(lambda: time.monotonic() * 1000.0))
        self.assertEqual(runtime.admin(create(), "z").status, "accepted")
        answer = runtime.fault({"do": "corrupt", "zone": "example.com.", "name": "www.example.com.", "value": "192.0.2.1"})
        self.assertTrue(answer["ok"], answer)


class WakeTest(unittest.TestCase):
    def test_a_request_is_taken_without_waiting_for_the_next_tick(self):
        """The loop waited for a frame and looked at the administrative queue only at the tick, so a status read cost a whole tick."""
        config = nodemod.NodeConfig("local", "n0", (), boot_ms=1, raft=FAST, bootstrap=True)
        runtime = NodeRuntime.recover(config, MemFileStore(), None, tick_ms=200.0)  # a tick every 200 ms
        self.addCleanup(runtime.stop)
        runtime.start()
        self.assertTrue(wait_for(lambda: runtime._core.raft.role == raft.LEADER, 10.0))
        samples = []
        for _ in range(20):
            started = time.perf_counter()
            runtime.read("status")
            samples.append(time.perf_counter() - started)
            time.sleep(0.013)  # not in step with the tick
        self.assertLess(sorted(samples)[len(samples) // 2], 0.02, "a status read waited for the tick: %s" % ["%.0f ms" % (x * 1000) for x in samples])


if __name__ == "__main__":
    unittest.main()
