"""A node that stops says so (DS-03 6.5, R7): whatever ends the loop, the status view answers with the reason, what was waiting for the loop is
told at once, and the administrative interface does not answer with facts it no longer has."""
import json
import threading
import time
import unittest
import urllib.error
import urllib.request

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
