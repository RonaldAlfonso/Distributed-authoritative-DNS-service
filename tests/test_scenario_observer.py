"""The observer of a scenario at level 3 (``scenario_live._LiveRun.sampler``) keeps a failure of its own apart from a node that is down.

It used to turn every exception into a node of regime ``down``, so a defect of the harness looked like an outage the group went through, and an
exception of its own code ended the sampler thread with no word. The observer is the same for Ray actors and for processes: it asks
``cluster.status``, which returns None for a node that is down. These tests use a stand-in for the group, so they need neither.
"""
import json
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from p18.adapters.scenario_live import _LiveRun, observer_result
from p18.core.scenario import parse_scenario

SCENARIOS = Path(__file__).resolve().parent.parent / "docs" / "testing" / "scenarios"
DOWN = object()


class FakeCluster:
    """``answers`` maps a node to its status, to ``DOWN`` (status returns None), or to an exception that ``status`` raises."""

    def __init__(self, answers):
        self.ids = list(answers)
        self.answers = answers
        self.sample_failures = 0

    def status(self, node, timeout):
        answer = self.answers[node]
        if answer is DOWN:
            return None
        if isinstance(answer, Exception):
            raise answer
        return answer


class BrokenPool:
    def submit(self, *args):
        raise RuntimeError("no threads left")


def status(role="leader"):
    return {"regime": "fresh", "role": role, "term": 1, "commit_index": 3, "last_applied": 3, "last_index": 3, "leader": "n0", "zones": [], "divergent": []}


def make_run(**answers):
    scenario = parse_scenario(json.loads((SCENARIOS / "sc-02-leader-crash.json").read_text()))[0]
    run = _LiveRun(scenario, FakeCluster(answers))
    run.t0 = time.monotonic()
    return run


class SamplerTest(unittest.TestCase):
    def sample(self, run, pool=None):
        own = pool is None
        pool = pool or ThreadPoolExecutor(max_workers=4)
        try:
            run.sample(pool, 0.0)
        finally:
            if own:
                pool.shutdown(wait=True)
        return run.samples[-1]["nodes"]

    def test_a_node_that_is_down_is_down(self):
        run = make_run(n0=status(), n1=DOWN)
        nodes = self.sample(run)
        self.assertEqual((nodes["n0"]["regime"], nodes["n1"]["regime"]), ("fresh", "down"))
        self.assertEqual(run.observer_errors, [])

    def test_a_node_whose_status_raised_is_not_a_node_that_is_down(self):
        run = make_run(n0=status(), n1=ValueError("the read raised inside the node"))
        nodes = self.sample(run)
        self.assertEqual((nodes["n1"]["regime"], nodes["n1"]["role"]), ("unknown", None))
        self.assertIn("ValueError", nodes["n1"]["observer_error"])
        self.assertEqual([(e["where"], e["node"]) for e in run.observer_errors], [("sampler.get", "n1")])

    def test_a_status_that_the_observer_cannot_read_is_an_observer_error_for_that_node_only(self):
        broken = status()
        del broken["commit_index"]
        run = make_run(n0=status(), n1=broken)
        nodes = self.sample(run)
        self.assertEqual(nodes["n0"]["regime"], "fresh")
        self.assertEqual(nodes["n1"]["regime"], "unknown")
        self.assertIn("KeyError", nodes["n1"]["observer_error"])
        self.assertEqual(run.observer_errors[0]["where"], "sampler.row")
        self.assertEqual(run.samples[-1]["leaders"], ["n0"])  # the rest of the row is whole

    def test_a_call_that_cannot_be_made_is_an_observer_error(self):
        run = make_run(n0=status(), n1=status("follower"))
        nodes = self.sample(run, BrokenPool())
        self.assertEqual(nodes["n1"]["regime"], "unknown")
        self.assertEqual(run.observer_errors[0]["where"], "sampler.ask")

    def test_a_node_that_stopped_itself_says_why_and_is_noted_once(self):
        run = make_run(n0=status(), n1={"regime": "expired", "stopped": "disk_write_failed"})
        self.sample(run)
        nodes = self.sample(run)
        self.assertEqual(nodes["n1"], {"regime": "expired", "role": None, "stopped": "disk_write_failed"})
        self.assertEqual([e["node"] for e in run.stops], ["n1"])
        self.assertEqual(run.observer_errors, [])

    def test_a_failure_of_the_sampler_itself_ends_one_sample_and_not_the_thread(self):
        run = make_run(n0=status(), n1=status("follower"))
        real, failures = run.sample, [1]

        def flaky(pool, started):
            if failures[0]:
                failures[0] -= 1
                raise RuntimeError("a defect of the harness")
            real(pool, started)

        run.sample = flaky
        worker = threading.Thread(target=run.sampler, daemon=True)
        worker.start()
        deadline = time.monotonic() + 5.0
        while len(run.samples) < 2 and time.monotonic() < deadline:
            time.sleep(0.02)
        run.stop.set()
        worker.join(2.0)
        self.assertGreaterEqual(len(run.samples), 2, "the sampler ended with the first failure")
        self.assertEqual([e["where"] for e in run.observer_errors], ["sampler"])
        self.assertIn("RuntimeError", run.observer_errors[0]["error"])


class VerdictTest(unittest.TestCase):
    def test_a_run_whose_observer_failed_does_not_pass(self):
        run = make_run(n0=status())
        self.assertIsNone(observer_result(run))
        run.observer_error("sampler.get", "n0", ValueError("boom"), 1234.0)
        run.observer_error("sampler", None, KeyError("x"), 1300.0)
        result = observer_result(run)
        self.assertFalse(result.ok)
        self.assertIn("2 failures", result.detail)
        self.assertIn("sampler.get (n0)", result.detail)
        self.assertIn("ValueError: boom", result.detail)


if __name__ == "__main__":
    unittest.main()
