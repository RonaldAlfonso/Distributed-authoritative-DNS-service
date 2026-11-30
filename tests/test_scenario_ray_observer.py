"""The observer of a scenario on Ray (``scenario_ray._RayRun.sampler``) keeps a failure of its own apart from a node that is down.

It used to turn every exception into a node of regime ``down``, so a defect of the harness looked like an outage the group went through, and an
exception of its own code ended the sampler thread with no word. These tests use a stand-in for Ray, so they need none.
"""
import json
import threading
import time
import unittest
from pathlib import Path

from p18.adapters.scenario_ray import _RayRun, observer_result
from p18.core.scenario import parse_scenario

SCENARIOS = Path(__file__).resolve().parent.parent / "docs" / "testing" / "scenarios"


class ActorDied(Exception):
    """Stands for ``ray.exceptions.RayActorError``."""


class Ref:
    def __init__(self, value):
        self.value = value


class FakeRay:
    class exceptions:
        RayActorError = ActorDied

    def __init__(self):
        self.wait_failures = 0

    def wait(self, refs, num_returns, timeout):
        if self.wait_failures:
            self.wait_failures -= 1
            raise RuntimeError("a defect of the harness")
        return list(refs), []

    def get(self, ref, timeout=None):
        if isinstance(ref.value, Exception):
            raise ref.value
        return ref.value


class Actor:
    def __init__(self, value=None, fail_call=None):
        self.value, self.fail_call = value, fail_call
        self.read = self

    def remote(self, *args):
        if self.fail_call is not None:
            raise self.fail_call
        return Ref(self.value)


class FakeCluster:
    def __init__(self, actors):
        self.ids = list(actors)
        self.actors = actors
        self.ray = FakeRay()


def status(role="leader"):
    return {"regime": "fresh", "role": role, "term": 1, "commit_index": 3, "last_applied": 3, "last_index": 3, "leader": "n0", "zones": [], "divergent": []}


def make_run(**actors):
    scenario = parse_scenario(json.loads((SCENARIOS / "sc-02-leader-crash.json").read_text()))[0]
    run = _RayRun(scenario, FakeCluster(actors))
    run.ids = list(actors)
    run.t0 = time.monotonic()
    return run


class SamplerTest(unittest.TestCase):
    def sample(self, run):
        run.sample(run.cluster.ray, 0.0)
        return run.samples[-1]["nodes"]

    def test_a_node_whose_actor_died_is_down(self):
        run = make_run(n0=Actor(status()), n1=Actor(ActorDied("the actor died")))
        nodes = self.sample(run)
        self.assertEqual((nodes["n0"]["regime"], nodes["n1"]["regime"]), ("fresh", "down"))
        self.assertEqual(run.observer_errors, [])

    def test_a_node_that_answers_with_an_error_is_not_a_node_that_is_down(self):
        run = make_run(n0=Actor(status()), n1=Actor(ValueError("the read raised inside the actor")))
        nodes = self.sample(run)
        self.assertEqual((nodes["n1"]["regime"], nodes["n1"]["role"]), ("unknown", None))
        self.assertIn("ValueError", nodes["n1"]["observer_error"])
        self.assertEqual([(e["where"], e["node"]) for e in run.observer_errors], [("sampler.get", "n1")])

    def test_a_status_that_the_observer_cannot_read_is_an_observer_error_for_that_node_only(self):
        broken = status()
        del broken["commit_index"]
        run = make_run(n0=Actor(status()), n1=Actor(broken))
        nodes = self.sample(run)
        self.assertEqual(nodes["n0"]["regime"], "fresh")
        self.assertEqual(nodes["n1"]["regime"], "unknown")
        self.assertIn("KeyError", nodes["n1"]["observer_error"])
        self.assertEqual(run.observer_errors[0]["where"], "sampler.row")
        self.assertEqual(run.samples[-1]["leaders"], ["n0"])  # the rest of the row is whole

    def test_a_call_that_cannot_be_made_to_a_live_node_is_an_observer_error(self):
        run = make_run(n0=Actor(status()), n1=Actor(fail_call=RuntimeError("no handle")))
        nodes = self.sample(run)
        self.assertEqual(nodes["n1"]["regime"], "unknown")
        self.assertEqual(run.observer_errors[0]["where"], "sampler.ask")

    def test_a_node_that_did_not_answer_in_time_is_still_down(self):
        run = make_run(n0=Actor(status()), n1=Actor(None))  # the actor read nothing in its own time limit and returned None
        self.assertEqual(self.sample(run)["n1"]["regime"], "down")
        self.assertEqual(run.observer_errors, [])

    def test_a_failure_of_the_sampler_itself_ends_one_sample_and_not_the_thread(self):
        run = make_run(n0=Actor(status()), n1=Actor(status("follower")))
        run.cluster.ray.wait_failures = 1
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
        run = make_run(n0=Actor(status()))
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
