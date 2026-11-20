"""The scenario runner at level 3: the scenario files of docs/testing/scenarios on real Ray actors, judged by the same code as on the
simulator. Needs Ray, so run it with the interpreter that has it:

    RAY_TMPDIR=/tmp/rt PYTHONPATH=src ~/.venvs/p18-ray/bin/python -m unittest tests.test_scenarios_ray

By default it runs the quick scenarios (about 90 s). ``P18_LEVEL3=all`` runs all of them (about 5 minutes). Without Ray every test is skipped.
"""
import importlib.util
import json
import os
import unittest
from pathlib import Path

from p18.core.scenario import parse_scenario

HAS_RAY = importlib.util.find_spec("ray") is not None
SCENARIOS = Path(__file__).resolve().parent.parent / "docs" / "testing" / "scenarios"
QUICK = ("sc-01-follower-restart", "sc-02-leader-crash", "sc-03-retry-same-id", "sc-04-concurrent-writers", "sc-10-divergent-zone", "sc-11b-paused-leader")


def names():
    if os.environ.get("P18_LEVEL3") == "all":
        return sorted(p.stem for p in SCENARIOS.glob("*.json"))
    return list(QUICK)


def load(name):
    scenario, error = parse_scenario(json.loads((SCENARIOS / (name + ".json")).read_text()) if isinstance(name, str) else name)
    assert error is None, error
    return scenario


@unittest.skipUnless(HAS_RAY, "Ray is not installed")
class ScenariosOnRay(unittest.TestCase):
    def test_each_scenario_passes(self):
        from p18.adapters.scenario_ray import run_scenario_ray

        for name in names():
            with self.subTest(name):
                report = run_scenario_ray(load(name))
                self.assertTrue(report.passed, str(report))

    def test_a_wrong_expectation_fails_and_says_why(self):
        from p18.adapters.scenario_ray import run_scenario_ray

        scenario = load({"name": "wrong", "nodes": 3, "seed": 1, "end": 2500, "params": {"stale_window_ms": 5000},
                         "setup": [{"at": 0, "do": "create_zone", "zone": "example.test."}],
                         "load": {"writes_per_s": 2, "queries_per_s": 5, "names": ["www.example.test."]},
                         "expect": [{"check": "invariants"}, {"check": "regime", "node": "$leader", "between": [1000, 2000], "is": "expired"}]})
        report = run_scenario_ray(scenario)
        self.assertFalse(report.passed)
        self.assertEqual([r.check.split()[0] for r in report.failures()], ["regime"])
        self.assertEqual(report.violations, [])  # the group itself was healthy


if __name__ == "__main__":
    unittest.main()
