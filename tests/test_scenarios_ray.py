"""The scenario runner at level 3: the scenario files of docs/testing/scenarios on real Ray actors, judged by the same code as on the
simulator. Needs Ray, so run it with the interpreter that has it:

    RAY_TMPDIR=/tmp/rt PYTHONPATH=src ~/.venvs/p18-ray/bin/python -m unittest tests.test_scenarios_ray

By default it runs the quick scenarios (about 3 minutes). ``P18_LEVEL3=all`` runs all of them (about 6 minutes). Without Ray every test is skipped.
"""
import importlib.util
import json
import os
import unittest
from pathlib import Path

from p18.core.scenario import parse_scenario

HAS_RAY = importlib.util.find_spec("ray") is not None
SCENARIOS = Path(__file__).resolve().parent.parent / "docs" / "testing" / "scenarios"
QUICK = ("sc-01-follower-restart", "sc-02-leader-crash", "sc-03-retry-same-id", "sc-04-concurrent-writers", "sc-10-divergent-zone", "sc-11b-paused-leader", "sc-12a-dns-flood", "sc-07a-crash-before-log-flush", "sc-09b-flip-byte")


def names():
    if os.environ.get("P18_LEVEL3") == "all":
        every = sorted(p.stem for p in SCENARIOS.glob("*.json"))
        return [name for name in every if 3 in load(name).levels]  # the points that exist only in the simulator are for level 2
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

    def test_a_run_leaves_its_files_and_the_nodes_their_events(self):
        import tempfile

        from p18.adapters.scenario_ray import run_scenario_ray

        with tempfile.TemporaryDirectory() as tmp:
            run_dir = os.path.join(tmp, "run")
            report = run_scenario_ray(load("sc-01-follower-restart"), run_dir)
            self.assertTrue(report.passed, str(report))
            files = sorted(os.listdir(run_dir))
            self.assertEqual(files, ["events-n0.jsonl", "events-n1.jsonl", "events-n2.jsonl", "faults.jsonl", "history.jsonl", "metrics.json", "scenario.json", "verdict.json"])
            result = json.loads(Path(run_dir, "verdict.json").read_text())
            self.assertEqual((result["passed"], result["conditions"]["level"]), (True, 3))
            self.assertIsNotNone(result["conditions"]["ray"])
            roles = [json.loads(l) for f in files if f.startswith("events-") for l in Path(run_dir, f).read_text().splitlines()]
            self.assertTrue(any(e["event"] == "role" and e["role"] == "leader" for e in roles))
            self.assertEqual(len(json.loads(Path(run_dir, "metrics.json").read_text())["recoveries"]), 1)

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
