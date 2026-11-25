"""The scenario runner at level 3 on the processes of the service: the scenario files of docs/testing/scenarios on real ``server`` processes on this
machine, judged by the same code as on the simulator. The standard library only: no Ray, no Docker.

    PYTHONPATH=src python3 -m unittest tests.test_scenarios_live

By default it runs a few scenarios that between them use every part of the harness (about 3 minutes): a restart, a leader crash, a race, a damaged
disk that refuses to start, a corrupted record and a failing disk. ``P18_LEVEL3=all`` runs every scenario that runs at level 3 (about 12 minutes).
"""
import json
import os
import tempfile
import unittest
from pathlib import Path

from p18.adapters.scenario_process import run_scenario_process
from p18.core.scenario import parse_scenario

SCENARIOS = Path(__file__).resolve().parent.parent / "docs" / "testing" / "scenarios"
QUICK = ("sc-01-follower-restart", "sc-02-leader-crash", "sc-04-concurrent-writers", "sc-09b-flip-byte", "sc-10-divergent-zone", "sc-13a-failing-disk")


def load(name):
    scenario, error = parse_scenario(json.loads((SCENARIOS / (name + ".json")).read_text()) if isinstance(name, str) else name)
    assert error is None, error
    return scenario


def run_once_more_if_it_fails(scenario):
    """A scenario on real processes in real time can miss a window when the machine is busy (a start that takes a second longer on a shared runner).
    It is run once more before it counts as a failure, and the first report is printed so that nothing is hidden. The acceptance of a scenario
    (``scenario_cli --repeat 5``) is stricter: every run must pass."""
    report = run_scenario_process(scenario)
    if not report.passed:
        print("\nthe first run of %s failed; running it once more:\n%s" % (scenario.name, report))
        report = run_scenario_process(scenario)
    return report


def names():
    if os.environ.get("P18_LEVEL3") == "all":
        return [name for name in sorted(p.stem for p in SCENARIOS.glob("*.json")) if 3 in load(name).levels]
    return list(QUICK)


class ScenariosOnProcesses(unittest.TestCase):
    def test_each_scenario_passes(self):
        for name in names():
            with self.subTest(name):
                report = run_once_more_if_it_fails(load(name))
                self.assertTrue(report.passed, str(report))

    def test_a_run_leaves_its_files_and_the_nodes_their_events(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = os.path.join(tmp, "run")
            report = run_scenario_process(load("sc-01-follower-restart"), run_dir)  # what is tested here is the files, not whether this run met its windows
            files = sorted(os.listdir(run_dir))
            self.assertEqual([f for f in files if not f.startswith("events-")], ["faults.jsonl", "history.jsonl", "metrics.json", "scenario.json", "verdict.json"])
            self.assertEqual([f for f in files if f.startswith("events-")], ["events-n0.jsonl", "events-n1.jsonl", "events-n2.jsonl"])
            result = json.loads(Path(run_dir, "verdict.json").read_text())
            self.assertEqual((result["passed"], result["conditions"]["level"], result["conditions"]["backend"]), (report.passed, 3, "ProcessCluster"))
            self.assertIsNone(result["conditions"]["ray"])
            roles = [json.loads(line) for f in files if f.startswith("events-") for line in Path(run_dir, f).read_text().splitlines()]
            self.assertTrue(any(e["event"] == "role" and e["role"] == "leader" for e in roles))
            self.assertEqual(len(json.loads(Path(run_dir, "metrics.json").read_text())["recoveries"]), 1)

    def test_a_wrong_expectation_fails_and_says_why(self):
        scenario = load({"name": "wrong", "nodes": 3, "seed": 1, "end": 2500, "params": {"stale_window_ms": 5000},
                         "setup": [{"at": 0, "do": "create_zone", "zone": "example.test."}],
                         "load": {"writes_per_s": 2, "queries_per_s": 5, "names": ["www.example.test."]},
                         "expect": [{"check": "invariants"}, {"check": "regime", "node": "$leader", "between": [1000, 2000], "is": "expired"}]})
        report = run_scenario_process(scenario)
        self.assertFalse(report.passed)
        self.assertEqual([r.check.split()[0] for r in report.failures()], ["regime"])
        self.assertEqual(report.violations, [])  # the group itself was healthy

    def test_a_scenario_that_runs_only_on_the_simulator_is_not_run_here(self):
        report = run_scenario_process(load("sc-07c-crash-after-commit"))
        self.assertFalse(report.passed)
        self.assertEqual([r.check for r in report.results], ["levels"])


if __name__ == "__main__":
    unittest.main()
