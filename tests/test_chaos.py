"""SC-90: random fault sequences made from a seed (adapters/chaos), and the sweep that runs them on the simulator."""
import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from p18.adapters import scenario_cli
from p18.adapters.scenario_sim import run_scenario
from p18.adapters import chaos
from p18.core.scenario import parse_scenario

SEEDS = int(os.environ.get("P18_SEEDS", "12"))


class GeneratorTest(unittest.TestCase):
    def test_every_file_is_a_valid_scenario(self):
        for nodes in (3, 4, 5, 9):
            for seed in range(120):
                scenario, error = parse_scenario(chaos.generate(seed, nodes))
                self.assertIsNone(error, "seed %d nodes %d" % (seed, nodes))

    def test_a_group_of_fewer_than_three_nodes_is_refused_with_a_clear_error(self):
        for nodes in (0, 1, 2, -1):
            with self.subTest(nodes=nodes), self.assertRaises(ValueError) as caught:
                chaos.generate(1, nodes)
            self.assertEqual(str(caught.exception), "chaos needs at least 3 nodes")

    def test_the_same_seed_gives_the_same_file_and_others_differ(self):
        self.assertEqual(chaos.generate(7, 5), chaos.generate(7, 5))
        self.assertNotEqual(chaos.generate(7, 5)["faults"], chaos.generate(8, 5)["faults"])
        self.assertIn("seed 7", chaos.generate(7)["name"])

    def test_the_faults_end_with_everything_put_right(self):
        for seed in range(150):
            obj = chaos.generate(seed, 3 + seed % 3)
            down, paused, drift = set(), set(), {}
            net = {"loss": 0, "duplicate": 0, "delay": None, "blocks": False}
            for f in obj["faults"]:
                node = f.get("node")
                if f["do"] == "kill":
                    self.assertNotIn(node, down | paused, "seed %d" % seed)
                    down.add(node)
                elif f["do"] == "restart":
                    self.assertIn(node, down)
                    down.discard(node)
                elif f["do"] == "pause":
                    paused.add(node)
                elif f["do"] == "resume":
                    self.assertIn(node, paused)
                    paused.discard(node)
                elif f["do"] in ("partition", "isolate"):
                    net["blocks"] = True
                elif f["do"] == "heal":
                    net["blocks"] = False
                elif f["do"] in ("loss", "duplicate"):
                    net[f["do"]] = f["rate"]
                elif f["do"] == "delay":
                    net["delay"] = (f["min"], f["max"])
                elif f["do"] == "drift":
                    drift[node] = f["rate"]
            self.assertEqual((down, paused, net["blocks"], net["loss"], net["duplicate"]), (set(), set(), False, 0, 0), "seed %d" % seed)
            self.assertEqual(net["delay"] in (None, (1, 30)), True)
            self.assertEqual({r for r in drift.values()} <= {1.0}, True, "seed %d" % seed)
            last = max(f["at"] for f in obj["faults"])
            converged = next(c for c in obj["expect"] if c["check"] == "converged")
            self.assertEqual(converged["after"], last)
            self.assertEqual(obj["end"], last + 20000)

    def test_the_faults_are_varied(self):
        used = {f["do"] for seed in range(30) for f in chaos.generate(seed, 5)["faults"]}
        self.assertEqual(used, {"partition", "isolate", "heal", "loss", "duplicate", "delay", "drift", "kill", "restart", "pause", "resume"})


class SweepTest(unittest.TestCase):
    def test_random_faults_break_no_invariant_and_the_group_settles(self):
        for seed in range(SEEDS):
            nodes = (3, 4, 5)[seed % 3]
            with self.subTest(seed=seed, nodes=nodes):
                scenario, error = parse_scenario(chaos.generate(seed, nodes))
                self.assertIsNone(error)
                report = run_scenario(scenario)
                self.assertTrue(report.passed, str(report))


class CommandLineTest(unittest.TestCase):
    def run_main(self, *argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            status = scenario_cli.main(list(argv))
        return status, out.getvalue()

    def test_a_sweep_passes_and_leaves_no_directories(self):
        with tempfile.TemporaryDirectory() as tmp:
            status, out = self.run_main("--chaos", "0-1", "--runs", tmp)
            self.assertEqual(status, 0)
            self.assertEqual(out.count("PASS SC-90"), 2)
            self.assertEqual(os.listdir(tmp), [])
            self.assertEqual(self.run_main("--chaos", "2", "--runs", tmp, "--keep-passing")[0], 0)
            self.assertEqual(len(os.listdir(tmp)), 1)

    def test_a_failing_seed_is_kept_as_a_fixed_scenario(self):
        broken = chaos.generate(3)
        broken["expect"] = [{"check": "regime", "node": "n0", "between": [500, 1000], "is": "expired"}]
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(chaos, "generate", return_value=broken):
            keep = os.path.join(tmp, "kept")
            status, out = self.run_main("--chaos", "3", "--runs", os.path.join(tmp, "runs"), "--keep", keep)
            self.assertEqual(status, 1)
            kept = Path(keep, "sc-90-seed-3-n3.json")
            self.assertTrue(kept.exists())
            self.assertIn("kept as a fixed scenario", out)
            self.assertEqual(parse_scenario(json.loads(kept.read_text()))[0].name, broken["name"])
            self.assertTrue(os.listdir(os.path.join(tmp, "runs")))  # the evidence of a failure stays

    def test_bad_arguments(self):
        for argv in ([], ["--chaos", "x"], ["--chaos", "1", "--nodes", "2"]):
            with self.subTest(argv):
                with self.assertRaises(SystemExit):
                    self.run_main(*argv)


if __name__ == "__main__":
    unittest.main()
