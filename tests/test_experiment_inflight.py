"""The initial experiment of Phase 1 (``adapters/experiment_inflight.py``).

The reading of the file of effects, the summary and the table run everywhere. One trial against a real actor needs Ray and is skipped without it. That
test checks that the experiment produces a complete record and not what Ray does: the predictions of ``docs/architecture/initial-experiment.md`` are
judged on the numbers of a full run, not by a test.

    PYTHONPATH=src ~/.venvs/p18-ray/bin/python -m unittest tests.test_experiment_inflight
"""
import importlib.util
import os
import tempfile
import unittest

from p18.adapters import experiment_inflight as exp

HAS_RAY = importlib.util.find_spec("ray") is not None


def call(op, kind, outcome, after_kill, lines, sent=0.0):
    return {"op": op, "kind": kind, "sent": sent, "outcome": outcome, "after_kill": after_kill, "lines": lines}


def fake_trial(method="ray_kill", retries=0, duplicate=False):
    calls = [call("control-0", "control", "value", -0.4, [11]),
             call("before-0", "before", "ActorDiedError" if retries == 0 else "value", 0.2 if retries == 0 else 2.0, [] if retries == 0 else [22]),
             call("after-0", "after", "ActorDiedError" if retries == 0 else "value", 0.2 if retries == 0 else 3.5, [11] if retries == 0 else [11, 22]),
             call("probe-1", "probe", "ActorUnavailableError", 0.3, [], sent=0.2),
             call("probe-2", "probe", "value", 1.4, [22], sent=1.0)]
    return {"method": method, "retries": retries, "trial": 0, "pid_before": 11, "pids_after": [22], "killed_at": 0.5, "calls": calls, "first_success_after_kill": 1.4,
            "forget": {"sent": 5, "raised": 0, "effects": 0, "pids": []}}


class EffectsFile(unittest.TestCase):
    def test_reads_one_line_per_write_and_keeps_every_pid(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "effects.log")
            with open(path, "w", encoding="utf-8") as out:
                out.write("a\t1\nb\t1\na\t2\n")
            self.assertEqual(exp.read_effects(path), {"a": [1, 2], "b": [1]})

    def test_a_missing_file_is_no_effects(self):
        self.assertEqual(exp.read_effects("/nonexistent/effects.log"), {})


class Summary(unittest.TestCase):
    def test_counts_outcomes_lines_and_two_pids_by_kind(self):
        rows = exp.summarize([fake_trial(retries=0), fake_trial(retries=-1)])
        self.assertEqual([(r["method"], r["retries"]) for r in rows], [("ray_kill", 0), ("ray_kill", -1)])
        zero, minus = rows
        self.assertEqual(zero["after"]["outcomes"], {"ActorDiedError": 1})
        self.assertEqual(zero["after"]["lines"], {1: 1})
        self.assertEqual(zero["after"]["two_pids"], 0)
        self.assertEqual(minus["after"]["outcomes"], {"value": 1})
        self.assertEqual(minus["after"]["lines"], {2: 1})
        self.assertEqual(minus["after"]["two_pids"], 1)
        self.assertEqual(zero["probes"], {"ActorUnavailableError": 1, "value": 1})
        self.assertEqual(zero["first_success"], [1.4])
        self.assertEqual(zero["new_pid"], 1)

    def test_a_combination_with_no_trial_has_no_row(self):
        self.assertEqual([(r["method"], r["retries"]) for r in exp.summarize([fake_trial("sigkill", 0)])], [("sigkill", 0)])

    def test_the_table_has_a_row_for_each_kind_and_each_combination(self):
        rows = exp.summarize([fake_trial(retries=0), fake_trial(retries=-1)])
        text = exp.markdown(rows, {"commit": "abcdef0123456", "python": "3", "ray": "2", "platform": "x", "load_average": [1.0, 2.0, 3.0]})
        lines = text.splitlines()
        self.assertEqual(sum(1 for line in lines if line.startswith("| ray_kill")), 3 * 2 + 2)  # 3 kinds for each of the two, then one row each
        self.assertIn("Commit `abcdef0123`", text)
        self.assertIn("ActorDiedError: 1", text)

    def test_stats_of_nothing_is_a_dash(self):
        self.assertEqual(exp._stats([]), "-")
        self.assertEqual(exp._stats([3.0, 1.0, 2.0]), "1.00 / 2.00 / 3.00")


@unittest.skipUnless(HAS_RAY, "needs Ray: ~/.venvs/p18-ray")
class OneTrial(unittest.TestCase):
    def test_a_trial_records_every_call_and_the_effects(self):
        import pathlib

        import ray

        os.environ.setdefault("RAY_TMPDIR", "/tmp/rt")
        os.makedirs(os.environ["RAY_TMPDIR"], exist_ok=True)
        src = str(pathlib.Path(exp.__file__).resolve().parents[2])
        ray.init(num_cpus=4, include_dashboard=False, namespace=exp.NAMESPACE, ignore_reinit_error=True, logging_level="WARNING", _temp_dir=os.environ["RAY_TMPDIR"], runtime_env={"env_vars": {"PYTHONPATH": src}})
        try:
            with tempfile.TemporaryDirectory() as d:
                got = exp.trial(ray, exp.make_actor_class(ray), "ray_kill", 0, 0, d, hold=0.8, observe=4.0)
        finally:
            ray.shutdown()
        kinds = [c["kind"] for c in got["calls"]]
        self.assertEqual(kinds.count("control"), exp.PER_KIND)
        self.assertEqual(kinds.count("before"), exp.PER_KIND)
        self.assertEqual(kinds.count("after"), exp.PER_KIND)
        self.assertTrue(all(c["outcome"] for c in got["calls"]))
        self.assertTrue(all(c["lines"] for c in got["calls"] if c["kind"] == "control"), "a control call finished before the kill and wrote its line")
        self.assertEqual(got["forget"]["sent"], exp.FIRE_AND_FORGET)


if __name__ == "__main__":
    unittest.main()
