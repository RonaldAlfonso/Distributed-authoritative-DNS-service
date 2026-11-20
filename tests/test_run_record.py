"""The evidence of a run: the sink of node events, the metrics, the run directory and the command line."""
import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path

from p18.adapters.jsonl_sink import JsonlSink
from p18.adapters.run_record import verdict
from p18.adapters.scenario_cli import main, run_many
from p18.adapters.scenario_sim import run_scenario
from p18.core.codec import TYPE_A
from p18.core.node import AdminOutcome
from p18.core.scenario import parse_scenario
from p18.core.scenario_judge import History, Report
from p18.core.scenario_metrics import answer_class, metrics

SCENARIOS = Path(__file__).resolve().parent.parent / "docs" / "testing" / "scenarios"


def scenario(name):
    return parse_scenario(json.loads((SCENARIOS / name).read_text()))[0]


class SinkTest(unittest.TestCase):
    def test_events_go_to_a_file_one_per_line_with_the_time(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "events.jsonl")
            sink = JsonlSink(path, clock=lambda: 12.5)
            sink.log({"event": "role", "node": "n0", "role": "leader"})
            sink.log({"event": "stop", "node": "n0", "reason": "x"})
            sink.close()
            lines = [json.loads(line) for line in Path(path).read_text().splitlines()]
        self.assertEqual([(l["event"], l["t"]) for l in lines], [("role", 12.5), ("stop", 12.5)])

    def test_without_a_path_events_stay_in_memory(self):
        sink = JsonlSink(None, clock=lambda: 1.0)
        sink.log({"event": "role", "node": "n1"})
        self.assertEqual(sink.records, [{"t": 1.0, "event": "role", "node": "n1"}])

    def test_metrics_are_counted_not_written(self):
        sink = JsonlSink(None)
        for _ in range(3):
            sink.metric("entry_applied", 1, {"node": "n0"})
        self.assertEqual((sink.totals["entry_applied"], sink.records), (3, []))

    def test_a_sink_never_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            sink = JsonlSink(os.path.join(tmp, "e.jsonl"))
            sink.close()
            sink.log({"event": "after close", "node": "n0"})  # the file is closed: counted, not raised
            sink.log({"event": "odd", "node": object()})
            sink.close()
        self.assertGreaterEqual(sink.write_errors, 1)
        memory = JsonlSink(None)
        memory.log({"event": "odd", "value": {1, 2}})  # not JSON, but kept as it is in memory
        self.assertEqual(len(memory.records), 1)


def history(**fields):
    base = dict(name="h", end=1000, stale_window_ms=5000, zone="example.test.", nodes=("n0", "n1"), aliases={"$leader": "n0"})
    base.update(fields)
    return History(**base)


def answer(node, t, regime, rcode=0, aa=True):
    return {"t": t, "node": node, "name": "www.example.test.", "qtype": TYPE_A, "regime": regime, "rcode": rcode, "aa": aa, "ede": None, "answers": (), "serial": None}


def sample(t, **nodes):
    row = {"t": t, "nodes": {}}
    for node, (regime, role, term, commit, applied) in nodes.items():
        row["nodes"][node] = {"regime": regime, "role": role, "term": term, "commit": commit, "applied": applied, "digests": ()}
    row["leaders"] = [n for n, v in row["nodes"].items() if v["role"] == "leader"]
    return row


class MetricsTest(unittest.TestCase):
    def test_answers_are_classed_by_what_the_client_got(self):
        self.assertEqual(
            [answer_class(answer("n0", 0, "fresh")), answer_class(answer("n0", 0, "stale")), answer_class(answer("n0", 0, "fresh", 3)),
             answer_class(answer("n0", 0, "expired", 2, False)), answer_class(answer("n0", 0, "fresh", 5, False)), answer_class(answer("n0", 0, "fresh", 1, False))],
            ["authoritative", "stale", "authoritative", "servfail", "refused", "other"])

    def test_the_numbers_of_a_small_history(self):
        h = history(
            queries=[answer("n0", 10, "fresh"), answer("n1", 20, "stale"), answer("n1", 30, "expired", 2, False)],
            samples=[sample(0, n0=("fresh", "leader", 1, 5, 5), n1=("fresh", "follower", 1, 5, 4)),
                     sample(100, n0=("fresh", "leader", 1, 6, 6), n1=("down", None, None, None, None)),
                     sample(200, n0=("stale", "follower", 1, 6, 6), n1=("fresh", "leader", 2, 6, 6))],
            faults=[{"t": 100, "do": "restart", "node": "n1"}],
            writes={"a": [(5, "n0", AdminOutcome("accepted", "applied", 1, 1))], "b": [], "c": [(6, "n0", AdminOutcome("refused", "not_leader"))]})
        m = metrics(h)
        self.assertEqual(m["answers_total"], {"authoritative": 1, "stale": 1, "servfail": 1})
        self.assertEqual(m["aa_share_by_regime"], {"expired": 0.0, "fresh": 1.0, "stale": 1.0})
        self.assertEqual([(l["term"], l["node"]) for l in m["leaders_seen"]], [(1, "n0"), (2, "n1")])
        self.assertEqual(m["ms_without_a_fresh_leader"], 0)
        self.assertEqual(m["max_commit_minus_applied_by_node"]["n1"], 1)
        self.assertEqual(m["recoveries"], [{"node": "n1", "restart_at": 100, "fresh_after_ms": 100}])
        self.assertEqual(m["requests_by_final_status"], {"accepted": 1, "unanswered": 1, "refused": 1})

    def test_time_without_a_fresh_leader_is_counted(self):
        h = history(samples=[sample(0, n0=("fresh", "leader", 1, 1, 1)), sample(100, n0=("stale", "leader", 1, 1, 1)), sample(200, n0=("stale", "follower", 1, 1, 1)),
                             sample(300, n0=("fresh", "leader", 2, 1, 1))])
        self.assertEqual(metrics(h)["ms_without_a_fresh_leader"], 200)


class RunDirectoryTest(unittest.TestCase):
    def test_a_run_leaves_its_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = os.path.join(tmp, "run")
            sc = scenario("sc-01-follower-restart.json")
            report = run_scenario(sc, run_dir)
            self.assertTrue(report.passed, str(report))
            self.assertEqual(sorted(os.listdir(run_dir)), ["events-n0.jsonl", "events-n1.jsonl", "events-n2.jsonl", "faults.jsonl", "history.jsonl", "metrics.json", "scenario.json", "verdict.json"])
            result = json.loads(Path(run_dir, "verdict.json").read_text())
            self.assertTrue(result["passed"])
            self.assertEqual(set(result["invariants"].values()), {"pass"})
            self.assertEqual(len(result["invariants"]), 8)
            self.assertEqual(result["conditions"]["level"], 2)
            self.assertIn("python", result["conditions"])
            self.assertEqual(len(result["checks"]), len(sc.expect))
            self.assertEqual(len(Path(run_dir, "faults.jsonl").read_text().splitlines()), 3)
            kinds = {json.loads(l)["kind"] for l in Path(run_dir, "history.jsonl").read_text().splitlines()}
            self.assertEqual(kinds, {"q", "w", "s"})
            self.assertEqual(parse_scenario(json.loads(Path(run_dir, "scenario.json").read_text()))[0], sc)  # the scenario as it ran can be run again
            events = [json.loads(l) for l in Path(run_dir, "events-n0.jsonl").read_text().splitlines()]
            self.assertTrue(events and all({"t", "event", "node"} <= set(e) for e in events))
            metrics_file = json.loads(Path(run_dir, "metrics.json").read_text())
            self.assertEqual(len(metrics_file["recoveries"]), 1)

    def test_a_failing_run_says_which_check_failed(self):
        bad = parse_scenario({"name": "bad", "nodes": 3, "seed": 1, "end": 2000, "setup": [{"at": 0, "do": "create_zone", "zone": "example.test."}],
                              "load": {"writes_per_s": 1, "queries_per_s": 5, "names": ["www.example.test."]},
                              "expect": [{"check": "regime", "node": "n0", "between": [500, 1500], "is": "expired"}]})[0]
        with tempfile.TemporaryDirectory() as tmp:
            report = run_scenario(bad, os.path.join(tmp, "r"))
            result = json.loads(Path(tmp, "r", "verdict.json").read_text())
        self.assertFalse(report.passed)
        self.assertFalse(result["passed"])
        self.assertEqual([c["ok"] for c in result["checks"]], [False])

    def test_a_broken_invariant_is_named(self):
        report = Report("x", violations=["INV-5 t=1 n0 answered wrongly", "INV-5 t=2 n1 too", "INV-8 t=3 n2 went back"])
        result = verdict(history(), report, 2)
        self.assertEqual({k: v for k, v in result["invariants"].items() if v == "fail"}, {"INV-5": "fail", "INV-8": "fail"})
        self.assertFalse(result["passed"])


class CommandLineTest(unittest.TestCase):
    def test_repeat_on_the_simulator_changes_the_seed(self):
        with tempfile.TemporaryDirectory() as tmp:
            results = run_many(scenario("sc-02-leader-crash.json"), 2, 3, tmp, "sc-02")
            self.assertEqual([ok for ok, _, _ in results], [True, True, True])
            seeds = [json.loads(Path(d, "scenario.json").read_text())["seed"] for _, d, _ in results]
            self.assertEqual(seeds, [2, 3, 4])
            self.assertEqual(len(set(d for _, d, _ in results)), 3)

    def test_main_passes_fails_and_refuses_bad_files(self):
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            good = str(SCENARIOS / "sc-04-concurrent-writers.json")
            self.assertEqual(main(["--runs", tmp, good]), 0)
            bad = os.path.join(tmp, "bad.json")
            Path(bad).write_text(json.dumps({"name": "bad", "nodes": 3, "seed": 1, "end": 2000, "setup": [{"at": 0, "do": "create_zone", "zone": "example.test."}],
                                             "expect": [{"check": "regime", "node": "n0", "between": [500, 1500], "is": "expired"}]}))
            self.assertEqual(main(["--runs", tmp, bad]), 1)
            Path(os.path.join(tmp, "invalid.json")).write_text("{}")
            self.assertEqual(main(["--runs", tmp, os.path.join(tmp, "invalid.json")]), 2)
            self.assertEqual(main(["--runs", tmp, os.path.join(tmp, "missing.json")]), 2)
        self.assertIn("PASS SC-04", out.getvalue())
        self.assertIn("FAIL bad", out.getvalue())
        self.assertIn("evidence:", out.getvalue())


if __name__ == "__main__":
    unittest.main()
