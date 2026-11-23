"""The measures of the experiments (core/scenario_metrics) on histories made by hand, and the experiments of TS-01 8.2 on the simulator."""
import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path

from p18.adapters import experiments
from p18.core.codec import TYPE_A, TYPE_SOA
from p18.core.node import AdminOutcome
from p18.core.scenario import parse_scenario
from p18.core.scenario_judge import History
from p18.core.scenario_metrics import leaderless_gaps, leaderless_ms, percentiles, stale_ages, visible_delays

ZONE = "example.test."


def history(**fields):
    base = dict(name="h", end=5000, stale_window_ms=5000, zone=ZONE, nodes=("n0", "n1", "n2"), aliases={"$leader": "n0"})
    base.update(fields)
    return History(**base)


def soa(node, t, serial, regime="fresh"):
    return {"t": t, "node": node, "name": ZONE, "qtype": TYPE_SOA, "regime": regime, "rcode": 0, "aa": True, "ede": None, "answers": (), "serial": serial}


def row(t, **nodes):
    return {"t": t, "nodes": {n: dict({"regime": "fresh", "role": "follower", "term": 1, "commit": 0, "applied": 0, "digests": ()}, **v) for n, v in nodes.items()},
            "leaders": [n for n, v in nodes.items() if v.get("role") == "leader"]}


class PercentilesTest(unittest.TestCase):
    def test_nearest_rank(self):
        values = list(range(1, 101))
        self.assertEqual(percentiles(values), {50: 50, 95: 95, 99: 99, 100: 100})
        self.assertEqual(percentiles([7]), {50: 7, 95: 7, 99: 7, 100: 7})
        self.assertEqual(percentiles([3, 1, 2], (50, 100)), {50: 2, 100: 3})
        self.assertEqual(percentiles([]), {})


class MeasuresTest(unittest.TestCase):
    def test_the_time_from_accepted_to_visible_on_each_node(self):
        accepted = AdminOutcome("accepted", "applied", 5, 5)
        h = history(writes={"w": [(1000, "n0", accepted), (1500, "n0", AdminOutcome("accepted", "applied", 5, 5, duplicate=True))], "r": [(1100, "n0", AdminOutcome("refused", "not_leader"))]},
                    queries=[soa("n0", 1000, 5), soa("n1", 900, 5), soa("n1", 1020, 4), soa("n2", 1030, 4), soa("n2", 1200, 5, "stale"), soa("n2", 1300, 5, "expired")])
        got = {(d["id"], d["node"]): d["delay_ms"] for d in visible_delays(h)}
        self.assertEqual(got, {("w", "n0"): 0.0, ("w", "n1"): 0.0, ("w", "n2"): 200})  # n1 already had it; an expired answer shows nothing; the repeat and the refusal are not changes

    def test_a_change_accepted_at_the_end_of_the_run_is_left_out(self):
        h = history(end=5000, writes={"early": [(1000, "n0", AdminOutcome("accepted", "applied", 5, 5))], "late": [(4500, "n0", AdminOutcome("accepted", "applied", 6, 6))]},
                    queries=[soa("n0", 1100, 5)])
        self.assertEqual({d["id"] for d in visible_delays(h)}, {"early"})  # the run stopped before anyone could be asked about "late"
        self.assertEqual({d["id"] for d in visible_delays(h, margin_ms=0)}, {"early", "late"})

    def test_a_node_that_never_shows_the_change_has_no_delay(self):
        h = history(writes={"w": [(1000, "n0", AdminOutcome("accepted", "applied", 5, 5))]}, queries=[soa("n0", 1100, 5), soa("n1", 1100, 3)])
        got = {d["node"]: d["delay_ms"] for d in visible_delays(h)}
        self.assertEqual((got["n0"], got["n1"], got["n2"]), (100, None, None))

    def test_the_time_without_a_leader_after_every_kill(self):
        samples = [row(0, n0=dict(role="leader"), n1={}, n2={}), row(1000, n0=dict(regime="down", role=None), n1=dict(role="leader"), n2={}),
                   row(4000, n0=dict(role="follower"), n1=dict(role="leader"), n2={}), row(5000, n0=dict(role="follower"), n1=dict(regime="down", role=None), n2=dict(role="leader"))]
        faults = [{"t": 100, "do": "kill", "node": "n0"}, {"t": 4500, "do": "kill", "node": "n1"}, {"t": 4600, "do": "kill", "node": "n2", "skipped": "no node"}, {"t": 4700, "do": "kill", "node": "n1"}]
        self.assertEqual(leaderless_gaps(history(samples=samples, faults=faults[:2])), [900, 500])
        self.assertEqual(leaderless_gaps(history(samples=samples, faults=faults)), [900, 500, 300])  # a kill that did not happen is not counted; one with no leader in the end is None
        self.assertEqual(leaderless_gaps(history(samples=samples[:1], faults=faults[:1])), [None])

    def test_the_time_without_a_leader_after_a_kill(self):
        samples = [row(0, n0=dict(role="leader"), n1={}, n2={}), row(100, n0=dict(regime="down", role=None), n1={}, n2={}),
                   row(1100, n0=dict(regime="down", role=None), n1=dict(role="leader", regime="stale"), n2={}),
                   row(1300, n0=dict(regime="down", role=None), n1=dict(role="leader"), n2={})]
        h = history(samples=samples, faults=[{"t": 100, "do": "kill", "node": "$leader"}])
        self.assertEqual(leaderless_ms(h), 1200)  # a leader that is not Fresh yet does not count
        self.assertIsNone(leaderless_ms(history(samples=samples)))  # no kill in the run
        self.assertIsNone(leaderless_ms(history(samples=samples[:3], faults=[{"t": 100, "do": "kill", "node": "$leader"}])))

    def test_the_age_of_the_data_in_a_stale_answer(self):
        def digest(version):
            return ((ZONE, version, "h"),)

        samples = [row(0, n0=dict(commit=3, applied=3, digests=digest(3))), row(200, n0=dict(commit=5, applied=5, digests=digest(5))), row(400, n0=dict(commit=5, applied=5, digests=digest(5)))]
        h = history(samples=samples, queries=[soa("n1", 500, 3, "stale"), soa("n1", 600, 5, "stale"), soa("n1", 650, 3, "fresh"), soa("n1", 700, 3, "stale")])
        self.assertEqual(stale_ages(h), [300, 0.0, 500])  # version 5 was committed at 200; a node still on 3 serves data that is that old; the newest is never old


class BuildersTest(unittest.TestCase):
    def test_every_scenario_the_experiments_build_is_valid(self):
        objs = [experiments.exp1_scenario(n, mode, 30, 1) for n in (3, 5) for mode in ("idle", "burst")] + [experiments.exp4_scenario(n, 1) for n in (3, 5)]
        objs += [experiments.exp2_scenario(stem, 1) for stem in experiments.MAJORITY] + [experiments.exp5_scenario(s, 1) for s in list(experiments.MAJORITY)[1:]]
        for obj in objs:
            with self.subTest(obj["name"]):
                self.assertIsNone(parse_scenario(obj)[1])

    def test_a_burst_is_twenty_writes_at_one_time(self):
        faults = experiments.exp1_scenario(3, "burst", 30, 1)["faults"]
        self.assertEqual((len(faults), len({f["at"] for f in faults}), len({f["id"] for f in faults})), (20, 1, 20))
        self.assertEqual(experiments.exp1_scenario(3, "idle", 30, 1)["faults"], [])


class RunTest(unittest.TestCase):
    def run_main(self, *argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = experiments.main(list(argv))
        return status, out.getvalue()

    def test_exp4_measures_the_time_without_a_leader_and_writes_the_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            results = os.path.join(tmp, "results.md")
            status, out = self.run_main("exp4", "--runs", "2", "--kills", "2", "--nodes", "3", "--out", os.path.join(tmp, "r"), "--append", results)
            result = json.loads(Path(tmp, "r", "result.json").read_text())
            row = result["rows"][0]
            self.assertEqual((row["kills"], row["never_a_leader"], row["problems"]), (4, 0, []))  # four kills of whoever led, each followed by a new leader
            self.assertTrue(500 < row["leaderless_ms"]["50"] < 3200)
            self.assertIn("| 3 | 2 | 4 | 0 |", out)
            text = Path(results).read_text()
            self.assertIn("### EXP-4 on the simulator", text)
            self.run_main("exp4", "--runs", "1", "--nodes", "3", "--append", results)
            self.assertEqual(Path(results).read_text().count("### EXP-4"), 2)  # a rerun adds a section: results are never replaced

    def test_exp1_sees_every_change_on_every_node(self):
        result = experiments.exp1(2, 1, nodes=(3,), duration_s=12, progress=lambda *_: None)
        idle, burst = result["rows"]
        self.assertEqual((idle["never_visible"], burst["never_visible"]), (0, 0))
        self.assertEqual(burst["samples"], 20 * 3)
        self.assertTrue(idle["pass"] and burst["pass"], result)

    def test_exp2_and_exp5_read_the_failure_scenarios(self):
        quiet = lambda *_: None
        two = experiments.exp2(2, 1, progress=quiet)
        self.assertEqual([r["scenario"] for r in two["rows"]], list(experiments.MAJORITY))
        self.assertTrue(all(r["pass"] for r in two["rows"]), two)
        five = experiments.exp5(2, 1, progress=quiet)
        self.assertTrue(all(r["pass"] and r["stale_answers"] > 0 for r in five["rows"]), five)
        self.assertTrue(all(r["age_ms"][100] <= r["limit_ms"] for r in five["rows"]))


if __name__ == "__main__":
    unittest.main()
