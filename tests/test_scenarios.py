"""The scenario runner at level 2 (docs/testing/test-plan.md section 5): every scenario file passes, a run repeats exactly, and
the judge has teeth: when a recorded answer or reply is wrong, the invariant that covers it says so."""
import copy
import json
import unittest
from pathlib import Path

from p18.adapters import scenario_sim
from p18.adapters.scenario_checks import invariants
from p18.adapters.scenario_sim import _Run, run_scenario
from p18.core.codec import A, TYPE_A, TYPE_SOA
from p18.core.scenario import parse_scenario
from p18.core.resolver import TYPE_ANY

SCENARIOS = Path(__file__).resolve().parent.parent / "docs" / "testing" / "scenarios"


def load(name):
    scenario, error = parse_scenario(json.loads((SCENARIOS / name).read_text()))
    assert error is None, error
    return scenario


def small(**changes):
    """A short scenario to sabotage: three nodes, one zone, light load."""
    obj = {"name": "small", "nodes": 3, "seed": 1, "end": 4000, "params": {"stale_window_ms": 5000},
           "setup": [{"at": 0, "do": "create_zone", "zone": "example.test."}],
           "load": {"writes_per_s": 2, "queries_per_s": 10, "names": ["www.example.test."], "pairs": True},
           "expect": [{"check": "invariants"}]}
    obj.update(changes)
    scenario, error = parse_scenario(obj)
    assert error is None, error
    return scenario


def finished(scenario):
    run = _Run(scenario)
    assert run.start() is None
    return run


class EveryFile(unittest.TestCase):
    def test_there_are_scenarios(self):
        self.assertGreaterEqual(len(list(SCENARIOS.glob("*.json"))), 11)

    def test_each_scenario_passes(self):
        for path in sorted(SCENARIOS.glob("*.json")):
            with self.subTest(path.name):
                report = run_scenario(load(path.name))
                self.assertTrue(report.passed, str(report))

    def test_a_run_repeats_exactly(self):
        first, second = run_scenario(load("sc-05a-minority-with-old-leader.json")), run_scenario(load("sc-05a-minority-with-old-leader.json"))
        self.assertEqual(str(first), str(second))
        self.assertEqual(first.stats, second.stats)

    def test_other_seeds_still_hold(self):
        base = json.loads((SCENARIOS / "sc-02-leader-crash.json").read_text())
        for seed in range(20, 26):
            with self.subTest(seed=seed):
                scenario, _ = parse_scenario({**base, "seed": seed})
                report = run_scenario(scenario)
                self.assertTrue(report.passed, str(report))


class TheChecksCanFail(unittest.TestCase):
    def run_with(self, *expect, faults=()):
        return run_scenario(small(expect=list(expect), faults=list(faults)))

    def test_a_regime_that_was_not_there(self):
        report = self.run_with({"check": "regime", "node": "n0", "between": [1000, 2000], "is": "stale"})
        self.assertFalse(report.passed)
        self.assertIn("was fresh", report.failures()[0].detail)

    def test_an_answer_that_was_different(self):
        report = self.run_with({"check": "answers", "node": "$leader", "from": 1000, "to": 3000, "rcode": "SERVFAIL"})
        self.assertFalse(report.passed)

    def test_an_answer_that_did_not_come(self):
        report = self.run_with({"check": "answers", "node": "$follower", "from": 1000, "to": 3000, "min": 1000})
        self.assertFalse(report.passed)

    def test_no_leader_among_the_dead(self):
        report = self.run_with({"check": "leader_elected", "among": ["$follower"], "within_ms": 500}, faults=[{"at": 100, "do": "kill", "node": "$follower"}])
        self.assertFalse(report.passed)

    def test_a_leader_that_never_steps_down(self):
        report = self.run_with({"check": "stepped_down", "node": "$leader", "within_ms": 1000, "after": 500})
        self.assertFalse(report.passed)

    def test_a_group_that_is_not_whole(self):
        report = self.run_with({"check": "converged", "within_ms": 1000, "after": 500}, faults=[{"at": 100, "do": "kill", "node": "$follower"}])
        self.assertFalse(report.passed)

    def test_a_reference_to_a_fault_that_did_not_run(self):
        report = self.run_with({"check": "converged", "within_ms": 1000, "after": "heal"})
        self.assertFalse(report.passed)
        self.assertIn("did not run", report.failures()[0].detail)

    def test_an_outcome_that_is_not_the_one_expected(self):
        report = self.run_with({"check": "outcome", "id": "load-1", "status": "rejected"})
        self.assertFalse(report.passed)

    def test_an_operation_that_was_never_sent(self):
        report = self.run_with({"check": "outcome", "id": "nobody"})
        self.assertFalse(report.passed)

    def test_too_few_accepted_changes(self):
        report = self.run_with({"check": "accepted_at_least", "count": 1000})
        self.assertFalse(report.passed)


class TheInvariantsHaveTeeth(unittest.TestCase):
    """Change what was recorded, as a faulty node would have produced it, and ask the judge."""

    @classmethod
    def setUpClass(cls):
        cls.template = finished(small())

    def run_after(self, change):
        run = copy.copy(self.template)
        run.queries = [dict(q) for q in self.template.queries]
        run.attempts = list(self.template.attempts)
        change(run)
        return invariants(run)

    def first(self, run, **match):
        return next(q for q in run.queries if all(q[k] == v for k, v in match.items()))

    def test_a_clean_run_has_no_violations(self):
        self.assertEqual(invariants(self.template), {})

    def test_an_expired_node_that_answers_with_data(self):
        def change(run):
            q = self.first(run, qtype=TYPE_A, rcode=0)
            q["regime"] = "expired"
        self.assertIn("INV-5", self.run_after(change))

    def test_a_starting_node_that_claims_authority(self):
        def change(run):
            q = self.first(run, qtype=TYPE_A)
            q.update(regime="starting", rcode=2, aa=True, ede=14)
        self.assertIn("INV-5", self.run_after(change))

    def test_servfail_from_a_node_that_proves_its_data(self):
        def change(run):
            q = self.first(run, qtype=TYPE_A, regime="fresh")
            q.update(rcode=2, aa=False, ede=24, divergent=False)
        self.assertIn("INV-5", self.run_after(change))

    def test_a_negative_answer_without_authority(self):
        def change(run):
            self.first(run, qtype=TYPE_A, regime="fresh").update(rcode=3, aa=False)
        self.assertIn("INV-5", self.run_after(change))

    def test_an_old_serial_from_a_fresh_node(self):
        def change(run):
            late = [q for q in run.queries if q["serial"] is not None and q["regime"] == "fresh" and q["t"] > 3000]
            late[-1]["serial"] = 1
        self.assertIn("INV-6", self.run_after(change))

    def test_a_serial_that_goes_back(self):
        def change(run):
            same = [q for q in run.queries if q["serial"] is not None and q["node"] == "n0"]
            same[-1]["serial"] = same[0]["serial"] - 1
        self.assertIn("INV-8", self.run_after(change))

    def test_half_of_a_change(self):
        def change(run):
            q = next(q for q in run.queries if q["qtype"] == TYPE_ANY and q["name"].startswith("pair.") and q["rcode"] == 0 and q["answers"])
            q["answers"] = tuple(r for r in q["answers"] if r.rtype == TYPE_A)
        self.assertIn("INV-4", self.run_after(change))

    def test_two_halves_of_different_changes(self):
        def change(run):
            q = next(q for q in run.queries if q["qtype"] == TYPE_ANY and q["name"].startswith("pair.") and q["rcode"] == 0 and len(q["answers"]) >= 2)
            from dataclasses import replace
            records = list(q["answers"])
            i = next(i for i, r in enumerate(records) if r.rtype == TYPE_A)
            records[i] = replace(records[i], rdata=A(bytes([10, 2, 200, 200])))
            q["answers"] = tuple(records)
        self.assertIn("INV-4", self.run_after(change))

    def test_an_accepted_change_that_is_not_in_the_log(self):
        def change(run):
            from p18.core.node import AdminOutcome
            attempt = dict(self.template.attempts[0])
            run.sim.replies[attempt["req"]] = [(1.0, "n0", AdminOutcome("accepted", "applied", 9, 10_000))]
        saved = dict(self.template.sim.replies)
        try:
            self.assertIn("INV-1", self.run_after(change))
        finally:
            self.template.sim.replies.clear()
            self.template.sim.replies.update(saved)

    def test_what_the_simulator_saw(self):
        for text, inv in (("exactly once: operation x ran twice", "INV-2"), ("state machine safety: n1 differs", "INV-3"),
                          ("election safety: two leaders", "INV-7"), ("lease: n2 is fresh but behind", "INV-6")):
            with self.subTest(inv):
                def change(run, text=text):
                    run.sim.violations.append("t=1 seed=1: " + text)
                saved = list(self.template.sim.violations)
                try:
                    self.assertIn(inv, self.run_after(change))
                finally:
                    self.template.sim.violations[:] = saved


if __name__ == "__main__":
    unittest.main()
