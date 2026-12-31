"""The scenario runner at level 2 (docs/testing/test-plan.md section 5): every scenario file passes, a run repeats exactly, and
the judge has teeth: when a recorded answer or reply is wrong, the invariant that covers it says so."""
import copy
import json
import unittest
from pathlib import Path

from p18.adapters.scenario_sim import _Run, _history, _simulator_findings, run_scenario
from dataclasses import replace

from p18.core.codec import A, TYPE_A
from p18.core.node import AdminOutcome
from p18.core.scenario import FAULT_IDS, parse_scenario
from p18.core.scenario_judge import History, invariants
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


class CourseLibraryTest(unittest.TestCase):
    """Every scenario says which scenarios of the course's library (F0 to F21) it exercises, so that results are comparable with other projects, and
    the common minimum campaign of the methodology is covered."""

    def ids_by_file(self):
        return {path.stem: set(load(path.name).fault_ids) for path in sorted(SCENARIOS.glob("sc-*.json"))}

    def test_every_scenario_names_the_ids_it_exercises_except_the_one_the_library_has_no_id_for(self):
        by_file = self.ids_by_file()
        self.assertEqual({name for name, ids in by_file.items() if not ids}, {"sc-10-divergent-zone"}, "a divergent zone is our own scenario: the library has none")

    def test_the_ids_are_ids_of_the_library_and_not_repeated_in_a_file(self):
        for path in sorted(SCENARIOS.glob("sc-*.json")):
            raw = json.loads(path.read_text())["fault_ids"]
            self.assertEqual(len(raw), len(set(raw)), path.name)
            self.assertTrue(set(raw) <= set(FAULT_IDS), path.name)

    def test_the_common_minimum_campaign_of_the_methodology_is_covered(self):
        covered = set().union(*self.ids_by_file().values())
        for needed in ("F0", "F1", "F2", "F3", "F5", "F7", "F8", "F9", "F12", "F15", "F16"):
            self.assertIn(needed, covered, "%s: %s" % (needed, FAULT_IDS[needed]))
        self.assertTrue({"F4"} & covered, "packet loss")
        self.assertTrue({"F6"} & covered, "a symmetric partition")

    def test_what_does_not_apply_to_this_design_is_not_claimed(self):
        covered = set().union(*self.ids_by_file().values())
        for absent in ("F10", "F13", "F14", "F17", "F18", "F19"):  # stale discovery, 2PC, retry amplification, churn, CRDTs: no such mechanism in the design
            self.assertNotIn(absent, covered, absent)

    def test_the_scenarios_added_for_the_library_pass_at_level_2_on_many_seeds(self):
        for name in ("sc-00-baseline.json", "sc-14a-two-followers-crash-at-once.json", "sc-14b-leader-and-a-follower-crash-at-once.json"):
            base = load(name)
            for seed in range(base.seed, base.seed + 6):
                report = run_scenario(replace(base, seed=seed))
                self.assertTrue(report.passed, "%s seed %d: %s" % (name, seed, report))

    def test_two_simultaneous_failures_are_survived_by_five_nodes_and_three_are_not(self):
        base = load("sc-14a-two-followers-crash-at-once.json")
        self.assertEqual(base.nodes, 5)
        self.assertTrue(run_scenario(base).passed)
        third = {"at": 3000, "do": "kill", "node": "$follower3"}
        report = run_scenario(replace(base, faults=tuple(sorted(base.faults + (third,), key=lambda a: a["at"]))))
        self.assertFalse(report.passed, "with three of five down there is no majority: the leader cannot stay fresh, and the scenario must say so")
        self.assertIn("regime", {r.check.split()[0] for r in report.failures()})

    def test_a_scenario_with_three_nodes_does_not_survive_two_failures(self):
        small3 = replace(load("sc-14a-two-followers-crash-at-once.json"), nodes=3)
        faults = tuple(a for a in small3.faults if a["node"] in ("$follower", "$follower2"))
        report = run_scenario(replace(small3, faults=faults, expect=({"check": "regime", "node": "$leader", "between": [4500, 9500], "is": "fresh"},)))
        self.assertFalse(report.passed, "a group of three has one failure to give: that is why the group of the service is five")


class EveryFile(unittest.TestCase):
    def test_there_are_scenarios(self):
        self.assertGreaterEqual(len(list(SCENARIOS.glob("*.json"))), 11)

    def test_each_scenario_passes(self):
        for path in sorted(SCENARIOS.glob("*.json")):
            if 2 not in load(path.name).levels:
                continue  # a flood runs only on Ray
            with self.subTest(path.name):
                report = run_scenario(load(path.name))
                self.assertTrue(report.passed, str(report))

    def test_a_scenario_for_ray_only_does_not_run_on_the_simulator(self):
        report = run_scenario(load("sc-12a-dns-flood.json"))
        self.assertFalse(report.passed)
        self.assertIn("only at level 3", report.results[0].detail)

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
        report = self.run_with({"check": "outcome", "id": "pair-1", "status": "rejected"})
        self.assertFalse(report.passed)

    def test_an_operation_that_was_never_sent(self):
        report = self.run_with({"check": "outcome", "id": "nobody"})
        self.assertFalse(report.passed)

    def test_too_few_accepted_changes(self):
        report = self.run_with({"check": "accepted_at_least", "count": 1000})
        self.assertFalse(report.passed)


class ThePauseScenariosCatchTheLateHeartbeat(unittest.TestCase):
    """SC-11 is the regression test of a rule found by the first chaos run on Ray: a frame is handled with the time it arrived."""

    def test_taking_the_frames_of_a_paused_node_with_the_time_they_are_taken_breaks_inv6(self):
        from unittest import mock

        from p18.adapters.nodesim import NodeSim

        original = NodeSim.__init__

        def old_way(self, *args, **kwargs):
            original(self, *args, **{**kwargs, "arrival_stamps": False})

        for name in ("sc-11a-paused-follower.json", "sc-11b-paused-leader.json"):
            with self.subTest(name):
                self.assertTrue(run_scenario(load(name)).passed)
                with mock.patch.object(NodeSim, "__init__", old_way):
                    report = run_scenario(load(name))
                self.assertFalse(report.passed)
                self.assertTrue(any(v.startswith("INV-6") for v in report.violations), str(report))


class NamesKnownOnlyWhenTheActionRunsTest(unittest.TestCase):
    def scenario(self, faults, **fields):
        obj = {"name": "dynamic", "nodes": 3, "seed": 3, "end": 14000, "params": {"stale_window_ms": 5000},
               "setup": [{"at": 0, "do": "create_zone", "zone": "example.test."}], "load": {"writes_per_s": 2, "queries_per_s": 5, "names": ["www.example.test."]},
               "faults": faults, "expect": [{"check": "invariants"}]}
        obj.update(fields)
        return parse_scenario(obj)[0]

    def test_the_leader_is_killed_again_and_again_and_the_node_that_was_killed_is_the_one_restarted(self):
        faults = []
        for i in range(2):
            faults += [{"at": 2000 + i * 6000, "do": "kill", "node": "$now_leader"}, {"at": 5000 + i * 6000, "do": "restart", "node": "$last_killed"}]
        report = run_scenario(self.scenario(faults, end=16000))
        self.assertTrue(report.passed, str(report))
        kills = [f["node"] for f in report.history.faults if f["do"] == "kill"]
        restarts = [f["node"] for f in report.history.faults if f["do"] == "restart"]
        self.assertEqual(restarts, kills)  # and the log has the names that were found, not the words
        self.assertTrue(all(name.startswith("n") for name in kills + restarts))

    def test_with_nobody_to_resolve_to_the_fault_does_not_happen_and_the_log_says_so(self):
        report = run_scenario(self.scenario([{"at": 2000, "do": "restart", "node": "$last_killed"}]))
        self.assertTrue(report.passed, str(report))
        self.assertEqual([(f["do"], bool(f.get("skipped"))) for f in report.history.faults if f["do"] == "restart"], [("restart", True)])

    def test_the_simulation_of_the_names_is_the_same_run_after_run(self):
        faults = [{"at": 2000, "do": "kill", "node": "$now_leader"}, {"at": 5000, "do": "restart", "node": "$last_killed"}]
        a, b = (run_scenario(self.scenario(faults)) for _ in range(2))
        self.assertEqual(str(a), str(b))
        self.assertEqual(a.history.faults, b.history.faults)


class TheScenarioAssertionsHaveTeeth(unittest.TestCase):
    """Break the behaviour a scenario asserts and the scenario must fail, saying which check."""

    def failed_checks(self, report):
        return [r.check.split()[0] for r in report.failures()]

    def test_without_pre_vote_the_cut_off_node_raises_the_term(self):
        from unittest import mock

        from p18.core.raft import RaftNode

        self.assertTrue(run_scenario(load("sc-05c-three-nodes-two-and-one.json")).passed)
        with mock.patch.object(RaftNode, "_start_prevote", lambda self, now: self._start_election(now)):
            report = run_scenario(load("sc-05c-three-nodes-two-and-one.json"))
        self.assertIn("term_unchanged", self.failed_checks(report))

    def test_without_the_hint_a_node_back_after_a_long_absence_is_not_expired(self):
        from unittest import mock

        from p18.core.node import NodeCore

        self.assertTrue(run_scenario(load("sc-08a-return-after-long-absence-by-log.json")).passed)
        with mock.patch.object(NodeCore, "_write_hint", lambda self, now, wall: None):
            report = run_scenario(load("sc-08a-return-after-long-absence-by-log.json"))
        self.assertIn("regime", self.failed_checks(report))  # nothing says how long it has been away: DS-03 6.5 step 6 makes it Expired, and here it is Starting

    def test_a_node_that_votes_after_it_lost_its_disk_loses_what_the_group_acknowledged(self):
        """SC-15: the entry is on the leader and a follower, the third node is cut off, the leader is down and the follower gets an empty disk. If that
        follower votes, it and the third node elect a leader that lacks the entry."""
        from unittest import mock

        from p18.adapters import nodesim

        self.assertTrue(run_scenario(load("sc-15-node-with-empty-disk.json")).passed)
        real = nodesim.recover
        with mock.patch.object(nodesim, "recover", lambda files, meta, joining=False, **kw: real(files, meta, joining=False, **kw)):  # every start is a founder's
            report = run_scenario(load("sc-15-node-with-empty-disk.json"))
        self.assertIn("invariants", self.failed_checks(report))

    def test_a_node_that_is_never_sent_the_snapshot_never_catches_up(self):
        from unittest import mock

        from p18.core.raft import RaftNode

        self.assertTrue(run_scenario(load("sc-08b-return-after-compaction.json")).passed)
        with mock.patch.object(RaftNode, "_snapshot_message", lambda self, peer, now: None):
            report = run_scenario(load("sc-08b-return-after-compaction.json"))
        self.assertIn("converged", self.failed_checks(report))
        self.assertIn("counter", self.failed_checks(report))

    def test_dropping_the_log_before_the_snapshot_is_written_leaves_a_node_that_cannot_restart(self):
        """The order of DS-03 6.4: the snapshot first, then the log. Compact first and a restart finds a log that starts late and nothing to start from."""
        from unittest import mock

        from p18.core import node as nodemod

        def log_first(self, event):
            self._snapshot_inflight = False
            self._last_snapshot = event.index  # the node believes it took one
            keep = max(0, self.raft.last_applied - self.cfg.log_keep)
            self.raft.compact(keep)
            self.storage.compact(keep + 1)  # and the snapshot is never written

        obj = json.loads((SCENARIOS / "sc-09c-damaged-snapshot.json").read_text())
        obj["faults"] = [f for f in obj["faults"] if f["do"] != "damage_disk"]
        obj["expect"] = [{"check": "invariants"}]
        self.assertTrue(run_scenario(parse_scenario(obj)[0]).passed)
        with mock.patch.object(nodemod.NodeCore, "_on_snapshot_prepared", log_first):
            report = run_scenario(parse_scenario(obj)[0])
        self.assertTrue(any("cannot start" in v and "damaged_snapshot" in v for v in report.violations), str(report))

    def test_a_lost_reply_scenario_fails_if_the_reply_is_not_lost(self):
        obj = json.loads((SCENARIOS / "sc-03b-lost-reply.json").read_text())
        obj["faults"] = [f for f in obj["faults"] if f["do"] != "reply_loss"]
        report = run_scenario(parse_scenario(obj)[0])
        self.assertEqual(self.failed_checks(report), ["outcome"])

    def test_a_scenario_that_says_writes_are_refused_fails_when_one_is_accepted(self):
        obj = json.loads((SCENARIOS / "sc-02-leader-crash.json").read_text())
        obj["expect"] = [{"check": "replies", "from": 0, "to": 1500, "only": ["refused", "unknown"]}]  # before the crash writes are accepted
        report = run_scenario(parse_scenario(obj)[0])
        self.assertEqual(self.failed_checks(report), ["replies"])

    def test_a_zone_that_is_not_affected_is_looked_at(self):
        obj = json.loads((SCENARIOS / "sc-10-divergent-zone.json").read_text())
        obj["load"].pop("watch")
        obj["expect"] = [c for c in obj["expect"] if c["check"] != "invariants"][:1] + [
            {"check": "answers", "node": "$follower", "from": 3500, "to": 8000, "name": "www.other.test.", "qtype": 1, "min": 1}]
        report = run_scenario(parse_scenario(obj)[0])
        self.assertIn("answers", self.failed_checks(report))  # nobody asked about it: the check cannot pass by being silent


class StaleBoundOnTheNodesOwnClockTest(unittest.TestCase):
    """INV-6 counts W on the clock of the node that answered: a clock slowed by a drift fault stretches W in real time, and no more."""

    def history(self, age_ms, faults=()):
        def sample(t, index):
            return {"t": t, "nodes": {"n1": {"commit": index, "applied": index, "digests": [["example.test.", index, "x"]]}}}
        query = {"t": 1000 + age_ms, "node": "n0", "serial": 5, "regime": "stale", "qtype": TYPE_A, "name": "a.example.test.", "rcode": 0,
                 "aa": True, "answers": [], "ede": None, "divergent": False}
        return History("drift", 20000, 5000, "example.test.", ("n0", "n1"), samples=[sample(0, 5), sample(1000, 6)], queries=[query],
                       faults=list(faults))

    def inv6(self, h):
        return [v for v in invariants(h).get("INV-6", [])]

    def test_without_drift_the_bound_is_w_plus_the_slack(self):
        self.assertEqual(self.inv6(self.history(4400)), [])
        self.assertTrue(self.inv6(self.history(6000)))

    def test_a_slow_clock_stretches_the_bound_by_its_rate(self):
        slow = [{"t": 0, "do": "drift", "node": "n0", "rate": 0.8}]
        self.assertEqual(self.inv6(self.history(6000, slow)), [])  # 5000 / 0.8 + 500 = 6750
        self.assertTrue(self.inv6(self.history(8000, slow)))

    def test_only_the_clock_of_the_node_that_answered_counts(self):
        self.assertTrue(self.inv6(self.history(6000, [{"t": 0, "do": "drift", "node": "n1", "rate": 0.8}])))

    def test_a_fast_clock_does_not_shorten_the_bound(self):
        self.assertEqual(self.inv6(self.history(4400, [{"t": 0, "do": "drift", "node": "n0", "rate": 1.25}])), [])


class TheInvariantsHaveTeeth(unittest.TestCase):
    """Change what was recorded, as a faulty node would have produced it, and ask the judge. The judge sees only the history."""

    @classmethod
    def setUpClass(cls):
        cls.sim_run = finished(small())
        cls.template = _history(cls.sim_run)

    def after(self, change):
        history = copy.deepcopy(self.template)
        change(history)
        return invariants(history)

    def first(self, h, **match):
        return next(q for q in h.queries if all(q[k] == v for k, v in match.items()))

    def test_a_clean_run_has_no_violations(self):
        self.assertEqual(invariants(self.template), {})
        self.assertEqual(_simulator_findings(self.sim_run.sim), {})

    def test_an_expired_node_that_answers_with_data(self):
        self.assertIn("INV-5", self.after(lambda h: self.first(h, qtype=TYPE_A, rcode=0).update(regime="expired")))

    def test_a_starting_node_that_claims_authority(self):
        self.assertIn("INV-5", self.after(lambda h: self.first(h, qtype=TYPE_A).update(regime="starting", rcode=2, aa=True, ede=14)))

    def test_servfail_from_a_node_that_proves_its_data(self):
        self.assertIn("INV-5", self.after(lambda h: self.first(h, qtype=TYPE_A, regime="fresh").update(rcode=2, aa=False, ede=24, divergent=False)))

    def test_a_negative_answer_without_authority(self):
        self.assertIn("INV-5", self.after(lambda h: self.first(h, qtype=TYPE_A, regime="fresh").update(rcode=3, aa=False)))

    def test_an_old_serial_from_a_fresh_node(self):
        def change(h):
            late = [q for q in h.queries if q["serial"] is not None and q["regime"] == "fresh" and q["t"] > 3000]
            late[-1]["serial"] = 1
        self.assertIn("INV-6", self.after(change))

    def test_a_serial_that_goes_back(self):
        def change(h):
            same = [q for q in h.queries if q["serial"] is not None and q["node"] == "n0"]
            same[-1]["serial"] = same[0]["serial"] - 1
        self.assertIn("INV-8", self.after(change))

    def test_half_of_a_change(self):
        def change(h):
            q = next(q for q in h.queries if q["qtype"] == TYPE_ANY and q["name"].startswith("pair.") and q["rcode"] == 0 and q["answers"])
            q["answers"] = tuple(r for r in q["answers"] if r.rtype == TYPE_A)
        self.assertIn("INV-4", self.after(change))

    def test_two_halves_of_different_changes(self):
        def change(h):
            q = next(q for q in h.queries if q["qtype"] == TYPE_ANY and q["name"].startswith("pair.") and q["rcode"] == 0 and len(q["answers"]) >= 2)
            records = list(q["answers"])
            i = next(i for i, r in enumerate(records) if r.rtype == TYPE_A)
            records[i] = replace(records[i], rdata=A(bytes([10, 2, 200, 200])))
            q["answers"] = tuple(records)
        self.assertIn("INV-4", self.after(change))

    def test_an_accepted_change_that_is_not_in_the_log(self):
        self.assertIn("INV-1", self.after(lambda h: h.writes["pair-1"].append((1.0, "n0", AdminOutcome("accepted", "applied", 9, 10_000)))))

    def test_a_reply_after_the_last_sample_is_not_held_to_it(self):
        def change(h):
            h.writes["pair-1"].append((h.samples[-1]["t"] + 5, "n0", AdminOutcome("accepted", "applied", 9, 10_000)))
        self.assertNotIn("INV-1", self.after(change))

    def test_two_operations_accepted_at_one_index(self):
        def change(h):
            index = next(o.index for _, _, o in h.writes["load-2"] if o.status == "accepted")
            h.writes["pair-1"].append((1.0, "n0", AdminOutcome("accepted", "applied", 9, index)))
        self.assertIn("INV-1", self.after(change))

    def test_one_operation_executed_twice(self):
        def change(h):
            first = next(o for _, _, o in h.writes["pair-1"] if o.status == "accepted")
            h.writes["pair-1"].append((9.0, "n1", replace(first, index=first.index + 5, duplicate=False)))
        found = self.after(change)
        self.assertIn("INV-2", found)

    def test_a_repeat_that_ran_again(self):
        def change(h):
            first = next(o for _, _, o in h.writes["pair-1"] if o.status == "accepted")
            h.writes["pair-1"].append((9.0, "n1", replace(first, duplicate=False)))
        self.assertIn("INV-2", self.after(change))

    def test_two_nodes_with_different_zones_at_one_index(self):
        def change(h):
            row = h.samples[-1]
            a, b = [n for n in row["nodes"].values() if n.get("digests")][:2]
            b["applied"] = a["applied"]
            b["digests"] = tuple((z, v, "0" * 64) for z, v, _ in a["digests"])
        self.assertIn("INV-3", self.after(change))

    def test_a_node_the_injector_corrupted_is_not_held_to_inv3(self):
        def change(h):
            h.faults.append({"t": 0, "do": "corrupt", "node": "n1", "zone": "example.test.", "name": "x", "value": "1.1.1.1"})
            for row in h.samples:
                n = row["nodes"]["n1"]
                if n.get("digests"):
                    n["digests"] = tuple((z, v, "0" * 64) for z, v, _ in n["digests"])
        self.assertNotIn("INV-3", self.after(change))

    def test_two_leaders_in_one_term(self):
        def change(h):
            row = next(r for r in h.samples if r["leaders"])
            leader = row["leaders"][0]
            other = next(n for n in row["nodes"] if n != leader and row["nodes"][n].get("term") is not None)
            row["nodes"][other].update(role="leader", term=row["nodes"][leader]["term"])
        self.assertIn("INV-7", self.after(change))

    def test_a_leader_that_lacks_committed_entries(self):
        def change(h):
            row = [r for r in h.samples if r["leaders"]][-1]
            row["nodes"][row["leaders"][0]]["term"] += 100  # a new term, as if it had just been elected
            row["nodes"][row["leaders"][0]]["last_index"] = 0
        self.assertIn("INV-7", self.after(change))

    def test_what_the_simulator_saw(self):
        for text, inv in (("exactly once: operation x ran twice", "INV-2"), ("state machine safety: n1 differs", "INV-3"),
                          ("election safety: two leaders", "INV-7"), ("lease: n2 is fresh but behind", "INV-6")):
            with self.subTest(inv):
                saved = list(self.sim_run.sim.violations)
                try:
                    self.sim_run.sim.violations.append("t=1 seed=1: " + text)
                    self.assertIn(inv, _simulator_findings(self.sim_run.sim))
                finally:
                    self.sim_run.sim.violations[:] = saved


if __name__ == "__main__":
    unittest.main()
