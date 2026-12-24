import copy
import json
import random
import unittest

from p18.core.scenario import parse_scenario

GOOD = {
    "name": "SC-05a minority partition with the old leader inside",
    "nodes": 5,
    "params": {"stale_window_ms": 5000},
    "seed": 7,
    "setup": [{"at": 0, "do": "create_zone", "zone": "example.test."}],
    "load": {"writes_per_s": 2, "queries_per_s": 20, "names": ["www.example.test."]},
    "faults": [
        {"at": 12000, "do": "heal"},
        {"at": 3000, "do": "partition", "groups": [["n0", "n1"], ["n2", "n3", "n4"]]},
    ],
    "end": 30000,
    "expect": [
        {"check": "invariants"},
        {"check": "regime", "node": "n0", "between": [3300, 3900], "not": "fresh"},
        {"check": "leader_elected", "among": ["n2", "n3", "n4"], "within_ms": 3000, "after": 3000},
        {"check": "answers", "node": "n1", "from": 3900, "to": 8000, "rcode": "NOERROR", "aa": True, "regime": "stale"},
        {"check": "answers", "node": "n1", "from": 8500, "to": 12000, "rcode": "SERVFAIL", "ede": 24},
        {"check": "converged", "within_ms": 4000, "after": "heal"},
    ],
}


FLOOD = {"at": 1000, "do": "flood", "node": "n0", "kind": "dns", "rate": 1000, "duration_ms": 2000}
PROBES = {"check": "probes", "node": "n0", "kind": "dns", "from": 1000, "to": 3000, "ok_at_least": 0.5}


def bad(**changes):
    obj = copy.deepcopy(GOOD)
    for key, value in changes.items():
        if value is KeyError:
            del obj[key]
        else:
            obj[key] = value
    return obj


class FaultIdsTest(unittest.TestCase):
    def parse(self, **changes):
        obj = copy.deepcopy(GOOD)
        obj.update(changes)
        return parse_scenario(obj)

    def test_a_scenario_with_no_ids_has_none_and_one_with_ids_keeps_them_in_order(self):
        self.assertEqual(parse_scenario(GOOD)[0].fault_ids, ())
        scenario, error = self.parse(fault_ids=["F5", "F7"])
        self.assertIsNone(error)
        self.assertEqual(scenario.fault_ids, ("F5", "F7"))

    def test_an_id_that_is_not_in_the_library_a_repeat_and_what_is_not_a_list_of_text_are_refused(self):
        for bad in (["F22"], ["F-1"], ["f1"], ["F1", "F1"], "F1", [1], [None], {"F1": 1}, ["F1", ["F2"]], [""]):
            scenario, error = self.parse(fault_ids=bad)
            self.assertIsNone(scenario, bad)
            self.assertIn("fault_ids", error, bad)

    def test_every_id_from_f0_to_f21_is_known_and_named(self):
        from p18.core.scenario import FAULT_IDS

        self.assertEqual(set(FAULT_IDS), {"F%d" % k for k in range(22)})
        self.assertTrue(all(FAULT_IDS.values()))

    def test_the_ids_are_in_the_scenario_a_run_writes(self):
        import dataclasses

        scenario, _ = self.parse(fault_ids=["F2"])
        self.assertEqual(dataclasses.asdict(scenario)["fault_ids"], ("F2",))


class ExclusiveCheckTest(unittest.TestCase):
    SPEC = {"check": "exclusive", "ids": ["a", "b"], "winner": {"status": "accepted"}, "loser": {"status": "rejected", "code": "cname_conflict"}}

    def parse(self, **changes):
        obj = copy.deepcopy(GOOD)
        obj["expect"] = [{**self.SPEC, **changes}]
        return parse_scenario(obj)[1]

    def test_a_good_one_parses(self):
        self.assertIsNone(self.parse())

    def test_ids_are_two_or_more_different_strings(self):
        for ids in (["a"], [], ["a", "a"], ["a", 1], "ab", None):
            self.assertIn("ids is a list of two or more", self.parse(ids=ids) or "", ids)

    def test_the_outcomes_are_objects_with_a_status_and_or_a_code_and_nothing_else(self):
        for role in ("winner", "loser"):
            for value in ({}, "accepted", {"status": "maybe"}, {"colour": "red"}, None):
                self.assertIsNotNone(self.parse(**{role: value}), (role, value))
        self.assertIsNone(self.parse(loser={"code": "cname_conflict"}))

    def test_every_field_is_required(self):
        for key in ("ids", "winner", "loser"):
            obj = copy.deepcopy(GOOD)
            obj["expect"] = [{k: v for k, v in self.SPEC.items() if k != key}]
            self.assertIsNotNone(parse_scenario(obj)[1], key)


class ParseTest(unittest.TestCase):
    def test_the_example_of_the_test_plan_is_a_scenario(self):
        scenario, error = parse_scenario(GOOD)
        self.assertIsNone(error)
        self.assertEqual((scenario.nodes, scenario.seed, scenario.end, len(scenario.expect)), (5, 7, 30000, 6))
        self.assertEqual([f["at"] for f in scenario.faults], [3000, 12000])  # in time order, whatever the file says

    def test_a_minimal_scenario(self):
        scenario, error = parse_scenario({"name": "x", "nodes": 3, "end": 1000, "expect": [{"check": "invariants"}]})
        self.assertIsNone(error)
        self.assertEqual((scenario.seed, scenario.params, scenario.setup, scenario.faults, scenario.load), (0, {}, (), (), None))

    def test_a_flood_and_its_checks_are_accepted_when_the_scenario_runs_on_ray_only(self):
        obj = bad(levels=[3], faults=[{**FLOOD, "probe_after_ms": 3000}], expect=[PROBES, {"check": "flood", "node": "n0", "kind": "dns", "refused_at_least": 1}])
        scenario, error = parse_scenario(obj)
        self.assertIsNone(error)
        self.assertEqual(scenario.levels, (3,))
        self.assertEqual(parse_scenario(GOOD)[0].levels, (2, 3))

    def test_the_parameters_of_the_node_and_the_counter_check_are_accepted(self):
        obj = bad(params={"stale_window_ms": 5000, "snapshot_every": 10, "log_keep": 12, "hint_every_ms": 500, "segment_size": 300, "snapshot_chunk": 64},
                  faults=[{"at": 1, "do": "damage_disk", "node": "n0", "how": "damage_all_snapshots"}],
                  expect=[{"check": "counter", "node": "n0", "name": "snapshot_installed", "at_least": 1, "at_most": 1}])
        self.assertIsNone(parse_scenario(obj)[1])

    def test_names_known_only_when_the_action_runs_and_the_propagation_check_are_accepted(self):
        obj = bad(faults=[{"at": 1, "do": "kill", "node": "$now_leader"}, {"at": 2, "do": "restart", "node": "$last_killed"}], expect=[{"check": "propagation", "p99_ms": 500}])
        self.assertIsNone(parse_scenario(obj)[1])

    def test_a_failing_disk_a_slow_disk_and_a_stop_are_accepted(self):
        obj = bad(levels=[3], faults=[{"at": 1, "do": "fail_after", "node": "n1", "writes": 5}, {"at": 2, "do": "slow", "node": "n2", "ms": 200}],
                  load={"writes_per_s": 1, "queries_per_s": 1, "names": ["a."], "until_ms": 5000}, expect=[{"check": "stopped", "node": "n1", "reason": "disk failure"}, {"check": "stopped", "node": "n1"}])
        self.assertIsNone(parse_scenario(obj)[1])

    def test_the_storage_faults_are_accepted(self):
        obj = bad(faults=[{"at": 1, "do": "crash_at", "node": "$leader", "point": "after_log_flush", "nth": 2}, {"at": 2, "do": "damage_disk", "node": "$follower", "how": "cut_last_record"}],
                  expect=[{"check": "refused_to_start", "node": "$follower", "code": "damaged_log"}])
        self.assertIsNone(parse_scenario(obj)[1])
        sim_only = bad(levels=[2], faults=[{"at": 1, "do": "crash_at", "node": "n0", "point": "after_commit"}])
        self.assertIsNone(parse_scenario(sim_only)[1])

    def test_node_aliases_are_accepted(self):
        obj = bad(faults=[{"at": 100, "do": "kill", "node": "$leader"}, {"at": 200, "do": "restart", "node": "$leader"}],
                  expect=[{"check": "regime", "node": "$follower2", "between": [0, 10], "is": "fresh"}])
        self.assertIsNone(parse_scenario(obj)[1])

    def test_every_mistake_says_where(self):
        cases = {
            "not an object": ([], "object"),
            "no name": (bad(name=KeyError), "name"),
            "empty name": (bad(name=""), "name"),
            "no nodes": (bad(nodes=KeyError), "nodes"),
            "ten nodes": (bad(nodes=10), "nodes"),
            "nodes as text": (bad(nodes="5"), "nodes"),
            "no end": (bad(end=KeyError), "end"),
            "end zero": (bad(end=0), "end"),
            "no expect": (bad(expect=KeyError), "expect"),
            "empty expect": (bad(expect=[]), "expect"),
            "unknown field": (bad(extra=1), "extra"),
            "seed negative": (bad(seed=-1), "seed"),
            "unknown param": (bad(params={"stale": 5}), "params"),
            "param not a number": (bad(params={"stale_window_ms": "5"}), "params"),
            "unknown command": (bad(faults=[{"at": 1, "do": "explode"}]), "unknown command"),
            "a fault without a time": (bad(faults=[{"do": "heal"}]), "faults[0]"),
            "a negative time": (bad(faults=[{"at": -1, "do": "heal"}]), "faults[0]"),
            "a time as text": (bad(faults=[{"at": "1", "do": "heal"}]), "faults[0]"),
            "a fault after the end": (bad(faults=[{"at": 40000, "do": "heal"}]), "after the end"),
            "a field of another command": (bad(faults=[{"at": 1, "do": "heal", "node": "n0"}]), "unknown field"),
            "a missing field": (bad(faults=[{"at": 1, "do": "kill"}]), "missing field"),
            "a node that does not exist": (bad(faults=[{"at": 1, "do": "kill", "node": "n9"}]), "node"),
            "a node that is not a node": (bad(faults=[{"at": 1, "do": "kill", "node": "x"}]), "node"),
            "one group": (bad(faults=[{"at": 1, "do": "partition", "groups": [["n0"]]}]), "groups"),
            "an empty group": (bad(faults=[{"at": 1, "do": "partition", "groups": [["n0"], []]}]), "groups"),
            "a rate above one": (bad(faults=[{"at": 1, "do": "loss", "rate": 2}]), "rate"),
            "a delay backwards": (bad(faults=[{"at": 1, "do": "delay", "min": 9, "max": 3}]), "delay"),
            "a drift too wild": (bad(faults=[{"at": 1, "do": "drift", "node": "n0", "rate": 9}]), "drift"),
            "setup that is a fault": (bad(setup=[{"at": 0, "do": "kill", "node": "n0"}]), "unknown command"),
            "a load without names": (bad(load={"writes_per_s": 1, "queries_per_s": 1}), "names"),
            "a load too heavy": (bad(load={"writes_per_s": 1000, "queries_per_s": 1, "names": ["a."]}), "writes_per_s"),
            "an unknown check": (bad(expect=[{"check": "vibes"}]), "unknown check"),
            "a regime with both": (bad(expect=[{"check": "regime", "node": "n0", "between": [0, 1], "is": "fresh", "not": "stale"}]), "exactly one"),
            "a regime with neither": (bad(expect=[{"check": "regime", "node": "n0", "between": [0, 1]}]), "exactly one"),
            "a bad regime": (bad(expect=[{"check": "regime", "node": "n0", "between": [0, 1], "is": "happy"}]), "regime"),
            "a window backwards": (bad(expect=[{"check": "regime", "node": "n0", "between": [9, 1], "is": "fresh"}]), "window"),
            "a window past the end": (bad(expect=[{"check": "answers", "node": "n0", "from": 0, "to": 99999}]), "window"),
            "a bad rcode": (bad(expect=[{"check": "answers", "node": "n0", "from": 0, "to": 1, "rcode": "OK"}]), "rcode"),
            "aa as text": (bad(expect=[{"check": "answers", "node": "n0", "from": 0, "to": 1, "aa": "yes"}]), "aa"),
            "bad invariant ids": (bad(expect=[{"check": "invariants", "ids": ["INV-9"]}]), "ids"),
            "after nonsense": (bad(expect=[{"check": "converged", "within_ms": 1, "after": "later"}]), "after"),
            "among empty": (bad(expect=[{"check": "leader_elected", "within_ms": 1, "among": []}]), "among"),
            "levels empty": (bad(levels=[]), "levels"),
            "a level that does not exist": (bad(levels=[4]), "levels"),
            "a level twice": (bad(levels=[2, 2]), "levels"),
            "levels as text": (bad(levels="3"), "levels"),
            "a flood at level 2": (bad(faults=[FLOOD]), "only on Ray"),
            "a flood of nothing": (bad(levels=[3], faults=[{**FLOOD, "kind": "tcp"}]), "kind"),
            "a flood without rate": (bad(levels=[3], faults=[{**FLOOD, "rate": 0}]), "rate"),
            "a flood too short": (bad(levels=[3], faults=[{**FLOOD, "duration_ms": 10}]), "duration_ms"),
            "a flood past the end": (bad(levels=[3], faults=[{**FLOOD, "at": 29000}]), "after the end"),
            "probes after the end": (bad(levels=[3], faults=[{**FLOOD, "probe_after_ms": 30000}]), "after the end"),
            "a bad probe_after": (bad(levels=[3], faults=[{**FLOOD, "probe_after_ms": -1}]), "probe_after_ms"),
            "probes at level 2": (bad(expect=[PROBES]), "only on Ray"),
            "probes without a share": (bad(levels=[3], expect=[{k: v for k, v in PROBES.items() if k != "ok_at_least"}]), "answered_at_least or ok_at_least"),
            "a share above one": (bad(levels=[3], expect=[{**PROBES, "ok_at_least": 2}]), "share"),
            "probes of nothing": (bad(levels=[3], expect=[{**PROBES, "kind": "ntp"}]), "kind"),
            "an unknown crash point": (bad(faults=[{"at": 1, "do": "crash_at", "node": "n0", "point": "sometime"}]), "point"),
            "a crash that never happens": (bad(faults=[{"at": 1, "do": "crash_at", "node": "n0", "point": "before_log_flush", "nth": 0}]), "nth"),
            "a crash without a point": (bad(faults=[{"at": 1, "do": "crash_at", "node": "n0"}]), "missing field"),
            "a simulator point on Ray": (bad(faults=[{"at": 1, "do": "crash_at", "node": "n0", "point": "after_apply"}]), "simulator only"),
            "a way to damage that does not exist": (bad(faults=[{"at": 1, "do": "damage_disk", "node": "n0", "how": "burn"}]), "how"),
            "damage without a node": (bad(faults=[{"at": 1, "do": "damage_disk", "how": "flip_byte"}]), "missing field"),
            "a refusal without a reason": (bad(expect=[{"check": "refused_to_start", "node": "n0"}]), "missing field"),
            "a refusal with an empty reason": (bad(expect=[{"check": "refused_to_start", "node": "n0", "code": ""}]), "code"),
            "a node parameter of zero": (bad(params={"snapshot_every": 0}), "params"),
            "a counter without a bound": (bad(expect=[{"check": "counter", "node": "n0", "name": "snapshot_installed"}]), "at_least or at_most"),
            "a counter without a name": (bad(expect=[{"check": "counter", "node": "n0", "name": "", "at_least": 1}]), "name"),
            "a counter bound that is not a count": (bad(expect=[{"check": "counter", "node": "n0", "name": "x", "at_least": -1}]), "at_least or at_most"),
            "a propagation without a time": (bad(expect=[{"check": "propagation"}]), "missing field"),
            "a propagation time of zero": (bad(expect=[{"check": "propagation", "p99_ms": 0}]), "p99_ms"),
            "writes that are not a count": (bad(faults=[{"at": 1, "do": "fail_after", "node": "n0", "writes": -1}]), "writes"),
            "failing without a node": (bad(faults=[{"at": 1, "do": "fail_after", "writes": 1}]), "missing field"),
            "a slow disk too slow": (bad(levels=[3], faults=[{"at": 1, "do": "slow", "node": "n0", "ms": 99999}]), "ms"),
            "a slow disk on the simulator": (bad(faults=[{"at": 1, "do": "slow", "node": "n0", "ms": 100}]), "only on Ray"),
            "a stop with an empty reason": (bad(expect=[{"check": "stopped", "node": "n0", "reason": ""}]), "reason"),
            "a stop without a node": (bad(expect=[{"check": "stopped"}]), "missing field"),
            "until_ms of zero": (bad(load={"writes_per_s": 1, "queries_per_s": 1, "names": ["a."], "until_ms": 0}), "until_ms"),
            "reply loss above one": (bad(faults=[{"at": 1, "do": "reply_loss", "node": "n0", "rate": 2}]), "rate"),
            "reply loss without a node": (bad(faults=[{"at": 1, "do": "reply_loss", "rate": 1}]), "missing field"),
            "an absent reply with a status": (bad(expect=[{"check": "outcome", "id": "x", "absent": True, "status": "accepted"}]), "absent"),
            "absent that is false": (bad(expect=[{"check": "outcome", "id": "x", "absent": False}]), "absent"),
            "a term check without a window": (bad(expect=[{"check": "term_unchanged", "node": "n0"}]), "missing field"),
            "a term window past the end": (bad(expect=[{"check": "term_unchanged", "node": "n0", "from": 0, "to": 99999}]), "window"),
            "replies without a status list": (bad(expect=[{"check": "replies", "from": 0, "to": 1}]), "missing field"),
            "replies of an unknown status": (bad(expect=[{"check": "replies", "from": 0, "to": 1, "only": ["maybe"]}]), "only"),
            "replies with an empty list": (bad(expect=[{"check": "replies", "from": 0, "to": 1, "only": []}]), "only"),
            "watch that is not names": (bad(load={"writes_per_s": 1, "queries_per_s": 1, "names": ["a."], "watch": [1]}), "watch"),
            "soa_only as text": (bad(load={"writes_per_s": 1, "queries_per_s": 1, "names": ["a."], "soa_only": "yes"}), "soa_only"),
            "a client_write on the simulator": (bad(faults=[{"at": 1, "do": "client_write", "node": "n0", "zone": "a.", "name": "x.a.", "value": "192.0.2.1"}]),
                                                "level 3"),
            "a client_write with a deadline too short": (bad(levels=[3], faults=[{"at": 1, "do": "client_write", "node": "n0", "zone": "a.", "name": "x.a.",
                                                                                  "value": "192.0.2.1", "deadline_ms": 10}]), "deadline_ms"),
            "a client_write without a node": (bad(levels=[3], faults=[{"at": 1, "do": "client_write", "zone": "a.", "name": "x.a.", "value": "192.0.2.1"}]),
                                              "missing field"),
            "a flood check without a count": (bad(levels=[3], expect=[{"check": "flood", "node": "n0", "kind": "dns"}]), "refused_at_least"),
            "silent_at_most of an admin flood": (bad(levels=[3], expect=[{"check": "flood", "node": "n0", "kind": "admin", "silent_at_most": 0}]),
                                                 "dns flood"),
            "silent_at_most below zero": (bad(levels=[3], expect=[{"check": "flood", "node": "n0", "kind": "dns", "silent_at_most": -1}]), "counts"),
        }
        for label, (obj, fragment) in cases.items():
            with self.subTest(label):
                scenario, error = parse_scenario(obj)
                self.assertIsNone(scenario)
                self.assertIn(fragment, error)

    def test_random_damage_never_raises(self):
        rng = random.Random(2)
        junk = [None, 0, -1, 2**70, True, "", "n0", "$leader", [], {}, [1], {"a": 1}, 1.5, "heal"]
        for _ in range(3000):
            obj = json.loads(json.dumps(GOOD))
            node = obj
            for _ in range(rng.randrange(1, 5)):
                if isinstance(node, dict) and node:
                    key = rng.choice(sorted(node))
                    if rng.random() < 0.25:
                        del node[key]
                        break
                    if isinstance(node[key], (dict, list)) and node[key] and rng.random() < 0.7:
                        node = node[key]
                        continue
                    node[key] = rng.choice(junk)
                    break
                if isinstance(node, list) and node:
                    index = rng.randrange(len(node))
                    if isinstance(node[index], (dict, list)) and node[index] and rng.random() < 0.7:
                        node = node[index]
                        continue
                    node[index] = rng.choice(junk)
                    break
                break
            scenario, error = parse_scenario(obj)
            self.assertTrue((scenario is None) != (error is None))


if __name__ == "__main__":
    unittest.main()
