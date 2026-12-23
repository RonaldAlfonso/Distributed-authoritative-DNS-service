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
        self.assertEqual(list(sink.records), [{"t": 1.0, "event": "role", "node": "n1"}])

    def test_metrics_are_counted_not_written(self):
        sink = JsonlSink(None)
        for _ in range(3):
            sink.metric("entry_applied", 1, {"node": "n0"})
        self.assertEqual((sink.totals["entry_applied"], list(sink.records)), (3, []))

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


ZONE_ = "example.test."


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


class FloodChecksTest(unittest.TestCase):
    """The checks of SC-12 on a history made by hand: what a probe saw, and what the flooded node refused."""

    def run_check(self, check, probes=(), floods=()):
        from p18.core.scenario_judge import evaluate

        h = history(probes=list(probes), faults=list(floods))
        return evaluate(h, check, {})

    def probe(self, t, result, kind="dns", node="n1"):
        return {"t": t, "node": node, "kind": kind, "result": result}

    def test_the_share_of_probes_answered_and_ok(self):
        probes = [self.probe(100, "ok"), self.probe(200, "refused"), self.probe(300, "timeout"), self.probe(400, "ok")]
        base = {"check": "probes", "node": "n1", "kind": "dns", "from": 0, "to": 500}
        self.assertTrue(self.run_check({**base, "answered_at_least": 0.75}, probes).ok)
        self.assertFalse(self.run_check({**base, "answered_at_least": 0.8}, probes).ok)
        self.assertTrue(self.run_check({**base, "ok_at_least": 0.5}, probes).ok)
        self.assertFalse(self.run_check({**base, "ok_at_least": 0.75}, probes).ok)

    def test_probes_outside_the_window_or_of_another_kind_do_not_count(self):
        probes = [self.probe(100, "timeout"), self.probe(900, "ok"), self.probe(950, "ok", kind="admin")]
        check = {"check": "probes", "node": "n1", "kind": "dns", "from": 800, "to": 1000, "ok_at_least": 1.0}
        self.assertTrue(self.run_check(check, probes).ok)
        self.assertFalse(self.run_check({**check, "from": 0, "to": 200}, probes[:1] + probes[1:]).ok)

    def test_no_probe_in_the_window_fails_and_says_so(self):
        result = self.run_check({"check": "probes", "node": "n1", "kind": "dns", "from": 0, "to": 50, "ok_at_least": 0}, [self.probe(100, "ok")])
        self.assertFalse(result.ok)
        self.assertIn("no probe", result.detail)

    def test_the_node_must_have_refused_at_least_that_many(self):
        flood = {"t": 10, "do": "flood", "node": "n1", "kind": "dns", "sent": 5000, "refused_by_node": 40}
        check = {"check": "flood", "node": "n1", "kind": "dns", "refused_at_least": 40}
        self.assertTrue(self.run_check(check, floods=[flood]).ok)
        self.assertFalse(self.run_check({**check, "refused_at_least": 41}, floods=[flood]).ok)
        self.assertFalse(self.run_check({**check, "kind": "admin"}, floods=[flood]).ok)
        self.assertIn("no admin flood", self.run_check({**check, "kind": "admin"}, floods=[flood]).detail)


    def test_the_node_must_answer_what_it_read_whether_or_not_it_refused(self):
        """SC-12a: a node fast enough to answer the whole flood refuses nothing, and is right. What it must not do is read a query and
        leave it with no answer: an answer or a REFUSED is sent for each, but for the queries still in its queue when it was counted."""
        flood = {"t": 10, "do": "flood", "node": "n1", "kind": "dns", "sent": 5000, "refused_by_node": 0, "read_by_node": 4800, "answered_by_node": 4800}
        check = {"check": "flood", "node": "n1", "kind": "dns", "silent_at_most": 0}
        result = self.run_check(check, floods=[flood])
        self.assertTrue(result.ok, result.detail)
        self.assertIn("read 4800 and left 0", result.detail)
        self.assertFalse(self.run_check(check, floods=[{**flood, "answered_by_node": 4700}]).ok)
        self.assertTrue(self.run_check({**check, "silent_at_most": 100}, floods=[{**flood, "answered_by_node": 4700}]).ok)
        self.assertFalse(self.run_check({**check, "refused_at_least": 1}, floods=[flood]).ok, "both bounds are checked when both are given")
        old = {k: v for k, v in flood.items() if k not in ("read_by_node", "answered_by_node")}
        self.assertIn("did not record", self.run_check(check, floods=[old]).detail)


class AssertionChecksTest(unittest.TestCase):
    """The checks added for the assertions of SC-02, 03 and 05, on histories made by hand."""

    def check(self, spec, **fields):
        from p18.core.scenario_judge import evaluate

        return evaluate(history(**fields), spec, {})

    def test_the_term_must_not_move(self):
        flat = [sample(t, n0=("fresh", "follower", 3, 1, 1)) for t in (0, 100, 200)]
        moved = flat[:2] + [sample(200, n0=("fresh", "follower", 4, 1, 1))]
        spec = {"check": "term_unchanged", "node": "n0", "from": 0, "to": 300}
        self.assertTrue(self.check(spec, samples=flat).ok)
        result = self.check(spec, samples=moved)
        self.assertFalse(result.ok)
        self.assertIn("from 3 to 4", result.detail)
        self.assertIn("no sample", self.check({**spec, "from": 500, "to": 600}, samples=flat).detail)

    def test_replies_in_a_window_may_only_have_the_statuses_given(self):
        refused, accepted = AdminOutcome("refused", "not_leader"), AdminOutcome("accepted", "applied", 1, 1)
        writes = {"a": [(100, "n1", refused)], "b": [(150, "n2", AdminOutcome("unknown", "unknown"))], "c": [(900, "n1", accepted)]}
        spec = {"check": "replies", "from": 0, "to": 500, "only": ["refused", "unknown"]}
        self.assertTrue(self.check(spec, writes=writes).ok)
        self.assertFalse(self.check({**spec, "to": 1000}, writes=writes).ok)  # the accepted reply at 900 is inside
        self.assertFalse(self.check({**spec, "from": 400, "to": 500}, writes=writes).ok)  # nothing to look at: not a pass by silence
        self.assertTrue(self.check({**spec, "from": 400, "to": 500, "min": 0}, writes=writes).ok)

    def test_two_requests_in_a_race_give_exactly_one_the_name_whichever_it_is(self):
        won, lost = AdminOutcome("accepted", "applied", 2, 2), AdminOutcome("rejected", "cname_conflict")
        spec = {"check": "exclusive", "ids": ["a", "b"], "winner": {"status": "accepted"}, "loser": {"status": "rejected", "code": "cname_conflict"}}
        self.assertTrue(self.check(spec, writes={"a": [(10, "n0", won)], "b": [(11, "n0", lost)]}).ok)
        self.assertTrue(self.check(spec, writes={"a": [(11, "n0", lost)], "b": [(10, "n0", won)]}).ok, "the other order is as good")
        both = self.check(spec, writes={"a": [(10, "n0", won)], "b": [(11, "n0", AdminOutcome("accepted", "applied", 3, 3))]})
        self.assertFalse(both.ok)
        self.assertIn("2 requests got the winner outcome", both.detail)
        none = self.check(spec, writes={"a": [(10, "n0", lost)], "b": [(11, "n0", lost)]})
        self.assertFalse(none.ok)
        self.assertIn("0 requests got the winner outcome", none.detail)
        wrong = self.check(spec, writes={"a": [(10, "n0", won)], "b": [(11, "n0", AdminOutcome("rejected", "version_mismatch"))]})
        self.assertFalse(wrong.ok)
        self.assertIn("did not get the loser outcome", wrong.detail)
        self.assertFalse(self.check(spec, writes={"a": [(10, "n0", won)], "b": []}).ok, "no reply to b")

    def test_the_last_reply_of_each_request_decides_the_race(self):
        spec = {"check": "exclusive", "ids": ["a", "b"], "winner": {"status": "accepted"}, "loser": {"status": "rejected"}}
        writes = {"a": [(5, "n1", AdminOutcome("refused", "not_leader")), (9, "n0", AdminOutcome("accepted", "applied", 2, 2))],
                  "b": [(6, "n1", AdminOutcome("unknown", "unknown")), (12, "n0", AdminOutcome("rejected", "cname_conflict"))]}
        self.assertTrue(self.check(spec, writes=writes).ok)

    def test_a_reply_that_must_be_absent(self):
        writes = {"x": [(100, "n0", AdminOutcome("accepted", "applied", 1, 1))]}
        spec = {"check": "outcome", "id": "x", "between": [0, 50], "absent": True}
        self.assertTrue(self.check(spec, writes=writes).ok)
        self.assertFalse(self.check({**spec, "between": [0, 200]}, writes=writes).ok)
        self.assertTrue(self.check({**spec, "id": "never sent"}, writes=writes).ok)


class SerialAfterARestartTest(unittest.TestCase):
    """INV-8: the serial of a node never goes down while it runs; after a restart it may go back by what its commit hint lags (DS-03 6.3)."""

    def run_inv8(self, answers, restart_at=None, versions=((0, 1), (1000, 5), (2000, 9))):
        from p18.core.scenario_judge import invariants

        # versions: (time, version) of what the group committed; the samples carry them as the highest commit seen and as the version of the zone
        samples = [{"t": t, "nodes": {"n0": {"regime": "fresh", "role": "leader", "term": 1, "commit": v, "applied": v, "digests": ((ZONE_, v, "h"),)}}, "leaders": ["n0"]} for t, v in versions]
        queries = [{"t": t, "node": "n1", "name": ZONE_, "qtype": 6, "regime": regime, "rcode": 0, "aa": True, "ede": None, "answers": (), "serial": serial} for t, serial, regime in answers]
        faults = [{"t": restart_at, "do": "restart", "node": "n1"}] if restart_at is not None else []
        return invariants(history(zone=ZONE_, samples=samples, queries=queries, faults=faults, end=5000)).get("INV-8", [])

    def test_a_serial_that_goes_back_while_the_node_runs_is_a_violation(self):
        self.assertTrue(self.run_inv8([(2500, 9, "fresh"), (2600, 5, "fresh")]))

    def test_after_a_restart_it_may_go_back_to_what_was_committed_before_the_last_tau(self):
        # it answered 9 at 3000; version 5 was committed at 1000, more than tau (1000) plus the slack before: going back to 5 is allowed, to 1 is not
        self.assertEqual(self.run_inv8([(3000, 9, "fresh"), (3600, 5, "stale")], restart_at=3300), [])
        broken = self.run_inv8([(3000, 9, "fresh"), (3600, 1, "stale")], restart_at=3300)
        self.assertTrue(broken)
        self.assertIn("after a restart", broken[0])

    def test_a_restart_before_the_first_answer_does_not_excuse_a_fall_later(self):
        self.assertTrue(self.run_inv8([(3000, 9, "fresh"), (3600, 5, "stale")], restart_at=2000))

    def test_a_restart_changes_nothing_when_the_serial_does_not_go_back(self):
        self.assertEqual(self.run_inv8([(3000, 5, "fresh"), (3600, 9, "fresh")], restart_at=3300), [])


class PropagationCheckTest(unittest.TestCase):
    def check(self, delays, limit=500, tolerance=0):
        from p18.core.scenario_judge import evaluate

        accepted = lambda version: AdminOutcome("accepted", "applied", version, version)
        writes = {"w%d" % i: [(1000 + i * 100, "n0", accepted(5 + i))] for i in range(len(delays))}
        queries = []
        for i, delay in enumerate(delays):
            at = 1000 + i * 100 + delay
            queries += [{"t": at, "node": "n0", "name": "example.test.", "qtype": 6, "regime": "fresh", "rcode": 0, "aa": True, "ede": None, "answers": (), "serial": 5 + i}]
        return evaluate(history(end=10000, writes=writes, queries=queries, nodes=("n0",), tolerance_ms=tolerance), {"check": "propagation", "p99_ms": limit}, {})

    def test_the_p99_of_the_time_to_be_visible_must_be_within_the_limit(self):
        self.assertTrue(self.check([20, 50, 100]).ok)
        slow = self.check([20, 50, 900])
        self.assertFalse(slow.ok)
        self.assertIn("p99 900", slow.detail)
        self.assertTrue(self.check([20, 50, 520], tolerance=200).ok)  # on Ray the limit grows by the tolerance

    def test_a_change_that_is_never_seen_fails(self):
        result = self.check([20, 50, 100])
        from p18.core.scenario_judge import evaluate

        h = history(end=10000, writes={"w": [(1000, "n0", AdminOutcome("accepted", "applied", 9, 9))]}, queries=[], nodes=("n0",))
        self.assertFalse(evaluate(h, {"check": "propagation", "p99_ms": 500}, {}).ok)
        self.assertTrue(result.ok)


class StoppedCheckTest(unittest.TestCase):
    def check(self, stops, **spec):
        from p18.core.scenario_judge import evaluate

        return evaluate(history(stops=stops), {"check": "stopped", "node": "n1", **spec}, {})

    def test_the_node_must_have_stopped_and_for_the_reason_given(self):
        stop = {"t": 5, "node": "n1", "reason": "OSError: injected disk failure"}
        self.assertTrue(self.check([stop]).ok)
        self.assertTrue(self.check([stop], reason="disk failure").ok)
        self.assertFalse(self.check([stop], reason="invariant").ok)
        self.assertIn("did not stop", self.check([]).detail)
        self.assertIn("did not stop", self.check([{**stop, "node": "n2"}]).detail)


class CounterCheckTest(unittest.TestCase):
    def check(self, counters, **spec):
        from p18.core.scenario_judge import evaluate

        return evaluate(history(counters=counters), {"check": "counter", "node": "n1", "name": "snapshot_installed", **spec}, {})

    def test_the_counter_must_be_within_the_bounds(self):
        counters = {"n1": {"snapshot_installed": 2}}
        self.assertTrue(self.check(counters, at_least=1).ok)
        self.assertTrue(self.check(counters, at_most=2).ok)
        self.assertFalse(self.check(counters, at_least=3).ok)
        self.assertFalse(self.check(counters, at_most=1).ok)
        self.assertTrue(self.check({"n1": {}}, at_most=0).ok)  # never counted is zero
        self.assertIn("no counters", self.check({}, at_least=0).detail)


class RefusedToStartCheckTest(unittest.TestCase):
    def check(self, errors, code="damaged_log", node="n1"):
        from p18.core.scenario_judge import evaluate

        return evaluate(history(start_errors=errors), {"check": "refused_to_start", "node": node, "code": code}, {})

    def test_the_node_must_have_refused_with_that_reason(self):
        error = {"t": 5, "node": "n1", "code": "damaged_log", "detail": "a gap"}
        self.assertTrue(self.check([error]).ok)
        wrong = self.check([error], code="damaged_hardstate")
        self.assertFalse(wrong.ok)
        self.assertIn("damaged_log", wrong.detail)
        self.assertIn("did not refuse", self.check([error], node="n2").detail)
        self.assertFalse(self.check([]).ok)


class ProbeRowsTest(unittest.TestCase):
    def test_a_probe_row_keeps_its_own_kind_apart_from_the_kind_of_the_row(self):
        from p18.adapters.run_record import _history_rows

        h = history(probes=[{"t": 5, "node": "n1", "kind": "dns", "result": "ok"}])
        self.assertEqual(list(_history_rows(h)), [{"kind": "p", "probe": "dns", "t": 5, "node": "n1", "result": "ok"}])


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
            self.assertEqual(result["fault_ids"], ["F2"], "the run says which scenario of the course library it exercised")
            self.assertEqual(json.loads(Path(run_dir, "scenario.json").read_text())["fault_ids"], ["F2"])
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

    def test_a_directory_that_holds_the_files_of_a_run_is_refused_and_nothing_is_replaced(self):
        from p18.adapters.run_record import RUN_FILES, check_new, write_run

        sc = scenario("sc-01-follower-restart.json")
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = os.path.join(tmp, "run")
            run_scenario(sc, run_dir)
            before = {name: Path(run_dir, name).read_bytes() for name in os.listdir(run_dir)}
            with self.assertRaises(FileExistsError) as refused:
                run_scenario(sc, run_dir)  # again, into the same directory
            self.assertIn("verdict.json", str(refused.exception))
            self.assertIn("a run asks for a directory that is new", str(refused.exception))
            with self.assertRaises(FileExistsError):
                write_run(run_dir, sc, history(), Report("x"), 2)
            self.assertEqual({name: Path(run_dir, name).read_bytes() for name in os.listdir(run_dir)}, before)  # not a byte changed
            for name in RUN_FILES:  # any one of the files is enough
                with self.subTest(name):
                    only = os.path.join(tmp, "only-" + name)
                    os.makedirs(only)
                    Path(only, name).write_text("from an earlier run")
                    with self.assertRaises(FileExistsError):
                        check_new(only)
                    self.assertEqual(Path(only, name).read_text(), "from an earlier run")

    def test_a_directory_that_is_new_or_empty_or_holds_other_files_is_fine(self):
        from p18.adapters.run_record import check_new

        with tempfile.TemporaryDirectory() as tmp:
            check_new(os.path.join(tmp, "missing"))
            check_new(tmp)
            Path(tmp, "notes.txt").write_text("not a file of a run")
            check_new(tmp)
            Path(tmp, "events-n0.jsonl").write_text("{}\n")  # the event files of the nodes are written by the nodes before the run is recorded
            check_new(tmp)
            with self.assertRaises(FileExistsError):
                check_new(tmp, events=["n0"])  # the simulator writes them itself: a file of an earlier run is in the way
            with self.assertRaises(FileExistsError):
                check_new(tmp, any_events=True)  # the Ray runner has the nodes append to them, so any old one would be mixed in

    def test_a_run_on_ray_is_refused_before_it_starts_not_after_it_ends(self):
        from p18.adapters.scenario_ray import run_scenario_ray

        sc = scenario("sc-01-follower-restart.json")
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "events-n0.jsonl").write_text("{}\n")
            with self.assertRaises(FileExistsError):
                run_scenario_ray(sc, tmp)  # needs no Ray: the directory is checked first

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
