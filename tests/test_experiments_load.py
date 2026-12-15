"""The load generator of EXP-7 against a real front end (no Ray), and the tables of EXP-6 and EXP-7."""
import unittest

from p18.adapters.dns_frontend import DnsFrontend
from p18.adapters.experiments_load import exp6_once, exp7, markdown_rows, rate_probe

from tests.test_frontend import VIEW


class RateProbeTest(unittest.TestCase):
    def serve(self, **options):
        frontend = DnsFrontend("127.0.0.1", 0, lambda: VIEW, **options)
        frontend.start()
        self.addCleanup(frontend.stop)
        return frontend.address[1]

    def test_it_sends_at_the_rate_asked_and_reads_every_answer(self):
        port = self.serve()
        got = rate_probe(port, 300, 1.5, name="www.example.com.")
        self.assertTrue(400 <= got["sent"] <= 480, got)
        self.assertEqual((got["malformed"], got["refused"], got["servfail"]), (0, 0, 0))
        self.assertGreaterEqual(got["received"], got["sent"] * 0.98)
        self.assertLess(got["p99_ms"], 50)
        self.assertLessEqual(got["p50_ms"], got["p99_ms"])

    def test_refusals_and_servfails_are_counted_apart_from_answers(self):
        port = self.serve()
        refused = rate_probe(port, 100, 1.0, name="www.other.org.")  # not a zone of this node
        self.assertEqual((refused["refused"] > 0, refused["malformed"]), (True, 0))
        self.assertEqual(refused["refused"], refused["received"])

    def test_a_node_that_sheds_load_with_a_header_only_refused_is_not_malformed(self):
        import threading

        gate = threading.Event()
        frontend = DnsFrontend("127.0.0.1", 0, lambda: gate.wait(5) and VIEW, udp_workers=1, queue_size=1)  # the only worker waits for the gate: the queue fills
        frontend.start()
        self.addCleanup(frontend.stop)
        timer = threading.Timer(0.8, gate.set)
        timer.start()
        self.addCleanup(timer.cancel)
        got = rate_probe(frontend.address[1], 500, 1.0, name="www.example.com.")
        self.assertGreater(got["refused"], 100, got)  # shed at the reader, with no question section in the answer
        self.assertEqual(got["malformed"], 0, got)

    def test_a_node_that_answers_nothing_gives_no_latency(self):
        got = rate_probe(1, 50, 1.0, name="www.example.com.")  # nothing listens on port 1
        self.assertEqual((got["received"], got["p99_ms"], got["malformed"]), (0, None, 0))
        self.assertGreater(got["sent"], 0)


class TablesTest(unittest.TestCase):
    def test_the_rows_of_exp7(self):
        row = {"rate": 1000, "achieved_rate": 998.4, "sent": 10000, "received": 9990, "refused": 0, "servfail": 0, "malformed": 0, "p50_ms": 0.3, "p99_ms": 1.2, "max_ms": 4.0}
        lines = markdown_rows({"experiment": "EXP-7", "rows": [row, {**row, "rate": 4000, "p99_ms": None, "max_ms": None}]})
        self.assertEqual(len(lines), 4)
        self.assertIn("| 1000 /s | 998 /s | 99.9% | 0 | 0 | 0 | 0.30 | 1.20 | 4.00 |", lines[2])
        self.assertTrue(lines[3].endswith("| - | - |"))

    def test_the_rows_of_exp6(self):
        row = {"inflight": 4, "writes": 1000, "runs": 3, "accepted": [1000, 1000, 1000], "limited": [0, 0, 0], "per_second": {50: 210.4, 100: 230.0}, "latency_ms_p50_of_runs": {50: 18.2, 100: 20.1}, "latency_ms_p99_of_runs": {50: 40.0, 100: 55.0}}
        lines = markdown_rows({"experiment": "EXP-6", "rows": [row]})
        self.assertIn("| 4 | 1000 | 3 | 1000, 1000, 1000 | 0, 0, 0 | 210 / 230 | 18.2 / 20.1 | 40.0 / 55.0 |", lines[2])

    def test_the_section_of_exp6_says_what_limit_the_leader_had(self):
        from p18.adapters import experiments, run_record

        row = {"inflight": 1, "writes": 10, "runs": 1, "accepted": [10], "limited": [0], "per_second": {50: 1.0, 100: 1.0}, "latency_ms_p50_of_runs": {50: 1.0, 100: 1.0}, "latency_ms_p99_of_runs": {50: 1.0, 100: 1.0}, "pass": True}
        result = {"experiment": "EXP-6", "question": "q", "level": 3, "rows": [row]}
        self.assertIn("Limit of the leader: 100 writes a second.", experiments.markdown({**result, "write_rate": 100}, run_record.conditions(3)))
        self.assertIn("Limit of the leader: none.", experiments.markdown({**result, "write_rate": None}, run_record.conditions(3)))

    def test_a_write_the_limit_refused_is_told_from_a_write_that_failed(self):
        from p18.adapters import experiments_load as load
        from p18.adapters.admin_client import Answer

        class Client:  # stands for the signing client: ``submit`` gives ``(Answer, None)``, or ``(None, why)`` when there was no answer
            def __init__(self, answer):
                self.answer = answer

            def submit(self, op_id, op):
                return self.answer, None if self.answer is not None else "timed out"

        cases = [(Answer(200, {"status": "accepted"}), (True, False)), (Answer(429, {"status": "refused", "code": "rate_limited"}), (False, True)),
                 (Answer(429, {"error": "busy"}), (False, False)), (Answer(503, {"status": "refused", "code": "no_leader"}), (False, False)), (None, (False, False))]
        for answer, expected in cases:
            _, accepted, limited = load._write_over_http(Client(answer), "id", 1)
            self.assertEqual((accepted, limited), expected, answer)

if __name__ == "__main__":
    unittest.main()


class OnProcessesTest(unittest.TestCase):
    """EXP-6 and EXP-7 on a group of the processes of the service: signed writes over HTTP and UDP queries, with no Ray."""

    def test_exp6_every_write_is_a_signed_request_the_leader_accepts(self):
        rows = exp6_once(20, (1, 4))
        self.assertEqual([(r["inflight"], r["writes"], r["accepted"]) for r in rows], [(1, 20, 20), (4, 20, 20)])
        for row in rows:
            self.assertGreater(row["per_second"], 0)
            self.assertLessEqual(row["latency_ms"][50], row["latency_ms"][99])

    def test_exp7_one_node_answers_the_rate_asked_and_nothing_is_malformed(self):
        result = exp7(rates=(200,), seconds=1, progress=lambda text: None)
        (row,) = result["rows"]
        self.assertEqual((row["rate"], row["malformed"], row["pass"]), (200, 0, True))
        self.assertGreater(row["received"], row["sent"] * 0.9)
        self.assertEqual(row["refused"], 0)

    def test_the_experiments_load_does_not_import_ray(self):
        import ast
        import pathlib

        import p18.adapters.experiments_load as module

        imported = set()
        for node in ast.walk(ast.parse(pathlib.Path(module.__file__).read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                imported.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imported.add(("." * node.level) + (node.module or ""))
        self.assertFalse({m for m in imported if m.split(".")[0] == "ray" or m.endswith("cluster") and not m.endswith("livecluster")}, imported)
