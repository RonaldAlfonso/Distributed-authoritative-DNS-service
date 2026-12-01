"""The Phase 1 prototype as a command (``adapters/ray_demo.py``).

The parts that do not need Ray run everywhere: the arguments, the keys, the printing, and the steps of the demonstration against a fake group. The
tests that start real actors need Ray and are skipped without it:

    PYTHONPATH=src ~/.venvs/p18-ray/bin/python -m unittest tests.test_ray_demo
"""
import importlib.util
import io
import os
import re
import shutil
import stat
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

from p18.adapters import ray_demo
from p18.adapters.admin_client import Answer
from p18.adapters.dns_frontend import DnsFrontend
from p18.core.codec import A, CLASS_IN, Header, Message, Question, ResourceRecord, TYPE_A
from p18.core.names import parse_name

from tests.test_frontend import VIEW

HAS_RAY = importlib.util.find_spec("ray") is not None


def n(text):
    return parse_name(text)[0]


def reply(rcode=0, address=b"\xc0\x00\x02\x0a", aa=True):
    answers = (ResourceRecord(n("www.example.test."), TYPE_A, CLASS_IN, 60, A(address)),) if address else ()
    return Message(Header(id=7, qr=True, aa=aa, rcode=rcode), (Question(n("www.example.test."), TYPE_A, CLASS_IN),), answers=answers)


class ArgumentsTest(unittest.TestCase):
    def run_main(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        return ray_demo.main(list(argv), out, err), out.getvalue(), err.getvalue()

    def test_a_group_has_an_odd_number_of_nodes_from_3_to_9(self):
        for bad in ("1", "2", "4", "10", "0", "-3"):
            code, out, err = self.run_main("--nodes", bad)
            self.assertEqual(code, 2, bad)
            self.assertIn("odd number of nodes", err)
            self.assertEqual(out, "")

    def test_without_ray_the_command_says_how_to_get_it_and_starts_nothing(self):
        with mock.patch.object(ray_demo.importlib.util, "find_spec", lambda name: None):
            code, out, err = self.run_main("--exit-after-demo")
        self.assertEqual(code, 2)
        self.assertIn("pip install ray", err)
        self.assertEqual(out, "")

    def test_the_module_can_be_imported_without_ray(self):
        import ast
        import pathlib

        tree = ast.parse(pathlib.Path(ray_demo.__file__).read_text(encoding="utf-8"))
        top = [node for node in tree.body if isinstance(node, (ast.Import, ast.ImportFrom))]
        names = {a.name for node in top if isinstance(node, ast.Import) for a in node.names} | {node.module for node in top if isinstance(node, ast.ImportFrom)}
        self.assertNotIn("ray", names)
        self.assertNotIn("p18.adapters.cluster", names, "RayCluster is imported when the command starts, so this module loads with no Ray")


class KeysTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="p18-rd-")
        self.addCleanup(lambda: shutil.rmtree(self.dir, ignore_errors=True))

    def test_the_keys_are_private_files_and_the_credentials_are_readable_by_the_client(self):
        credentials = ray_demo.make_keys(self.dir)
        for name in ("admin-keys.json", "root.json"):
            self.assertEqual(stat.S_IMODE(os.stat(os.path.join(self.dir, "keys", name)).st_mode), 0o600, name)
        key_id, secret = ray_demo.load_credentials(credentials)
        self.assertEqual(key_id, ray_demo.ROOT_KEY_ID)
        self.assertEqual(len(secret), 32)

    def test_a_second_call_keeps_the_keys_of_the_first(self):
        first = ray_demo.make_keys(self.dir)
        def read():
            with open(first, "rb") as handle:
                return handle.read()

        before = read()
        ray_demo.make_keys(self.dir)
        self.assertEqual(read(), before)

    def test_missing_or_invalid_credentials_are_a_demo_error_with_the_reason(self):
        with self.assertRaises(ray_demo.DemoError) as caught:
            ray_demo.load_credentials(os.path.join(self.dir, "nope.json"))
        self.assertIn("cannot read", str(caught.exception))
        bad = os.path.join(self.dir, "bad.json")
        with open(bad, "w") as handle:
            handle.write("{}")
        with self.assertRaises(ray_demo.DemoError):
            ray_demo.load_credentials(bad)


class PrintingTest(unittest.TestCase):
    def test_an_answer_is_its_rcode_its_addresses_and_aa(self):
        self.assertEqual(ray_demo.answer_text(reply()), "NOERROR 192.0.2.10 aa")
        self.assertEqual(ray_demo.answer_text(reply(rcode=2, address=None, aa=False)), "SERVFAIL (no records)")
        self.assertEqual(ray_demo.answer_text(reply(rcode=3, address=None)), "NXDOMAIN (no records) aa")
        self.assertEqual(ray_demo.answer_text(None), "no answer")

    def test_the_status_table_shows_a_node_that_is_down_and_one_that_is_not(self):
        table = ray_demo.format_status({"n0": None, "n1": {"role": "leader", "regime": "fresh", "term": 3, "leader": "n1", "last_applied": 9}})
        lines = table.splitlines()
        self.assertEqual(lines[0].split(), ["node", "role", "regime", "term", "leader", "applied"])
        self.assertEqual(lines[1].split(), ["n0", "down"])
        self.assertEqual(lines[2].split(), ["n1", "leader", "fresh", "3", "n1", "9"])

    def test_dig_asks_a_real_front_end_over_udp_and_a_port_nobody_listens_on_is_none(self):
        frontend = DnsFrontend("127.0.0.1", 0, lambda: VIEW)
        frontend.start()
        self.addCleanup(frontend.stop)
        found = ray_demo.dig(frontend.address[1], "www.example.com.")
        self.assertEqual((found.header.rcode, found.header.aa, len(found.answers)), (0, True, 1))
        self.assertIsNone(ray_demo.dig(9, "www.example.com.", timeout=0.2))

    def test_submit_prints_the_outcome_and_says_whether_the_change_was_accepted(self):
        class Client:
            def __init__(self, result):
                self.result = result

            def submit(self, op_id, op):
                return self.result

        out = io.StringIO()
        self.assertTrue(ray_demo.submit(Client((Answer(200, {"status": "accepted", "code": "applied"}), None)), "a", {}, out))
        self.assertFalse(ray_demo.submit(Client((Answer(409, {"status": "rejected", "code": "cname_conflict"}), None)), "b", {}, out))
        self.assertFalse(ray_demo.submit(Client((None, "no answer from the node")), "c", {}, out))
        self.assertFalse(ray_demo.submit(Client((Answer(200, {"status": "unknown"}), None)), "d", {}, out), "only accepted is accepted")
        text = out.getvalue()
        self.assertIn("HTTP 200  accepted applied", text)
        self.assertIn("HTTP 409  rejected cname_conflict", text)
        self.assertIn("no trusted answer: no answer from the node", text)


class FakeCluster:
    """The surface the demonstration uses, with a record of what it was asked to do."""

    def __init__(self, stable=True, ids=("n0", "n1", "n2")):
        self.ids, self.stable, self.events, self.down = list(ids), stable, [], set()

    def wait_until(self, condition, timeout=30.0, step=0.1):
        return self.stable

    def leader(self):
        return "n1"

    def all_fresh(self, ids=None):
        return True

    def status(self, node):
        return None if node in self.down else {"role": "leader" if node == "n1" else "follower", "regime": "fresh", "term": 1, "leader": "n1", "last_applied": 4}

    def statuses(self):
        return {i: self.status(i) for i in self.ids}

    def dns_port(self, node):
        return 5000 + self.ids.index(node)

    def admin_port(self, node):
        return 6000 + self.ids.index(node)

    def stop_node(self, node):
        self.events.append(("stop", node))
        self.down.add(node)

    def start_node(self, node):
        self.events.append(("start", node))
        self.down.discard(node)


class DemoStepsTest(unittest.TestCase):
    def run_demo(self, cluster, accept=True, answers=True, **options):
        cluster_ref = cluster

        class Client:
            def __init__(self, host, port, key_id, secret, timeout=15):
                self.port = port

            def submit(self, op_id, op):
                cluster_ref.events.append(("write", op_id, self.port))
                return (Answer(200, {"status": "accepted", "code": "applied"}), None) if accept else (Answer(409, {"status": "rejected", "code": "x"}), None)

        out = io.StringIO()
        with mock.patch.object(ray_demo, "AdminClient", Client), mock.patch.object(ray_demo, "dig", lambda port, name, timeout=1.5: reply() if answers else None), \
                mock.patch.object(ray_demo.time, "sleep", lambda s: None):
            result = ray_demo.run_demo(cluster, ("root-1", b"s" * 32), out, wait=0.3, **options)
        return result, out.getvalue()

    def test_the_whole_demonstration_with_the_kill_and_the_restart_of_a_follower(self):
        cluster = FakeCluster()
        ok, text = self.run_demo(cluster)
        self.assertTrue(ok)
        for step in ("1. waiting for a leader", "2. writing through the administrative endpoint of the leader (n1)", "3. asking every node", "4. killing the Ray actor",
                     "5. state of every node"):
            self.assertIn(step, text)
        kinds = [e[0] for e in cluster.events]
        self.assertEqual(kinds, ["write", "write", "write", "stop", "write", "start"], "three writes, then the kill, a write while it is down, the restart")
        victim = [e[1] for e in cluster.events if e[0] == "stop"][0]
        self.assertNotEqual(victim, "n1", "the leader is not the node that is killed")
        self.assertTrue(all(e[2] == 6001 for e in cluster.events if e[0] == "write"), "every write goes to the administrative endpoint of the leader")
        self.assertIn("starting %s again on its own files" % victim, text)
        self.assertIn("on purpose", text, "the message of Ray about a dead worker is explained before it appears")
        self.assertEqual(text.count("NOERROR 192.0.2.10 aa"), 4, "three nodes asked, and the restarted one for the record written while it was down")

    def test_no_failure_skips_the_kill(self):
        cluster = FakeCluster()
        ok, text = self.run_demo(cluster, failure=False)
        self.assertTrue(ok)
        self.assertEqual([e[0] for e in cluster.events], ["write", "write", "write"])
        self.assertNotIn("4. killing", text)

    def test_a_group_that_never_becomes_stable_stops_the_demonstration_at_step_1(self):
        cluster = FakeCluster(stable=False)
        ok, text = self.run_demo(cluster)
        self.assertFalse(ok)
        self.assertEqual(cluster.events, [])
        self.assertIn("did not become stable", text)

    def test_a_refused_write_or_a_node_that_does_not_answer_makes_the_demonstration_fail(self):
        self.assertFalse(self.run_demo(FakeCluster(), accept=False)[0])
        self.assertFalse(self.run_demo(FakeCluster(), answers=False)[0])

    def test_the_usage_text_has_a_dig_line_for_every_node_and_the_admin_commands(self):
        text = ray_demo.usage_text(FakeCluster(), "/k/root.json")
        for i in range(3):
            self.assertIn("dig @127.0.0.1 -p %d www.example.test." % (5000 + i), text)
        self.assertIn("p18.adapters.admin_client --node 127.0.0.1:6000 --credentials /k/root.json status", text)
        self.assertIn("Ctrl-C", text)


@unittest.skipUnless(HAS_RAY, "Ray is not installed")
class OnRayTest(unittest.TestCase):
    def test_the_command_runs_the_whole_demonstration_on_real_actors_and_removes_its_files(self):
        before = {d for d in os.listdir(tempfile.gettempdir()) if d.startswith("p18-ray-")}
        out, err = io.StringIO(), io.StringIO()
        code = ray_demo.main(["--exit-after-demo", "--wait", "60"], out, err)
        text = out.getvalue()
        self.assertEqual((code, err.getvalue()), (0, ""), text)
        self.assertIn("the demonstration did what it should", text)
        self.assertEqual(len(re.findall(r"NOERROR 192\.0\.2\.10 aa", text)), 3)
        self.assertIn("NOERROR 192.0.2.20 aa", text)
        self.assertEqual({d for d in os.listdir(tempfile.gettempdir()) if d.startswith("p18-ray-")}, before)

    def test_the_nodes_stay_up_for_the_user_until_the_command_is_stopped_and_a_given_directory_is_kept(self):
        directory = tempfile.mkdtemp(prefix="p18-rd-keep-")
        self.addCleanup(lambda: shutil.rmtree(directory, ignore_errors=True))
        out, err, stop, result = io.StringIO(), io.StringIO(), threading.Event(), []
        thread = threading.Thread(target=lambda: result.append(ray_demo.main(["--no-demo", "--dir", directory], out, err, stop)))
        thread.start()
        end = time.monotonic() + 90
        while "Press Ctrl-C" not in out.getvalue() and time.monotonic() < end and thread.is_alive():
            time.sleep(0.5)
        try:
            self.assertIn("Press Ctrl-C", out.getvalue(), err.getvalue())
            ports = re.findall(r"dig @127\.0\.0\.1 -p (\d+) www", out.getvalue())
            self.assertEqual(len(ports), 3)
            self.assertIsNotNone(ray_demo.dig(int(ports[0]), "www.example.test."), "a node answers while the command waits")
        finally:
            stop.set()
            thread.join(60)
        self.assertEqual(result, [0])
        self.assertTrue(os.path.exists(os.path.join(directory, "keys", "root.json")))
        self.assertTrue(os.path.isdir(os.path.join(directory, "data")))


if __name__ == "__main__":
    unittest.main()
