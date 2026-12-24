"""El observador: lo que junta del despliegue, de Docker, del estado de cada nodo y de sus archivos de eventos."""
import json
import os
import shutil
import tempfile
import unittest

from p18ui import observer
from p18ui.commands import Settings
from p18ui.observer import EventTail, Observer


def deployment(name="p18t", count=3):
    return {"name": name, "network": name + "-net", "image": "p18-node-go:latest",
            "nodes": [{"id": "n%d" % i, "container": "%s-n%d" % (name, i), "ip": "10.77.0.%d" % (10 + i), "dns_port": 5400 + i,
                       "admin_port": 8900 + i} for i in range(1, count + 1)]}


class FakeApi:
    def __init__(self):
        self.statuses, self.asked, self.forgotten = {}, [], 0

    def status(self, port):
        self.asked.append(port)
        return self.statuses.get(port)

    def forget(self):
        self.forgotten += 1


class FakeDocker:
    def __init__(self):
        self.containers, self.calls = {}, 0

    def __call__(self, name):
        self.calls += 1
        return dict(self.containers)


def status(role, term=1, leader="n1", sent=None, **extra):
    counters = {"frame_sent,type=%s" % t: n for t, n in (sent or {}).items()}
    counters["queries_total"] = 5  # otro contador: no es un mensaje
    return dict({"role": role, "term": term, "leader": leader, "regime": "fresh", "commit_index": 3, "last_applied": 3, "counters": counters}, **extra)


class ObserverTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir)
        self.settings = Settings(root="/repo", group_dir=self.dir, name="p18t")
        self.api, self.docker = FakeApi(), FakeDocker()
        self.now = [1000.0]
        self.obs = Observer(self.settings, self.api, docker=self.docker, clock=lambda: self.now[0])
        self.addCleanup(self.obs.stop)

    def deploy(self, state=None):
        state = state or deployment()
        with open(self.settings.deployment, "w") as handle:
            json.dump(state, handle)
        for node in state["nodes"]:
            self.docker.containers[node["container"]] = {"state": "running", "networks": [state["network"]]}
        return state

    def event(self, node, **fields):
        path = os.path.join(self.dir, "data", node, "events.jsonl")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a") as handle:
            handle.write(json.dumps(dict(fields, node=node)) + "\n")

    def poll(self):
        self.now[0] += 1.0
        self.obs.poll()

    def test_without_a_deployment_there_is_no_group(self):
        self.obs.poll()
        self.assertEqual(self.obs.snapshot()["deployed"], False)
        self.assertIsNone(self.obs.leader())

    def test_roles_states_and_the_leader(self):
        self.deploy()
        self.api.statuses = {8901: status("leader"), 8902: status("follower"), 8903: status("follower")}
        self.poll()
        snap = self.obs.snapshot()
        self.assertTrue(snap["deployed"])
        self.assertEqual([n["docker"] for n in snap["nodes"]], ["running"] * 3)
        self.assertEqual(snap["nodes"][0]["status"]["role"], "leader")
        self.assertNotIn("counters", snap["nodes"][0]["status"])  # la página no necesita los contadores crudos
        self.assertEqual(self.obs.leader(), "n1")
        self.assertEqual(self.obs.follower(), "n2")

    def test_a_node_off_the_network_is_isolated_and_is_not_asked(self):
        self.deploy()
        self.docker.containers["p18t-n2"] = {"state": "running", "networks": []}
        self.docker.containers["p18t-n3"] = {"state": "exited", "networks": []}
        self.api.statuses = {8901: status("leader"), 8902: status("follower")}
        self.poll()
        snap = self.obs.snapshot()
        self.assertEqual([n["docker"] for n in snap["nodes"]], ["running", "isolated", "exited"])
        self.assertEqual(self.api.asked, [8901])
        self.assertIsNone(snap["nodes"][1]["status"])

    def test_a_container_that_does_not_exist_is_missing(self):
        self.deploy()
        del self.docker.containers["p18t-n3"]
        self.poll()
        self.assertEqual(self.obs.snapshot()["nodes"][2]["docker"], "missing")

    def test_the_messages_are_the_difference_between_two_readings(self):
        self.deploy()
        self.api.statuses = {8901: status("leader", sent={"AppendEntries": 10})}
        self.poll()
        self.assertIsNone(self.obs.snapshot()["nodes"][0]["rates"])  # una lectura sola no dice cuántos se mandaron
        self.api.statuses = {8901: status("leader", sent={"AppendEntries": 16, "InstallSnapshot": 1})}
        self.poll()
        rates = self.obs.snapshot()["nodes"][0]["rates"]
        self.assertEqual(rates["sent"]["AppendEntries"], 6)
        self.assertEqual(rates["sent"]["InstallSnapshot"], 1)
        self.assertEqual(rates["sent"]["RequestVote"], 0)

    def test_docker_is_read_once_a_second_unless_refreshed(self):
        self.deploy()
        self.obs.poll()
        self.obs.poll()  # el reloj no avanzó
        self.assertEqual(self.docker.calls, 1)
        self.obs.refresh()
        self.assertEqual(self.docker.calls, 2)

    def test_events_become_lines_and_arrive_once(self):
        self.deploy()
        self.event("n1", t=1.0, event="role", role="leader", term=1)
        self.event("n2", t=1.1, event="role", role="follower", term=1, leader="n1")
        self.event("n2", t=1.2, event="something_else")
        self.poll()
        snap = self.obs.snapshot()
        texts = [e["text"] for e in snap["events"]]
        self.assertEqual(texts, ["n1 ganó la elección: líder del término 1", "n2 es seguidor del término 1 (líder: n1)"])
        self.poll()
        self.assertEqual(self.obs.snapshot(snap["seq"])["events"], [])
        self.event("n3", t=2.0, event="stop", reason="SIGTERM")
        self.poll()
        self.assertEqual([e["text"] for e in self.obs.snapshot(snap["seq"])["events"]], ["n3 se detuvo: SIGTERM"])

    def test_the_journey_of_an_operation(self):
        self.deploy()
        self.event("n2", t=1.0, event="op", op_id="op1", stage="replied", status="refused", code="not_leader")
        self.event("n1", t=1.1, event="op", op_id="op1", stage="appended", index=4, term=1)
        self.event("n1", t=1.2, event="op", op_id="op1", stage="applied", index=4, accepted=True, code="applied", version=2)
        self.event("n3", t=1.25, event="op", op_id="op1", stage="applied", index=4, accepted=True, code="applied", version=2)
        self.event("n1", t=1.3, event="op", op_id="op1", stage="replied", status="accepted", code="applied")
        self.poll()
        (op,) = self.obs.snapshot()["ops"]
        self.assertEqual(op["appended"]["node"], "n1")
        self.assertEqual(op["appended"]["index"], 4)
        self.assertEqual(sorted(op["applied"]), ["n1", "n3"])
        self.assertEqual(op["refused"], [{"node": "n2", "t": 1.0, "code": "not_leader"}])
        self.assertEqual(op["replied"]["status"], "accepted")

    def test_a_new_group_forgets_the_old_one(self):
        self.deploy()
        self.api.statuses = {8901: status("leader")}
        self.poll()
        self.assertEqual(self.obs.leader(), "n1")
        self.deploy(deployment(name="p18u"))
        self.api.statuses = {}
        self.poll()
        self.assertIsNone(self.obs.leader())
        self.assertEqual(self.obs.snapshot()["name"], "p18u")
        self.assertGreaterEqual(self.api.forgotten, 2)


class EventTailTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir)
        self.path = os.path.join(self.dir, "events.jsonl")
        self.tail = EventTail()

    def write(self, text, mode="a"):
        with open(self.path, mode) as handle:
            handle.write(text)

    def test_a_missing_file_has_no_events(self):
        self.assertEqual(self.tail.read("n1", self.path), [])

    def test_a_half_written_line_waits_for_its_end(self):
        self.write('{"a": 1}\n{"b"')
        self.assertEqual(self.tail.read("n1", self.path), [{"a": 1}])
        self.write(': 2}\nnot json\n[1]\n')
        self.assertEqual(self.tail.read("n1", self.path), [{"b": 2}])

    def test_a_rotated_file_is_read_from_the_start(self):
        self.write('{"a": 1}\n{"a": 2}\n')
        self.tail.read("n1", self.path)
        self.write('{"c": 3}\n', mode="w")
        self.assertEqual(self.tail.read("n1", self.path), [{"c": 3}])


class DescribeTest(unittest.TestCase):
    def test_every_kind_the_node_writes(self):
        cases = [({"event": "role", "role": "candidate", "term": 2}, "se postula"),
                 ({"event": "role", "role": "follower", "term": 2}, "no escucha a ningún líder"),
                 ({"event": "op", "stage": "applied", "op_id": "x", "accepted": False, "index": 3, "code": "zone_missing"}, "rechazó al aplicar"),
                 ({"event": "snapshot", "index": 9}, "snapshot"), ({"event": "snapshot_installed", "index": 9}, "instaló"),
                 ({"event": "recovery", "note": "log 4"}, "al arrancar"), ({"event": "joined"}, "puede votar"),
                 ({"event": "divergence", "zone": "x.", "version": 2}, "no coincide"), ({"event": "error", "where": "store"}, "error")]
        for event, part in cases:
            self.assertIn(part, observer.describe(dict(event, node="n1")), event)
        self.assertIsNone(observer.describe({"event": "tick"}))

    def test_message_counts_take_only_the_raft_messages(self):
        counts = observer.message_counts({"frame_sent,type=AppendEntries": 3, "frame_received,type=VoteReply": 1, "frame_sent,type=Bogus": 9,
                                          "queries_total": 4})
        self.assertEqual(counts, {"sent": {"AppendEntries": 3}, "received": {"VoteReply": 1}})


class DockerStatesTest(unittest.TestCase):
    def test_the_lines_of_docker_ps(self):
        class Done:
            returncode, stdout = 0, "p18t-n1|running|p18t-net\np18t-n2|exited|\nbad line\n"
        seen = []
        states = observer.docker_states("p18t", run=lambda argv, **kw: seen.append(argv) or Done())
        self.assertEqual(states, {"p18t-n1": {"state": "running", "networks": ["p18t-net"]}, "p18t-n2": {"state": "exited", "networks": []}})
        self.assertIn("name=^p18t-", seen[0])

    def test_without_docker_there_are_no_containers(self):
        def missing(argv, **kw):
            raise FileNotFoundError("docker")
        self.assertEqual(observer.docker_states("p18t", run=missing), {})


if __name__ == "__main__":
    unittest.main()
