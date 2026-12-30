"""La consola: qué pasos arma cada acción, cada tarjeta del recorrido, y el servidor HTTP que cuida quién pregunta."""
import http.client
import json
import threading
import unittest
from unittest import mock

from p18ui import commands, guide
from p18ui.app import Console, ConsoleServer
from p18ui.commands import Settings
from p18ui.messages import MESSAGES, Conflict, Invalid, render

S = Settings(root="/repo", group_dir="/tmp/p18", python="/usr/bin/python3", name="p18t")


def deployment(count=5):
    return {"name": "p18t", "network": "p18t-net", "image": "p18-node-go:latest",
            "nodes": [{"id": "n%d" % i, "container": "p18t-n%d" % i, "ip": "10.77.0.%d" % (10 + i), "dns_port": 5400 + i,
                       "admin_port": 8900 + i} for i in range(1, count + 1)]}


class FakeObserver:
    """Lo que la consola le pregunta al observador, fijado por el test."""

    def __init__(self, dep=None, leader="n1", follower="n2", states=None):
        self.dep, self._leader, self._follower = dep, leader, follower
        self.states = states or {}
        self.version, self.refreshed = 0, 0

    def deployment(self):
        return self.dep

    def leader(self):
        return self._leader

    def follower(self):
        return self._follower

    def snapshot(self, since=0):
        if self.dep is None:
            return {"deployed": False, "nodes": [], "events": [], "ops": [], "seq": 0}
        return {"deployed": True, "nodes": [{"id": n["id"], "docker": self.states.get(n["id"], "running")} for n in self.dep["nodes"]],
                "events": [], "ops": [], "seq": 0}

    def refresh(self):
        self.refreshed += 1

    def start(self):
        pass

    def stop(self):
        pass


class FakeJob:
    def __init__(self, job_id, label, kind, steps, meta):
        self.id, self.label, self.kind, self.steps, self.meta = job_id, label, kind, steps, meta


class FakeRunner:
    """Guarda los trabajos en vez de correrlos."""

    def __init__(self):
        self.jobs, self.interrupted, self.version, self.busy = [], [], 0, []

    def submit(self, label, kind, steps, meta=None):
        job = FakeJob(len(self.jobs) + 1, label, kind, steps, meta or {})
        self.jobs.append(job)
        return job

    def running(self):
        return self.busy

    def snapshot(self):
        return [{"id": j.id, "label": j.label, "kind": j.kind} for j in reversed(self.jobs)]

    def detail(self, job_id):
        return {"id": job_id} if 0 < job_id <= len(self.jobs) else None

    def interrupt(self, job_id, grace=30.0):
        if 0 < job_id <= len(self.jobs):
            self.interrupted.append(job_id)
            return True
        return False


class FakeApi:
    def __init__(self, zones=None):
        self.zones = zones or {}

    def zone(self, port, name):
        return self.zones.get(port)

    def status(self, port):
        return None

    def forget(self):
        pass


def make(dep="default", **kwargs):
    obs = FakeObserver(deployment() if dep == "default" else dep, **kwargs)
    runner = FakeRunner()
    return Console(S, runner=runner, api=FakeApi(), observer=obs, observe=False), runner, obs


def problem(call, *args):
    try:
        call(*args)
    except (Invalid, Conflict) as error:
        return type(error).__name__, error.key
    raise AssertionError("no se rechazó")


def argv(console, action, params=None):
    return [st.command.argv for st in console.plan(action, params or {})[2]]


class PlanTest(unittest.TestCase):
    def test_up_needs_no_group_and_a_valid_size(self):
        console, _, _ = make(dep=None)
        title, kind, steps = console.plan("up", {"nodes": "7"})
        self.assertEqual((title, kind), ("Levantar 7 nodos", "group"))
        self.assertIn("--nodes", steps[0].command.argv)
        self.assertEqual(problem(console.plan, "up", {"nodes": 4}), ("Invalid", "nodes_size"))
        console, _, _ = make()
        self.assertEqual(problem(console.plan, "up", {}), ("Conflict", "group_exists"))

    def test_without_a_group_the_actions_say_so(self):
        console, _, _ = make(dep=None)
        for action in ("status", "down", "write", "node", "example_zone"):
            self.assertEqual(problem(console.plan, action, {}), ("Conflict", "no_group"), action)

    def test_resize_is_down_with_purge_then_up(self):
        console, _, _ = make()
        steps = argv(console, "resize", {"nodes": 3})
        self.assertEqual(steps[0][-2:], ("down", "--purge"))
        self.assertIn("up", steps[1])
        console, _, _ = make(dep=None)
        self.assertEqual(len(argv(console, "resize", {"nodes": 3})), 1)

    def test_down_purges_only_when_asked(self):
        console, _, _ = make()
        self.assertEqual(argv(console, "down", {"purge": "no"})[0][-1], "down")
        self.assertEqual(argv(console, "down", {"purge": "sí"})[0][-1], "--purge")

    def test_a_write_by_all_nodes_or_by_one(self):
        console, _, _ = make()
        (everyone,) = argv(console, "write", {"name": "www", "address": "192.0.2.9"})
        self.assertEqual(everyone.count("--node"), 5)
        (one,) = argv(console, "write", {"via": "n3"})
        self.assertEqual(one.count("--node"), 1)
        self.assertIn("n3=127.0.0.1:8903", one)
        (follower,) = argv(console, "write", {"via": "un seguidor"})
        self.assertIn("n2=127.0.0.1:8902", follower)
        self.assertEqual(problem(console.plan, "write", {"address": "192.0.2.1, 192.0.2.2"}), ("Invalid", "one_address"))
        self.assertEqual(problem(console.plan, "write", {"via": "n8"}), ("Invalid", "no_node"))

    def test_a_write_step_accepts_a_refusal_as_an_answer(self):
        console, _, _ = make()
        (step,) = console.plan("write", {})[2]
        self.assertEqual(step.ok_codes, (0, 1))  # admin_client sale con 1 cuando el nodo rechaza: es una respuesta, no una falla de la consola

    def test_each_write_has_its_own_id_and_a_preview_has_none(self):
        console, _, _ = make()
        first, second = argv(console, "write", {})[0], argv(console, "write", {})[0]
        self.assertNotEqual(first[-2], second[-2])
        self.assertEqual(console.plan("write", {}, preview=True)[2][0].command.argv[-2], "ui-ID")

    def test_the_example_zone_is_three_writes(self):
        console, _, _ = make()
        steps = argv(console, "example_zone")
        self.assertEqual([json.loads(a[-1])["kind"] for a in steps], ["create_zone", "put_rrset", "put_rrset"])

    def test_leader_and_follower_are_resolved_now(self):
        console, _, _ = make(leader="n4", follower="n5")
        self.assertEqual(argv(console, "node", {"op": "kill", "node": "líder"})[0][-2:], ("kill", "n4"))
        self.assertEqual(argv(console, "node", {"op": "pause", "node": "un seguidor"})[0], ("docker", "pause", "p18t-n5"))
        console, _, _ = make(leader=None, follower=None)
        self.assertEqual(problem(console.plan, "node", {"op": "kill", "node": "líder"}), ("Conflict", "no_leader"))
        self.assertEqual(problem(console.plan, "node", {"op": "kill", "node": "un seguidor"}), ("Conflict", "no_follower"))
        self.assertEqual(problem(console.plan, "kill_two", {}), ("Conflict", "two_needed"))

    def test_an_unknown_node_action(self):
        console, _, _ = make()
        self.assertEqual(problem(console.plan, "node", {"op": "rm", "node": "n1"}), ("Invalid", "no_action"))
        self.assertEqual(problem(console.plan, "format_disk", {}), ("Invalid", "no_action"))

    def test_isolate_and_heal_use_the_network_and_the_fixed_address(self):
        console, _, _ = make(states={"n3": "isolated"})
        self.assertEqual(argv(console, "node", {"op": "isolate", "node": "n3"})[0], ("docker", "network", "disconnect", "p18t-net", "p18t-n3"))
        self.assertEqual(argv(console, "heal_all")[0], ("docker", "network", "connect", "--ip", "10.77.0.13", "p18t-net", "p18t-n3"))

    def test_the_group_actions_take_the_nodes_in_that_state(self):
        console, _, _ = make(states={"n2": "exited", "n4": "missing", "n5": "paused"})
        self.assertEqual([a[-1] for a in argv(console, "start_down")], ["n2", "n4"])
        self.assertEqual(argv(console, "unpause_all"), [("docker", "unpause", "p18t-n5")])
        console, _, _ = make()
        self.assertEqual(problem(console.plan, "start_down", {}), ("Conflict", "nothing_down"))
        self.assertEqual(problem(console.plan, "heal_all", {}), ("Conflict", "nothing_isolated"))
        self.assertEqual(problem(console.plan, "unpause_all", {}), ("Conflict", "nothing_paused"))

    def test_stop_and_start_waits_in_between(self):
        console, _, _ = make()
        steps = argv(console, "stop_start", {"node": "n2"})
        self.assertEqual([s[-2:] for s in steps], [("stop", "n2"), ("sleep", "2"), ("start", "n2")])

    def test_dig_asks_every_running_node(self):
        console, _, _ = make(states={"n2": "exited", "n3": "isolated"})
        with mock.patch.object(commands, "dig_available", return_value=True):
            ports = [a[3] for a in argv(console, "dig_all", {"name": "www.example.test"})]
        self.assertEqual(ports, ["5401", "5404", "5405"])
        with mock.patch.object(commands, "dig_available", return_value=False):
            self.assertEqual(problem(console.plan, "dig_all", {}), ("Conflict", "dig_missing"))

    def test_the_zone_is_read_from_the_leader_first(self):
        console, _, _ = make(leader="n3")
        console.api = FakeApi({8902: {"version": 1}, 8903: {"version": 2}})
        self.assertEqual(console.zone("example.test"), {"node": "n3", "zone": {"version": 2}})


class RunTest(unittest.TestCase):
    def test_a_fault_reads_docker_again_after_each_step(self):
        console, runner, obs = make(states={"n2": "exited", "n3": "exited"})
        console.run("start_down", {})
        for step in runner.jobs[0].steps:
            step.on_end(step)
        self.assertEqual(obs.refreshed, 2)

    def test_a_write_does_not(self):
        console, runner, _ = make()
        console.run("write", {})
        self.assertIsNone(getattr(runner.jobs[0].steps[0], "on_end", None))

    def test_one_group_change_at_a_time(self):
        console, runner, _ = make()
        runner.busy = [FakeJob(9, "up", "group", [], {})]
        self.assertEqual(problem(console.run, "resize", {"nodes": 3}), ("Conflict", "busy"))
        console.run("node", {"op": "kill", "node": "n2"})  # una falla sí puede ir mientras tanto
        self.assertEqual(runner.jobs[-1].kind, "fault")

    def test_cancel(self):
        console, runner, _ = make()
        job = console.run("status", {})["job"]
        self.assertEqual(console.cancel(job), {"job": job})
        self.assertEqual(problem(console.cancel, 99), ("Conflict", "job_not_running"))


class GuideTest(unittest.TestCase):
    """Cada tarjeta del recorrido nombra una acción que existe, y cada opción de sus campos arma un plan válido."""

    def cards(self):
        for chapter in guide.CHAPTERS:
            for card in chapter["cards"]:
                yield card

    def test_cards_have_what_the_page_shows(self):
        ids = [card["id"] for card in self.cards()]
        self.assertEqual(len(ids), len(set(ids)))
        for card in self.cards():
            self.assertTrue(card["title"] and card["body"] and card["watch"], card["id"])
            for field in card["fields"]:
                name, label, kind, default, options = field
                if options:
                    self.assertIn(default, options, card["id"])

    def test_every_card_and_option_plans(self):
        # un grupo de 9 con un nodo en cada estado, para que ninguna tarjeta quede sin nodos
        states = {"n6": "exited", "n7": "isolated", "n8": "paused"}
        for card in self.cards():
            choices = [[]]
            for name, _, _, default, options in card["fields"]:
                choices = [c + [(name, value)] for c in choices for value in (options or [default])]
            for choice in choices:
                params = dict(card["params"], **dict(choice))
                dep = None if card["action"] == "up" else deployment(9)
                console, _, _ = make(dep=dep, states=states)
                with mock.patch.object(commands, "dig_available", return_value=True):
                    title, kind, steps = console.plan(card["action"], params, preview=True)
                self.assertTrue(steps, (card["id"], params))


class MessagesTest(unittest.TestCase):
    def test_every_message_renders(self):
        sample = {"name": "x", "field": "ttl", "low": 1, "high": 2, "max": 3, "options": "a", "dir": "/d", "node": "n1", "action": "a"}
        for key in MESSAGES:
            self.assertTrue(render(key, sample))

    def test_an_unknown_key_is_a_bug(self):
        with self.assertRaises(KeyError):
            Invalid("no_such_key")


class ServerTest(unittest.TestCase):
    def setUp(self):
        quiet = mock.patch("p18ui.app.Handler.log_message")
        quiet.start()
        self.addCleanup(quiet.stop)
        self.console, self.runner, _ = make()
        self.server = ConsoleServer(("127.0.0.1", 0), self.console, token="secret")
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.port = self.server.server_address[1]

    def call(self, method, path, body=None, token="secret", host=None, origin=None, raw=None, ctype="application/json"):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        headers = {"Host": host or "127.0.0.1:%d" % self.port}
        if token is not None:
            headers["X-Console-Token"] = token
        if origin is not None:
            headers["Origin"] = origin
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        if data is not None:
            headers["Content-Type"] = ctype
        conn.request(method, path, body=data, headers=headers)
        response = conn.getresponse()
        payload = response.read()
        conn.close()
        try:
            return response.status, json.loads(payload)
        except ValueError:
            return response.status, payload

    def test_the_page_is_served_with_its_policy(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", "/")
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertIn("default-src 'self'", response.getheader("Content-Security-Policy"))
        self.assertIn(b"Consola P18", response.read())
        conn.close()

    def test_the_api_needs_the_token(self):
        self.assertEqual(self.call("GET", "/api/state", token=None)[1]["key"], "token")
        self.assertEqual(self.call("GET", "/api/state", token="wrong")[0], 403)
        status, body = self.call("GET", "/api/state")
        self.assertEqual(status, 200)
        self.assertTrue(body["group"]["deployed"])

    def test_another_host_name_is_refused(self):
        status, body = self.call("GET", "/api/state", host="evil.example:%d" % self.port)
        self.assertEqual((status, body["key"]), (403, "host"))
        self.assertEqual(self.call("GET", "/", host="evil.example")[0], 403)

    def test_another_origin_is_refused(self):
        status, body = self.call("POST", "/api/run", {"action": "status"}, origin="http://evil.example")
        self.assertEqual((status, body["key"]), (403, "origin"))
        self.assertEqual(self.runner.jobs, [])
        self.assertEqual(self.call("POST", "/api/run", {"action": "status"}, origin="http://127.0.0.1:%d" % self.port)[0], 200)

    def test_a_refused_body_is_never_read_as_a_second_request(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        smuggled = b"GET /api/state HTTP/1.1\r\nHost: 127.0.0.1:%d\r\nX-Console-Token: secret\r\n\r\n" % self.port
        conn.request("POST", "/api/run", body=smuggled, headers={"Host": "127.0.0.1:%d" % self.port, "Content-Type": "application/json"})
        response = conn.getresponse()
        response.read()
        self.assertEqual(response.status, 403)
        self.assertEqual(response.getheader("Connection"), "close")
        conn.close()

    def test_no_cors_headers(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", "/api/state", headers={"X-Console-Token": "secret", "Host": "127.0.0.1:%d" % self.port})
        response = conn.getresponse()
        response.read()
        self.assertIsNone(response.getheader("Access-Control-Allow-Origin"))
        conn.close()

    def test_run_preview_and_errors(self):
        status, body = self.call("POST", "/api/preview", {"action": "node", "params": {"op": "kill", "node": "n2"}})
        self.assertEqual(status, 200)
        self.assertEqual(body["title"], "Matar n2")
        self.assertIn("kill n2", body["steps"][0]["command"])
        self.assertEqual(self.runner.jobs, [])
        status, body = self.call("POST", "/api/run", {"action": "node", "params": {"op": "kill", "node": "n2"}})
        self.assertEqual((status, body), (200, {"job": 1}))
        status, body = self.call("POST", "/api/run", {"action": "up", "params": {}})
        self.assertEqual((status, body["key"]), (409, "group_exists"))
        status, body = self.call("POST", "/api/run", {"action": "write", "params": {"via": "n42"}})
        self.assertEqual((status, body["key"]), (400, "no_node"))

    def test_bad_bodies(self):
        self.assertEqual(self.call("POST", "/api/run", raw=b"{nope")[1]["key"], "not_json")
        self.assertEqual(self.call("POST", "/api/run", raw=b"[1]")[1]["key"], "not_object")
        self.assertEqual(self.call("POST", "/api/run", raw=b"{}", ctype="text/plain")[1]["key"], "need_json")
        self.assertEqual(self.call("POST", "/api/run", raw=b"x" * 70000)[0], 413)

    def test_the_guide_jobs_and_cancel(self):
        self.assertEqual(len(self.call("GET", "/api/guide")[1]["chapters"]), len(guide.CHAPTERS))
        self.call("POST", "/api/run", {"action": "status"})
        self.assertEqual(self.call("GET", "/api/jobs/1")[1], {"id": 1})
        self.assertEqual(self.call("GET", "/api/jobs/7")[0], 404)
        self.assertEqual(self.call("POST", "/api/jobs/1/cancel", {})[1], {"job": 1})
        self.assertEqual(self.call("GET", "/api/nothing")[0], 404)


if __name__ == "__main__":
    unittest.main()
