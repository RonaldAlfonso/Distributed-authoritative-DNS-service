"""The console: what each button starts, and the HTTP server that guards it."""
import http.client
import json
import threading
import unittest

from p18ui import app, commands
from p18ui.app import Conflict, Console, ConsoleServer
from p18ui.commands import Invalid, Settings
from p18ui.group import STARTING, STOPPED, UP, Group

S = Settings(root="/repo", group_dir="/tmp/p18", python="/usr/bin/python3", ray_python="/venv/bin/python")


class FakeJob:
    def __init__(self, job_id, label, kind, steps, meta):
        self.id, self.label, self.kind, self.steps, self.meta = job_id, label, kind, steps, meta


class FakeRunner:
    """Records the jobs instead of running them."""

    def __init__(self):
        self.jobs, self.interrupted, self.version = [], [], 0

    def submit(self, label, kind, steps, meta=None):
        job = FakeJob(len(self.jobs) + 1, label, kind, steps, meta or {})
        self.jobs.append(job)
        return job

    def snapshot(self):
        return [{"id": j.id, "label": j.label, "kind": j.kind} for j in reversed(self.jobs)]

    def detail(self, job_id):
        return {"id": job_id} if 0 < job_id <= len(self.jobs) else None

    def interrupt(self, job_id, grace=30.0):
        if 0 < job_id <= len(self.jobs):
            self.interrupted.append(job_id)
            return True
        return False

    def shutdown(self, grace=30.0):
        pass


class FakeApi:
    def status(self, port): return None
    def zones(self, port): return None
    def zone(self, port, name): return None
    def forget(self): pass


def make():
    runner = FakeRunner()
    console = Console(S, runner=runner, group=Group(), api=FakeApi(), observe=False)
    return console, runner


def bring_up(console, leader="n0"):
    """A group of three that is up, with the leader that the poll found."""
    console.group.begin(3)
    for i in range(3):
        console.group.feed("n%d    127.0.0.1:%d        127.0.0.1:%d" % (i, 5300 + i, 8800 + i))
    console.group.feed("The nodes are up. From another terminal")
    for node in console.group.nodes.values():
        node["up"] = True
        node["status"] = {"role": "leader" if node["id"] == leader else "follower", "leader": leader, "regime": "fresh", "term": 1}


class ConsoleTest(unittest.TestCase):
    def test_start_the_group_runs_ray_demo_and_feeds_the_group_from_its_output(self):
        console, runner = make()
        self.assertEqual(console.start_group({"nodes": 5}), {"job": 1})
        job = runner.jobs[0]
        self.assertEqual((job.kind, job.steps[0].service), ("group", True))
        self.assertEqual(job.steps[0].command.argv[-5:], ("--nodes", "5", "--no-demo", "--dir", "/tmp/p18")[-5:])
        self.assertEqual((console.group.state, console.group.expected), (STARTING, 5))
        job.steps[0].on_line("n0    127.0.0.1:1000        127.0.0.1:2000")
        self.assertEqual(console.group.ports(), [("n0", 1000, 2000)])
        job.steps[0].on_line("The nodes are up. blah")
        self.assertEqual(console.group.state, UP)

    def test_a_group_that_fails_says_the_line_that_names_the_error_and_not_the_end_of_a_traceback(self):
        console, runner = make()
        console.start_group({"nodes": 3})
        step = runner.jobs[0].steps[0]
        step.returncode = 1
        step.lines.extend(["ray.exceptions.GetTimeoutError: Get timed out", '(raylet)   File "state.py", line 971, in get_node'])
        step.on_end(step)
        self.assertEqual(console.group.snapshot()["note"], "ray.exceptions.GetTimeoutError: Get timed out")

    def test_the_end_of_the_command_leaves_the_group_stopped_or_failed(self):
        console, runner = make()
        console.start_group({"nodes": 3})
        step = runner.jobs[0].steps[0]
        step.returncode = 1
        step.lines.append("ray is not installed")
        step.on_end(step)
        self.assertEqual((console.group.state, console.group.snapshot()["note"]), ("failed", "ray is not installed"))

    def test_the_group_cannot_start_twice(self):
        console, _ = make()
        console.start_group({"nodes": 3})
        with self.assertRaises(Conflict):
            console.start_group({"nodes": 3})

    def test_a_bad_size_is_refused_and_leaves_the_group_stopped(self):
        console, runner = make()
        with self.assertRaises(Invalid):
            console.start_group({"nodes": 4})
        self.assertEqual((console.group.state, runner.jobs), (STOPPED, []))

    def test_stop_interrupts_the_job_of_the_group_as_ctrl_c(self):
        console, runner = make()
        with self.assertRaises(Conflict):
            console.stop_group()
        console.start_group({"nodes": 3})
        console.group.state = UP
        console.stop_group()
        self.assertEqual(runner.interrupted, [1])
        self.assertEqual(console.group.state, "stopping")

    def test_a_write_goes_to_the_leader_by_default_and_the_command_is_the_one_of_the_readme(self):
        console, runner = make()
        bring_up(console, leader="n1")
        console.submit({"kind": "put_rrset", "zone": "example.test", "name": "www", "type": "A", "ttl": 60, "rdata": "192.0.2.99"})
        job = runner.jobs[0]
        argv = job.steps[0].command.argv
        self.assertIn("127.0.0.1:8801", argv)  # the administration port of n1
        self.assertEqual(argv[argv.index("submit") + 2], json.dumps({"kind": "put_rrset", "zone": "example.test.", "name": "www", "type": "A", "ttl": 60,
                                                                    "rdata": ["192.0.2.99"]}, separators=(",", ":")))
        self.assertTrue(job.steps[0].parse_json)
        self.assertEqual((job.kind, job.meta["node"]), ("admin", "n1"))

    def test_a_write_can_be_sent_to_a_follower_to_see_what_it_says(self):
        console, runner = make()
        bring_up(console, leader="n0")
        console.submit({"kind": "delete_zone", "zone": "example.test", "node": "n2"})
        self.assertIn("127.0.0.1:8802", runner.jobs[0].steps[0].command.argv)

    def test_a_write_needs_a_leader_and_a_node_that_exists(self):
        console, _ = make()
        with self.assertRaises(Conflict):
            console.submit({"kind": "delete_zone", "zone": "example.test"})
        bring_up(console)
        with self.assertRaises(Invalid):
            console.submit({"kind": "delete_zone", "zone": "example.test", "node": "n9"})
        with self.assertRaises(Invalid):
            console.submit({"kind": "delete_zone", "zone": "bad zone"})

    def test_the_operation_ids_are_made_one_for_each_step_and_are_valid(self):
        console, runner = make()
        bring_up(console)
        console.example_zone()
        ids = [s.command.argv[s.command.argv.index("submit") + 1] for s in runner.jobs[0].steps]
        self.assertEqual(len(set(ids)), 3)
        for op_id in ids:
            commands.operation_id(op_id)

    def test_the_example_zone_is_the_three_writes_of_the_readme(self):
        console, runner = make()
        bring_up(console)
        console.example_zone()
        ops = [json.loads(s.command.argv[-1]) for s in runner.jobs[0].steps]
        self.assertEqual([o["kind"] for o in ops], ["create_zone", "put_rrset", "put_rrset"])
        self.assertEqual([o.get("name") for o in ops], [None, "ns1", "www"])
        self.assertEqual(ops[2]["rdata"], ["192.0.2.10"])

    def test_write_and_verify_writes_waits_and_asks_every_node_for_the_new_data(self):
        console, runner = make()
        bring_up(console)
        console.write_and_verify({"address": "192.0.2.99"})
        steps = runner.jobs[0].steps
        self.assertEqual(len(steps), 3)
        self.assertEqual(steps[1].command.argv, ("sleep", "1"))
        check = steps[2].command.argv
        self.assertEqual([a for a in check if a.startswith("127.0.0.1:")], ["127.0.0.1:5300", "127.0.0.1:5301", "127.0.0.1:5302"])
        self.assertEqual(check[check.index("--expect") + 1], "192.0.2.99")
        self.assertEqual(check[check.index("--name") + 1], "www.example.test.")
        with self.assertRaises(Invalid):
            console.write_and_verify({"address": "1.1.1.1, 2.2.2.2"})

    def test_the_clients_ask_the_nodes_of_the_group_and_no_other_port(self):
        console, runner = make()
        bring_up(console)
        console.run_clients({"name": "www.example.test.", "clients": 4, "seconds": 5})
        argv = runner.jobs[0].steps[0].command.argv
        self.assertEqual([a for a in argv if a.startswith("127.0.0.1:")], ["127.0.0.1:5300", "127.0.0.1:5301", "127.0.0.1:5302"])
        console.run_clients({"name": "www.example.test.", "nodes": ["n2"]})
        self.assertEqual([a for a in runner.jobs[1].steps[0].command.argv if a.startswith("127.0.0.1:")], ["127.0.0.1:5302"])
        for bad in (["127.0.0.1:22"], ["n9"], "n1", [5300]):  # a port is not a node, and what is not a node is not asked
            with self.assertRaises(Invalid, msg=str(bad)):
                console.run_clients({"name": "www.example.test.", "nodes": bad})
        self.assertEqual(len(runner.jobs), 2)

    def test_the_clients_need_a_group(self):
        console, _ = make()
        with self.assertRaises(Invalid):
            console.run_clients({"name": "www.example.test."})

    def test_dig_asks_a_node_of_the_group(self):
        console, runner = make()
        bring_up(console)
        if not commands.dig_available():
            with self.assertRaises(Conflict):
                console.dig({"node": "n1", "name": "www.example.test.", "type": "A"})
            return
        console.dig({"node": "n1", "name": "www.example.test.", "type": "A"})
        self.assertIn("5301", runner.jobs[0].steps[0].command.argv)
        with self.assertRaises(Invalid):
            console.dig({"node": "n7", "name": "www.example.test.", "type": "A"})

    def test_cancel(self):
        console, runner = make()
        console.start_group({"nodes": 3})
        self.assertEqual(console.cancel(1), {"job": 1})
        with self.assertRaises(Conflict):
            console.cancel(99)

    def test_the_state_has_what_the_page_needs_and_no_secret(self):
        console, _ = make()
        state = console.state()
        self.assertEqual(set(state), {"version", "now", "settings", "group", "jobs"})
        self.assertEqual(state["settings"]["node_counts"], [3, 5, 7, 9])
        self.assertEqual(state["settings"]["group_dir"], "/tmp/p18")
        text = json.dumps(state)
        self.assertNotIn("secret", text)
        self.assertNotIn("root.json", text)


class PreviewTest(unittest.TestCase):
    def test_the_preview_is_the_command_that_would_run(self):
        console, _ = make()
        self.assertIn("--nodes 3 --no-demo --dir /tmp/p18", console.preview("start", {"nodes": 3})["commands"][0])
        bring_up(console, leader="n2")
        out = console.preview("submit", {"kind": "delete_rrset", "zone": "example.test", "name": "www", "type": "A"})
        self.assertIn("127.0.0.1:8802", out["commands"][0])
        self.assertFalse(out["placeholder"])
        self.assertEqual(len(console.preview("example_zone", {})["commands"]), 3)
        self.assertEqual(len(console.preview("write_and_verify", {"address": "1.2.3.4"})["commands"]), 3)
        self.assertIn("p18.adapters.clients", console.preview("clients", {"name": "www.example.test."})["commands"][0])

    def test_the_preview_of_every_write_names_the_port_of_the_leader_that_the_run_will_use(self):
        console, runner = make()
        bring_up(console, leader="n2")  # admin ports: n0 8800, n1 8801, n2 8802
        for action, form in (("example_zone", {}), ("write_and_verify", {"address": "1.2.3.4"}), ("submit", {"kind": "delete_zone", "zone": "z.test"})):
            shown = console.preview(action, form)["commands"][0]
            self.assertIn("127.0.0.1:8802", shown, action)
        console.example_zone()
        console.write_and_verify({"address": "1.2.3.4"})
        for job in runner.jobs:  # and what runs is what was shown
            self.assertIn("127.0.0.1:8802", job.steps[0].command.display)
        shown = console.preview("submit", {"kind": "delete_zone", "zone": "z.test", "node": "n0"})["commands"][0]
        self.assertIn("127.0.0.1:8800", shown)

    def test_without_a_group_the_preview_uses_example_ports_and_says_so(self):
        console, _ = make()
        out = console.preview("clients", {"name": "www.example.test.", "clients": 2})
        self.assertTrue(out["placeholder"])
        self.assertIn("p18.adapters.clients", out["commands"][0])

    def test_a_form_that_cannot_run_gives_the_reason_and_not_a_command(self):
        console, _ = make()
        out = console.preview("submit", {"kind": "put_rrset", "zone": "x", "name": "w", "type": "A", "ttl": 0, "rdata": "1.1.1.1"})
        self.assertIn("error", out)
        self.assertNotIn("commands", out)
        with self.assertRaises(Invalid):
            console.preview("rm -rf", {})


class HttpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._log = app.Handler.log_message
        app.Handler.log_message = lambda *args: None  # the refusals that the tests provoke are not worth a line each
        cls.console, cls.runner = make()
        cls.server = ConsoleServer(("127.0.0.1", 0), cls.console, token="tok-123")
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        app.Handler.log_message = cls._log
        cls.server.shutdown()
        cls.server.server_close()

    def call(self, method, path, body=None, token="tok-123", host=None, headers=None, raw=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        h = {"Host": host or "127.0.0.1:%d" % self.port}
        if token is not None:
            h["X-Console-Token"] = token
        h.update(headers or {})
        data = raw
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            h.setdefault("Content-Type", "application/json")
        conn.request(method, path, body=data, headers=h)
        resp = conn.getresponse()
        payload = resp.read()
        conn.close()
        return resp.status, resp.getheaders(), payload

    def api(self, method, path, body=None, **kw):
        status, _, payload = self.call(method, path, body, **kw)
        return status, json.loads(payload)

    def test_the_page_and_its_files_are_served_with_a_content_security_policy(self):
        for path, kind in (("/", "text/html"), ("/app.js", "text/javascript"), ("/i18n.js", "text/javascript"), ("/style.css", "text/css")):
            status, headers, body = self.call("GET", path, token=None)
            h = {k.lower(): v for k, v in headers}
            self.assertEqual(status, 200, path)
            self.assertTrue(h["content-type"].startswith(kind), path)
            self.assertIn("default-src 'self'", h["content-security-policy"])
            self.assertEqual(h["cache-control"], "no-store")
            self.assertGreater(len(body), 100)

    def test_the_icon_that_the_browser_asks_for_is_an_empty_answer_and_not_an_error(self):
        self.assertEqual(self.call("GET", "/favicon.ico", token=None)[0], 204)
        self.assertEqual(self.call("GET", "/favicon.ico", token=None, host="evil.example")[0], 403)

    def test_no_other_file_is_served(self):
        for path in ("/../server.py", "/..%2fserver.py", "/p18ui/app.py", "/static/app.js", "/etc/passwd", "/index.html/../../x"):
            status, _, _ = self.call("GET", path, token=None)
            self.assertIn(status, (403, 404), path)

    def test_the_api_needs_the_token(self):
        for token in (None, "", "wrong", "tok-12"):
            status, body = self.api("GET", "/api/state", token=token)
            self.assertEqual(status, 403, token)
            self.assertIn("token", body["error"])
        status, body = self.api("GET", "/api/state")
        self.assertEqual(status, 200)
        self.assertIn("group", body)

    def test_a_request_that_reached_the_console_by_another_name_is_refused(self):
        for host in ("evil.example", "evil.example:%d" % self.port, "127.0.0.1", "127.0.0.1:1"):
            self.assertEqual(self.api("GET", "/api/state", host=host)[0], 403, host)
            self.assertEqual(self.call("GET", "/", token=None, host=host)[0], 403, host)
        self.assertEqual(self.api("GET", "/api/state", host="localhost:%d" % self.port)[0], 200)

    def test_a_request_from_another_origin_is_refused_even_with_the_token(self):
        status, body = self.api("POST", "/api/group/stop", {}, headers={"Origin": "http://evil.example"})
        self.assertEqual(status, 403)
        self.assertIn("origin", body["error"])
        ok = self.api("GET", "/api/state", headers={"Origin": "http://127.0.0.1:%d" % self.port})
        self.assertEqual(ok[0], 200)

    def test_no_cors_header_is_ever_sent(self):
        _, headers, _ = self.call("GET", "/api/state")
        self.assertFalse([k for k, _ in headers if k.lower().startswith("access-control")])

    def test_a_post_that_is_not_json_or_is_too_big_is_refused(self):
        self.assertEqual(self.call("POST", "/api/group/start", raw=b"{not json", headers={"Content-Type": "application/json"})[0], 400)
        self.assertEqual(self.call("POST", "/api/group/start", raw=b"[1]", headers={"Content-Type": "application/json"})[0], 400)
        self.assertEqual(self.call("POST", "/api/group/start", raw=b"x=1", headers={"Content-Type": "text/plain"})[0], 415)
        self.assertEqual(self.call("POST", "/api/group/start", raw=b"{" + b" " * 70000 + b"}", headers={"Content-Type": "application/json"})[0], 413)

    def test_an_invalid_form_is_a_400_with_the_reason_and_starts_nothing(self):
        before = len(self.runner.jobs)
        status, body = self.api("POST", "/api/group/start", {"nodes": 4})
        self.assertEqual(status, 400)
        self.assertIn("nodes", body["error"])
        self.assertEqual(len(self.runner.jobs), before)

    def test_what_cannot_be_done_now_is_a_409(self):
        status, body = self.api("POST", "/api/group/stop", {})
        self.assertEqual(status, 409)
        self.assertIn("not running", body["error"])
        self.assertEqual(self.api("POST", "/api/admin/submit", {"kind": "delete_zone", "zone": "z.test"})[0], 409)

    def test_unknown_routes_and_jobs(self):
        self.assertEqual(self.api("POST", "/api/nothing", {})[0], 404)
        self.assertEqual(self.api("GET", "/api/nothing")[0], 404)
        self.assertEqual(self.api("GET", "/api/jobs/abc")[0], 404)
        self.assertEqual(self.api("GET", "/api/jobs/999")[0], 404)
        self.assertEqual(self.api("POST", "/api/jobs/999/cancel", {})[0], 409)
        self.assertEqual(self.api("POST", "/api/jobs/x/cancel", {})[0], 400)

    def test_a_preview_over_http(self):
        status, body = self.api("POST", "/api/preview", {"action": "start", "form": {"nodes": 5}})
        self.assertEqual(status, 200)
        self.assertIn("--nodes 5", body["commands"][0])
        status, body = self.api("POST", "/api/preview", {"action": "bogus", "form": {}})
        self.assertEqual(status, 400)

    def test_the_connection_can_be_used_again(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        for _ in range(3):
            conn.request("GET", "/api/state", headers={"Host": "127.0.0.1:%d" % self.port, "X-Console-Token": "tok-123"})
            resp = conn.getresponse()
            resp.read()
            self.assertEqual(resp.status, 200)
        conn.close()

    def test_a_published_port_is_accepted_in_the_host_and_in_the_address_that_is_printed(self):
        console, _ = make()
        server = ConsoleServer(("127.0.0.1", 0), console, token="t", public_port=9123)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close()))
        self.assertEqual(server.url, "http://127.0.0.1:9123/?t=t")
        own = server.server_address[1]
        for host, expected in (("127.0.0.1:9123", 200), ("localhost:9123", 200), ("127.0.0.1:%d" % own, 200), ("127.0.0.1:9124", 403), ("192.168.1.5:9123", 403)):
            conn = http.client.HTTPConnection("127.0.0.1", own, timeout=10)
            conn.request("GET", "/api/state", headers={"Host": host, "X-Console-Token": "t"})
            resp = conn.getresponse()
            resp.read()
            conn.close()
            self.assertEqual(resp.status, expected, host)

    def test_a_server_that_listens_on_every_interface_still_refuses_a_host_that_is_not_the_loopback(self):
        console, _ = make()
        server = ConsoleServer(("0.0.0.0", 0), console, token="t")
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close()))
        port = server.server_address[1]
        for host, expected in (("127.0.0.1:%d" % port, 200), ("10.0.0.7:%d" % port, 403), ("evil.example:%d" % port, 403)):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            conn.request("GET", "/api/state", headers={"Host": host, "X-Console-Token": "t"})
            resp = conn.getresponse()
            resp.read()
            conn.close()
            self.assertEqual(resp.status, expected, host)

    def test_the_errors_of_the_server_carry_their_key_and_parameters_for_the_page_to_translate(self):
        status, body = self.api("POST", "/api/group/start", {"nodes": 4})
        self.assertEqual((status, body["key"]), (400, "nodes_size"))
        self.assertEqual(body["params"], {"options": "3, 5, 7, 9"})
        self.assertIn("the group has 3, 5, 7, 9 nodes", body["error"])
        status, body = self.api("POST", "/api/admin/submit", {"kind": "put_rrset", "zone": "z.test", "name": "w", "type": "A", "ttl": "x", "rdata": "1.1.1.1"})
        self.assertEqual((status, body["key"], body["params"]), (409, "no_leader", {}))  # no group: this is told first
        self.assertEqual(self.api("GET", "/api/state", token="bad")[1]["key"], "token")
        self.assertEqual(self.api("GET", "/api/jobs/999")[1]["key"], "job_none")
        self.assertEqual(self.api("POST", "/api/preview", {"action": "start", "form": {"nodes": "x"}})[1]["key"], "int_nan")

    def test_the_address_that_the_server_prints_carries_the_token(self):
        self.assertEqual(self.server.url, "http://127.0.0.1:%d/?t=tok-123" % self.port)


if __name__ == "__main__":
    unittest.main()
