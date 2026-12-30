"""The control channel of a node started for failure tests (``adapters/control.py``) and the arguments that open it (``adapters/server.py``)."""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest

from p18.adapters import server
from p18.adapters.control import MAX_CONNECTIONS, MAX_REQUEST, ControlClient, ControlServer, wait_of

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")
TOKEN = "t" * 24


def handlers():
    state = {"stopped": False}

    def boom(request):
        raise ValueError("it broke")

    return {"echo": lambda request: {"got": request.get("value")}, "none": lambda request: None, "boom": boom,
            "stop": lambda request: state.__setitem__("stopped", True) or {}}, state


class AnswerTest(unittest.TestCase):
    def setUp(self):
        self.handlers, self.state = handlers()
        self.server = ControlServer("127.0.0.1", 0, TOKEN, self.handlers)
        self.addCleanup(self.server.stop)

    def ask(self, request):
        return self.server.answer(request if isinstance(request, bytes) else json.dumps(request).encode())

    def test_a_good_request_gets_the_data_of_its_handler(self):
        self.assertEqual(self.ask({"token": TOKEN, "cmd": "echo", "value": [1, 2]}), {"ok": True, "data": {"got": [1, 2]}})

    def test_a_handler_that_returns_nothing_is_data_null(self):
        self.assertEqual(self.ask({"token": TOKEN, "cmd": "none"}), {"ok": True, "data": None})

    def test_a_wrong_missing_or_non_text_token_is_refused_before_the_command_is_looked_at(self):
        for token in ("x" * 24, "", None, 5, TOKEN[:-1], TOKEN + "x"):
            self.assertEqual(self.ask({"token": token, "cmd": "echo"}), {"ok": False, "error": "wrong token"}, token)
        self.assertEqual(self.ask({"cmd": "echo"}), {"ok": False, "error": "wrong token"})
        self.assertEqual(self.ask({"token": "bad", "cmd": "no-such"}), {"ok": False, "error": "wrong token"}, "an unknown command does not say whether the token was right")

    def test_something_that_is_not_a_json_object_is_refused(self):
        for raw in (b"not json", b"[1,2]", b"\xff\xfe", b"5", b'"text"', b"null"):
            self.assertFalse(self.ask(raw)["ok"], raw)

    def test_an_unknown_command_and_a_handler_that_raises_are_errors_and_not_a_dead_server(self):
        self.assertIn("no such command", self.ask({"token": TOKEN, "cmd": "rm -rf"})["error"])
        self.assertIn("no such command", self.ask({"token": TOKEN})["error"])
        broke = self.ask({"token": TOKEN, "cmd": "boom"})
        self.assertEqual(broke, {"ok": False, "error": "ValueError: it broke"})
        self.assertTrue(self.ask({"token": TOKEN, "cmd": "echo"})["ok"])

    def test_a_request_that_is_too_long_is_refused(self):
        self.assertIn("longer than", self.server.answer(b"x" * (MAX_REQUEST + 1))["error"])

    def test_stop_is_ok_with_no_data(self):
        self.assertEqual(self.ask({"token": TOKEN, "cmd": "stop"}), {"ok": True, "data": {}})
        self.assertTrue(self.state["stopped"])


class SocketTest(unittest.TestCase):
    def setUp(self):
        self.handlers, self.state = handlers()
        self.server = ControlServer("127.0.0.1", 0, TOKEN, self.handlers)
        self.server.start()
        self.addCleanup(self.server.stop)
        self.port = self.server.address[1]

    def test_connections_beyond_the_limit_are_told_busy_and_the_channel_still_answers(self):
        import time
        silent = [socket.create_connection(("127.0.0.1", self.port)) for _ in range(MAX_CONNECTIONS)]
        try:
            time.sleep(0.4)  # every one of them is being served
            with socket.create_connection(("127.0.0.1", self.port), timeout=2.0) as extra:
                self.assertEqual(extra.makefile("rb").readline().strip(), b'{"error":"busy","ok":false}')
            silent.pop().close()
            client = ControlClient("127.0.0.1", self.port, TOKEN)
            deadline = time.monotonic() + 3.0
            while True:
                try:
                    self.assertEqual(client.call("echo", 1, value="back"), {"got": "back"})
                    break
                except (OSError, RuntimeError):
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.05)
        finally:
            for sock in silent:
                sock.close()

    def test_a_client_with_the_token_gets_the_data(self):
        client = ControlClient("127.0.0.1", self.port, TOKEN)
        self.assertEqual(client.call("echo", 3, value="hi"), {"got": "hi"})
        self.assertIsNone(client.call("none"))

    def test_a_client_with_another_token_gets_a_runtime_error_and_never_the_data(self):
        with self.assertRaises(RuntimeError) as caught:
            ControlClient("127.0.0.1", self.port, "w" * 24).call("echo", value="secret")
        self.assertIn("wrong token", str(caught.exception))
        self.assertNotIn("secret", str(caught.exception))

    def test_a_handler_error_is_a_runtime_error_with_its_text(self):
        with self.assertRaises(RuntimeError) as caught:
            ControlClient("127.0.0.1", self.port, TOKEN).call("boom")
        self.assertIn("it broke", str(caught.exception))

    def test_nobody_listening_is_an_os_error(self):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        with self.assertRaises(OSError):
            ControlClient("127.0.0.1", port, TOKEN).call("echo", 1)

    def test_a_connection_that_sends_nothing_does_not_hold_up_another(self):
        idle = socket.create_connection(("127.0.0.1", self.port))
        self.addCleanup(idle.close)
        self.assertEqual(ControlClient("127.0.0.1", self.port, TOKEN).call("echo", 3, value=1), {"got": 1})

    def test_many_clients_at_once(self):
        results = []

        def one(k):
            results.append(ControlClient("127.0.0.1", self.port, TOKEN).call("echo", 5, value=k))

        threads = [threading.Thread(target=one, args=(k,)) for k in range(30)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sorted(r["got"] for r in results), list(range(30)))

    def test_the_client_does_not_show_the_token(self):
        self.assertNotIn(TOKEN, repr(ControlClient("127.0.0.1", self.port, TOKEN)))


class ArgumentsTest(unittest.TestCase):
    def run_server(self, *args):
        return subprocess.run([sys.executable, "-m", "p18.adapters.server", *args], capture_output=True, text=True, timeout=20,
                              env={"PYTHONPATH": SRC, "PATH": os.environ.get("PATH", "")})

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="p18-control-")
        self.addCleanup(lambda: shutil.rmtree(self.dir, ignore_errors=True))

    def token(self, text, mode=0o600):
        path = os.path.join(self.dir, "token")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
        os.write(fd, text.encode())
        os.close(fd)
        os.chmod(path, mode)
        return path

    def test_faults_without_a_control_channel_control_without_faults_and_control_without_a_token_are_refused(self):
        base = ("--id", "n1", "--data", self.dir, "--no-cluster-key")
        for extra, why in ((("--faults",), "--faults needs --control"),
                           (("--control", "127.0.0.1:9", "--control-token-file", self.token("t" * 24)), "--control is for a node started with --faults"),
                           (("--faults", "--control", "127.0.0.1:9"), "--control needs --control-token-file")):
            done = self.run_server(*base, *extra)
            self.assertEqual(done.returncode, 2, extra)
            self.assertIn(why, done.stderr)

    def test_the_token_file_must_be_private_and_a_sensible_length(self):
        for text, mode, why in (("t" * 24, 0o644, "can be read by others"), ("short", 0o600, "16 to 128"), ("a b" * 10, 0o600, "no space"), ("t" * 200, 0o600, "16 to 128")):
            with self.assertRaises(ValueError) as caught:
                server.read_token(self.token(text, mode))
            self.assertIn(why, str(caught.exception), text)
        with self.assertRaises(ValueError):
            server.read_token(os.path.join(self.dir, "missing"))
        self.assertEqual(server.read_token(self.token("t" * 24 + "\n")), "t" * 24)

    def test_a_node_started_the_way_deploy_starts_it_has_no_control_port(self):
        from p18.adapters import deploy

        state = deploy.make_state("p18", "img", 3, "127.0.0.1", 5301, 8801)
        deploy.assign_addresses(state, "172.18.0.0/16")
        command = deploy.run_command(state, state["nodes"][0], "/d", 1, 1)
        for forbidden in ("--faults", "--control", "--control-token-file"):
            self.assertNotIn(forbidden, command)


class WaitTest(unittest.TestCase):
    def test_a_wait_outside_its_range_is_an_error(self):
        self.assertEqual((wait_of({}, 5.0), wait_of({"wait": 0.4}, 5.0), wait_of({"wait": 10}, 5.0)), (5.0, 0.4, 10.0))
        for bad in (-1, 11, 1e9, float("nan"), "5", True, None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                wait_of({"wait": bad}, 5.0)


if __name__ == "__main__":
    unittest.main()
