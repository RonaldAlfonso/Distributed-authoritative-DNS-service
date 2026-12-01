"""The console: what every button does, and the HTTP server that the page talks to.

The server listens on the loopback only and it starts commands, so it is careful about who asks. Every call to ``/api`` carries the token that was
made when the console started (it is in the address that the console prints), the ``Host`` must be the loopback address of this server (a page that
reached it through another name, as in a DNS rebinding, is refused) and a call with an ``Origin`` must come from this very server. It sends no CORS
headers, so no other page can read an answer.
"""
from __future__ import annotations

import hmac
import json
import os
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from . import commands
from .commands import Settings
from .group import FAILED, STARTING, STOPPED, UP, Group, Observer, failure_reason
from .jobs import JobRunner, Step
from .messages import MESSAGES, Conflict, Invalid, Problem, render  # noqa: F401  (Conflict and Invalid are re-exported)
from .nodeapi import NodeApi

STATIC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static")
FILES = {"/": ("index.html", "text/html; charset=utf-8"), "/index.html": ("index.html", "text/html; charset=utf-8"),
         "/app.js": ("app.js", "text/javascript; charset=utf-8"), "/i18n.js": ("i18n.js", "text/javascript; charset=utf-8"),
         "/style.css": ("style.css", "text/css; charset=utf-8")}
MAX_BODY = 65536
EXAMPLE_ZONE = "example.test."
PREVIEW_ID = "ui-ID"  # in a preview: the real ID is made when the command runs


def L(key: str, **params) -> dict:
    """A label that the page can write in its language: the key of its catalog and the parameters."""
    return {"k": key, "p": params}


class Console:
    def __init__(self, settings: Settings, runner: JobRunner | None = None, group: Group | None = None, api: NodeApi | None = None,
                 observe: bool = True):
        self.settings = settings
        self.runner = runner or JobRunner(settings.root)
        self.api = api or NodeApi(settings.credentials, settings.host)
        self.group = group or Group(self.api.status, self.api.zones, self.api.zone)
        self._group_job = None
        self._counter = 0
        self._lock = threading.Lock()
        self._observer = Observer(self.group) if observe else None
        if self._observer:
            self._observer.start()

    # --- the page reads ------------------------------------------------------------------------------------------------------------------------

    def state(self) -> dict:
        s = self.settings
        return {"version": self.runner.version, "now": time.time(),
                "settings": {"host": s.host, "group_dir": s.group_dir, "dig": commands.dig_available(), "node_counts": list(commands.NODE_COUNTS),
                             "record_types": list(commands.RECORD_TYPES), "query_types": list(commands.QUERY_TYPES),
                             "operations": list(commands.OPERATIONS),
                             "limits": {"clients": commands.MAX_CLIENTS, "seconds": commands.MAX_SECONDS, "qps": commands.MAX_QPS}},
                "group": self.group.snapshot(), "jobs": self.runner.snapshot()}

    def job(self, job_id: int):
        return self.runner.detail(job_id)

    # --- the buttons ---------------------------------------------------------------------------------------------------------------------------

    def start_group(self, form: dict) -> dict:
        with self._lock:
            if self.group.state not in (STOPPED, FAILED):
                raise Conflict("group_state", state=self.group.state)
            count = commands.integer(form.get("nodes", 3), "nodes", 1, 99)
            command = commands.start_group(self.settings, count)
            self.api.forget()
            self.group.begin(count)
            step = Step(command, "start the nodes", service=True, on_line=self.group.feed, i18n=L("step.start"),
                        on_end=lambda s: self.group.ended(s.returncode == 0, False, failure_reason(s.lines)))
            job = self.runner.submit("Start the group (%d nodes)" % count, "group", [step], {"nodes": count, "i18n": L("job.start", n=count)})
            self._group_job = job.id
        return {"job": job.id}

    def stop_group(self) -> dict:
        with self._lock:
            if self.group.state not in (STARTING, UP) or self._group_job is None:
                raise Conflict("group_not_running")
            self.group.stopping()
            self.runner.interrupt(self._group_job)
        return {"job": self._group_job}

    def _new_id(self, what: str) -> str:
        with self._lock:
            self._counter += 1
            return "ui-%s-%s-%d" % (what, format(int(time.time()), "x"), self._counter)

    def _target(self, node) -> tuple:
        """``(node id, admin port)`` for a write: the leader, or the node that was chosen (to see what a follower says)."""
        if node in (None, "", "leader"):
            leader = self.group.leader()
            if leader is None:
                raise Conflict("no_leader")
            node = leader
        for node_id, _, admin in self.group.ports():
            if node_id == node:
                return node_id, admin
        raise Invalid("no_node", node=node)

    def _submit_step(self, node_id: str, admin: int, operation: dict, op_id: str | None = None) -> Step:
        op_id = op_id or self._new_id(operation["kind"].split("_")[0])
        return Step(commands.submit(self.settings, admin, op_id, operation), "%s on %s" % (operation["kind"], node_id), parse_json=True,
                    i18n=L("step.submit", kind=operation["kind"], node=node_id))

    def submit(self, form: dict) -> dict:
        node_id, admin = self._target(form.get("node"))
        operation = commands.build_operation(form)
        op_id = commands.operation_id(form["id"]) if form.get("id") else None
        step = self._submit_step(node_id, admin, operation, op_id)
        what = operation["kind"] + " " + operation["zone"] + (" " + operation["name"] + " " + operation["type"] if "name" in operation else "")
        job = self.runner.submit("%s → %s" % (what, node_id), "admin", [step], {"node": node_id, "op": operation["kind"], "i18n": L("job.submit", what=what, node=node_id)})
        return {"job": job.id}

    def example_zone(self) -> dict:
        node_id, admin = self._target("leader")
        zone = EXAMPLE_ZONE
        forms = [{"kind": "create_zone", "zone": zone, "ns": "ns1", "ttl": 300},
                 {"kind": "put_rrset", "zone": zone, "name": "ns1", "type": "A", "ttl": 300, "rdata": ["192.0.2.1"]},
                 {"kind": "put_rrset", "zone": zone, "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.10"]}]
        steps = [self._submit_step(node_id, admin, commands.build_operation(f)) for f in forms]
        job = self.runner.submit("Create %s with ns1 and www" % zone, "admin", steps,
                                 {"node": node_id, "op": "create_zone", "i18n": L("job.example", zone=zone)})
        return {"job": job.id}

    def write_and_verify(self, form: dict) -> dict:
        node_id, admin = self._target("leader")
        zone = commands.zone_name(form.get("zone") or EXAMPLE_ZONE)
        name = commands.record_name(form.get("name") or "www")
        address = commands.values(form.get("address"), "address")
        if len(address) != 1:
            raise Invalid("one_address")
        operation = commands.build_operation({"kind": "put_rrset", "zone": zone, "name": name, "type": "A", "ttl": 60, "rdata": address})
        fqdn = zone if name == "@" else (name if name.endswith(".") else name + "." + zone)
        ports = [dns for _, dns, _ in self.group.ports()]
        check = Step(commands.clients(self.settings, ports, {"name": fqdn, "clients": 4, "seconds": 3, "expect": address}),
                     "ask every node for %s" % fqdn, parse_json=True, i18n=L("step.ask", fqdn=fqdn))
        steps = [self._submit_step(node_id, admin, operation), Step(commands.sleep(1), "let the followers apply it", i18n=L("step.wait")), check]
        job = self.runner.submit("Write %s = %s, then check every node" % (fqdn, address[0]), "verify", steps,
                                 {"node": node_id, "op": "put_rrset", "i18n": L("job.verify", fqdn=fqdn, address=address[0])})
        return {"job": job.id}

    def run_clients(self, form: dict) -> dict:
        chosen = form.get("nodes")
        if chosen is not None and (not isinstance(chosen, list) or not all(isinstance(c, str) for c in chosen)):
            raise Invalid("nodes_list")
        ports = self.group.ports(set(chosen) if chosen else None)
        if chosen and len(ports) != len(set(chosen)):
            raise Invalid("no_nodes_named", nodes=", ".join(sorted(set(chosen) - {i for i, _, _ in ports})))
        command = commands.clients(self.settings, [dns for _, dns, _ in ports], form)
        count = commands.integer(form.get("clients", 8), "clients", 1, commands.MAX_CLIENTS)
        step = Step(command, "%d simulated clients" % count, parse_json=True, i18n=L("step.clients", n=count))
        job = self.runner.submit("Run %d clients on %d nodes" % (count, len(ports)), "clients", [step],
                                 {"nodes": [i for i, _, _ in ports], "i18n": L("job.clients", n=count, nodes=len(ports))})
        return {"job": job.id}

    def dig(self, form: dict) -> dict:
        if not commands.dig_available():
            raise Conflict("dig_missing")
        node_id = form.get("node")
        for found, dns, _ in self.group.ports():
            if found == node_id:
                step = Step(commands.dig(self.settings, dns, form.get("name"), form.get("type")), "dig on %s" % node_id, i18n=L("step.dig", node=node_id))
                job = self.runner.submit("dig %s on %s" % (form.get("name"), node_id), "read", [step],
                                         {"node": node_id, "i18n": L("job.dig", name=str(form.get("name")), node=node_id)})
                return {"job": job.id}
        raise Invalid("no_node", node=node_id)

    def cancel(self, job_id: int) -> dict:
        if not self.runner.interrupt(job_id):
            raise Conflict("job_not_running")
        return {"job": job_id}

    def preview(self, action: str, form: dict) -> dict:
        """The commands that an action would run, for the button to show. With no group yet the ports are examples."""
        known = self.group.ports()
        placeholder = not known
        saved = self.group
        try:
            if action == "start":
                return {"commands": [commands.start_group(self.settings, commands.integer(form.get("nodes", 3), "nodes", 1, 99)).display]}
            ports = known or [("n0", 40001, 40101), ("n1", 40002, 40102), ("n2", 40003, 40103)]
            lead = next((p for p in ports if p[0] == saved.leader()), ports[0])  # what runs goes to the leader: so does what is shown
            admin = lead[2]
            if action == "submit":
                chosen = next((p for p in ports if p[0] == form.get("node")), None)
                admin = (chosen or lead)[2]
                return {"commands": [commands.submit(self.settings, admin, form.get("id") or PREVIEW_ID, commands.build_operation(form)).display],
                        "placeholder": placeholder}
            if action == "example_zone":
                zone = EXAMPLE_ZONE
                ops = [{"kind": "create_zone", "zone": zone, "ns": "ns1", "ttl": 300},
                       {"kind": "put_rrset", "zone": zone, "name": "ns1", "type": "A", "ttl": 300, "rdata": ["192.0.2.1"]},
                       {"kind": "put_rrset", "zone": zone, "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.10"]}]
                return {"commands": [commands.submit(self.settings, admin, PREVIEW_ID, commands.build_operation(o)).display for o in ops],
                        "placeholder": placeholder}
            if action == "write_and_verify":
                zone = commands.zone_name(form.get("zone") or EXAMPLE_ZONE)
                name = commands.record_name(form.get("name") or "www")
                address = commands.values(form.get("address"), "address")
                op = commands.build_operation({"kind": "put_rrset", "zone": zone, "name": name, "type": "A", "ttl": 60, "rdata": address})
                fqdn = zone if name == "@" else (name if name.endswith(".") else name + "." + zone)
                return {"commands": [commands.submit(self.settings, admin, PREVIEW_ID, op).display, commands.sleep(1).display,
                                     commands.clients(self.settings, [d for _, d, _ in ports], {"name": fqdn, "clients": 4, "seconds": 3, "expect": address}).display],
                        "placeholder": placeholder}
            if action == "clients":
                chosen = form.get("nodes")
                use = [p for p in ports if not chosen or p[0] in chosen]
                return {"commands": [commands.clients(self.settings, [d for _, d, _ in use], form).display], "placeholder": placeholder}
            if action == "dig":
                node = next((p for p in ports if p[0] == form.get("node")), ports[0])
                return {"commands": [commands.dig(self.settings, node[1], form.get("name"), form.get("type")).display], "placeholder": placeholder}
        except Invalid as error:
            return error.payload
        raise Invalid("no_action", action=action)

    def shutdown(self) -> None:
        if self._observer:
            self._observer.stop()
        self.runner.shutdown()


# --- HTTP -------------------------------------------------------------------------------------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    server_version = "p18-console"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # the page polls: only the errors are worth a line
        if args and str(args[1]).startswith(("4", "5")):
            super().log_message(fmt, *args)

    # --- answers -------------------------------------------------------------------------------------------------------------------------------

    def _send(self, status: int, body: bytes, content_type: str, extra: dict | None = None) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        for name, value in (extra or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def _json(self, status: int, payload) -> None:
        self._send(status, json.dumps(payload).encode("utf-8"), "application/json")

    def _error(self, status: int, key: str, **params) -> None:
        """An answer that says what is wrong: the English text, the key and the parameters, so the page can say it in its language."""
        self._json(status, {"error": render(key, params), "key": key, "params": params})

    # --- who asks ------------------------------------------------------------------------------------------------------------------------------

    def _host_ok(self) -> bool:
        """The ``Host`` is the loopback address, with the port of the server or the one that it was published on (in a container)."""
        ports = {self.server.server_address[1], self.server.public_port}
        return self.headers.get("Host", "") in {"%s:%d" % (name, port) for name in ("127.0.0.1", "localhost") for port in ports}

    def _api_ok(self) -> bool:
        if not self._host_ok():
            self._error(403, "host")
            return False
        given = self.headers.get("X-Console-Token", "")
        if not hmac.compare_digest(given.encode("utf-8"), self.server.token.encode("utf-8")):
            self._error(403, "token")
            return False
        origin = self.headers.get("Origin")
        if origin is not None and origin != "http://" + self.headers.get("Host", ""):
            self._error(403, "origin")
            return False
        return True

    def _body(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = -1
        if not 0 <= length <= MAX_BODY:
            self.close_connection = True  # the body is not read, so the connection cannot be used again
            self._error(413, "too_big")
            return None
        if length == 0:
            return {}
        if not self.headers.get("Content-Type", "").startswith("application/json"):
            self.close_connection = True
            self._error(415, "need_json")
            return None
        try:
            body = json.loads(self.rfile.read(length).decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            self._error(400, "not_json")
            return None
        if not isinstance(body, dict):
            self._error(400, "not_object")
            return None
        return body

    # --- routes --------------------------------------------------------------------------------------------------------------------------------

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/favicon.ico":  # the browser asks for it by itself: there is none, and it is not an error
            if not self._host_ok():
                return self._error(403, "host")
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path in FILES:
            if not self._host_ok():
                return self._error(403, "host")
            name, kind = FILES[path]
            with open(os.path.join(STATIC, name), "rb") as handle:
                headers = {"Content-Security-Policy": "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'",
                           "Referrer-Policy": "no-referrer"}
                return self._send(200, handle.read(), kind, headers)
        if not self._api_ok():
            return
        console = self.server.console
        if path == "/api/state":
            return self._json(200, console.state())
        if path.startswith("/api/jobs/"):
            try:
                found = console.job(int(path.rsplit("/", 1)[1]))
            except ValueError:
                found = None
            return self._json(200, found) if found else self._error(404, "job_none")
        self._error(404, "not_found")

    def do_POST(self):
        path = urlsplit(self.path).path
        if not self._api_ok():
            return
        form = self._body()
        if form is None:
            return
        console = self.server.console
        routes = {"/api/group/start": console.start_group, "/api/admin/submit": console.submit, "/api/admin/write-and-verify": console.write_and_verify,
                  "/api/clients/run": console.run_clients, "/api/dig": console.dig}
        try:
            if path in routes:
                result = routes[path](form)
            elif path == "/api/group/stop":
                result = console.stop_group()
            elif path == "/api/admin/example-zone":
                result = console.example_zone()
            elif path == "/api/preview":
                result = console.preview(str(form.get("action")), form.get("form") or {})
            elif path.startswith("/api/jobs/") and path.endswith("/cancel"):
                result = console.cancel(int(path.split("/")[3]))
            else:
                return self._error(404, "not_found")
        except Invalid as error:
            return self._json(400, error.payload)
        except Conflict as error:
            return self._json(409, error.payload)
        except ValueError:
            return self._error(400, "bad_request")
        self._json(200, result)


class ConsoleServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, console: Console, token: str | None = None, public_port: int | None = None):
        """``public_port``: the port that the browser uses, when it is not the one that the server listens on (a container that publishes 9000 for 8080)."""
        super().__init__(address, Handler)
        self.console = console
        self.token = token or secrets.token_urlsafe(24)
        self.public_port = public_port or self.server_address[1]

    @property
    def url(self) -> str:
        return "http://127.0.0.1:%d/?t=%s" % (self.public_port, self.token)
