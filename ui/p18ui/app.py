"""La consola: qué hace cada acción, y el servidor HTTP con el que habla la página.

El servidor escucha solo en la dirección de loopback y corre comandos, así que cuida quién pregunta. Cada llamada a ``/api`` lleva el token que se
creó al arrancar la consola (está en la dirección que imprime), el ``Host`` tiene que ser la dirección de loopback de este servidor (una página que
llegó por otro nombre, como en un DNS rebinding, se rechaza) y una llamada con ``Origin`` tiene que venir de este mismo servidor. No manda cabeceras
CORS, así que ninguna otra página puede leer una respuesta.

Una acción es una lista de pasos (comandos fijos de ``commands``). ``plan`` la arma; ``run`` la corre como un trabajo; ``preview`` devuelve los
comandos sin correrlos, para que la tarjeta los muestre antes.
"""
from __future__ import annotations

import hmac
import json
import os
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from . import commands, guide
from .commands import Settings
from .jobs import JobRunner, Step
from .messages import Conflict, Invalid, render
from .nodeapi import NodeApi
from .observer import Observer

STATIC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static")
FILES = {"/": ("index.html", "text/html; charset=utf-8"), "/index.html": ("index.html", "text/html; charset=utf-8"),
         "/app.js": ("app.js", "text/javascript; charset=utf-8"), "/style.css": ("style.css", "text/css; charset=utf-8")}
MAX_BODY = 65536
EXAMPLE_ZONE = "example.test."
GROUP_ACTIONS = ("build", "up", "down", "resize")  # cambian el grupo entero: una a la vez


class Console:
    def __init__(self, settings: Settings, runner: JobRunner | None = None, api: NodeApi | None = None, observer: Observer | None = None,
                 observe: bool = True):
        self.settings = settings
        self.runner = runner or JobRunner(settings.root)
        self.api = api or NodeApi(settings.credentials, settings.host)
        self.observer = observer or Observer(settings, self.api)
        self._counter = 0
        self._lock = threading.Lock()
        if observe:
            self.observer.start()

    # --- lo que lee la página ------------------------------------------------------------------------------------------------------------------

    def state(self, since: int = 0) -> dict:
        s = self.settings
        return {"version": self.runner.version + self.observer.version, "now": time.time(),
                "settings": {"dir": s.group_dir, "name": s.name, "dns_port": s.dns_port, "admin_port": s.admin_port, "dig": commands.dig_available(),
                             "node_counts": list(commands.NODE_COUNTS)},
                "group": self.observer.snapshot(since), "jobs": self.runner.snapshot()}

    def guide(self) -> dict:
        return {"chapters": guide.CHAPTERS}

    def job(self, job_id: int):
        return self.runner.detail(job_id)

    def zone(self, name: str):
        """El contenido de una zona, leído del líder (o de cualquier nodo que responda)."""
        zone = commands.zone_name(name)
        deployment = self._deployment()
        leader = self.observer.leader()
        order = sorted(deployment["nodes"], key=lambda n: n["id"] != leader)
        for node in order:
            body = self.api.zone(node["admin_port"], zone)
            if body is not None:
                return {"node": node["id"], "zone": body}
        return {"node": None, "zone": None}

    # --- las acciones --------------------------------------------------------------------------------------------------------------------------

    def _deployment(self) -> dict:
        found = self.observer.deployment()
        if found is None:
            raise Conflict("no_group")
        return found

    def _node(self, deployment: dict, ref) -> dict:
        """La entrada de un nodo: por su nombre, o «líder» / «un seguidor» resueltos con lo que el observador ve ahora."""
        ref = str(ref or "").strip()
        if ref in ("líder", "leader"):
            ref = self.observer.leader()
            if ref is None:
                raise Conflict("no_leader")
        elif ref in ("un seguidor", "follower"):
            ref = self.observer.follower()
            if ref is None:
                raise Conflict("no_follower")
        nid = commands.node_id(ref)
        for node in deployment["nodes"]:
            if node["id"] == nid:
                return node
        raise Invalid("no_node", node=nid)

    def _in_state(self, deployment: dict, states: tuple) -> list:
        snapshot = {n["id"]: n["docker"] for n in self.observer.snapshot()["nodes"]}
        return [n for n in deployment["nodes"] if snapshot.get(n["id"]) in states]

    def _new_id(self, what: str) -> str:
        with self._lock:
            self._counter += 1
            return "ui-%s-%s-%d" % (what, format(int(time.time()), "x"), self._counter)

    def _write_step(self, deployment: dict, via, operation: dict, preview: bool) -> Step:
        if via in (None, "", "todos"):
            nodes = [(n["id"], n["admin_port"]) for n in deployment["nodes"]]
            where = "el cliente busca al líder"
        else:
            node = self._node(deployment, via)
            nodes, where = [(node["id"], node["admin_port"])], "solo " + node["id"]
        op_id = "ui-ID" if preview else self._new_id(operation["kind"].split("_")[0])
        label = "%s %s (%s)" % (operation["kind"], operation.get("name", operation["zone"]), where)
        return Step(commands.submit(self.settings, nodes, op_id, operation), label, parse_json=True, ok_codes=(0, 1))

    def plan(self, action: str, params: dict, preview: bool = False) -> tuple:
        """``(título, tipo, pasos)`` de una acción, con los parámetros ya revisados."""
        s = self.settings
        params = params or {}
        if action == "build":
            return "Construir la imagen del nodo Go", "group", [Step(commands.build(s), "docker build de native/Dockerfile")]
        if action == "up":
            if self.observer.deployment() is not None:
                raise Conflict("group_exists", dir=s.group_dir)
            count = commands.node_count(params.get("nodes", 5))
            return "Levantar %d nodos" % count, "group", [Step(commands.up(s, count), "claves, red y un docker run por nodo")]
        if action == "status":
            self._deployment()
            return "Estado de cada nodo", "read", [Step(commands.status(s), "el estado firmado de cada nodo")]
        if action == "down":
            self._deployment()
            purge = str(params.get("purge", "no")) in ("sí", "si", "yes", "true", "True")
            return "Apagar el grupo" + (" y borrar los datos" if purge else ""), "group", [Step(commands.down(s, purge), "docker rm y la red")]
        if action == "resize":
            count = commands.node_count(params.get("nodes", 3))
            steps = []
            if self.observer.deployment() is not None:
                steps.append(Step(commands.down(s, True), "apagar el grupo y borrar sus datos"))
            steps.append(Step(commands.up(s, count), "levantar %d nodos" % count))
            return "Cambiar el grupo a %d nodos" % count, "group", steps
        deployment = self._deployment()
        if action == "example_zone":
            forms = [{"kind": "create_zone", "zone": EXAMPLE_ZONE, "ttl": 300},
                     {"kind": "put_rrset", "zone": EXAMPLE_ZONE, "name": "ns1", "type": "A", "ttl": 300, "rdata": ["192.0.2.1"]},
                     {"kind": "put_rrset", "zone": EXAMPLE_ZONE, "name": "www", "type": "A", "ttl": 60, "rdata": ["192.0.2.10"]}]
            steps = [self._write_step(deployment, "todos", commands.build_operation(f), preview) for f in forms]
            return "Crear %s con ns1 y www" % EXAMPLE_ZONE, "admin", steps
        if action == "write":
            zone = commands.zone_name(params.get("zone") or EXAMPLE_ZONE)
            name = commands.record_name(params.get("name") or "www")
            address = commands.values(params.get("address") or "192.0.2.20", "address")
            if len(address) != 1:
                raise Invalid("one_address")
            operation = commands.build_operation({"kind": "put_rrset", "zone": zone, "name": name, "type": params.get("type") or "A", "ttl": 60,
                                                  "rdata": address})
            step = self._write_step(deployment, params.get("via"), operation, preview)
            return "Escribir %s = %s" % (name, address[0]), "admin", [step]
        if action == "operation":
            operation = commands.build_operation(params)
            what = " ".join(str(x) for x in (operation.get("name"), operation.get("type")) if x) or operation["zone"]
            data = " = " + ", ".join(operation["rdata"]) if operation.get("rdata") else ""
            return "%s %s%s" % (operation["kind"], what, data), "admin", [self._write_step(deployment, params.get("via"), operation, preview)]
        if action == "op_state":
            nodes = [(n["id"], n["admin_port"]) for n in deployment["nodes"]]
            op_id = commands.operation_id(params.get("id"))
            return "Qué pasó con %s" % op_id, "read", [Step(commands.op_state(s, nodes, op_id), "GET /v1/ops/%s" % op_id, parse_json=True, ok_codes=(0, 1))]
        if action in ("dig", "dig_all"):
            if not commands.dig_available():
                raise Conflict("dig_missing")
            name, qtype = params.get("name") or "www.example.test", params.get("type") or "A"
            nodes = [self._node(deployment, params.get("node"))] if action == "dig" else self._in_state(deployment, ("running",))
            steps = [Step(commands.dig(s, n["dns_port"], name, qtype), "dig a %s" % n["id"]) for n in nodes]
            return "Preguntar %s %s" % (name, qtype), "read", steps
        if action == "clients":
            nodes = self._in_state(deployment, ("running",))
            command = commands.clients(s, [n["dns_port"] for n in nodes], params.get("name") or "www.example.test", params.get("clients", 4),
                                       params.get("seconds", 5))
            return "Clientes DNS simulados", "read", [Step(command, "clientes en paralelo contra los nodos activos", parse_json=True)]
        if action == "node":
            op = params.get("op")
            node = self._node(deployment, params.get("node"))
            if op in commands.NODE_ACTIONS:
                command = commands.node_action(s, op, node["id"])
            elif op in commands.DOCKER_ACTIONS:
                command = commands.docker_action(s, op, node, deployment["network"])
            else:
                raise Invalid("no_action", action=str(op))
            names = {"kill": "Matar", "start": "Levantar", "stop": "Detener", "restart": "Reiniciar", "pause": "Congelar", "unpause": "Descongelar",
                     "isolate": "Aislar", "heal": "Reconectar"}
            return "%s %s" % (names[op], node["id"]), "fault", [Step(command, "%s %s" % (op, node["id"]))]
        if action == "kill_two":
            leader, follower = self.observer.leader(), self.observer.follower()
            if leader is None or follower is None:
                raise Conflict("two_needed")
            steps = [Step(commands.node_action(s, "kill", n), "kill %s" % n) for n in (leader, follower)]
            return "Dos fallas a la vez: %s (líder) y %s" % (leader, follower), "fault", steps
        if action == "start_down":
            down = self._in_state(deployment, ("exited", "dead", "created", "missing"))
            if not down:
                raise Conflict("nothing_down")
            return "Levantar " + ", ".join(n["id"] for n in down), "fault", [Step(commands.node_action(s, "start", n["id"]), "start %s" % n["id"]) for n in down]
        if action == "heal_all":
            isolated = self._in_state(deployment, ("isolated",))
            if not isolated:
                raise Conflict("nothing_isolated")
            steps = [Step(commands.docker_action(s, "heal", n, deployment["network"]), "reconectar %s" % n["id"]) for n in isolated]
            return "Reconectar " + ", ".join(n["id"] for n in isolated), "fault", steps
        if action == "unpause_all":
            paused = self._in_state(deployment, ("paused",))
            if not paused:
                raise Conflict("nothing_paused")
            steps = [Step(commands.docker_action(s, "unpause", n, deployment["network"]), "descongelar %s" % n["id"]) for n in paused]
            return "Descongelar " + ", ".join(n["id"] for n in paused), "fault", steps
        if action == "stop_start":
            node = self._node(deployment, params.get("node"))
            steps = [Step(commands.node_action(s, "stop", node["id"]), "stop %s (SIGTERM)" % node["id"]), Step(commands.sleep(2), "esperar"),
                     Step(commands.node_action(s, "start", node["id"]), "start %s" % node["id"])]
            return "Detener y volver a levantar %s" % node["id"], "fault", steps
        raise Invalid("no_action", action=str(action))

    def preview(self, action: str, params: dict) -> dict:
        title, _, steps = self.plan(action, params, preview=True)
        return {"title": title, "steps": [{"label": st.label, "command": st.command.display} for st in steps]}

    def run(self, action: str, params: dict) -> dict:
        with self._lock:
            if action in GROUP_ACTIONS and any(j.kind == "group" for j in self.runner.running()):
                raise Conflict("busy")
        title, kind, steps = self.plan(action, params)
        if kind in ("fault", "group"):  # cambia contenedores: el observador relee todo al terminar cada paso
            for step in steps:
                step.on_end = lambda _step: self.observer.refresh()
        job = self.runner.submit(title, kind, steps, {"action": action})
        return {"job": job.id}

    def cancel(self, job_id: int) -> dict:
        if not self.runner.interrupt(job_id):
            raise Conflict("job_not_running")
        return {"job": job_id}

    def shutdown(self) -> None:
        self.observer.stop()
        for job in self.runner.running():
            self.runner.interrupt(job.id, 5)


# --- HTTP -------------------------------------------------------------------------------------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    server_version = "p18-consola"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # la página consulta seguido: solo los errores merecen una línea
        if len(args) > 1 and str(args[1]).startswith(("4", "5")):
            super().log_message(fmt, *args)

    def _send(self, status: int, body: bytes, content_type: str, extra: dict | None = None) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        if self.close_connection:
            self.send_header("Connection", "close")
        for name, value in (extra or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def _json(self, status: int, payload) -> None:
        self._send(status, json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def _error(self, status: int, key: str, **params) -> None:
        self._json(status, {"error": render(key, params), "key": key, "params": params})

    def _host_ok(self) -> bool:
        ports = {self.server.server_address[1], self.server.public_port}
        return self.headers.get("Host", "") in {"%s:%d" % (name, port) for name in ("127.0.0.1", "localhost") for port in ports}

    def _refuse(self, key: str) -> bool:
        """403. El cuerpo de un pedido rechazado no se lee: la conexión se cierra para que nunca se tome como otro pedido."""
        self.close_connection = True
        self._error(403, key)
        return False

    def _api_ok(self) -> bool:
        if not self._host_ok():
            return self._refuse("host")
        given = self.headers.get("X-Console-Token", "")
        if not hmac.compare_digest(given.encode("utf-8"), self.server.token.encode("utf-8")):
            return self._refuse("token")
        origin = self.headers.get("Origin")
        if origin is not None and origin != "http://" + self.headers.get("Host", ""):
            return self._refuse("origin")
        return True

    def _body(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = -1
        if not 0 <= length <= MAX_BODY:
            self.close_connection = True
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

    def do_GET(self):
        url = urlsplit(self.path)
        path = url.path
        if path == "/favicon.ico":
            if not self._host_ok():
                return self._refuse("host")
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path in FILES:
            if not self._host_ok():
                return self._refuse("host")
            name, kind = FILES[path]
            with open(os.path.join(STATIC, name), "rb") as handle:
                headers = {"Content-Security-Policy": "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'",
                           "Referrer-Policy": "no-referrer"}
                return self._send(200, handle.read(), kind, headers)
        if not self._api_ok():
            return
        console = self.server.console
        query = parse_qs(url.query)
        try:
            if path == "/api/state":
                since = int((query.get("since") or ["0"])[0])
                return self._json(200, console.state(since))
            if path == "/api/guide":
                return self._json(200, console.guide())
            if path == "/api/zone":
                return self._json(200, console.zone((query.get("name") or [EXAMPLE_ZONE])[0]))
            if path.startswith("/api/jobs/"):
                found = console.job(int(path.rsplit("/", 1)[1]))
                return self._json(200, found) if found else self._error(404, "job_none")
        except (Invalid, Conflict) as error:
            return self._json(400 if isinstance(error, Invalid) else 409, error.payload)
        except ValueError:
            return self._error(400, "bad_request")
        self._error(404, "not_found")

    def do_POST(self):
        path = urlsplit(self.path).path
        if not self._api_ok():
            return
        form = self._body()
        if form is None:
            return
        console = self.server.console
        try:
            if path == "/api/run":
                result = console.run(str(form.get("action")), form.get("params") or {})
            elif path == "/api/preview":
                result = console.preview(str(form.get("action")), form.get("params") or {})
            elif path.startswith("/api/jobs/") and path.endswith("/cancel"):
                result = console.cancel(int(path.split("/")[3]))
            else:
                return self._error(404, "not_found")
        except Invalid as error:
            return self._json(400, error.payload)
        except Conflict as error:
            return self._json(409, error.payload)
        except (ValueError, TypeError, AttributeError):
            return self._error(400, "bad_request")
        self._json(200, result)


class ConsoleServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, console: Console, token: str | None = None, public_port: int | None = None):
        super().__init__(address, Handler)
        self.console = console
        self.token = token or secrets.token_urlsafe(24)
        self.public_port = public_port or self.server_address[1]

    @property
    def url(self) -> str:
        return "http://127.0.0.1:%d/?t=%s" % (self.public_port, self.token)
