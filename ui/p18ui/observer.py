"""Lo que la consola sabe del grupo, y de dónde lo saca. Nada se inventa: cada dato tiene una fuente real.

- **El despliegue** (``deployment.json``, que escribe ``deploy up``): qué nodos hay, su contenedor, su dirección fija y sus puertos.
- **Docker** (``docker ps``): si cada contenedor está corriendo, congelado o detenido, y si está conectado a la red del grupo.
- **El estado firmado de cada nodo** (``GET /v1/status``, con la clave del administrador): rol, término, líder, régimen, índices, la
  replicación de cada seguidor vista desde el líder, y los contadores de mensajes por tipo. Un nodo que no responde no tiene estado.
- **Los eventos de cada nodo** (``data/<nodo>/events.jsonl``, que el nodo escribe y la consola lee del disco): cada cambio de rol, y cada paso de
  cada operación (``appended`` en el líder, ``applied`` en cada nodo, ``replied`` al cliente), con su hora. Siguen llegando aunque el nodo esté
  aislado de la red, porque el archivo está en el disco del host.

Los mensajes que el mapa dibuja salen de los contadores: cuántos frames de cada tipo envió cada nodo desde la lectura anterior. El contador no
dice a quién los mandó; el mapa lo deduce del rol (un AppendEntries va del líder a sus seguidores, una respuesta vuelve al líder).
"""
from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor

POLL_S = 0.5
DOCKER_EVERY_S = 1.0
MAX_EVENTS = 600
MAX_OPS = 40
READ_LIMIT = 256 * 1024  # bytes leídos de un archivo de eventos por vuelta, como mucho

# Los tipos de mensaje de Raft (msg), por el nombre que usan los contadores.
MESSAGE_TYPES = ("PreVote", "PreVoteReply", "RequestVote", "VoteReply", "AppendEntries", "AppendReply", "InstallSnapshot", "SnapshotReply")


def load_deployment(path: str):
    """El despliegue de deploy up, o None si no hay uno."""
    try:
        with open(path, encoding="utf-8") as handle:
            state = json.load(handle)
    except (OSError, ValueError):
        return None
    if not isinstance(state, dict) or not isinstance(state.get("nodes"), list):
        return None
    return state


def docker_states(name: str, run=subprocess.run) -> dict:
    """``{contenedor: {"state": running|paused|exited|..., "networks": [...]}}`` de los contenedores del grupo, o {} si Docker no responde."""
    try:
        done = run(["docker", "ps", "-a", "--filter", "name=^%s-" % name, "--format", "{{.Names}}|{{.State}}|{{.Networks}}"], capture_output=True,
                   text=True, timeout=5)
    except (OSError, subprocess.TimeoutExpired):
        return {}
    if done.returncode != 0:
        return {}
    out = {}
    for line in done.stdout.splitlines():
        parts = line.strip().split("|")
        if len(parts) == 3:
            out[parts[0]] = {"state": parts[1], "networks": [n for n in parts[2].split(",") if n]}
    return out


def message_counts(counters: dict) -> dict:
    """De los contadores del nodo: ``{"sent": {tipo: n}, "received": {tipo: n}}``."""
    out = {"sent": {}, "received": {}}
    for key, value in (counters or {}).items():
        name, _, label = key.partition(",type=")
        if name in ("frame_sent", "frame_received") and label in MESSAGE_TYPES and isinstance(value, (int, float)):
            out["sent" if name == "frame_sent" else "received"][label] = int(value)
    return out


def describe(event: dict) -> str | None:
    """Una línea en español para un evento del nodo, o None para los que no se muestran."""
    kind, node = event.get("event"), event.get("node", "?")
    if kind == "role":
        role = {"leader": "líder", "follower": "seguidor", "candidate": "candidato"}.get(event.get("role"), event.get("role"))
        leader = event.get("leader")
        if event.get("role") == "candidate":
            return "%s se postula: candidato en el término %s" % (node, event.get("term"))
        if event.get("role") == "leader":
            return "%s ganó la elección: líder del término %s" % (node, event.get("term"))
        if leader:
            return "%s es %s del término %s (líder: %s)" % (node, role, event.get("term"), leader)
        return "%s no escucha a ningún líder (término %s)" % (node, event.get("term"))
    if kind == "op":
        stage, op = event.get("stage"), event.get("op_id")
        if stage == "appended":
            return "%s (líder) agregó %s al log en el índice %s y la mandó a los seguidores" % (node, op, event.get("index"))
        if stage == "applied":
            what = "aplicó" if event.get("accepted") else "rechazó al aplicar"
            return "%s %s %s (índice %s, %s)" % (node, what, op, event.get("index"), event.get("code"))
        if stage == "replied":
            return "%s respondió %s a %s" % (node, event.get("status") or event.get("code"), op)
        return None
    if kind == "snapshot":
        return "%s tomó un snapshot hasta el índice %s" % (node, event.get("index"))
    if kind == "snapshot_installed":
        return "%s instaló el snapshot del líder hasta el índice %s" % (node, event.get("index"))
    if kind == "recovery":
        return "%s al arrancar: %s" % (node, event.get("note"))
    if kind == "stop":
        return "%s se detuvo: %s" % (node, event.get("reason"))
    if kind == "joined":
        return "%s terminó de unirse al grupo: ya puede votar" % node
    if kind == "divergence":
        return "%s: la zona %s no coincide con la del líder (versión %s)" % (node, event.get("zone"), event.get("version"))
    if kind == "divergence_cleared":
        return "%s: la zona %s vuelve a coincidir" % (node, event.get("zone"))
    if kind == "error":
        return "%s: error en %s" % (node, event.get("where"))
    return None


class EventTail:
    """Lee lo nuevo de cada ``events.jsonl``, y vuelve a empezar si el archivo se rotó o se borró."""

    def __init__(self):
        self._offsets: dict = {}
        self._partial: dict = {}

    def reset(self) -> None:
        self._offsets.clear()
        self._partial.clear()

    def read(self, node: str, path: str) -> list:
        try:
            size = os.path.getsize(path)
        except OSError:
            return []
        offset = self._offsets.get(node, 0)
        if size < offset:  # se rotó o se volvió a crear
            offset, self._partial[node] = 0, ""
        if size == offset:
            return []
        with open(path, "rb") as handle:
            handle.seek(offset)
            data = handle.read(READ_LIMIT)
        self._offsets[node] = offset + len(data)
        text = self._partial.get(node, "") + data.decode("utf-8", errors="replace")
        lines = text.split("\n")
        self._partial[node] = lines.pop()  # lo que quedó sin salto de línea: llega entero en la próxima vuelta
        events = []
        for line in lines:
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if isinstance(event, dict):
                events.append(event)
        return events


class Observer:
    """Junta las cuatro fuentes cada POLL_S y guarda la última foto, los eventos y las operaciones recientes."""

    def __init__(self, settings, api, docker=docker_states, clock=time.time):
        self.settings, self.api, self._docker, self._clock = settings, api, docker, clock
        self._lock = threading.Lock()
        self._poll_lock = threading.Lock()  # una vuelta a la vez: la del hilo y la de refresh no se mezclan
        self._stop = threading.Event()
        self._thread = None
        self._pool = ThreadPoolExecutor(max_workers=9, thread_name_prefix="status")
        self._tail = EventTail()
        self._events: list = []
        self._seq = 0
        self._ops: dict = {}  # op_id -> lo que se sabe de su viaje
        self._op_order: list = []
        self._nodes: dict = {}
        self._containers: dict = {}
        self._deployment = None
        self._last_docker = 0.0
        self._last_counts: dict = {}
        self._rates: dict = {}
        self._deployment_id = None
        self.version = 0

    # --- ciclo ---------------------------------------------------------------------------------------------------------------------------------

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="observer", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(3)
        self._pool.shutdown(wait=False)

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.poll()
            except Exception:  # una vuelta que falla no detiene al observador
                pass
            self._stop.wait(POLL_S)

    # --- una vuelta ----------------------------------------------------------------------------------------------------------------------------

    def refresh(self) -> None:
        """Una vuelta ya, con Docker leído otra vez: después de una acción que cambia contenedores, para que la próxima acción no decida con
        una foto vieja (un líder que ya no existe, un nodo caído que todavía figura corriendo)."""
        self._last_docker = 0.0
        self.poll()

    def poll(self) -> None:
        with self._poll_lock:
            self._poll()

    def _poll(self) -> None:
        deployment = load_deployment(self.settings.deployment)
        ident = None if deployment is None else (deployment.get("name"), tuple(n.get("container") for n in deployment["nodes"]))
        if ident != self._deployment_id:  # un grupo nuevo (o ninguno): se olvida lo del anterior
            with self._lock:
                self._deployment_id, self._deployment = ident, deployment
                self._nodes, self._containers, self._last_counts, self._rates = {}, {}, {}, {}
                self._tail.reset()
                self.api.forget()
                self.version += 1
        self._deployment = deployment
        if deployment is None:
            return
        now = self._clock()
        if now - self._last_docker >= DOCKER_EVERY_S:
            self._containers = self._docker(deployment.get("name", self.settings.name))
            self._last_docker = now
        nodes = deployment["nodes"]
        futures = {}
        for node in nodes:
            c = self._containers.get(node["container"], {})
            if c.get("state") == "running" and deployment.get("network") in c.get("networks", []):
                futures[node["id"]] = self._pool.submit(self.api.status, node["admin_port"])
        statuses = {nid: f.result() for nid, f in futures.items()}
        new_events = []
        for node in nodes:
            path = os.path.join(self.settings.group_dir, "data", node["id"], "events.jsonl")
            new_events.extend(self._tail.read(node["id"], path))
        new_events.sort(key=lambda e: e.get("t", 0))
        with self._lock:
            for node in nodes:
                nid = node["id"]
                status = statuses.get(nid)
                counts = message_counts(status.get("counters")) if status else None
                if counts is not None:
                    previous = self._last_counts.get(nid)
                    if previous is not None:
                        self._rates[nid] = {d: {t: max(0, counts[d].get(t, 0) - previous[d].get(t, 0)) for t in MESSAGE_TYPES} for d in ("sent", "received")}
                    self._last_counts[nid] = counts
                else:
                    self._rates.pop(nid, None)
                self._nodes[nid] = status
            for event in new_events:
                self._add_event(event)
            self.version += 1

    def _add_event(self, event: dict) -> None:
        text = describe(event)
        if event.get("event") == "op" and event.get("op_id"):
            self._track_op(event)
        if text is None:
            return
        self._seq += 1
        self._events.append({"seq": self._seq, "t": event.get("t"), "node": event.get("node"), "kind": event.get("event"), "text": text,
                             "stage": event.get("stage"), "op": event.get("op_id"), "role": event.get("role"), "term": event.get("term")})
        del self._events[:-MAX_EVENTS]

    def _track_op(self, event: dict) -> None:
        op = event["op_id"]
        trace = self._ops.get(op)
        if trace is None:
            trace = {"id": op, "appended": None, "applied": {}, "replied": None, "refused": []}
            self._ops[op] = trace
            self._op_order.append(op)
            for old in self._op_order[:-MAX_OPS]:
                self._ops.pop(old, None)
            del self._op_order[:-MAX_OPS]
        stage, node, t = event.get("stage"), event.get("node"), event.get("t")
        if stage == "appended":
            trace["appended"] = {"node": node, "t": t, "index": event.get("index"), "term": event.get("term")}
        elif stage == "applied":
            trace["applied"][node] = {"t": t, "accepted": event.get("accepted"), "code": event.get("code"), "version": event.get("version")}
        elif stage == "replied":
            if event.get("status") == "refused" and event.get("code") in ("not_leader", "no_leader", "not_ready", "rate_limited"):
                trace["refused"].append({"node": node, "t": t, "code": event.get("code")})
            else:
                trace["replied"] = {"node": node, "t": t, "status": event.get("status"), "code": event.get("code")}

    # --- lo que la página lee ------------------------------------------------------------------------------------------------------------------

    def snapshot(self, since: int = 0) -> dict:
        with self._lock:
            deployment = self._deployment
            if deployment is None:
                return {"deployed": False, "nodes": [], "events": [], "ops": [], "seq": self._seq}
            nodes = []
            for node in deployment["nodes"]:
                c = self._containers.get(node["container"], {})
                status = self._nodes.get(node["id"])
                networked = deployment.get("network") in c.get("networks", [])
                state = c.get("state", "missing")
                if state == "running" and not networked:
                    state = "isolated"
                nodes.append({"id": node["id"], "container": node["container"], "ip": node.get("ip"), "dns_port": node.get("dns_port"),
                              "admin_port": node.get("admin_port"), "docker": state, "status": _shape(status), "rates": self._rates.get(node["id"])})
            ops = [self._ops[o] for o in self._op_order[-12:]]
            return {"deployed": True, "name": deployment.get("name"), "network": deployment.get("network"), "image": deployment.get("image"),
                    "nodes": nodes, "events": [e for e in self._events if e["seq"] > since], "ops": ops, "seq": self._seq}

    def leader(self):
        """El nodo que se declara líder, o None."""
        with self._lock:
            for nid, status in self._nodes.items():
                if status and status.get("role") == "leader":
                    return nid
        return None

    def follower(self):
        """Un seguidor que responde, o None."""
        with self._lock:
            for nid, status in sorted(self._nodes.items()):
                if status and status.get("role") == "follower":
                    return nid
        return None

    def deployment(self):
        return load_deployment(self.settings.deployment)


def _shape(status):
    """Lo que la página usa del estado de un nodo."""
    if not status:
        return None
    keep = ("role", "term", "leader", "regime", "commit_index", "last_index", "last_applied", "starting", "joining", "base", "last_snapshot",
            "replication", "divergent", "zones")
    return {k: status.get(k) for k in keep}
