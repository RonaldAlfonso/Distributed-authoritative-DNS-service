"""Los comandos fijos de la consola.

Cada tarjeta corre uno de los modelos de este archivo, con parámetros que se revisaron antes. Un comando es una lista de argumentos para
``subprocess``, nunca un texto para un shell, así que nada de lo que una persona escribe puede volverse un segundo comando. El ``display`` de un
comando es la línea que la persona escribiría en una terminal: la consola la muestra en la tarjeta antes de correrla, y la guarda después.

Son los comandos de ``docs/operations.md``: ``deploy`` levanta y maneja los contenedores del nodo Go, ``admin_client`` firma las escrituras y
encuentra al líder, ``dig`` pregunta por DNS. Las fallas que ``deploy`` no tiene (aislar y congelar un nodo) son comandos de Docker sobre el
contenedor: ``docker network disconnect`` y ``docker pause``.
"""
from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import sys
from dataclasses import dataclass

from .messages import Invalid  # noqa: F401  (los chequeos de aquí lo lanzan)

NODE_COUNTS = (3, 5, 7, 9)
RECORD_TYPES = ("A", "AAAA", "CNAME", "NS", "MX", "TXT")
QUERY_TYPES = ("A", "AAAA", "NS", "SOA", "MX", "TXT", "CNAME")
OPERATIONS = ("create_zone", "delete_zone", "put_rrset", "delete_rrset")
NODE_ACTIONS = ("kill", "start", "stop", "restart")  # de deploy
DOCKER_ACTIONS = ("pause", "unpause", "isolate", "heal")  # de Docker, sobre el contenedor
MAX_VALUES = 16
MAX_CLIENTS = 32
MAX_SECONDS = 30

_LABEL = re.compile(r"^[A-Za-z0-9_*-]{1,63}$")
_PRINTABLE = re.compile(r"^[ -~]*$")
_OP_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_NODE = re.compile(r"^n[0-9]{1,2}$")


@dataclass(frozen=True)
class Settings:
    root: str  # el repositorio: los comandos corren ahí, con src en PYTHONPATH
    group_dir: str  # deploy --dir: claves, datos de cada nodo y deployment.json
    python: str = sys.executable
    name: str = "p18c"  # el nombre del grupo: prefijo de los contenedores y de la red
    dns_port: int = 5401  # el puerto DNS del primer nodo en el host; el nodo i usa este + i
    admin_port: int = 8901
    host: str = "127.0.0.1"

    @property
    def credentials(self) -> str:
        return os.path.join(self.group_dir, "keys", "root.json")

    @property
    def deployment(self) -> str:
        return os.path.join(self.group_dir, "deployment.json")


@dataclass(frozen=True)
class Command:
    argv: tuple
    display: str
    env: tuple = ()  # variables extra del entorno, como (nombre, valor)

    def environment(self) -> dict:
        merged = dict(os.environ)
        merged.update(dict(self.env))
        return merged


def _python_name(path: str) -> str:
    """``python3`` cuando es lo que una terminal correría con este intérprete; si no, la ruta."""
    found = shutil.which("python3")
    if found and os.path.realpath(found) == os.path.realpath(path):
        return "python3"
    home = os.path.expanduser("~")
    return "~" + path[len(home):] if path.startswith(home + os.sep) else path


def _project(settings: Settings, argv: list) -> Command:
    """Un comando del proyecto: ``python -m p18...`` en el repositorio, con src en el path."""
    full = [settings.python] + argv
    shown = [_python_name(settings.python)] + [shlex.quote(a) for a in argv]
    return Command(tuple(full), "PYTHONPATH=src " + " ".join(shown), (("PYTHONPATH", os.path.join(settings.root, "src")),))


def _external(argv: list) -> Command:
    return Command(tuple(argv), " ".join(shlex.quote(a) for a in argv))


# --- lo que se revisa ---------------------------------------------------------------------------------------------------------------------------


def zone_name(text) -> str:
    """Un nombre de zona con su punto final."""
    text = str(text or "").strip()
    if not text:
        raise Invalid("zone_empty")
    labels = text.rstrip(".").split(".")
    if len(text) > 253 or not all(_LABEL.match(label) and not label.startswith("*") for label in labels):
        raise Invalid("zone_bad", name=text[:60])
    return ".".join(labels) + "."


def record_name(text) -> str:
    """El nombre de un registro, como lo toma la operación: ``@``, un nombre relativo o uno absoluto."""
    text = str(text or "").strip()
    if not text:
        raise Invalid("rname_empty")
    if text == "@":
        return text
    labels = text.rstrip(".").split(".")
    if len(text) > 253 or not all(_LABEL.match(label) and not label.startswith("*") for label in labels):
        raise Invalid("rname_bad", name=text[:60])
    return text


def integer(value, field: str, low: int, high: int) -> int:
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        raise Invalid("int_nan", field=field) from None
    if not low <= number <= high:
        raise Invalid("int_range", field=field, low=low, high=high)
    return number


def values(items, field: str) -> list:
    if isinstance(items, str):
        items = re.split(r"[\n,]", items)
    items = [str(item).strip() for item in (items or []) if str(item).strip()]
    if not items:
        raise Invalid("values_none", field=field)
    if len(items) > MAX_VALUES:
        raise Invalid("values_many", field=field, max=MAX_VALUES)
    for item in items:
        if len(item) > 255 or not _PRINTABLE.match(item):
            raise Invalid("values_bad", field=field)
    return items


def operation_id(text) -> str:
    text = str(text or "").strip()
    if not _OP_ID.match(text):
        raise Invalid("op_id_bad")
    return text


def node_count(value) -> int:
    count = integer(value, "nodes", min(NODE_COUNTS), max(NODE_COUNTS))
    if count not in NODE_COUNTS:
        raise Invalid("nodes_size", options=", ".join(str(n) for n in NODE_COUNTS))
    return count


def node_id(text) -> str:
    """El nombre de un nodo (n1, n2...): el nodo existe en el despliegue, eso lo revisa quien lo usa."""
    text = str(text or "").strip()
    if not _NODE.match(text):
        raise Invalid("no_node", node=text[:20])
    return text


def build_operation(form: dict) -> dict:
    """La operación JSON de ``p18.core.admin`` para lo que dice el formulario."""
    kind = form.get("kind")
    if kind not in OPERATIONS:
        raise Invalid("op_kind", options=", ".join(OPERATIONS))
    zone = zone_name(form.get("zone"))
    if kind == "delete_zone":
        return {"kind": kind, "zone": zone}
    if kind == "create_zone":
        ttl = integer(form.get("ttl", 300), "ttl", 1, 2**31 - 1)
        soa = {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}
        return {"kind": kind, "zone": zone, "ttl": ttl, "ns": ["ns1"], "soa": soa}
    name = record_name(form.get("name"))
    rtype = str(form.get("type") or "A").upper()
    if rtype not in RECORD_TYPES:
        raise Invalid("rtype", options=", ".join(RECORD_TYPES))
    if kind == "delete_rrset":
        return {"kind": kind, "zone": zone, "name": name, "type": rtype}
    ttl = integer(form.get("ttl", 60), "ttl", 1, 2**31 - 1)
    rdata = values(form.get("rdata"), "data")
    if rtype == "TXT":  # in a zone file "hola mundo" is two strings; who types it in the form means one, so it is quoted unless it already is
        rdata = [item if item.startswith('"') else '"%s"' % item.replace("\\", "\\\\").replace('"', '\\"') for item in rdata]
    return {"kind": kind, "zone": zone, "name": name, "type": rtype, "ttl": ttl, "rdata": rdata}


# --- los comandos -------------------------------------------------------------------------------------------------------------------------------


def deploy(settings: Settings, *args: str) -> Command:
    """``python -m p18.adapters.deploy --dir DIR ...``: levanta, observa y maneja los contenedores del nodo Go."""
    return _project(settings, ["-m", "p18.adapters.deploy", "--dir", settings.group_dir, *args])


def build(settings: Settings) -> Command:
    return deploy(settings, "build")


def up(settings: Settings, nodes) -> Command:
    count = node_count(nodes)
    return deploy(settings, "up", "--nodes", str(count), "--name", settings.name, "--dns-port", str(settings.dns_port), "--admin-port",
                  str(settings.admin_port))


def down(settings: Settings, purge: bool) -> Command:
    return deploy(settings, "down", *(["--purge"] if purge else []))


def status(settings: Settings) -> Command:
    return deploy(settings, "status")


def node_action(settings: Settings, action: str, node: str) -> Command:
    if action not in NODE_ACTIONS:
        raise Invalid("no_action", action=action)
    return deploy(settings, action, node_id(node))


def docker_action(settings: Settings, action: str, node: dict, network: str) -> Command:
    """Una falla de Docker sobre el contenedor de un nodo. ``node`` es la entrada del nodo en deployment.json (contenedor y dirección fija)."""
    container = node["container"]
    if action == "pause":
        return _external(["docker", "pause", container])
    if action == "unpause":
        return _external(["docker", "unpause", container])
    if action == "isolate":  # sin red: no le llega ni sale nada, ni de sus vecinos ni del host
        return _external(["docker", "network", "disconnect", network, container])
    if action == "heal":  # de vuelta en la red, con la misma dirección que sus vecinos conocen
        return _external(["docker", "network", "connect", "--ip", node["ip"], network, container])
    raise Invalid("no_action", action=action)


def submit(settings: Settings, nodes: list, op_id: str, operation: dict) -> Command:
    """Una escritura firmada con el cliente con failover (A13). ``nodes`` son (id, puerto admin): con varios, el cliente sigue a quien le
    digan que es el líder y salta los que no responden; con uno solo, se ve lo que contesta ese nodo."""
    argv = ["-m", "p18.adapters.admin_client"]
    for nid, port in nodes:
        argv += ["--node", "%s=%s:%d" % (node_id(nid), settings.host, port)]
    argv += ["--credentials", settings.credentials, "--deadline", "20", "submit", operation_id(op_id), json.dumps(operation, separators=(",", ":"))]
    return _project(settings, argv)


def op_state(settings: Settings, nodes: list, op_id: str) -> Command:
    argv = ["-m", "p18.adapters.admin_client"]
    for nid, port in nodes:
        argv += ["--node", "%s=%s:%d" % (node_id(nid), settings.host, port)]
    return _project(settings, argv + ["--credentials", settings.credentials, "op", operation_id(op_id)])


def dig_available() -> bool:
    return shutil.which("dig") is not None


def dig(settings: Settings, dns_port: int, name: str, qtype: str) -> Command:
    qtype = str(qtype or "A").upper()
    if qtype not in QUERY_TYPES:
        raise Invalid("rtype", options=", ".join(QUERY_TYPES))
    return _external(["dig", "@" + settings.host, "-p", str(int(dns_port)), zone_name(name), qtype, "+norecurse", "+time=2", "+tries=1"])


def clients(settings: Settings, dns_ports: list, name: str, count, seconds) -> Command:
    """Clientes DNS simulados en paralelo contra los nodos: carga de lectura para ver cómo responden en cada régimen."""
    argv = ["-m", "p18.adapters.clients"]
    for port in dns_ports:
        argv += ["--node", "%s:%d" % (settings.host, int(port))]
    argv += ["--name", zone_name(name), "--clients", str(integer(count, "clients", 1, MAX_CLIENTS)),
             "--seconds", str(integer(seconds, "seconds", 1, MAX_SECONDS)), "--json"]
    return _project(settings, argv)


def sleep(seconds) -> Command:
    return _external(["sleep", str(integer(seconds, "wait", 1, 10))])
