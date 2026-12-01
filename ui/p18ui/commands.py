"""The fixed commands of the console.

Every button of the console is one of the templates in this file, with parameters that were checked first. A command is a list of arguments for
``subprocess`` and never a string for a shell, so nothing that a person types can become a second command. The ``display`` of a command is the line
that the person would type in a terminal: the console shows it on the button before it runs and keeps it in the log after.

The commands are the ones of the README, section "Use the nodes from other terminals".
"""
from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import sys
from dataclasses import dataclass

from .messages import Invalid  # noqa: F401  (re-exported: the checks here raise it)

NODE_COUNTS = (3, 5, 7, 9)  # the sizes that ray_demo accepts
RECORD_TYPES = ("A", "AAAA", "CNAME", "NS", "MX", "TXT")
QUERY_TYPES = ("A", "AAAA", "NS", "SOA", "MX", "TXT", "CNAME")
OPERATIONS = ("create_zone", "delete_zone", "put_rrset", "delete_rrset")

MAX_CLIENTS = 64
MAX_SECONDS = 60
MAX_QPS = 20000
MAX_NAMES = 8
MAX_VALUES = 16

_LABEL = re.compile(r"^[A-Za-z0-9_*-]{1,63}$")
_PRINTABLE = re.compile(r"^[ -~]*$")
_OP_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


@dataclass(frozen=True)
class Settings:
    root: str  # the repository: the commands run there, with ``src`` on PYTHONPATH
    group_dir: str  # where the group keeps its keys and files (``--dir``)
    python: str = sys.executable
    ray_python: str = sys.executable  # the interpreter that has Ray
    host: str = "127.0.0.1"

    @property
    def credentials(self) -> str:
        return os.path.join(self.group_dir, "keys", "root.json")


@dataclass(frozen=True)
class Command:
    argv: tuple
    display: str
    env: tuple = ()  # extra variables of the environment, as (name, value)

    def environment(self) -> dict:
        merged = dict(os.environ)
        merged.update(dict(self.env))
        return merged


def _python_name(path: str) -> str:
    """``python3`` when that is what a terminal would run for this interpreter, else the path."""
    found = shutil.which("python3")
    if found and os.path.realpath(found) == os.path.realpath(path):
        return "python3"
    home = os.path.expanduser("~")
    return "~" + path[len(home):] if path.startswith(home + os.sep) else path


def _display(argv, python: str, src_env: bool) -> str:
    parts = [_python_name(argv[0]) if argv[0] == python else shlex.quote(argv[0])] + [shlex.quote(a) for a in argv[1:]]
    return ("PYTHONPATH=src " if src_env else "") + " ".join(parts)


def _project(settings: Settings, python: str, argv: list) -> Command:
    """A command of the project: ``python -m p18...`` run in the repository with ``src`` on the path."""
    full = [python] + argv
    return Command(tuple(full), _display(full, python, True), (("PYTHONPATH", os.path.join(settings.root, "src")),))


def _external(argv: list) -> Command:
    return Command(tuple(argv), " ".join(shlex.quote(a) for a in argv))


# --- what is checked ----------------------------------------------------------------------------------------------------------------------------


def zone_name(text) -> str:
    """A zone name with its trailing dot."""
    text = str(text or "").strip()
    if not text:
        raise Invalid("zone_empty")
    labels = text.rstrip(".").split(".")
    if len(text) > 253 or not all(_LABEL.match(label) and not label.startswith("*") for label in labels):
        raise Invalid("zone_bad", name=text[:60])
    return ".".join(labels) + "."


def record_name(text) -> str:
    """The name of a record, as the operation takes it: ``@``, a relative name or an absolute one."""
    text = str(text or "").strip()
    if not text:
        raise Invalid("rname_empty")
    if text == "@":
        return text
    labels = text.rstrip(".").split(".")
    if len(text) > 253 or not all(_LABEL.match(label) for label in labels):
        raise Invalid("rname_bad", name=text[:60])
    return text


def integer(value, field: str, low: int, high: int) -> int:
    """A whole number from ``low`` to ``high``; ``field`` is the code of the field of the form (ttl, clients, seconds, qps, nodes, wait)."""
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        raise Invalid("int_nan", field=field) from None
    if not low <= number <= high:
        raise Invalid("int_range", field=field, low=low, high=high)
    return number


def values(items, field: str) -> list:
    if isinstance(items, str):
        items = [part for part in re.split(r"[\n,]", items)]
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


def build_operation(form: dict) -> dict:
    """The JSON operation of ``p18.core.admin`` for what the form says."""
    kind = form.get("kind")
    if kind not in OPERATIONS:
        raise Invalid("op_kind", options=", ".join(OPERATIONS))
    zone = zone_name(form.get("zone"))
    if kind == "delete_zone":
        return {"kind": kind, "zone": zone}
    if kind == "create_zone":
        ns = record_name(form.get("ns") or "ns1")
        if ns == "@":
            raise Invalid("ns_at")
        ttl = integer(form.get("ttl", 300), "ttl", 1, 2**31 - 1)
        soa = {"mname": ns, "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}
        return {"kind": kind, "zone": zone, "ttl": ttl, "ns": [ns], "soa": soa}
    name = record_name(form.get("name"))
    rtype = str(form.get("type") or "").upper()
    if rtype not in RECORD_TYPES:
        raise Invalid("rtype", options=", ".join(RECORD_TYPES))
    if kind == "delete_rrset":
        return {"kind": kind, "zone": zone, "name": name, "type": rtype}
    ttl = integer(form.get("ttl", 60), "ttl", 1, 2**31 - 1)
    return {"kind": kind, "zone": zone, "name": name, "type": rtype, "ttl": ttl, "rdata": values(form.get("rdata"), "data")}


# --- the commands -------------------------------------------------------------------------------------------------------------------------------


def start_group(settings: Settings, nodes) -> Command:
    count = integer(nodes, "nodes", min(NODE_COUNTS), max(NODE_COUNTS))
    if count not in NODE_COUNTS:
        raise Invalid("nodes_size", options=", ".join(str(n) for n in NODE_COUNTS))
    return _project(settings, settings.ray_python, ["-m", "p18.adapters.ray_demo", "--nodes", str(count), "--no-demo", "--dir", settings.group_dir])


def submit(settings: Settings, admin_port: int, op_id: str, operation: dict) -> Command:
    return _project(settings, settings.python, ["-m", "p18.adapters.admin_client", "--node", "%s:%d" % (settings.host, admin_port),
                                                "--credentials", settings.credentials, "submit", operation_id(op_id),
                                                json.dumps(operation, separators=(",", ":"))])


def show_zone(settings: Settings, admin_port: int, zone: str) -> Command:
    return _project(settings, settings.python, ["-m", "p18.adapters.admin_client", "--node", "%s:%d" % (settings.host, admin_port),
                                                "--credentials", settings.credentials, "zone", zone_name(zone)])


def sleep(seconds: int) -> Command:
    return _external(["sleep", str(integer(seconds, "wait", 1, 10))])


def dig_available() -> bool:
    return shutil.which("dig") is not None


def dig(settings: Settings, dns_port: int, name: str, qtype: str) -> Command:
    qtype = str(qtype or "A").upper()
    if qtype not in QUERY_TYPES:
        raise Invalid("rtype", options=", ".join(QUERY_TYPES))
    return _external(["dig", "@" + settings.host, "-p", str(dns_port), zone_name(name), qtype, "+norecurse", "+short", "+time=2", "+tries=1"])


def clients(settings: Settings, dns_ports: list, form: dict) -> Command:
    if not dns_ports:
        raise Invalid("clients_no_nodes")
    names = [zone_name(n) for n in (form.get("names") or [form.get("name")]) if str(n or "").strip()]
    if not names:
        raise Invalid("clients_no_name")
    if len(names) > MAX_NAMES:
        raise Invalid("clients_names_max", max=MAX_NAMES)
    qtype = str(form.get("type") or "A").upper()
    if qtype not in QUERY_TYPES:
        raise Invalid("rtype", options=", ".join(QUERY_TYPES))
    argv = ["-m", "p18.adapters.clients"]
    for port in dns_ports:
        argv += ["--node", "%s:%d" % (settings.host, port)]
    for name in names:
        argv += ["--name", name]
    argv += ["--type", qtype, "--clients", str(integer(form.get("clients", 8), "clients", 1, MAX_CLIENTS)),
             "--seconds", str(integer(form.get("seconds", 10), "seconds", 1, MAX_SECONDS))]
    qps = integer(form.get("qps", 0) or 0, "qps", 0, MAX_QPS)
    if qps:
        argv += ["--qps", str(qps)]
    expect = form.get("expect")
    if expect not in (None, "", []):
        if len(names) != 1:
            raise Invalid("expect_one_name")
        for value in values(expect, "expected"):
            argv += ["--expect", value]
    return _project(settings, settings.python, argv + ["--json"])
