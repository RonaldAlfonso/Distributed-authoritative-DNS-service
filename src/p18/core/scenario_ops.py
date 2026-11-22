"""The requests and questions a scenario makes (docs/testing/scenarios/README.md): pure functions, shared by the runner on the
simulator and the runner on Ray, so both ask the same things.

A request is an operation plus an ID. The load uses IDs ``load-k`` (a plain write) and ``pair-k`` (one batch that sets an A and a
TXT record at one name, both carrying the counter ``k``, so that a reader can see whether it got half of a change: INV-4).
"""
from __future__ import annotations

from . import ops
from .codec import A, SOA, TXT, NameData, TYPE_A, TYPE_CNAME, TYPE_SOA, TYPE_TXT
from .names import Name, parse_name
from .resolver import TYPE_ANY

PAIR_LABEL = "pair."


def name_of(text: str) -> Name:
    name, error = parse_name(text)
    assert error is None, error
    return name


def _ok(result):
    value, error = result
    assert error is None, error
    return value


def setup_zone(load, setup) -> str:
    """The zone the load writes to and asks about: the one the load names, else the first one the setup creates."""
    if load and load.get("zone"):
        return load["zone"]
    return next((a["zone"] for a in setup if a["do"] == "create_zone"), "example.test.")


def create_zone_op(action: dict):
    """``(operation, id)`` for a ``create_zone`` action."""
    zone = name_of(action["zone"])
    ttl = action.get("ttl", 300)
    ns = name_of("ns1." + zone.to_text())
    op = _ok(ops.make_create_zone(zone, SOA(ns, name_of("hostmaster." + zone.to_text()), 0, 3600, 600, 86400, 60), ttl, [ns], ttl))
    return op, "setup-" + zone.to_text().strip(".").replace(".", "-")


def write_op(action: dict, counter: int):
    """``(operation, id)`` for a ``write`` action. ``counter`` numbers the writes that give no ID."""
    zone, name, kind, ttl = name_of(action["zone"]), name_of(action["name"]), action.get("type", "A"), action.get("ttl", 60)
    if kind == "CNAME":
        put = _ok(ops.make_put(name, TYPE_CNAME, ttl, [NameData(name_of(action["value"]))]))
    elif kind == "TXT":
        put = _ok(ops.make_put(name, TYPE_TXT, ttl, [TXT((action["value"].encode(),))]))
    else:
        put = _ok(ops.make_put(name, TYPE_A, ttl, [A(bytes(int(p) for p in action["value"].split(".")))]))
    return _ok(ops.make_put_rrset(zone, put, action.get("if_version"))), action.get("id") or "write-%d" % counter


def is_pair_turn(load: dict, k: int) -> bool:
    """Every second write of a load with ``pairs`` changes two record sets at once; the others are plain."""
    return bool(load.get("pairs")) and k % 2 == 1


def load_request(load: dict, zone: str, k: int):
    """``(operation, id)`` of the k-th request of the load (k from 1)."""
    apex = name_of(zone)
    if is_pair_turn(load, k):
        name = name_of(PAIR_LABEL + zone)
        a = _ok(ops.make_put(name, TYPE_A, 60, [A(bytes([10, 2, (k // 250) % 250, k % 250]))]))
        t = _ok(ops.make_put(name, TYPE_TXT, 60, [TXT((b"%d" % k,))]))
        return _ok(ops.make_batch(apex, [a, t])), "pair-%d" % k
    names = load["names"]
    put = _ok(ops.make_put(name_of(names[k % len(names)]), TYPE_A, 60, [A(bytes([10, 1, (k // 250) % 250, k % 250]))]))
    return _ok(ops.make_put_rrset(apex, put)), "load-%d" % k


def questions(load: dict, zone: str, k: int) -> list:
    """The ``(name, qtype)`` pairs every node is asked at the k-th query tick."""
    names = load["names"]
    asked = [(zone, TYPE_SOA)] if load.get("soa_only") or k % 3 == 0 else [(names[k % len(names)], TYPE_A)]
    asked += [(name, TYPE_A) for name in load.get("watch", ())]  # names in other zones, asked about and never written
    if load.get("pairs"):
        asked.append((PAIR_LABEL + zone, TYPE_ANY))
    return asked
