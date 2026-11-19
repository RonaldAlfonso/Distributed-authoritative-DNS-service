"""Administrative operations as typed, normalized values (docs/design/data-persistence-security.md section 4).

An operation is what the log holds and what every node applies. It is built from
typed data, never from text, and it is **normalized**, so two requests that mean the
same thing give the same bytes and the same digest:

- record values are de-duplicated and ordered by their canonical bytes (names are
  compared in lower case, and the first spelling written is the one kept);
- the serial of an SOA value is set to 0, because the serial of a zone is derived
  from the log index and a serial sent by the administrator is ignored (section 3);
- the NS names of a new zone are de-duplicated and ordered the same way.

The rules that depend on the current state of a zone (the zone exists, a name is
inside it, a CNAME has no company, and so on) are checked when the operation is
applied, because only then is the state known and the same on every node.

``make_*`` functions and ``from_json`` return ``(value, error)`` and never raise. An error
here is a ``malformed`` request, refused before anything is appended.

JSON form (canonical, ``to_json``): ``kind``, ``zone`` as text, ``if_version`` only when
present, and the fields of the kind. Rdata is lowercase hexadecimal of the wire form
without compression. Names are text with ``\\DDD`` escapes.
"""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, replace

from . import canonical
from .codec import SOA, NameData, TYPE_NS, TYPE_SOA, decode_rdata, encode_rdata
from .dnscanon import canonical_rdata
from .names import Name, parse_name
from .zone import MAX_TTL, MAX_VALUES_PER_RRSET, SUPPORTED_TYPES, make_rrset

KINDS = ("create_zone", "delete_zone", "put_rrset", "delete_rrset", "batch")
MAX_BATCH_ITEMS = 100
MAX_INT64 = 2**63 - 1
_HEX = re.compile(r"(?:[0-9a-f]{2})*")


@dataclass(frozen=True, slots=True)
class Put:
    """Replace the record set (name, type) with these values, or create it."""

    name: Name
    rtype: int
    ttl: int
    rdata: tuple


@dataclass(frozen=True, slots=True)
class Delete:
    """Remove the record set (name, type)."""

    name: Name
    rtype: int


@dataclass(frozen=True, slots=True)
class Operation:
    kind: str
    zone: Name
    if_version: int | None = None
    soa: SOA | None = None  # create_zone
    soa_ttl: int = 0  # create_zone
    ns: tuple = ()  # create_zone: names of the apex NS set
    ns_ttl: int = 0  # create_zone
    items: tuple = ()  # put_rrset and delete_rrset: one item. batch: the items in order


# --- construction ------------------------------------------------------------------------------


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _check_version(if_version):
    if if_version is not None and not (_is_int(if_version) and 0 <= if_version <= MAX_INT64):
        return "if_version must be an integer from 0 to 2^63-1"
    return None


def _normalize_values(rtype: int, rdata) -> list:
    """De-duplicate and order the values of a record set by canonical bytes."""
    keyed = {}
    for value in rdata:
        keyed.setdefault(canonical_rdata(rtype, value), value)  # the first spelling wins
    return [keyed[key] for key in sorted(keyed)]


def _no_serial(rtype: int, rdata: tuple) -> tuple:
    if rtype == TYPE_SOA:
        return tuple(replace(value, serial=0) for value in rdata)
    return rdata


def make_put(name: Name, rtype: int, ttl: int, rdata) -> tuple[Put | None, str | None]:
    if not isinstance(name, Name):
        return None, "name is not a Name"
    if not _is_int(rtype) or rtype not in SUPPORTED_TYPES:
        return None, "type %r is not supported" % (rtype,)
    if not _is_int(ttl):
        return None, "ttl must be an integer"
    rrset, error = make_rrset(name, rtype, ttl, tuple(rdata))
    if error is not None:
        return None, str(error)
    values = _no_serial(rtype, tuple(_normalize_values(rtype, rrset.rdata)))
    return Put(name, rtype, ttl, values), None


def make_delete(name: Name, rtype: int) -> tuple[Delete | None, str | None]:
    if not isinstance(name, Name):
        return None, "name is not a Name"
    if not _is_int(rtype) or rtype not in SUPPORTED_TYPES:
        return None, "type %r is not supported" % (rtype,)
    return Delete(name, rtype), None


def make_create_zone(zone: Name, soa: SOA, soa_ttl: int, ns, ns_ttl: int) -> tuple[Operation | None, str | None]:
    if not isinstance(zone, Name):
        return None, "zone is not a Name"
    if not isinstance(soa, SOA):
        return None, "soa is not an SOA value"
    put_soa, error = make_put(zone, TYPE_SOA, soa_ttl, (soa,))
    if error:
        return None, "soa: " + error
    ns = tuple(ns)
    if not ns or not all(isinstance(n, Name) for n in ns):
        return None, "a zone needs at least one NS name"
    put_ns, error = make_put(zone, TYPE_NS, ns_ttl, tuple(NameData(n) for n in ns))
    if error:
        return None, "ns: " + error
    return Operation("create_zone", zone, None, put_soa.rdata[0], soa_ttl, tuple(v.name for v in put_ns.rdata), ns_ttl), None


def make_delete_zone(zone: Name, if_version: int | None = None) -> tuple[Operation | None, str | None]:
    if not isinstance(zone, Name):
        return None, "zone is not a Name"
    error = _check_version(if_version)
    return (None, error) if error else (Operation("delete_zone", zone, if_version), None)


def make_put_rrset(zone: Name, put: Put, if_version: int | None = None) -> tuple[Operation | None, str | None]:
    if not isinstance(zone, Name) or not isinstance(put, Put):
        return None, "zone or item has the wrong type"
    error = _check_version(if_version)
    return (None, error) if error else (Operation("put_rrset", zone, if_version, items=(put,)), None)


def make_delete_rrset(zone: Name, delete: Delete, if_version: int | None = None) -> tuple[Operation | None, str | None]:
    if not isinstance(zone, Name) or not isinstance(delete, Delete):
        return None, "zone or item has the wrong type"
    error = _check_version(if_version)
    return (None, error) if error else (Operation("delete_rrset", zone, if_version, items=(delete,)), None)


def make_batch(zone: Name, items, if_version: int | None = None) -> tuple[Operation | None, str | None]:
    if not isinstance(zone, Name):
        return None, "zone is not a Name"
    items = tuple(items)
    if not items:
        return None, "a batch needs at least one item"
    if len(items) > MAX_BATCH_ITEMS:
        return None, "a batch has at most %d items" % MAX_BATCH_ITEMS
    if not all(isinstance(item, (Put, Delete)) for item in items):
        return None, "a batch holds only put and delete items"
    error = _check_version(if_version)
    return (None, error) if error else (Operation("batch", zone, if_version, items=items), None)


# --- JSON --------------------------------------------------------------------------------------


def _hex(rtype: int, rdata) -> str:
    data, error = encode_rdata(rtype, rdata)
    if error is not None:
        raise ValueError(error)
    return data.hex()


def rdata_to_hex(rtype: int, rdata) -> str:
    """The wire form of one value, without compression, in lowercase hexadecimal: how rdata is stored."""
    return _hex(rtype, rdata)


def rdata_from_hex(rtype: int, text) -> tuple[object | None, str | None]:
    """The inverse of ``rdata_to_hex``. Uppercase, odd lengths and compressed names are refused."""
    return _rdata(rtype, text)


def _item_to_json(item) -> dict:
    if isinstance(item, Put):
        return {"kind": "put_rrset", "name": item.name.to_text(), "type": item.rtype, "ttl": item.ttl, "rdata": [_hex(item.rtype, v) for v in item.rdata]}
    return {"kind": "delete_rrset", "name": item.name.to_text(), "type": item.rtype}


def to_json(op: Operation) -> dict:
    """The normalized operation as a JSON-ready dict. Pass it to ``canonical.encode``."""
    out = {"kind": op.kind, "zone": op.zone.to_text()}
    if op.if_version is not None:
        out["if_version"] = op.if_version
    if op.kind == "create_zone":
        out.update({"soa": _hex(TYPE_SOA, op.soa), "soa_ttl": op.soa_ttl, "ns": [n.to_text() for n in op.ns], "ns_ttl": op.ns_ttl})
    elif op.kind in ("put_rrset", "delete_rrset"):
        out.update({k: v for k, v in _item_to_json(op.items[0]).items() if k != "kind"})
    elif op.kind == "batch":
        out["items"] = [_item_to_json(item) for item in op.items]
    return out


def encode(op: Operation) -> bytes:
    """Canonical JSON bytes of the operation: what the log entry holds."""
    data, error = canonical.encode_json(to_json(op))
    if error is not None:
        raise ValueError(error)
    return data


def digest(op: Operation) -> str:
    """SHA-256 of the canonical JSON of the normalized operation, in lowercase hexadecimal.

    It does not include the operation ID or the principal, so a retry of the same request has the same digest."""
    return hashlib.sha256(encode(op)).hexdigest()


def _name(text) -> tuple[Name | None, str | None]:
    if not isinstance(text, str):
        return None, "a name must be a string"
    return parse_name(text)


def _rdata(rtype: int, text) -> tuple[object | None, str | None]:
    if not isinstance(text, str) or _HEX.fullmatch(text) is None:
        return None, "rdata must be lowercase hexadecimal"
    return decode_rdata(rtype, bytes.fromhex(text))


def _exact(obj: dict, required: set, optional: set = frozenset()) -> str | None:
    keys = set(obj)
    if not required <= keys:
        return "missing field %s" % sorted(required - keys)[0]
    extra = keys - required - set(optional)
    return "unknown field %s" % sorted(extra)[0] if extra else None


def _item_from_json(obj) -> tuple[object | None, str | None]:
    if not isinstance(obj, dict):
        return None, "an item must be an object"
    kind = obj.get("kind")
    if kind == "put_rrset":
        problem = _exact(obj, {"kind", "name", "type", "ttl", "rdata"})
        if problem:
            return None, problem
        name, error = _name(obj["name"])
        if error:
            return None, error
        rtype = obj["type"]
        if not _is_int(rtype) or rtype not in SUPPORTED_TYPES:
            return None, "type %r is not supported" % (rtype,)
        if not isinstance(obj["rdata"], list) or not 1 <= len(obj["rdata"]) <= MAX_VALUES_PER_RRSET:
            return None, "rdata must be a list of 1 to %d values" % MAX_VALUES_PER_RRSET
        values = []
        for text in obj["rdata"]:
            value, error = _rdata(rtype, text)
            if error:
                return None, error
            values.append(value)
        return make_put(name, rtype, obj["ttl"], values)
    if kind == "delete_rrset":
        problem = _exact(obj, {"kind", "name", "type"})
        if problem:
            return None, problem
        name, error = _name(obj["name"])
        if error:
            return None, error
        return make_delete(name, obj["type"])
    return None, "unknown item kind %r" % (kind,)


def from_json(obj) -> tuple[Operation | None, str | None]:
    """Build an operation from a decoded JSON object. The result is normalized, whatever the order of the input."""
    if not isinstance(obj, dict):
        return None, "an operation must be an object"
    kind = obj.get("kind")
    if kind not in KINDS:
        return None, "unknown kind %r" % (kind,)
    zone, error = _name(obj.get("zone"))
    if error:
        return None, "zone: " + error
    if_version = obj.get("if_version")
    if kind == "create_zone":
        problem = _exact(obj, {"kind", "zone", "soa", "soa_ttl", "ns", "ns_ttl"})
        if problem:
            return None, problem
        soa, error = _rdata(TYPE_SOA, obj["soa"])
        if error:
            return None, "soa: " + error
        if not isinstance(obj["ns"], list):
            return None, "ns must be a list"
        names = []
        for text in obj["ns"]:
            name, error = _name(text)
            if error:
                return None, "ns: " + error
            names.append(name)
        return make_create_zone(zone, soa, obj["soa_ttl"], names, obj["ns_ttl"])
    if kind == "delete_zone":
        problem = _exact(obj, {"kind", "zone"}, {"if_version"})
        return (None, problem) if problem else make_delete_zone(zone, if_version)
    if kind in ("put_rrset", "delete_rrset"):
        fields = {"kind", "zone", "name", "type", "ttl", "rdata"} if kind == "put_rrset" else {"kind", "zone", "name", "type"}
        problem = _exact(obj, fields, {"if_version"})
        if problem:
            return None, problem
        item, error = _item_from_json({k: v for k, v in obj.items() if k not in ("zone", "if_version")})
        if error:
            return None, error
        return (make_put_rrset if kind == "put_rrset" else make_delete_rrset)(zone, item, if_version)
    problem = _exact(obj, {"kind", "zone", "items"}, {"if_version"})
    if problem:
        return None, problem
    if not isinstance(obj["items"], list):
        return None, "items must be a list"
    items = []
    for raw in obj["items"]:
        item, error = _item_from_json(raw)
        if error:
            return None, "item %d: %s" % (len(items), error)
        items.append(item)
    return make_batch(zone, items, if_version)


def decode(data: bytes) -> tuple[Operation | None, str | None]:
    """Parse the canonical bytes of an operation."""
    obj, error = canonical.decode_json(data)
    if error is not None:
        return None, error
    return from_json(obj)
