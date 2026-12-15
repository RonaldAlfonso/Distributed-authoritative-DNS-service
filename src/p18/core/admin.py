"""Administrative requests and answers (component C7; docs/design/data-persistence-security.md section 7).

The interface takes values as text, in the form of a master file, and the core of the node works with typed values.
This module is the translation, in both directions, and nothing else: it checks nothing about who is asking (that is
layer L5) and sends nothing.

A request is a JSON object ``{"id": "...", "op": {...}}``. The operation, by kind:

    {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"],
     "soa": {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 300}}
    {"kind": "delete_zone", "zone": "example.com."}
    {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 300, "rdata": ["192.0.2.1", "192.0.2.2"]}
    {"kind": "delete_rrset", "zone": "example.com.", "name": "www", "type": "A"}
    {"kind": "batch", "zone": "example.com.", "items": [{"kind": "put_rrset", ...}, {"kind": "delete_rrset", ...}]}

and any operation except ``create_zone`` may carry ``"if_version": N``. Names follow the rules of a master file: with a
final dot they are absolute, ``@`` is the zone, anything else is relative to the zone (``www`` is ``www.example.com.``).
Times are seconds or ``1h30m``. The serial of an SOA is not accepted from the administrator: it is derived (DS-03 3).
Unknown fields are refused, so that a misspelled one does not pass silently.

Answers follow the table of DS-03 7.1.
"""
from __future__ import annotations

from dataclasses import dataclass

from . import masterfile, ops
from .codec import SOA, TYPE_SOA
from .names import Name, parse_name
from .state import valid_op_id

KINDS = ("create_zone", "delete_zone", "put_rrset", "delete_rrset", "batch")
MAX_REQUEST_BYTES = 256 * 1024  # DS-03 2.3


@dataclass(frozen=True, slots=True)
class Request:
    op_id: str
    op: ops.Operation


def _exact(obj: dict, required: set, optional: set = frozenset()) -> str | None:
    missing = sorted(required - set(obj))
    if missing:
        return "missing field %r" % missing[0]
    extra = sorted(set(obj) - required - set(optional))
    return "unknown field %r" % extra[0] if extra else None


def _zone(obj: dict) -> tuple[Name | None, str | None]:
    text = obj.get("zone")
    if not isinstance(text, str):
        return None, "zone is a string"
    name, error = parse_name(text)
    return (None, "zone: %s" % error) if error else (name, None)


def _time(obj: dict, field: str) -> tuple[int | None, str | None]:
    value = masterfile.parse_time(obj.get(field))
    return (None, "%s is a time in seconds (or 1h30m)" % field) if value is None else (value, None)


def _item(obj, zone: Name):
    """A put or delete of one record set, from its text form."""
    if not isinstance(obj, dict):
        return None, "an item is an object"
    kind = obj.get("kind")
    if kind not in ("put_rrset", "delete_rrset"):
        return None, "an item is put_rrset or delete_rrset, not %r" % (kind,)
    required = {"kind", "name", "type", "ttl", "rdata"} if kind == "put_rrset" else {"kind", "name", "type"}
    problem = _exact(obj, required)
    if problem:
        return None, problem
    name, error = masterfile.parse_name_text(obj["name"], zone)
    if error:
        return None, "name: %s" % error
    rtype = masterfile.type_number(obj["type"])
    if rtype is None:
        return None, "type %r is not supported" % (obj["type"],)
    if kind == "delete_rrset":
        return ops.make_delete(name, rtype)
    ttl, error = _time(obj, "ttl")
    if error:
        return None, error
    texts = obj["rdata"]
    if not isinstance(texts, list) or not texts:
        return None, "rdata is a list of one or more values"
    values = []
    for text in texts:
        value, error = masterfile.parse_rdata_text(rtype, text, zone)
        if error:
            return None, "rdata %r: %s" % (text, error)
        values.append(value)
    return ops.make_put(name, rtype, ttl, values)


def parse_operation(obj) -> tuple[ops.Operation | None, str | None]:
    """The typed operation for an operation object in text form, or why it cannot be read."""
    if not isinstance(obj, dict):
        return None, "an operation is an object"
    kind = obj.get("kind")
    if kind not in KINDS:
        return None, "kind is one of %s" % ", ".join(KINDS)
    zone, error = _zone(obj)
    if error:
        return None, error
    if_version = obj.get("if_version")
    if kind == "create_zone":
        problem = _exact(obj, {"kind", "zone", "soa", "ns"}, {"ttl", "soa_ttl", "ns_ttl"})
        if problem:
            return None, problem
        times = {}
        for field in ("soa_ttl", "ns_ttl"):
            source = field if field in obj else "ttl"
            if source not in obj:
                return None, "give ttl, or soa_ttl and ns_ttl"
            times[field], error = _time({source: obj[source]}, source)
            if error:
                return None, error
        soa = obj["soa"]
        if not isinstance(soa, dict):
            return None, "soa is an object"
        problem = _exact(soa, {"mname", "rname", "refresh", "retry", "expire", "minimum"})
        if problem:
            return None, "soa: " + problem
        names = {}
        for field in ("mname", "rname"):
            names[field], error = masterfile.parse_name_text(soa[field], zone)
            if error:
                return None, "soa %s: %s" % (field, error)
        numbers = {}
        for field in ("refresh", "retry", "expire", "minimum"):
            numbers[field], error = _time(soa, field)
            if error:
                return None, "soa " + error
        if not isinstance(obj["ns"], list):
            return None, "ns is a list of names"
        ns = []
        for text in obj["ns"]:
            name, error = masterfile.parse_name_text(text, zone)
            if error:
                return None, "ns: %s" % error
            ns.append(name)
        value = SOA(names["mname"], names["rname"], 0, numbers["refresh"], numbers["retry"], numbers["expire"], numbers["minimum"])
        return ops.make_create_zone(zone, value, times["soa_ttl"], ns, times["ns_ttl"])
    if kind == "delete_zone":
        problem = _exact(obj, {"kind", "zone"}, {"if_version"})
        return (None, problem) if problem else ops.make_delete_zone(zone, if_version)
    if kind in ("put_rrset", "delete_rrset"):
        fields = {k: v for k, v in obj.items() if k not in ("zone", "if_version")}
        item, error = _item(fields, zone)
        if error:
            return None, error
        return (ops.make_put_rrset if kind == "put_rrset" else ops.make_delete_rrset)(zone, item, if_version)
    problem = _exact(obj, {"kind", "zone", "items"}, {"if_version"})
    if problem:
        return None, problem
    if not isinstance(obj["items"], list):
        return None, "items is a list"
    items = []
    for position, raw in enumerate(obj["items"]):
        item, error = _item(raw, zone)
        if error:
            return None, "item %d: %s" % (position, error)
        items.append(item)
    return ops.make_batch(zone, items, if_version)


def _item_to_text(item) -> dict:
    name = masterfile._TYPE_NAMES[item.rtype]
    if isinstance(item, ops.Put):
        return {"kind": "put_rrset", "name": item.name.to_text(), "type": name, "ttl": item.ttl, "rdata": [masterfile.format_rdata(item.rtype, v) for v in item.rdata]}
    return {"kind": "delete_rrset", "name": item.name.to_text(), "type": name}


def operation_to_text(op: ops.Operation) -> dict:
    """The operation as the text form of the administrative interface (``parse_operation`` reads it back): what a client sends over HTTP.
    Names are absolute, so the same operation is meant whatever zone they are read against."""
    out = {"kind": op.kind, "zone": op.zone.to_text()}
    if op.if_version is not None:
        out["if_version"] = op.if_version
    if op.kind == "create_zone":
        soa = op.soa
        out.update({"soa": {"mname": soa.mname.to_text(), "rname": soa.rname.to_text(), "refresh": soa.refresh, "retry": soa.retry, "expire": soa.expire,
                            "minimum": soa.minimum},
                    "soa_ttl": op.soa_ttl, "ns": [n.to_text() for n in op.ns], "ns_ttl": op.ns_ttl})
    elif op.kind in ("put_rrset", "delete_rrset"):
        out.update({k: v for k, v in _item_to_text(op.items[0]).items() if k != "kind"})
    elif op.kind == "batch":
        out["items"] = [_item_to_text(item) for item in op.items]
    return out


def parse_request(body) -> tuple[Request | None, str | None]:
    """The request in a decoded JSON body, or the reason it is malformed."""
    if not isinstance(body, dict):
        return None, "a request is a JSON object"
    problem = _exact(body, {"id", "op"})
    if problem:
        return None, problem
    if not valid_op_id(body["id"]):
        return None, "id is 1 to 64 characters from A-Z a-z 0-9 - _"
    op, error = parse_operation(body["op"])
    return (None, error) if error else (Request(body["id"], op), None)


# --- answers -----------------------------------------------------------------------------------------

_REFUSED = {
    "malformed": 400, "too_large": 413, "unauthenticated": 401, "bad_time": 401, "forbidden": 403, "id_reused": 409,
    "not_leader": 421, "no_leader": 503, "not_ready": 503, "rate_limited": 429,
}


def outcome_response(outcome) -> tuple[int, dict]:
    """The HTTP status and the JSON body for the outcome of a write (DS-03 7.1). Unknown is 504: no answer in time, and
    the client reads ``GET /v1/ops/{id}`` or sends the same request again."""
    body = {"status": outcome.status, "code": outcome.code}
    for field in ("version", "index", "leader"):
        if getattr(outcome, field) is not None:
            body[field] = getattr(outcome, field)
    if outcome.detail:
        body["detail"] = outcome.detail
    if outcome.duplicate:
        body["duplicate"] = True
    if outcome.status == "accepted":
        return 200, body
    if outcome.status == "rejected":
        return 409, body
    if outcome.status == "refused":
        return _REFUSED.get(outcome.code, 400), body
    return 504, body


def refusal_response(code: str, detail: str = "") -> tuple[int, dict]:
    """The HTTP status and the JSON body of a request that the endpoint refuses before the node sees it (DS-03 7.1)."""
    body = {"status": "refused", "code": code}
    if detail:
        body["detail"] = detail
    return _REFUSED.get(code, 400), body


def op_state_response(op_id: str, record) -> tuple[int, dict]:
    """The state of an operation from the deduplication table: found with its outcome and who sent it (DS-03 8.5), or
    not found."""
    if record is None:
        return 404, {"id": op_id, "status": "not_found"}
    body = {"id": op_id, "status": "accepted" if record["accepted"] else "rejected", "code": record["code"],
            "version": record["version"], "index": record["index"]}
    if record.get("principal"):
        body["principal"] = record["principal"]
    return 200, body


def zone_json(zone, regime: str) -> dict:
    """A zone for ``GET /v1/zones/{zone}``: its version, the regime of the node that answers, and every record set in
    the text form of the interface, with absolute names."""
    from .dnscanon import name_order_key
    from .zonehash import zone_hash_hex

    records = []
    for rrset in sorted(zone.rrsets(), key=lambda rs: (name_order_key(rs.name), rs.rtype)):
        records.append({"name": rrset.name.to_text(), "type": masterfile.type_name(rrset.rtype), "ttl": rrset.ttl,
                        "rdata": [masterfile.format_rdata(rrset.rtype, v) for v in rrset.rdata]})
    return {"zone": zone.apex.to_text(), "version": zone.version, "hash": zone_hash_hex(zone), "regime": regime, "records": records}
