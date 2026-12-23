"""Builds tests/golden/admin-cases.jsonl.gz: what the administrative core (admin.py, auth.py, audit.py and httpwire.py) does with many
seeded inputs, for the Go port to repeat.

    PYTHONPATH=src python3 tests/golden/build_admin_cases.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_admin_cases.py --check  # fail if it is out of date

Most inputs are damaged on purpose, so that the refusals are compared as well as the values. Each line is one case, with the result
under ``ok`` or ``error``:

- ``request``: the ``body`` of a request as text, read as ``adapters/admin_http.py`` reads it (``json.loads`` with its hooks) and then
  by ``parse_request``. ``ok`` holds the operation ID, the operation in the text form of the interface (``operation_to_text``), its
  canonical bytes (``ops.encode``) and the permission and zone it needs (``auth.required``); ``error`` is ``[stage, text]``, with stage
  ``json`` or ``request``.
- ``keys``: the ``text`` of an ``admin-keys.json``; what ``read_keys`` gives: every key ID with its secret, principal and grants, and
  the text of the keys (which shows no secret); or the error.
- ``auth``: a request as ``authenticate`` checks it (a header is null when it was not sent, the body is hex, the clock is in
  milliseconds), against the key file ``keys``; the verdict: code, reason, key ID, principal and signature, null where Python has None.
- ``request_head`` and ``response_head``: bytes as ``hex``; what ``parse_request_head`` and ``parse_response_head`` give, or ``[status,
  reason]``.
- ``encode_response`` and ``encode_request``: the fields; the bytes as hex.
- ``record``: an audit entry with its ``seq`` and ``prev``; the line ``encode_record`` writes, or its error. Integers that may pass
  2^63 - 1 (``seq``, ``version``, ``index``) are decimal strings.
- ``audit``: an audit file as ``hex`` (whole chains, edited, cut, reordered, damaged); what ``check_chain`` gives (records, the broken
  line or null, the reason, torn) and what ``read_tail`` gives (seq as a decimal string, prev, size).
- ``zone``: a zone in master-file ``text``, a version and a ``regime``; what ``zone_json`` gives.

``loose``, when a case has it, is a prefix: the error is in words of Python's own (the text of a JSON syntax error from ``json.loads`` is
not the text Go's ``encoding/json`` gives), so the Go test checks that its error starts with ``loose``, and that it is refused at the
same stage. The messages of the hooks of the endpoint and of the key file are ours, and are compared word for word.

Not covered, on purpose: escapes of lone surrogates (Python reads "\\ud800" into a string that UTF-8 cannot hold and refuses it later,
in other words; the Go reader refuses it at once), numbers of more than 4300 digits (Python refuses them while it reads, in words of its
own), nesting deeper than a few levels (Python's limit is its stack), and records with two integers out of range at once (Python names
the first in the order it built the record, Go the first in sorted order). The Go test is native/internal/admin/cases_test.go.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import pathlib
import random
import re
import sys

from p18.adapters.admin_http import _pairs as admin_http_pairs  # the hooks the endpoint reads a body with
from p18.adapters.admin_http import _reject_constant as admin_http_reject_constant
from p18.adapters.admin_http import _reject_float as admin_http_reject_float
from p18.core import admin, audit, auth, httpwire, masterfile, ops, scenario_ops
from p18.core.canonical import encode_json

HERE = pathlib.Path(__file__).resolve().parent
TARGET = HERE / "admin-cases.jsonl.gz"
SCENARIOS = HERE.parent.parent / "docs" / "testing" / "scenarios"
LONE_SURROGATE = re.compile(r"\\u[dD][89a-fA-F]")


def canonical_text(value) -> str:
    data, error = encode_json(value)
    assert error is None, error
    return data.decode("utf-8")


def pick(rng, good, bad, p_bad):
    return rng.choice(bad if rng.random() < p_bad else good)


def damage(rng, text, alphabet, times=None):
    """The text with a few characters replaced, removed or inserted."""
    for _ in range(times or rng.randint(1, 3)):
        at = rng.randrange(len(text) + 1)
        kind = rng.randrange(3)
        if kind == 0 and at < len(text):
            text = text[:at] + rng.choice(alphabet) + text[at + 1:]
        elif kind == 1 and at < len(text):
            text = text[:at] + text[at + 1:]
        else:
            text = text[:at] + rng.choice(alphabet) + text[at:]
    return text


def json_stage(text, **hooks):
    """None if json.loads reads the text with these hooks; "hook" if a hook refused it, in our words; "syntax" if json.loads did, in its
    own words."""
    try:
        json.loads(text, **hooks)
    except json.JSONDecodeError:
        return "syntax"
    except RecursionError:
        return "syntax"
    except ValueError:
        return "hook"
    return None


# --- request bodies ---------------------------------------------------------------------------------------------------------------------

ZONES = (["example.com.", "example.com.", "example.com.", "example.com", "Example.COM.", "sub.example.com.", "x.", "a-b.test."],
         [".", "bad..zone.", "", "\\.", "a" * 64 + ".", 5, None, ["example.com."], "\u00e9.test."])
NAMES = (["www", "www.example.com.", "@", "a.b", "WWW", "mail", "ns1", "sub.example.com.", "x\\.y", "\\065b", "_srv", "t"],
         ["*.w", "other.org.", "", "a..b", "x" * 64, 3, None, "w*", "\\256", "a.example.com.example.com.", "@x", ["www"]])
TYPES = (["A", "a", "AAAA", "NS", "CNAME", "MX", "TXT", "txt", "Mx"], ["SOA", "PTR", "TYPE1", "", 1, None, "ANY", "\u017foa"])
TTLS = ([60, 300, 0, "1h", "1h30m", 3600, "2d", 2147483647, "60"],
        [-1, 2**31, 2**32, 10**20, -(10**20), "x", True, None, "", [], "1y", 2**63, 2**64, "99999999999999999999w"])
RDATA = {
    "A": (["192.0.2.1", "10.0.0.1", "0.0.0.0"], ["300.1.1.1", "1.2.3", "", "::1", "1.2.3.4 5"]),
    "AAAA": (["2001:db8::1", "::1", "::ffff:1.2.3.4", "2001:DB8:0:0:0:0:0:2"], ["1::2::3", "192.0.2.1", "", "12345::"]),
    "NS": (["ns1", "ns.example.net.", "@"], ["a..b", "", "a b"]),
    "CNAME": (["target", "www.example.org.", "@"], ["*.x", "", "\\256"]),
    "MX": (["10 mail", "0 .", "65535 mx.example.net."], ["mail", "65536 mail", "-1 mail", "10", "", "ten mail"]),
    "TXT": (['"hello"', "bare", '"a b" "c"', '"\\"q\\""', '"\\255\\000"', '""', '"\u00e9"'], ['"' + "a" * 256 + '"', '"\\256"', "", '"a']),
}
VERSIONS = ([0, 1, 7, 2**63 - 1], [-1, 2**63, True, False, "1", None, [], 1 << 70])
IDS = (["r1", "load-7", "pair-2", "a" * 64, "X_y-Z"], ["", "a" * 65, "bad id", 5, None, "\u00e9", "a/b", True])


def rdata_list(rng, kind):
    key = str(kind).upper() if str(kind).upper() in RDATA else rng.choice(list(RDATA))
    good, bad = RDATA[key]
    values = [pick(rng, good, bad, 0.08) for _ in range(rng.choice([1, 1, 1, 2, 3]))]
    if rng.random() < 0.04:
        return rng.choice([[], "192.0.2.1", None, [5], {}])
    return values


def item_object(rng, kind=None):
    kind = kind or rng.choice(["put_rrset", "put_rrset", "delete_rrset"])
    rtype = pick(rng, *TYPES, 0.06)
    obj = {"kind": kind, "name": pick(rng, *NAMES, 0.06), "type": rtype}
    if kind == "put_rrset":
        obj["ttl"] = pick(rng, *TTLS, 0.06)
        obj["rdata"] = rdata_list(rng, rtype)
    return obj


def operation_object(rng):
    kind = rng.choice(["create_zone", "delete_zone", "put_rrset", "put_rrset", "put_rrset", "delete_rrset", "batch", "batch"])
    zone = pick(rng, *ZONES, 0.06)
    if kind == "create_zone":
        soa = {"mname": pick(rng, *NAMES, 0.05), "rname": pick(rng, ["hostmaster", "admin.example.com.", "a\\.b"], NAMES[1], 0.05)}
        for field in ("refresh", "retry", "expire", "minimum"):
            soa[field] = pick(rng, [3600, 600, 86400, 60, "1h", "1w", 2**32 - 1], [2**32, -1, "x", None, 10**12], 0.05)
        obj = {"kind": kind, "zone": zone, "soa": soa, "ns": [pick(rng, *NAMES, 0.05) for _ in range(rng.choice([0, 1, 1, 2]))]}
        if rng.random() < 0.6:
            obj["ttl"] = pick(rng, *TTLS, 0.06)
        if rng.random() < 0.3 or "ttl" not in obj and rng.random() < 0.8:
            obj["soa_ttl"] = pick(rng, *TTLS, 0.06)
        if rng.random() < 0.3 or "ttl" not in obj and rng.random() < 0.8:
            obj["ns_ttl"] = pick(rng, *TTLS, 0.06)
        if rng.random() < 0.05:
            obj["soa"] = rng.choice([None, "soa", [], {"mname": "ns1"}])
        if rng.random() < 0.04:
            obj["ns"] = rng.choice(["ns1", None, {}])
    elif kind == "delete_zone":
        obj = {"kind": kind, "zone": zone}
    elif kind in ("put_rrset", "delete_rrset"):
        obj = {"zone": zone, **item_object(rng, kind)}
    else:
        items = [item_object(rng) for _ in range(rng.choice([0, 1, 1, 2, 2, 3, 5]))]
        if rng.random() < 0.05:
            items.append(rng.choice([None, "x", [], {"kind": "create_zone"}, {"kind": "put_rrset"}]))
        obj = {"kind": kind, "zone": zone, "items": items if rng.random() > 0.03 else rng.choice([{}, "items", None])}
    if kind != "create_zone" and rng.random() < 0.3:
        obj["if_version"] = pick(rng, *VERSIONS, 0.25)
    if rng.random() < 0.06:
        del obj[rng.choice(sorted(obj))]
    if rng.random() < 0.05:
        obj[rng.choice(["extra", "Kind", "if_version", "ttl", "rdata", "items", "soa"])] = rng.choice([1, "x", None, []])
    if rng.random() < 0.03:
        obj["kind"] = rng.choice(["put", "PUT_RRSET", None, 5, "create-zone"])
    return obj


def body_object(rng):
    body = {"id": pick(rng, *IDS, 0.07), "op": operation_object(rng)}
    if rng.random() < 0.03:
        del body[rng.choice(["id", "op"])]
    if rng.random() < 0.03:
        body["extra"] = 1
    if rng.random() < 0.02:
        return rng.choice([[body], "body", None, 5, body["op"]])
    return body


def body_text(rng, body):
    style = rng.randrange(4)
    if style == 0:
        text = json.dumps(body)
    elif style == 1:
        text = json.dumps(body, separators=(",", ":"), ensure_ascii=False)
    elif style == 2:
        text = json.dumps(body, indent=1, sort_keys=True)
    else:
        text = " \n" + json.dumps(body, ensure_ascii=False) + "\r\n\t"
    if rng.random() < 0.12:
        text = damage(rng, text, list('{}[],:"\\ 0123456789.eE-+tnfNIa') + ["NaN", "Infinity", "-Infinity", "1.5", "1e3", "\x00", "\n"])
    if rng.random() < 0.03:
        text = text.replace('"id"', '"id": "r0", "id"', 1)
    if rng.random() < 0.02:
        text = text.replace('"zone"', '"zone": "example.com.", "zone"', 1)
    return text


def request_case(text):
    case = {"op": "request", "body": text}
    try:
        body = json.loads(text, parse_float=admin_http_reject_float, parse_constant=admin_http_reject_constant,
                          object_pairs_hook=admin_http_pairs)
    except (ValueError, RecursionError) as error:
        stage = json_stage(text, parse_float=admin_http_reject_float, parse_constant=admin_http_reject_constant,
                           object_pairs_hook=admin_http_pairs)
        case["error"] = ["json", str(error)]
        if stage == "syntax":
            case["loose"] = ""
        return case
    parsed, error = admin.parse_request(body)
    if error is not None:
        case["error"] = ["request", error]
        return case
    permission, zone = auth.required(parsed.op)
    case["ok"] = {"id": parsed.op_id, "op": admin.operation_to_text(parsed.op), "encoded": ops.encode(parsed.op).decode("utf-8"),
                  "required": [permission, zone.to_text()]}
    return case


FIXED_BODIES = [
    '{"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 300, "rdata": ["192.0.2.1"]}}',
    '{"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 1.0, "rdata": ["192.0.2.1"]}}',
    '{"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": NaN, "rdata": []}}',
    '{"id": "r1", "op": {"kind": "delete_zone", "zone": "example.com.", "if_version": -Infinity}}',
    '{"id": "r1", "id": "r2", "op": {}}', '{"id": "r1", "op": {"kind": "delete_zone", "zone": "a.", "zone": "a."}}',
    '{"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "t", "type": "TXT", "ttl": 60, '
    '"rdata": ["\\"\\ud83d\\ude00\\""]}}',
    '{"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "\\u00e9", "type": "A", "ttl": 60, "rdata": ["10.0.0.1"]}}',
    '{"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "a", "type": "A", "ttl": "' + "9" * 300 + '", '
    '"rdata": ["10.0.0.1"]}}',
    '{"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "a", "type": "A", "ttl": ' + "9" * 300 + ', '
    '"rdata": ["10.0.0.1"]}}',
    '{"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "a", "type": "MX", "ttl": 60, "rdata": ["' + "9" * 300 +
    ' mail"]}}',
    '{"id": "r1", "op": {"kind": "delete_zone", "zone": "example.com.", "if_version": ' + "9" * 300 + '}}',
    '{"id": "r1", "op": {"kind": "delete_zone", "zone": "example.com.", "if_version": -' + "9" * 300 + '}}',
    '{"id": "r1", "op": {"kind": "create_zone", "zone": "example.com.", "ttl": 60, "ns": ["ns1"], "soa": {"mname": "ns1", '
    '"rname": "h", "refresh": 4294967296, "retry": 1, "expire": 1, "minimum": 1}}}',
    '{"id": "r1", "op": {"kind": "create_zone", "zone": "example.com.", "soa_ttl": -1, "ns_ttl": 60, "ns": ["ns1"], "soa": {"mname": '
    '"ns1", "rname": "h", "refresh": 4294967296, "retry": 1, "expire": 1, "minimum": 1}}}',
    '{"id": "r1", "op": {"kind": "create_zone", "zone": "example.com.", "ttl": 60, "ns": [], "soa": {"mname": "ns1", '
    '"rname": "h", "refresh": 1, "retry": 1, "expire": 1, "minimum": 1}}}',
    '{"id": "r1", "op": {"kind": "batch", "zone": "example.com.", "items": []}}',
    '{"id": "r1", "op": {"kind": "batch", "zone": "example.com.", "if_version": 3, "items": [{"kind": "delete_rrset", "name": "a", '
    '"type": "A"}, {"kind": "put_rrset", "name": "a", "type": "A", "ttl": 60, "rdata": ["10.0.0.1"]}]}}',
    "[" * 50 + "]" * 50, "", " ", "{}", "[]", "null", "1", '"x"', "{", '{"id": "r1"', '{"id": "r1", "op": {}} x', "\ufeff{}",
    '{"a": 1, "a": 1.5}', '{"a": 1.5, "a": 1}', "[1, 2.5, NaN]", "[NaN, 2.5]", "Infinity", "-Infinity", "NaN", "-NaN", "Inf", "01",
    "-0", '{"id": "r1", "op": {"kind": "delete_zone", "zone": "example.com.", "if_version": -0}}',
    '{"id": "r1", "op": {"kind": "delete_zone", "zone": "example.com.", "if_version": 1E400}}',
    '{"id": "r1\\u0000", "op": {}}', '{"id": "r1", "op": {"kind": "delete_zone", "zone": "example.com.\\u0000"}}',
    '{"id": "\t"}', '{"id": "a\x01b"}', '{"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "www", '
    '"type": "A", "ttl": 300, "rdata": ["192.0.2.1"], "zone": "x."}}',
]


def scenario_bodies():
    """The requests the scenarios send, in the text form a client sends over HTTP: the interface must read every one of them back to
    the operation the scenario meant."""
    for path in sorted(SCENARIOS.glob("sc-*.json")):
        scenario = json.loads(path.read_text(encoding="utf-8"))
        counter = 0
        for action in scenario.get("setup", []) + scenario.get("faults", []):
            if action.get("do") == "create_zone":
                op, op_id = scenario_ops.create_zone_op(action)
            elif action.get("do") == "write":
                counter += 1
                op, op_id = scenario_ops.write_op(action, counter)
            else:
                continue
            yield json.dumps({"id": op_id, "op": admin.operation_to_text(op)}), op
        load = scenario.get("load")
        if load and load.get("names"):
            zone = scenario_ops.setup_zone(load, scenario.get("setup", []))
            for k in range(1, 5):
                op, op_id = scenario_ops.load_request(load, zone, k)
                yield json.dumps({"id": op_id, "op": admin.operation_to_text(op)}), op


def request_cases(rng):
    for text in FIXED_BODIES:
        yield request_case(text)
    for text, op in scenario_bodies():
        case = request_case(text)
        assert "ok" in case and case["ok"]["encoded"] == ops.encode(op).decode("utf-8"), case
        yield case
    made = 0
    while made < 5000:
        text = body_text(rng, body_object(rng))
        if LONE_SURROGATE.search(text):
            continue
        made += 1
        yield request_case(text)


# --- key files --------------------------------------------------------------------------------------------------------------------------

PRINCIPALS = (["alice", "bob", "carol", "ops-team", "a" * 64, "X_1"], ["", "a" * 65, "al ice", 5, None, "\u00e9"])
KEY_IDS = (["alice-1", "alice-2", "bob-1", "k", "K_9", "root-1"], ["", "a" * 65, "bad id", "\u00e9", "a/b"])
GRANT_ZONES = (["*", "example.com.", "Example.com.", "sub.example.com.", "."], ["example.com", "", "a..b.", 5, None, "**", "\u00e9."])
ALLOW = (["read", "write", "zone_admin"], ["READ", "admin", "", None, 1])


def key_document(rng, secrets):
    identities = []
    for _ in range(rng.choice([0, 1, 1, 2, 2, 3])):
        keys = {}
        for _ in range(rng.choice([0, 1, 1, 1, 2]) if rng.random() < 0.97 else 1):
            secret = rng.choice(secrets) if rng.random() < 0.9 else rng.choice(
                [secrets[0].upper(), secrets[0][:-2], secrets[0] + "00", 5, None, "g" * 64])
            keys[pick(rng, *KEY_IDS, 0.05)] = secret
        grants = []
        for _ in range(rng.choice([0, 1, 1, 2, 3])):
            allow = rng.sample(ALLOW[0], rng.randint(1, 3))
            if rng.random() < 0.05:
                allow = rng.choice([[], ["read", "read"], allow + [rng.choice(ALLOW[1])], "read", None])
            grant = {"zone": pick(rng, *GRANT_ZONES, 0.06), "allow": allow}
            if rng.random() < 0.03:
                grant[rng.choice(["extra", "zone", "allow"])] = rng.choice([1, None]) if rng.random() < 0.5 else grant.pop("zone")
            grants.append(grant if rng.random() > 0.02 else rng.choice([None, "grant", []]))
        identity = {"principal": pick(rng, *PRINCIPALS, 0.05), "keys": keys, "grants": grants}
        if rng.random() < 0.04:
            identity[rng.choice(["keys", "grants"])] = rng.choice([None, [], "x", {}])
        if rng.random() < 0.03:
            del identity[rng.choice(["principal", "keys", "grants"])]
        if rng.random() < 0.03:
            identity["extra"] = True
        identities.append(identity if rng.random() > 0.02 else rng.choice([None, "alice", []]))
    document = {"format": 1, "identities": identities}
    if rng.random() < 0.04:
        document["format"] = rng.choice([2, 0, "1", True, None, -1])
    if rng.random() < 0.03:
        document["identities"] = rng.choice([None, {}, "x"])
    if rng.random() < 0.03:
        del document[rng.choice(["format", "identities"])]
    if rng.random() < 0.03:
        document["comment"] = "x"
    return document if rng.random() > 0.02 else rng.choice([[], None, "keys", 1])


def keys_value(keys):
    out = []
    for key_id in keys.key_ids():
        secret, identity = keys.lookup(key_id)
        grants = [["*" if grant.zone is None else grant.zone.to_text(), sorted(grant.allow)] for grant in identity.grants]
        out.append([key_id, secret.hex(), identity.principal, grants])
    return {"keys": out, "text": repr(keys)}


def keys_case(text):
    case = {"op": "keys", "text": text}
    keys, error = auth.read_keys(text.encode("utf-8"))
    if error is not None:
        case["error"] = error
        if json_stage(text, object_pairs_hook=auth._pairs, parse_float=auth._no_fraction, parse_constant=auth._no_fraction) == "syntax":
            case["loose"] = "not JSON: "
        return case
    case["ok"] = keys_value(keys)
    return case


FIXED_KEY_TEXTS = [
    "", "{", "[]", '{"format": 1, "identities": []}', '{"format": 1.0, "identities": []}', '{"format": 1, "format": 1, "identities": []}',
    '{"format": NaN, "identities": []}', '{"format": 1, "identities": [], "identities": []}', '{"format": 1e0, "identities": []}',
    '{"format": 1, "identities": [{"principal": "a", "keys": {"k": "' + "0" * 64 + '", "k": "' + "1" * 64 + '"}, "grants": []}]}',
    '{"format": true, "identities": []}', '{"format": 1, "identities": []} x', '\ufeff{"format": 1, "identities": []}',
    '{"format": 1, "identities": [{"principal": "a", "keys": {"k": "' + "0" * 64 + '"}, "grants": [{"zone": "*", "allow": '
    '["read"], "allow": ["write"]}]}]}',
]


def keys_cases(rng):
    secrets = [rng.randbytes(32).hex() for _ in range(6)]
    for text in FIXED_KEY_TEXTS:
        yield keys_case(text)
    for _ in range(1500):
        document = key_document(rng, secrets)
        text = json.dumps(document, indent=rng.choice([None, 2]), ensure_ascii=rng.random() < 0.5)
        if rng.random() < 0.06:
            text = damage(rng, text, list('{}[],:" 0123456789.eE-') + ["NaN", "1.5", "true"])
        if LONE_SURROGATE.search(text):
            continue
        yield keys_case(text)


# --- signed requests --------------------------------------------------------------------------------------------------------------------

AUTH_SECRETS = {"alice-1": bytes(range(32)), "alice-2": bytes(range(32, 64)), "bob-1": hashlib.sha256(b"bob").digest()}
AUTH_KEYS = json.dumps({"format": 1, "identities": [
    {"principal": "alice", "keys": {"alice-1": AUTH_SECRETS["alice-1"].hex(), "alice-2": AUTH_SECRETS["alice-2"].hex()},
     "grants": [{"zone": "*", "allow": ["read"]}, {"zone": "example.com.", "allow": ["write", "zone_admin"]}]},
    {"principal": "bob", "keys": {"bob-1": AUTH_SECRETS["bob-1"].hex()}, "grants": [{"zone": "*", "allow": ["read"]}]},
]}, indent=1)
NOW_MS = 1_700_000_000_000


def auth_cases(rng):
    keys, error = auth.read_keys(AUTH_KEYS.encode("utf-8"))
    assert error is None, error
    methods = (["POST", "GET", "DELETE"], ["post", "", "P" * 17, "P" * 16, "GE T", "G\u00c9T", "G1"])
    targets = (["/v1/ops", "/v1/zones/example.com.", "/v1/ops/r1", "/v1/status?x=1&y=%20", "/"],
               ["v1/ops", "", "/a b", "/\u00e9", "/a\x7f", "/a\tb", "//", "/" + "a" * 3000])
    key_ids = (["alice-1", "alice-2", "bob-1"], ["unknown-1", "bad id", "", "a" * 65, None, "Alice-1", "\u00e9"])
    for _ in range(3000):
        now_ms = NOW_MS + rng.choice([0, 999, 1000, 1, rng.randrange(10**9)])
        now_s = now_ms // 1000
        key_id = pick(rng, *key_ids, 0.15)
        method, target = pick(rng, *methods, 0.08), pick(rng, *targets, 0.08)
        offset = rng.choice([0, 0, 0, 1, -1, 299, 300, 301, -300, -301, 600, -100000, rng.randrange(-1000, 1000)])
        time_text = str(now_s + offset) if rng.random() < 0.9 else rng.choice(
            [None, "", "0", "01", "abc", "1" * 12, "1" * 13, "-5", " 1", "1.5", "\u0661"])
        body = rng.choice([b"", b"{}", b'{"id":"r1"}', rng.randbytes(rng.randrange(200)), b"x" * 40])
        max_body = rng.choice([256 * 1024] * 9 + [0, 10, 40, 39])
        signer = key_id if key_id in AUTH_SECRETS and rng.random() < 0.85 else rng.choice(list(AUTH_SECRETS))
        try:
            signature = auth.request_signature(AUTH_SECRETS[signer], method, target, time_text, key_id, body)
        except (ValueError, TypeError):
            signature = rng.randbytes(32).hex()
        choice = rng.random()
        if choice < 0.06:
            signature = None
        elif choice < 0.1:
            signature = signature.upper()
        elif choice < 0.14:
            signature = signature[:-1]
        elif choice < 0.18:
            signature = signature[:-1] + ("0" if signature[-1] != "0" else "1")
        elif choice < 0.2:
            signature = rng.choice(["", "z" * 64, signature + "0", " " + signature[1:]])
        if rng.random() < 0.05:
            body = body + b"!"  # signed, then changed
        verdict = auth.authenticate(keys, method, target, key_id, time_text, signature, body, now_ms / 1000, max_body)
        yield {"op": "auth", "keys": AUTH_KEYS, "method": method, "target": target, "key": key_id, "time": time_text,
               "signature": signature, "body": body.hex(), "now_ms": now_ms, "max_body": max_body,
               "ok": [verdict.code, verdict.reason, verdict.key_id, verdict.identity.principal if verdict.identity else None,
                      verdict.signature]}


# --- HTTP heads -------------------------------------------------------------------------------------------------------------------------

REQUEST_HEADS = [
    b"POST /v1/ops HTTP/1.0\r\nHost: x\r\nContent-Length: 12\r\nX-P18-Key: root-1\r\nX-P18-Time: 1700000000\r\n\r\n",
    b"GET /v1/zones/example.com.?a=b%20c HTTP/1.1\r\nHost: 127.0.0.1:8800\r\nAccept: */*\r\n\r\n",
    b"GET / HTTP/1.0\r\n\r\n",
    b"POST /v1/ops HTTP/1.1\r\nExpect: 100-continue\r\nContent-Length: 0007\r\nX-A:   one  two \t\r\nX-Empty:\r\n\r\n",
    b"PUT /caf\xe9 HTTP/1.0\r\nX-L: \xe9\xff\r\n\r\n",
]
RESPONSE_HEADS = [
    b"HTTP/1.0 200 OK\r\nContent-Type: application/json\r\nContent-Length: 7\r\nConnection: close\r\n\r\n",
    b"HTTP/1.1 409 Conflict\r\nX-P18-Response-Signature: abc\r\nContent-Length: 2\r\n\r\n",
    b"HTTP/1.0 504\r\n\r\n", b"HTTP/1.0 200 OK\r\nContent-Length: many\r\n\r\n", b"HTTP/1.1 100 Continue\r\n\r\n",
]


def headers_value(headers):
    return [[name, value] for name, value in headers.items()]


def request_head_case(data):
    value, problem = httpwire.parse_request_head(data)
    case = {"op": "request_head", "hex": data.hex()}
    if problem is not None:
        return {**case, "error": [problem.status, problem.reason]}
    return {**case, "ok": [value.method, value.target, value.version, headers_value(value.headers), value.content_length]}


def response_head_case(data):
    value, problem = httpwire.parse_response_head(data)
    case = {"op": "response_head", "hex": data.hex()}
    if problem is not None:
        return {**case, "error": [problem.status, problem.reason]}
    return {**case, "ok": [value.status, value.reason, headers_value(value.headers), value.content_length]}


def head_from(lines):
    return "\r\n".join(lines).encode("latin-1") + b"\r\n\r\n"


def fixed_request_heads():
    yield from REQUEST_HEADS
    for line in ("GET /", "GET / HTTP/1.0 extra", "GET  / HTTP/1.0", " GET / HTTP/1.0", "GET / HTTP/1.0 ", "", "GET", "/ HTTP/1.0",
                 "G@T: / HTTP/1.0", "A" * 17 + " / HTTP/1.0", "A" * 16 + " / HTTP/1.0", "GET v1 HTTP/1.0", "GET * HTTP/1.0",
                 "GET /" + "a" * 2048 + " HTTP/1.0", "GET /" + "a" * 2047 + " HTTP/1.0", "GET / HTTP/2", "GET / HTTP/1.2",
                 "GET / http/1.0", "GET / FTP/1.0", "GET / HTTP", "GET /secret HTTP/9.9", "GET /\xe9" + "\xe9" * 2047 + " HTTP/1.0"):
        yield head_from([line])
    for header in ("no colon", "Name With Space: x", "Name : x", ":x", "Bad@Name: x", "\tcontinued: x", " continued: x", "X-A: a\x00b",
                   "X-A: a\x7fb", "X-A: a\tb", "Transfer-Encoding: chunked", "Content-Length: -1", "Content-Length: \xb2",
                   "Content-Length: " + "9" * 12, "Content-Length: " + "9" * 13, "Content-Length:", "Expect: 100-CONTINUE",
                   "Expect: other", "X-A: " + "a" * 16 * 1024):
        yield head_from(["POST / HTTP/1.1", header])
    yield head_from(["GET / HTTP/1.0", "X-P18-Key: a", "x-p18-key: b"])
    yield head_from(["GET / HTTP/1.0", "A: 1", "", "B: 2"])
    yield head_from(["GET / HTTP/1.0"] + ["X-H%d: v" % i for i in range(64)])
    yield head_from(["GET / HTTP/1.0"] + ["X-H%d: v" % i for i in range(65)])
    yield head_from(["GET / HTTP/1.0", "Transfer-Encoding: chunked", "Expect: x", "Content-Length: x"])
    yield from (b"", b"\r\n\r\n", b"GET / HTTP/1.0\r\n", b"GET / HTTP/1.0\nHost: x\r\n\r\n", b"GET / HTTP/1.0\r\nHost: x\r\n\n",
                b"GET / HTTP/1.0\rHost: x\r\n\r\n", b"GET / HTTP/1.0\r\n\r\r\n\r\n", b"GET / HTTP/1.0\r\n\r\nbody")


def head_cases(rng):
    for data in fixed_request_heads():
        yield request_head_case(data)
    for _ in range(4000):
        data = bytearray(rng.choice(REQUEST_HEADS))
        for _ in range(rng.randint(1, 5)):
            at = rng.randrange(len(data))
            kind = rng.randrange(3)
            if kind == 0:
                data[at] = rng.randrange(256)
            elif kind == 1:
                del data[at]
            else:
                data.insert(at, rng.choice(b"\r\n :\t/@\x00\xe9"))
        yield request_head_case(bytes(data))
    for _ in range(300):
        yield request_head_case(rng.randbytes(rng.randrange(60)) + rng.choice([b"", b"\r\n\r\n"]))
    for data in RESPONSE_HEADS:
        yield response_head_case(data)
    for line in ("garbage", "HTTP/1.0", "HTTP/1.0 20 OK", "HTTP/1.0 abc OK", "HTTP/2 200 OK", "HTTP/1.0 600 No", "SSH-2.0-OpenSSH",
                 "HTTP/1.1 200", "HTTP/1.1 200 ", "HTTP/1.1 200  Two  spaces", "HTTP/1.0 \xb200 OK", "HTTP/1.0 099 Low"):
        yield response_head_case(head_from([line]))
    yield response_head_case(head_from(["HTTP/1.0 200 OK", "A: 1", "a: 2"]))
    yield response_head_case(head_from(["HTTP/1.0 200 OK", "Content-Length: " + "9" * 13]))
    for _ in range(1500):
        data = bytearray(rng.choice(RESPONSE_HEADS))
        for _ in range(rng.randint(1, 4)):
            at = rng.randrange(len(data))
            kind = rng.randrange(3)
            if kind == 0:
                data[at] = rng.randrange(256)
            elif kind == 1:
                del data[at]
            else:
                data.insert(at, rng.choice(b"\r\n :\t0\xe9"))
        yield response_head_case(bytes(data))


def encode_cases(rng):
    texts = ["application/json", "abc", "one\r\nSet-Cookie: stolen=1", "\u00e9\u00ff", "\u20ac", "\U0001f600", "", " x ", "a\rb", "a\nb",
             "\x00", "v" * 300]
    names = ["Content-Type", "X-A", "content-length", "Content-Length", "X\r\nSet-Cookie", "X-\u00e9", "\u20ac", ""]
    for _ in range(600):
        headers = [[rng.choice(names), rng.choice(texts)] for _ in range(rng.choice([0, 1, 1, 2, 3]))]
        body = rng.choice([b"", b"{}", b'{"a":1}', rng.randbytes(rng.randrange(30))])
        status = rng.choice([200, 204, 400, 401, 404, 409, 413, 421, 429, 431, 500, 503, 504, 505, 299, 100, 999, 0])
        data = httpwire.encode_response(status, [tuple(h) for h in headers], body)
        yield {"op": "encode_response", "status": status, "headers": headers, "body": body.hex(), "ok": data.hex()}
        method = rng.choice(["GET", "POST", "PO\r\nST", "\u00e9"])
        target = rng.choice(["/v1/ops", "/a\r\nGET /b", "/\u20ac", "/v1/zones/example.com.?x=1"])
        host = rng.choice(["127.0.0.1:8800", "h", "h\r\nX: 1", "[::1]:8800"])
        data = httpwire.encode_request(method, target, host, [tuple(h) for h in headers], body)
        yield {"op": "encode_request", "method": method, "target": target, "host": host, "headers": headers, "body": body.hex(),
               "ok": data.hex()}


# --- the audit record -------------------------------------------------------------------------------------------------------------------

AUDIT_TEXTS = ["n0", "127.0.0.1", "::1", "", "a\nb", "\"quoted\"", "back\\slash", "\u00e9", "\u2028", "\x7f", "\x00\x1f", "\U0001f600",
               "tab\there"]


def audit_entry(rng, number, out_of_range=False):
    """An entry as the endpoint makes it, with fields of every kind; ``out_of_range`` puts one integer past 2^63 - 1."""
    entry = {
        "time_ms": rng.choice([NOW_MS + number, 0, 2**63 - 1, rng.randrange(2**40)]),
        "node": rng.choice(["n0", "n1", rng.choice(AUDIT_TEXTS)]),
        "remote": rng.choice(["127.0.0.1", "10.0.0.7", "::1", rng.choice(AUDIT_TEXTS)]), "method": rng.choice(["POST", "GET", "PUT", "x"]),
        "path": rng.choice(["/v1/ops", "/v1/zones/example.com.", "/v1/ops/r%d" % number, "/" + "x" * rng.choice([255, 256, 257, 5000]),
                            "/" + "\u00e9" * 300, "/v1/ops\n{\"seq\":9}\n", rng.choice(AUDIT_TEXTS)]),
        "status": rng.choice([200, 409, 401, 403, 504, 429, 0]),
        "outcome": rng.choice(list(audit.OUTCOMES) * 8 + ["maybe", ""]),
    }
    for field, values in (("key", ["alice-1", "root-1", "bad id"]), ("principal", ["alice", "root"]), ("op_id", ["r%d" % number]),
                          ("kind", ["put_rrset", "batch"]), ("zone", ["example.com.", "\u00e9."]), ("code", ["applied", "cname_conflict"])):
        entry[field] = rng.choice(values + [rng.choice(AUDIT_TEXTS)]) if rng.random() < 0.7 else None
    for field in ("version", "index"):
        entry[field] = rng.choice([number, 0, 2**63 - 1]) if rng.random() < 0.6 else None
    if out_of_range:
        entry[rng.choice(["version", "index"])] = 2**63
    return entry


def audit_entry_value(entry):
    return audit.Entry(**entry)


def record_cases(rng):
    for number in range(1, 400):
        out_of_range = rng.random() < 0.05
        entry = audit_entry(rng, number, out_of_range)
        seq = rng.choice([number, 1, 2**63 - 1] + ([2**63] if not out_of_range else []))
        prev = rng.choice([None, hashlib.sha256(b"%d" % number).hexdigest()])
        case = {"op": "record", "entry": {k: (str(v) if k in ("version", "index") and v is not None else v) for k, v in entry.items()},
                "seq": str(seq), "prev": prev}
        try:
            case["ok"] = audit.encode_record(audit_entry_value(entry), seq, prev).decode("utf-8")
        except ValueError as error:
            case["error"] = str(error)
        yield case


def chain_lines(rng, count):
    lines, prev = [], None
    for number in range(1, count + 1):
        entry = audit_entry(rng, number)
        entry["outcome"] = rng.choice(audit.OUTCOMES)
        line = audit.encode_record(audit_entry_value(entry), number, prev)
        lines.append(line)
        prev = audit.line_hash(line)
    return lines


def edited(line, rng):
    """The line with a field changed, still in canonical form, as a careful editor would leave it; a line that is not a record as it was."""
    try:
        value = json.loads(line)
    except ValueError:
        return line
    if not isinstance(value, dict):
        return line
    field = rng.choice(["principal", "outcome", "seq", "prev", "status", "request", "extra", "time_ms"])
    value[field] = rng.choice(["mallory", "rejected", 1, 2, True, None, "x", 0, -1, 2**63 - 1, [], {}, {"method": "GET"}, "maybe"])
    if rng.random() < 0.2:
        del value[rng.choice(sorted(value))]
    return canonical_text(value).encode("utf-8") + b"\n"


def audit_file(rng):
    lines = chain_lines(rng, rng.randint(0, 7))
    for _ in range(rng.choice([0, 0, 1, 1, 2])):
        kind = rng.randrange(10)
        at = rng.randrange(len(lines)) if lines else 0
        if not lines:
            lines.append(rng.choice([b"not a record\n", b"{}\n", b"\n", b"[1]\n"]))
        elif kind == 0:
            lines[at] = edited(lines[at], rng)
        elif kind == 1:
            del lines[at]
        elif kind == 2 and len(lines) > 1:
            other = rng.randrange(len(lines))
            lines[at], lines[other] = lines[other], lines[at]
        elif kind == 3:
            lines.insert(at, lines[at])
        elif kind == 4:
            prev = audit.line_hash(lines[at - 1]) if at else None
            entry = audit_entry(rng, 9)
            entry["outcome"] = "accepted"
            lines.insert(at, audit.encode_record(audit_entry_value(entry), at + 1, prev))
        elif kind == 5:
            lines[at] = lines[at].replace(b"\n", b"\r\n")
        elif kind == 6:
            lines.insert(at, rng.choice([b"\n", b"not a record\n", b'{"seq": 2}\n', b"[]\n", b"null\n", b"NaN\n", b'{"seq":1.5}\n',
                                         b'{"seq":99999999999999999999}\n', b"\xff\n", b'{"a":1,"a":1}\n', b" {}\n", b"{}\n"]))
        elif kind == 7:
            line = bytearray(lines[at])
            spot = rng.randrange(len(line) - 1)
            line[spot] = rng.choice(b'{}[],:"\\ 0123456789abcdefnulltrue\x00\xe9')
            lines[at] = bytes(line)
        elif kind == 8:
            lines = lines[at:]
        else:
            lines[at] = edited(lines[at], rng) if rng.random() < 0.5 else lines[at]
    data = b"".join(lines)
    if rng.random() < 0.15 and data:
        data = data[:rng.randrange(len(data))]  # a torn last line
    if rng.random() < 0.05:
        data += rng.choice([b'{"seq":', b"x", b"\r"])
    return data


def audit_case(data):
    report = audit.check_chain(data)
    tail = audit.read_tail(data)
    case = {"op": "audit", "hex": data.hex(),
            "ok": {"chain": [report.records, report.broken, report.reason, report.torn], "tail": [str(tail.seq), tail.prev, tail.size]}}
    prefix = "not a record in canonical JSON: "
    if report.reason.startswith(prefix) and report.reason != prefix + "not in canonical form":
        case["loose"] = prefix
    return case


def audit_cases(rng):
    yield audit_case(b"")
    big = audit_entry(rng, 1)
    big["outcome"] = "read"
    yield audit_case(audit.encode_record(audit_entry_value(big), 2**63 - 1, None))
    made = 0
    while made < 1500:
        data = audit_file(rng)
        if LONE_SURROGATE.search(data.decode("latin-1")):
            continue
        made += 1
        yield audit_case(data)


# --- zones as the interface shows them --------------------------------------------------------------------------------------------------

ZONE_HEAD = "$ORIGIN example.com.\n$TTL 300\n@ IN SOA ns1 hostmaster 2024010101 1h 10m 1w 5m\n@ IN NS ns1\n@ IN NS ns2.example.net.\n"
ZONE_RECORDS = ["www A 192.0.2.1", "www A 192.0.2.2", "WWW AAAA 2001:db8::1", "mail MX 10 mail", "@ MX 20 mx.example.net.",
                "alias CNAME www", "t TXT \"v=spf1 -all\" \"x\"", "t TXT bare", "b.a TXT \"\\255\\000\"", "a\\.b A 10.0.0.1",
                "Z A 10.0.0.2", "z.a A 10.0.0.3", "\\200 A 10.0.0.4", "- A 10.0.0.5", "a 60 A 10.0.0.6", "sp\\032ace TXT \"\u00e9\"",
                "_x._tcp TXT \"srv\"", "0 A 10.0.0.7", "ns1 A 192.0.2.53", "deep.er.name AAAA ::ffff:1.2.3.4"]


def zone_cases(rng):
    for _ in range(200):
        records = rng.sample(ZONE_RECORDS, rng.randint(0, len(ZONE_RECORDS)))
        text = ZONE_HEAD + "\n".join(records) + "\n"
        version = rng.choice([0, 1, 12, 2**63 - 1])
        zone, error = masterfile.load_zone(text, None, version)
        if error is not None:
            continue
        regime = rng.choice(["normal", "degraded", "read_only", "x"])
        yield {"op": "zone", "text": text, "version": version, "regime": regime, "ok": admin.zone_json(zone, regime)}


def build() -> str:
    rng = random.Random(18)
    lines = []
    for producer in (request_cases(rng), keys_cases(rng), auth_cases(rng), head_cases(rng), encode_cases(rng), record_cases(rng),
                     audit_cases(rng), zone_cases(rng)):
        lines.extend(json.dumps(case, sort_keys=True, ensure_ascii=False) for case in producer)
    return "\n".join(lines) + "\n"


def main(argv) -> int:
    text = build()
    if "--check" in argv:
        # The text is compared, not the compressed bytes: zlib of another version compresses the same text to other bytes.
        held = gzip.decompress(TARGET.read_bytes()).decode("utf-8") if TARGET.exists() else ""
        if held != text:
            mine, theirs = held.splitlines(), text.splitlines()
            line = next((i for i, (a, b) in enumerate(zip(mine, theirs)) if a != b), min(len(mine), len(theirs)))
            print("%s is out of date at line %d: run tests/golden/build_admin_cases.py" % (TARGET.name, line + 1), file=sys.stderr)
            return 1
        return 0
    TARGET.write_bytes(gzip.compress(text.encode("utf-8"), mtime=0))
    print("%s: %d bytes, %d cases" % (TARGET.name, TARGET.stat().st_size, text.count("\n")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
