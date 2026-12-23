"""Builds tests/golden/endpoint-cases.jsonl.gz: what the administrative endpoint (adapters/admin_http.py and audit_log.py) answers to
many seeded requests, and the helpers it answers with, for the Go port to repeat.

    PYTHONPATH=src python3 tests/golden/build_endpoint_cases.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_endpoint_cases.py --check  # fail if it is out of date

Each line is one case:

- ``json``: a value as a tagged tree (``["d", {...}]``, ``["l", [...]]``, ``["s", text]``, ``["i", decimal]``, ``["f", hex of the 64
  bits]``, ``["b", bool]``, ``["n"]``), so that a float keeps its bits and NaN can be written; and the text of ``json.dumps(value,
  sort_keys=True)`` with ``indent=1`` (``indented``), with ``separators=(",", ":")`` (``compact``) and with neither (``spaced``): the
  three forms the endpoint and its server write.
- ``unquote``: a part of a path as the head is read (Latin-1) and what ``urllib.parse.unquote`` makes of it.
- ``decode``: bytes as ``hex`` and what ``bytes.decode("utf-8", "replace")`` makes of them.
- ``endpoint``: one endpoint in front of a scripted node, and the requests sent to it in order. ``setup`` is the key file (or null for
  none), the principal, the largest body, the write timeout in seconds and whether there is an audit file. ``zones`` are in master-file
  text with their version. ``node`` is what the node answers: its ``status`` (null: it does not answer), whether its zone and operation
  reads answer, the operations in its table, why it stopped (or null: a stopped node answers its status as runtime.py does), the
  ``outcome`` of a write, and the ``stats`` of its runtime (the RCODEs as decimal keys, as JSON keeps them). Each request has the wall
  clock ``now``, the ``remote`` address, its ``head`` and ``body`` as Latin-1 text, and the changes to ``node`` made before it; then what
  the endpoint did: the ``status``, the ``headers`` and the ``response`` body; the call to the node's ``admin`` (the operation in the
  text form of the interface, the ID, the principal, the timeout in seconds) or null; whether it read the stats of the node
  (``metrics``); and the ``audit`` lines it wrote.

``loose`` marks an answer whose detail is in the words of Python's own JSON reader or UTF-8 decoder (the body was not JSON at all): the
Go test compares it but for the detail, which must start the same, and the response signature, which covers the detail.

The handler is driven directly (``AdminHttp._handle``), with the request httpserve would build, so no socket is in the way; the
sockets are the business of the tests of the server. Not covered, on purpose: a failure inside a handler or the audit file (Python names
the class of the exception in the body, Go the type of the panic or the error). The Go test is native/internal/adminhttp/cases_test.go.
"""
from __future__ import annotations

import copy
import gzip
import json
import pathlib
import random
import struct
import sys
import urllib.parse

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import build_admin_cases as core_cases  # noqa: E402  the request bodies and zones of the cases of the core
from p18.adapters import admin_http, audit_log, httpserve  # noqa: E402
from p18.adapters.noanswer import NoAnswer  # noqa: E402
from p18.adapters.storage_mem import MemFileStore  # noqa: E402
from p18.core import admin, auth, httpwire, masterfile  # noqa: E402
from p18.core.node import AdminOutcome  # noqa: E402
from p18.core.zonehash import zone_hash_hex  # noqa: E402

TARGET = HERE / "endpoint-cases.jsonl.gz"
NODE = "n1"
SECRETS = {"root-1": "a1" * 32, "writer-1": "b2" * 32, "reader-1": "c3" * 32, "other-1": "d4" * 32, "blind-1": "e5" * 32}
DOCUMENT = {"format": 1, "identities": [
    {"principal": "root", "keys": {"root-1": SECRETS["root-1"]}, "grants": [{"zone": "*", "allow": ["read", "write", "zone_admin"]}]},
    {"principal": "writer", "keys": {"writer-1": SECRETS["writer-1"]}, "grants": [{"zone": "example.com.", "allow": ["read", "write"]}]},
    {"principal": "reader", "keys": {"reader-1": SECRETS["reader-1"]}, "grants": [{"zone": "example.com.", "allow": ["read"]}]},
    {"principal": "other", "keys": {"other-1": SECRETS["other-1"]},
     "grants": [{"zone": "other.test.", "allow": ["read", "write", "zone_admin"]}]},
    {"principal": "blind", "keys": {"blind-1": SECRETS["blind-1"]}, "grants": [{"zone": "example.com.", "allow": ["write"]}]},
]}
START_S = 1767225600.0  # 2026-01-01


# --- the JSON of the answers ----------------------------------------------------------------------------------------------------------

TEXT_PIECES = ["a", "Z", "0", " ", '"', "\\", "/", "\n", "\r", "\t", "\b", "\f", "\x00", "\x1f", "\x7f", "\x80", "\u00e9", "\u00ff",
               "\u0100", "\u2028", "\ufeff", "\ufffd", "\uffff", "\U0001f600", "\U00010000", "\U0010ffff", "<", "&", "key", "zone"]
FLOATS = [0.0, -0.0, 1.0, -1.5, 0.1, 1e16, 1e15, 9999999999999998.0, 1e-4, 1e-5, 0.0001234, 123456789.125, 1e22, 1e100, 5e-324,
          1.7976931348623157e308, 2.5e-7, 1e21, float("nan"), float("inf"), float("-inf"), 1234.5, 1712345678901.25, 0.30000000000000004]
INTS = [0, 1, -1, 2**31, 2**53 + 1, 2**63 - 1, -(2**63), 2**64 - 1]


def random_text(rng):
    return "".join(rng.choice(TEXT_PIECES) for _ in range(rng.randint(0, 6)))


def random_float(rng):
    roll = rng.random()
    if roll < 0.4:
        return rng.choice(FLOATS)
    if roll < 0.7:
        return struct.unpack("<d", struct.pack("<Q", rng.getrandbits(64)))[0]
    return round(rng.uniform(-1e6, 1e6), rng.randint(0, 6))


def random_value(rng, depth=0):
    kind = rng.choice("ddllsssiifbn" if depth < 3 else "ssiifbn")
    if kind == "d":
        return {random_text(rng): random_value(rng, depth + 1) for _ in range(rng.randint(0, 4))}
    if kind == "l":
        return [random_value(rng, depth + 1) for _ in range(rng.randint(0, 4))]
    if kind == "s":
        return random_text(rng)
    if kind == "i":
        return rng.choice(INTS) if rng.random() < 0.3 else rng.randint(-10**6, 10**6)
    if kind == "f":
        return random_float(rng)
    if kind == "b":
        return rng.random() < 0.5
    return None


def tagged(value):
    if isinstance(value, dict):
        return ["d", {key: tagged(item) for key, item in value.items()}]
    if isinstance(value, list):
        return ["l", [tagged(item) for item in value]]
    if isinstance(value, str):
        return ["s", value]
    if isinstance(value, bool):
        return ["b", value]
    if isinstance(value, int):
        return ["i", str(value)]
    if isinstance(value, float):
        return ["f", struct.pack(">d", value).hex()]
    assert value is None, value
    return ["n"]


def json_cases(rng):
    fixed = [{}, [], {"a": {}}, {"a": []}, [[]], [{}], {"b": 1, "a": [1, {"c": None}]}, "", 0, None, True, 1.0, {"error": "internal error"},
             {"\u00e9": 1, "e": 2, "\U0001f600": 3, "\uffff": 4, "Z": 5, "": 6}]
    for value in fixed + [random_value(rng) for _ in range(1500)]:
        yield {"op": "json", "value": tagged(value), "indented": json.dumps(value, sort_keys=True, indent=1),
               "compact": json.dumps(value, sort_keys=True, separators=(",", ":")), "spaced": json.dumps(value, sort_keys=True)}


# --- paths and UTF-8 ------------------------------------------------------------------------------------------------------------------

PATH_PIECES = ["a", "Z", "/", ".", "-", "%", "%2", "%41", "%2f", "%2F", "%zz", "%e9", "%c3%a9", "%C3", "%a9", "%ff", "%f0%9f%98%80",
               "%f0%9f", "%ed%a0%80", "%e0%80", "%00", "%20", "+", "\u00e9", "\u00ff", "\x80", "%%", "%4", "%g1", "\u2028", "~", "%E2%82",
               "%AC"]
DECODE_PIECES = [b"A", b"\x80", b"\xbf", b"\xc0", b"\xc1", b"\xc2", b"\xdf", b"\xe0", b"\xa0", b"\xed", b"\x9f", b"\xef", b"\xf0", b"\x90",
                 b"\xf4", b"\x8f", b"\xf5", b"\xff", b"\x00", b"\x7f", b"\xc3\xa9", b"\xe2\x82\xac", b"\xf0\x9f\x98\x80", b"\xed\xa0\x80",
                 b"\xf4\x90\x80\x80", b"\xe0\x9f\x80", b"\xf0\x8f\xbf\xbf"]


def path_cases(rng):
    for _ in range(1500):
        text = "".join(rng.choice(PATH_PIECES) for _ in range(rng.randint(0, 8)))
        yield {"op": "unquote", "text": text, "out": urllib.parse.unquote(text)}
    for _ in range(1500):
        data = b"".join(rng.choice(DECODE_PIECES) for _ in range(rng.randint(0, 8)))
        yield {"op": "decode", "hex": data.hex(), "out": data.decode("utf-8", "replace")}


# --- the endpoint ---------------------------------------------------------------------------------------------------------------------

class Socket:
    """The socket behind a body that came whole with the head: nothing more arrives."""

    def settimeout(self, _):
        pass

    def recv(self, _):
        return b""

    def sendall(self, _):
        pass


class Node:
    """The node behind the endpoint, scripted by the case."""

    def __init__(self, zones, spec):
        self.zones, self.spec, self.calls, self.stats_read = zones, spec, [], False

    @property
    def stopped_reason(self):
        return self.spec["stopped"]

    def read(self, what, zone=None, op_id=None):
        if what == "status":
            if self.spec["status"] is None:
                raise NoAnswer("the node did not answer")
            status = self.spec["status"]
            if self.spec["stopped"] is not None:  # what runtime.py's read answers once the loop has ended
                return {"node": status["node"], "role": None, "regime": status["regime"], "stopped": self.spec["stopped"]}
            return copy.deepcopy(status)
        if what == "zone":
            if not self.spec["zone_answers"]:
                raise NoAnswer("the node did not answer")
            return next((z for z in self.zones if z.apex == zone), None)
        assert what == "op", what
        if not self.spec["op_answers"]:
            raise NoAnswer("the node did not answer")
        return copy.deepcopy(self.spec["ops"].get(op_id))

    def admin(self, op, op_id, principal, timeout):
        self.calls.append([admin.operation_to_text(op), op_id, principal, timeout])
        outcome = self.spec["outcome"]
        return AdminOutcome(outcome["status"], outcome["code"], outcome.get("version"), outcome.get("index"), outcome.get("detail", ""),
                            outcome.get("leader"), outcome.get("duplicate", False))

    def stats(self):
        self.stats_read = True
        stats = copy.deepcopy(self.spec["stats"])
        if "rcodes" in stats.get("dns", {}):
            stats["dns"]["rcodes"] = {int(code): n for code, n in stats["dns"]["rcodes"].items()}
        return stats


ZONE_OTHER = "$ORIGIN other.test.\n$TTL 60\n@ SOA ns hostmaster 1 1h 10m 1w 5m\n@ NS ns\nns A 198.51.100.1\nwww TXT \"caf\\195\\169\"\n"
ZONE_SUB = "$ORIGIN sub.example.com.\n@ 300 SOA ns1.example.com. hostmaster.example.com. 7 3600 600 86400 300\n@ 300 NS ns1.example.com.\n"
FRESH = [1712345678901.5, 0.0, 1500.25, 1e-05, 2.5e16, 1767225600123.0, 3.0]
OUTCOMES = [
    {"status": "accepted", "code": "applied", "version": 4, "index": 12},
    {"status": "accepted", "code": "applied", "version": 4, "index": 12, "duplicate": True},
    {"status": "accepted", "code": "no_change", "version": 9, "index": 13},
    {"status": "rejected", "code": "if_version_mismatch", "version": 3, "index": 14, "detail": "the zone is at version 3"},
    {"status": "rejected", "code": "zone_exists", "index": 15},
    {"status": "refused", "code": "not_leader", "leader": "n2"},
    {"status": "refused", "code": "no_leader"},
    {"status": "refused", "code": "not_ready", "detail": "the node is starting"},
    {"status": "refused", "code": "id_reused", "detail": "r1 was used for another operation"},
    {"status": "unknown", "code": "unknown"},
    {"status": "accepted", "code": "applied", "version": 2**63 - 1, "index": 2**63 - 1},
]
OPS = {"r1": {"principal": "admin", "accepted": True, "code": "applied", "version": 3, "index": 7},
       "w-2": {"principal": "writer", "accepted": False, "code": "if_version_mismatch", "version": None, "index": 9},
       "load-7": {"principal": "", "accepted": True, "code": "no_change", "version": 12, "index": 30}}


def zones_of(rng):
    """Zones for the node, as (text, version), and the zones themselves."""
    texts = []
    if rng.random() < 0.85:
        records = rng.sample(core_cases.ZONE_RECORDS, rng.randint(0, len(core_cases.ZONE_RECORDS)))
        texts.append((core_cases.ZONE_HEAD + "\n".join(records) + "\n", rng.choice([0, 1, 12, 2**63 - 1])))
    if rng.random() < 0.4:
        texts.append((ZONE_OTHER, rng.choice([1, 5])))
    if rng.random() < 0.3:
        texts.append((ZONE_SUB, 2))
    zones = []
    for text, version in texts:
        zone, error = masterfile.load_zone(text, None, version)
        if error is None:
            zones.append(zone)
    return [{"text": text, "version": version} for text, version in texts], zones


def status_of(rng, zones):
    applied = rng.randint(0, 500)
    regime = rng.choice(["normal", "normal", "degraded", "read_only"])
    zone_states = {}
    for z in zones:
        zone_states[z.apex.to_text()] = {"state": rng.choice(["fresh", "stale", "divergent"]), "reason": rng.choice([None, "lease \u00e9"]),
                                         "since_ms": rng.randint(0, 10**6), "since_wall_ms": rng.choice([None, 1767225600000]),
                                         "lag_entries": rng.randint(0, 3), "lease_left_ms": rng.choice([None, 250]), "version": z.version}
    leader = rng.choice(["leader", "follower", "candidate"])
    return {"node": NODE, "role": leader, "term": rng.randint(0, 40), "leader": rng.choice([None, "n1", "n2"]), "regime": regime,
            "starting": rng.random() < 0.2, "joining": False, "commit_index": applied, "last_index": applied + rng.randint(0, 3),
            "last_applied": applied, "fresh_until": rng.choice(FRESH), "divergent": rng.choice([[], ["example.com."]]),
            "zones": [[z.apex.to_text(), z.version, zone_hash_hex(z)] for z in zones], "base": 0,
            "last_snapshot": rng.randint(0, applied), "recovery_ms": rng.choice([None, 812]),
            "replication": {"n2": {"match_index": applied, "lag_entries": 0}} if leader == "leader" else {}, "zone_states": zone_states,
            "counters": {"operation,code=applied": rng.randint(0, 9), "admin_reply,status=accepted,code=applied": rng.randint(0, 9),
                         "admin_reply,status=refused,code=not_leader": rng.randint(0, 2),
                         "admin_reply,status=refused,code=no_leader": rng.randint(0, 2), "operation,code=no_change": rng.randint(0, 3)}}


RCODES = [0, 1, 2, 3, 4, 5, 9, 15, 23]
ANSWERED = [0, 1, 3, 7, 8, 20000, 80000, 999999, 2**40]


def stats_of(rng):
    """What the runtime counts: each field is there or not, as a runtime of another version or with another front end would have it."""
    def maybe(out, key, value, chance=0.7):
        if rng.random() < chance:
            out[key] = value

    stats = {}
    maybe(stats, "boot_ms", rng.choice([1767225600000, 1767225599123, 0]), 0.9)
    if rng.random() < 0.85:
        dns = {}
        if rng.random() < 0.9:
            codes = rng.sample(RCODES, rng.randint(0, 4))
            total = rng.choice(ANSWERED)
            counts = [rng.randint(0, total) for _ in codes]
            if codes and rng.random() < 0.7:
                counts[0] = total
            dns["rcodes"] = {str(code): n for code, n in zip(codes, counts)}
        answered = sum(dns.get("rcodes", {}).values())
        maybe(dns, "aa_answers", rng.choice([0, 1, answered, answered // 3, max(0, answered - 1), rng.randint(0, max(answered, 1))]), 0.85)
        for key in ("udp_received", "tcp_queries", "udp_queue_full", "tcp_rejected", "tcp_refused_per_address", "queue_now"):
            maybe(dns, key, rng.randint(0, 5000), 0.6)
        stats["dns"] = dns
    maybe(stats, "queues", {"inbox_now": rng.randint(0, 9), "inbox_bound": 1024, "admin_now": 0, "admin_bound": 256,
                            "outbound_now": {"n2": rng.randint(0, 3)}}, 0.85)
    for key in ("inbox_dropped", "inbox_high_water", "outbound_dropped", "send_errors", "admin_rate_limited", "inbox_dropped_stopped"):
        maybe(stats, key, rng.randint(0, 300), 0.5)
    maybe(stats, "errors", {"reported": rng.randint(0, 3), "suppressed": 0}, 0.5)
    maybe(stats, "admin_http", {"served": rng.randint(0, 99), "overloaded": 0, "in_flight": 1}, 0.4)
    maybe(stats, "disk", {"flushes": rng.randint(0, 99), "flush_ms": rng.choice(FRESH), "replaces": 2}, 0.3)
    return stats


def node_of(rng, zones):
    return {"status": status_of(rng, zones) if rng.random() < 0.9 else None, "zone_answers": rng.random() < 0.93,
            "op_answers": rng.random() < 0.93, "ops": OPS, "stopped": "the loop failed: RuntimeError" if rng.random() < 0.06 else None,
            "outcome": rng.choice(OUTCOMES), "stats": stats_of(rng)}


GET_PATHS = ["/v1/status", "/v1/metrics", "/v1/zones", "/v1/zones/example.com.", "/v1/zones/example.com", "/v1/zones/EXAMPLE.COM.",
             "/v1/zones/other.test.", "/v1/zones/missing.test.", "/v1/zones/bad..name.", "/v1/zones/%65xample.com.", "/v1/zones/a%2fb.",
             "/v1/zones/.", "/v1/zones/" + "a" * 64 + ".", "/v1/zones/\\065bc.", "/v1/ops/r1", "/v1/ops/w-2", "/v1/ops/load-7",
             "/v1/ops/nothing", "/v1/ops/bad%20id", "/v1/ops/" + "a" * 65, "/v1/ops/%ff", "/v1/ops/%72%31", "/v1/ops/", "/v1/ops", "/v1",
             "/", "/v2/status", "/v1/status/", "//v1//status", "/v1/status?x=1", "/v1/zones?all", "/v1/zones/example.com./x",
             "/v1/ops/r1?verbose", "/V1/status", "/v1/STATUS", "/v1/zones/\u00e9.test.", "/v1/zones/%C3%A9.test.", "/v1/zones/%e9.test.",
             "*", "/v1/metrics?", "/v1/zones/sub.example.com.", "/v1/zones/%2e", "/v1/zones/x%00y.", "/v1/zones/a b"]
POST_PATHS = ["/v1/ops"] * 12 + ["/v1/ops/", "/v1/ops?x=1", "/v1/op", "/v1/zones", "/v1//ops", "/v1/%6fps"]
OTHER_METHODS = ["PUT", "DELETE", "HEAD", "PATCH", "OPTIONS", "BREW", "get"]


SOA = {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1w", "minimum": 300}
GOOD_BODIES = [
    {"id": "r1", "op": {"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 300, "rdata": ["192.0.2.1"]}},
    {"id": "w-2", "op": {"kind": "delete_rrset", "zone": "example.com.", "name": "www", "type": "A", "if_version": 3}},
    {"id": "new-1", "op": {"kind": "put_rrset", "zone": "Example.COM.", "name": "t", "type": "TXT", "ttl": "1h", "rdata": ["\"caf\u00e9\""]}},
    {"id": "c-1", "op": {"kind": "create_zone", "zone": "other.test.", "ttl": 60, "ns": ["ns"], "soa": SOA}},
    {"id": "c-2", "op": {"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1", "ns2.example.net."], "soa": SOA}},
    {"id": "d-1", "op": {"kind": "delete_zone", "zone": "example.com.", "if_version": 9}},
    {"id": "b-1", "op": {"kind": "batch", "zone": "other.test.", "items": [
        {"kind": "put_rrset", "name": "a", "type": "AAAA", "ttl": 60, "rdata": ["2001:db8::1"]},
        {"kind": "delete_rrset", "name": "www", "type": "TXT"}]}},
    {"id": "s-1", "op": {"kind": "put_rrset", "zone": "sub.example.com.", "name": "@", "type": "MX", "ttl": 60, "rdata": ["10 mail"]}},
]
SCENARIO_BODIES = [text for text, _ in core_cases.scenario_bodies()]


def post_body(rng):
    """The bytes of a request body: mostly what an administrator sends, some of it damaged."""
    roll = rng.random()
    if roll < 0.4:
        return json.dumps(rng.choice(GOOD_BODIES), ensure_ascii=rng.random() < 0.5).encode("utf-8")
    if roll < 0.5:
        return rng.choice(SCENARIO_BODIES).encode("utf-8")
    if roll < 0.58:
        return rng.choice([b"", b"{", b"\xff\xfe", b"{\"id\": \"r1\", \"op\": \"\xe9\"}", b"\xef\xbb\xbf{}", b"[]", b"null", b"1.5",
                           b"{\"id\": NaN}", b"{\"a\": 1, \"a\": 2}"])
    while True:
        text = core_cases.body_text(rng, core_cases.body_object(rng))
        if not core_cases.LONE_SURROGATE.search(text):
            return text.encode("utf-8")


def head_text(method, target, headers, version="HTTP/1.0"):
    return "\r\n".join(["%s %s %s" % (method, target, version)] + ["%s: %s" % pair for pair in headers]) + "\r\n\r\n"


def signed(rng, method, target, data, now, key_id=None):
    """The headers of a request signed as one of the keys, then perhaps changed after signing as a man in the middle would."""
    key_id = key_id or rng.choice(sorted(SECRETS))
    secret = SECRETS[key_id]
    when = int(now) + (0 if rng.random() < 0.8 else rng.choice([-1, 2, 299, -300, 301, -301, 86400]))
    try:
        signature = auth.request_signature(bytes.fromhex(secret), method, target, str(when), key_id, data)
    except ValueError:  # a target the signature cannot cover: send one that is well formed and wrong
        signature = "%064x" % rng.getrandbits(256)
    headers = [(auth.HEADER_KEY, key_id), (auth.HEADER_TIME, str(when)), (auth.HEADER_SIGNATURE, signature)]
    roll = rng.random()
    if roll < 0.02:
        headers[0] = (auth.HEADER_KEY, rng.choice(["nobody-1", "bad id", "", "x" * 65]))
    elif roll < 0.04:
        del headers[rng.randrange(3)]
    elif roll < 0.06:
        headers[2] = (auth.HEADER_SIGNATURE, signature.upper() if rng.random() < 0.5 else signature[:-1] + "0")
    elif roll < 0.08:
        headers[1] = (auth.HEADER_TIME, rng.choice(["0", "-5", "01", "1e9", " %d" % when, "%d.5" % when]))
    elif roll < 0.12:
        headers = [(name.lower(), value) for name, value in headers]
    elif roll < 0.14:
        data = data + b" "
    return headers, data


def request_of(rng, keyed, now, remote, max_body):
    """One request: its head and body as Latin-1 text."""
    roll = rng.random()
    if roll < 0.5:
        method, target, data = "GET", rng.choice(GET_PATHS), b""
    elif roll < 0.88:
        method, target, data = "POST", rng.choice(POST_PATHS), post_body(rng)
    else:
        method, target, data = rng.choice(OTHER_METHODS), rng.choice(GET_PATHS + POST_PATHS), rng.choice([b"", b"{}"])
    headers = []
    if keyed and rng.random() < 0.95:
        headers, data = signed(rng, method, target, data, now)
    if rng.random() < 0.3:
        headers.insert(0, ("Host", "node1:8800"))
    sent = data
    if method != "GET" or data:
        roll = rng.random()
        if roll < 0.05:
            pass  # no Content-Length
        elif roll < 0.09:
            headers.append(("Content-Length", str(max_body + rng.choice([1, 1000]))))
        elif roll < 0.12:
            headers.append(("Content-Length", str(max(0, len(data) - rng.randint(1, 5)))))
        elif roll < 0.15:
            headers.append(("Content-Length", str(len(data) + rng.randint(1, 5))))  # the client closes before the whole body
        else:
            headers.append(("Content-Length", str(len(data))))
        if rng.random() < 0.05:
            headers.append(("Expect", "100-continue"))
    if rng.random() < 0.05:
        headers.append(("X-Trace", "\u00e9t\u00e9"))
    head = head_text(method, target, headers, rng.choice(["HTTP/1.0", "HTTP/1.0", "HTTP/1.1"]))
    try:
        head.encode("latin-1")
    except UnicodeEncodeError:
        return None
    parsed, problem = httpwire.parse_request_head(head.encode("latin-1"))
    if problem is not None:
        return None
    return {"now": now, "remote": remote, "head": head, "body": sent.decode("latin-1")}


def json_loose(raw: bytes) -> bool:
    """Whether a body that is not valid JSON was refused in the words of Python's decoder or JSON reader, not of the endpoint's hooks."""
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return True
    return core_cases.json_stage(text, parse_float=admin_http._reject_float, parse_constant=admin_http._reject_constant,
                                 object_pairs_hook=admin_http._pairs) == "syntax"


def run_case(case):
    """Send the requests of a case to a fresh endpoint and write down what it did."""
    setup = case["setup"]
    keys = None
    if setup["keys"] is not None:
        keys, error = auth.read_keys(json.dumps(setup["keys"]).encode("utf-8"))
        assert error is None, error
    zones = [masterfile.load_zone(z["text"], None, z["version"])[0] for z in case["zones"]]
    node = Node(zones, copy.deepcopy(case["node"]))
    files = MemFileStore()
    log = audit_log.AuditLog(files, NODE, clock=lambda: 0.0) if setup["audit"] else None
    wall = [START_S]
    endpoint = admin_http.AdminHttp(node, principal=setup["principal"], write_timeout=setup["write_timeout"], max_body=setup["max_body"],
                                    keys=keys, wall_s=lambda: wall[0], audit=log)
    try:
        for request in case["requests"]:
            node.spec.update(copy.deepcopy(request["changes"]))
            wall[0] = request["now"]
            before, calls = files.read(audit_log.PATH) or b"", len(node.calls)
            node.stats_read = False
            parsed, problem = httpwire.parse_request_head(request["head"].encode("latin-1"))
            rest = request["body"].encode("latin-1")
            body = httpserve._Body(Socket(), rest, 10.0, parsed.headers.get("Expect") is not None, (parsed.content_length or 0) - len(rest))
            response = endpoint._handle(httpserve.Request(parsed, (request["remote"], 40000), body))
            assert response.status != 500, (request, response.body)
            after = files.read(audit_log.PATH) or b""
            assert after.startswith(before)
            assert len(node.calls) - calls <= 1
            answer = json.loads(response.body)
            read = rest[:parsed.content_length or 0]
            request.update(status=response.status, headers=[list(pair) for pair in response.headers],
                           response=response.body.decode("ascii"), admin=node.calls[calls] if len(node.calls) > calls else None,
                           metrics=node.stats_read, audit=after[len(before):].decode("utf-8"))
            if isinstance(answer, dict) and str(answer.get("detail", "")).startswith("not valid JSON: ") and json_loose(read):
                request["loose"] = "not valid JSON: "
    finally:
        endpoint.stop()
    return case


def endpoint_case(rng, failures=False):
    keyed = failures or rng.random() < 0.45
    setup = {"keys": DOCUMENT if keyed else None, "principal": rng.choice(["admin", "ops", "r\u00f6ot"]),
             "max_body": rng.choice([admin.MAX_REQUEST_BYTES, admin.MAX_REQUEST_BYTES, 64, 300, 1024]),
             "write_timeout": rng.choice([10.0, 2.5, 0.25]), "audit": rng.random() < 0.75}
    zone_texts, zones = zones_of(rng)
    case = {"op": "endpoint", "setup": setup, "zones": zone_texts, "node": node_of(rng, zones), "requests": []}
    now = START_S + rng.choice([0.0, 0.5, 0.999])
    remotes = ["127.0.0.1", "127.0.0.2", "::1", "10.1.2.3"]
    count = rng.randint(30, 36) if failures else rng.randint(1, 5)
    while len(case["requests"]) < count:
        now += rng.choice([0.0, 0.001, 0.25, 1.0, 2.5]) if not failures else rng.choice([0.0, 0.1, 0.4])
        if failures and len(case["requests"]) == 28:
            now += 61  # the address is let in again
        remote = rng.choice(remotes) if not failures or rng.random() < 0.1 else "10.9.9.9"
        if failures and rng.random() < 0.8:
            request = {"now": round(now, 3), "remote": remote, "body": "",
                       "head": head_text("GET", "/v1/status", signed_with_wrong_key(rng, now))}
        else:
            request = request_of(rng, keyed, round(now, 3), remote, setup["max_body"])
            if request is None:
                continue
        changes = {}
        if rng.random() < 0.1:
            changes = {key: value for key, value in node_of(rng, zones).items() if rng.random() < 0.5}
        request["changes"] = changes
        case["requests"].append(request)
    return run_case(case)


def signed_with_wrong_key(rng, now):
    when = str(int(now))
    signature = auth.request_signature(bytes.fromhex("ff" * 32), "GET", "/v1/status", when, "reader-1", b"")
    return [(auth.HEADER_KEY, rng.choice(["reader-1", "nobody-1"])), (auth.HEADER_TIME, when), (auth.HEADER_SIGNATURE, signature)]


def metrics_case(rng):
    """GET /v1/metrics again and again while the counters, the status and the reason the node stopped change: the shapes of the document."""
    zone_texts, zones = zones_of(rng)
    setup = {"keys": None, "principal": "admin", "max_body": admin.MAX_REQUEST_BYTES, "write_timeout": 10.0, "audit": False}
    case = {"op": "endpoint", "setup": setup, "zones": zone_texts, "node": node_of(rng, zones), "requests": []}
    now = START_S + rng.random()
    for _ in range(rng.randint(3, 8)):
        now += rng.choice([0.0001, 0.001, 0.0137, 0.25, 1.0])
        changes = {"stats": stats_of(rng)}
        if rng.random() < 0.35:
            changes["stopped"] = rng.choice([None, "the loop failed: RuntimeError", "stopped"])
        if rng.random() < 0.3:
            changes["status"] = status_of(rng, zones) if rng.random() < 0.9 else None
        case["requests"].append({"now": now, "remote": "127.0.0.1", "body": "", "head": head_text("GET", "/v1/metrics", []),
                                 "changes": changes})
    return run_case(case)


def endpoint_cases(rng):
    for _ in range(1200):
        yield endpoint_case(rng)
    for _ in range(30):
        yield endpoint_case(rng, failures=True)
    for _ in range(150):
        yield metrics_case(rng)


def build() -> str:
    rng = random.Random(18)
    lines = []
    for producer in (json_cases(rng), path_cases(rng), endpoint_cases(rng)):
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
            print("%s is out of date at line %d: run tests/golden/build_endpoint_cases.py" % (TARGET.name, line + 1), file=sys.stderr)
            return 1
        return 0
    TARGET.write_bytes(gzip.compress(text.encode("utf-8"), mtime=0))
    print("%s: %d bytes, %d cases" % (TARGET.name, TARGET.stat().st_size, text.count("\n")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
