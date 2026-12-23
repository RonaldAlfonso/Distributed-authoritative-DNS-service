"""Builds tests/golden/resolver-cases.jsonl.gz: the bytes resolver.py answers to many seeded queries, for the Go port to repeat.

    PYTHONPATH=src python3 tests/golden/build_resolver_cases.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_resolver_cases.py --check  # fail if it is out of date

The queries are seeded: names in and around the hosted zones in mixed case, every supported type and some that are not, other classes
and opcodes, EDNS with every payload size, versions, options well and badly formed, two OPT records or one not at the root, two
questions or none, records in the other sections, then damaged copies (bytes changed, cut short) and random bytes. They are asked
over UDP and TCP of views in every regime, at times on both sides of each boundary. Each line is one of:

- ``zone``: an ``id`` and the master-file ``text`` of a zone.
- ``view``: an ``id``, the ids of its ``zones``, and ``fresh_until``, ``last_current``, ``window``, ``starting`` and ``divergent`` (apex
  names as text), the fields of ``View``.
- ``resolve``: a ``view``, a time ``now``, a ``query`` as hex and ``udp``; the ``response`` of ``resolve`` as hex, or null.
- ``refused``: a ``query`` as hex; the ``response`` of ``refused`` as hex, or null.

An implementation must give the same bytes for every case. The Go test is native/internal/resolver/cases_test.go.
"""
from __future__ import annotations

import gzip
import json
import pathlib
import random
import sys

from p18.core.codec import (A, CLASS_IN, TYPE_A, TYPE_AAAA, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_PTR, TYPE_SOA, TYPE_TXT, Header,
                            Message, Question, Raw, ResourceRecord, ROOT, encode_message)
from p18.core.masterfile import load_zone
from p18.core.names import parse_name
from p18.core.resolver import TYPE_ANY, TYPE_AXFR, TYPE_IXFR, TYPE_OPT, refused, resolve
from p18.core.view import View

HERE = pathlib.Path(__file__).resolve().parent
TARGET = HERE / "resolver-cases.jsonl.gz"

EXAMPLE = """$ORIGIN example.com.
$TTL 300
@ SOA ns1 admin 7 3600 600 86400 120
@ NS ns1
@ NS ns2.other.net.
@ MX 10 mail
@ MX 20 mx.second.org.
ns1 A 192.0.2.53
mail A 192.0.2.25
mail AAAA 2001:db8::25
www A 192.0.2.1
www A 192.0.2.2
www TXT "hello"
alias CNAME www
alias2 CNAME alias
ext CNAME target.elsewhere.org.
dangling CNAME nothere
a.b.c A 192.0.2.77
loop1 CNAME loop2
loop2 CNAME loop1
other CNAME www.second.org.
cross CNAME www.sub.example.com.
Mixed.Case A 192.0.2.9
self MX 0 self
self A 192.0.2.10
"""

SECOND = """$ORIGIN second.org.
$TTL 60
@ SOA ns1 admin 1 1 1 1 1
@ NS ns1
ns1 A 192.0.2.60
www A 192.0.2.61
mx A 192.0.2.62
mx AAAA 2001:db8::62
back CNAME alias.example.com.
"""

SUB = """$ORIGIN sub.example.com.
$TTL 30
@ SOA ns admin 1 1 1 1 10
@ NS ns
ns A 192.0.2.11
www A 192.0.2.12
"""

LONG = "\n".join(["$ORIGIN long.test.", "$TTL 60", "@ SOA ns1 admin 1 1 1 1 1", "@ NS ns1", "ns1 A 192.0.2.1"]
                 + ["c%d CNAME c%d" % (i, i + 1) for i in range(20)] + ["c20 A 192.0.2.2"]) + "\n"

TRUNCATION = ("$ORIGIN t.test.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n@ MX 10 mx\nsmall A 192.0.2.5\n"
              + "".join("many A 10.0.%d.%d\n" % (i // 256, i % 256) for i in range(40))
              + "".join("mx A 10.1.0.%d\n" % i for i in range(35))
              + "".join('txt TXT "%s"\n' % ("x" * 200 + str(i)) for i in range(12))
              + "".join("ns%d A 10.2.0.%d\n" % (i, i) for i in range(8)) + "".join("@ NS ns%d\n" % i for i in range(8)))

ROOT_ZONE = "$ORIGIN .\n$TTL 60\n@ SOA a.root. b.root. 1 1 1 1 1\n@ NS a.root.\na.root A 192.0.2.200\n"

ZONES = {"example": EXAMPLE, "second": SECOND, "sub": SUB, "long": LONG, "t": TRUNCATION, "root": ROOT_ZONE,
         "golden": (HERE / "example.test.zone").read_text(encoding="utf-8")}

WINDOW = 30_000
VIEWS = {
    "fresh": dict(zones=["example", "second", "long", "t", "golden"], fresh_until=2000, last_current=1000),
    "nested": dict(zones=["example", "second", "sub"], fresh_until=2000, last_current=1000),
    "rooted": dict(zones=["root", "example"], fresh_until=2000, last_current=1000),
    "starting": dict(zones=["example", "second"], fresh_until=0, last_current=0, starting=True),
    "empty": dict(zones=[], fresh_until=0, last_current=0, starting=True),
    "divergent": dict(zones=["example", "second", "sub"], fresh_until=2000, last_current=1000, divergent=["second.org."]),
    "divergent2": dict(zones=["example", "second", "sub"], fresh_until=2000, last_current=1000,
                       divergent=["example.com.", "sub.example.com."]),
}
TIMES = [0, 1000, 1999, 2000, 5000, 31000, 31001, 50000]  # fresh until 2000, stale while now - 1000 <= 30 000

NAMES = ["example.com.", "www.example.com.", "alias.example.com.", "alias2.example.com.", "ext.example.com.", "dangling.example.com.",
         "a.b.c.example.com.", "b.c.example.com.", "c.example.com.", "loop1.example.com.", "other.example.com.", "cross.example.com.",
         "mixed.case.example.com.", "self.example.com.", "sub.example.com.", "ns.sub.example.com.", "www.sub.example.com.",
         "mail.example.com.", "ns1.example.com.", "nothing.example.com.", "second.org.", "www.second.org.", "back.second.org.",
         "mx.second.org.", "c0.long.test.", "c4.long.test.", "c5.long.test.", "c20.long.test.", "t.test.", "many.t.test.",
         "small.t.test.", "txt.t.test.", "example.test.", "www.example.test.", "bigmx.example.test.", "a.root.", ".", "com.",
         "www.other.org.", "org.", "test."]
QTYPES = [TYPE_A] * 6 + [TYPE_AAAA, TYPE_NS, TYPE_NS, TYPE_CNAME, TYPE_SOA, TYPE_MX, TYPE_MX, TYPE_TXT, TYPE_ANY, TYPE_ANY, TYPE_AXFR,
                         TYPE_IXFR, TYPE_OPT, TYPE_PTR, 99, 65535, 0]


def mixed_case(rng, text):
    return "".join(c.upper() if rng.random() < 0.3 else c for c in text)


def name(rng):
    text = rng.choice(NAMES)
    if rng.random() < 0.15:
        text = rng.choice(["x.", "deep.x.", "*.", "\\000."]) + text if text != "." else "x."
    parsed, _ = parse_name(mixed_case(rng, text))
    return parsed


def options(rng):
    """The options of an OPT record: well formed, or cut short or overlong."""
    data = b""
    for _ in range(rng.choice([0, 0, 1, 2])):
        body = rng.randbytes(rng.randrange(6))
        data += rng.choice([10, 15, 8, 65001]).to_bytes(2, "big") + len(body).to_bytes(2, "big") + body
    if rng.random() < 0.15:
        data = data + rng.choice([b"\x00", b"\x00\x0a\x00", b"\x00\x0a\x00\x09ab"])
    return data


def opt_record(rng, clean):
    payload = rng.choice([0, 100, 511, 512, 513, 1232, 1233, 1400, 4096, 65535])
    version = 0 if clean else rng.choice([0] * 3 + [1, 255])
    flags = rng.choice([0, 0, 1 << 15, rng.randrange(1 << 16)])
    owner = ROOT if clean or rng.random() < 0.8 else name(rng)
    extended = 0 if clean else rng.choice([0, 1, 0xFF])
    data = b"" if clean and rng.random() < 0.7 else options(rng)
    return ResourceRecord(owner, TYPE_OPT, payload, extended << 24 | version << 16 | flags, Raw(data))


def query(rng) -> bytes:
    """A query. A clean one is what a resolver sends; a noisy one has a little of everything that is not."""
    clean = rng.random() < 0.6
    header = Header(id=rng.randrange(1 << 16), qr=not clean and rng.random() < 0.05,
                    opcode=0 if clean else rng.choice([0] * 4 + [1, 2, 4, 5, 15]),
                    aa=rng.random() < 0.1, tc=rng.random() < 0.05, rd=rng.random() < 0.5, ra=rng.random() < 0.05,
                    z=rng.choice([0] * 10 + [1, 2, 4, 7]), rcode=0 if clean else rng.choice([0, 3, 15]))
    qclass = CLASS_IN if clean else rng.choice([CLASS_IN] * 4 + [3, 4, 254, 255, 0])
    count = 1 if clean else rng.choice([1] * 6 + [0, 2])
    qtypes = QTYPES[:16] if clean else QTYPES
    questions = tuple(Question(name(rng), rng.choice(qtypes), qclass) for _ in range(count))
    additional = []
    if rng.random() < 0.5:
        additional.append(opt_record(rng, clean))
        if not clean and rng.random() < 0.15:
            additional.append(opt_record(rng, clean))
    if not clean and rng.random() < 0.15:
        additional.insert(rng.randrange(len(additional) + 1), ResourceRecord(name(rng), TYPE_A, CLASS_IN, 60, A(b"\x01\x02\x03\x04")))
    answers = (ResourceRecord(name(rng), TYPE_A, CLASS_IN, 60, A(b"\x05\x06\x07\x08")),) if not clean and rng.random() < 0.1 else ()
    wire, error = encode_message(Message(header, questions, answers, (), tuple(additional)), compress=rng.random() < 0.8)
    assert error is None, error
    if clean:
        return wire
    if rng.random() < 0.3:  # damage it
        data = bytearray(wire)
        for _ in range(rng.randrange(1, 4)):
            data[rng.randrange(len(data))] = rng.randrange(256)
        wire = bytes(data[:rng.randrange(max(1, len(data) - 6), len(data) + 1)])
    elif rng.random() < 0.08:
        wire = rng.randbytes(rng.randrange(40))
    return wire


def resolve_case(view, now, udp, wire, reply):
    return {"op": "resolve", "view": view, "now": now, "udp": udp, "query": wire.hex(), "response": None if reply is None else reply.hex()}


def build() -> str:
    rng = random.Random(18)
    lines = [{"op": "zone", "id": key, "text": text} for key, text in ZONES.items()]
    views = {}
    for key, spec in VIEWS.items():
        line = {"op": "view", "id": key, "zones": spec["zones"], "fresh_until": spec["fresh_until"], "last_current": spec["last_current"],
                "window": WINDOW, "starting": spec.get("starting", False), "divergent": spec.get("divergent", [])}
        lines.append(line)
        zones = {}
        for zone_id in spec["zones"]:
            zone, error = load_zone(ZONES[zone_id])
            assert error is None, (zone_id, error)
            zones[zone.apex] = zone
        views[key] = View(zones=zones, fresh_until=spec["fresh_until"], last_current=spec["last_current"], stale_window_ms=WINDOW,
                          divergent=frozenset(parse_name(d)[0] for d in line["divergent"]), starting=line["starting"])
    weighted = ["fresh"] * 6 + ["nested"] * 3 + ["rooted", "rooted", "divergent", "divergent2", "starting", "empty"]
    for _ in range(8000):
        key = rng.choice(weighted)
        now = rng.choice(TIMES[:5] * 3 + TIMES[5:])
        udp = rng.random() < 0.7
        wire = query(rng)
        reply = resolve(views[key], now, wire, udp)
        lines.append(resolve_case(key, now, udp, wire, reply))
    # Aimed at the additional section and at truncation: the names with NS, MX or big sets, over both transports and every payload.
    big = ["example.com.", "t.test.", "many.t.test.", "txt.t.test.", "second.org.", "self.example.com.", "example.test.",
           "bigmx.example.test.", "sub.example.com.", "mx.second.org.", "mail.example.com."]
    for _ in range(1500):
        key = rng.choice(["fresh", "fresh", "nested", "divergent", "divergent2", "rooted"])
        additional = (opt_record(rng, True),) if rng.random() < 0.5 else ()
        question = Question(parse_name(mixed_case(rng, rng.choice(big)))[0], rng.choice([TYPE_NS, TYPE_MX, TYPE_ANY, TYPE_A, TYPE_TXT]))
        wire, error = encode_message(Message(Header(id=rng.randrange(1 << 16), rd=rng.random() < 0.5), (question,), (), (), additional))
        assert error is None, error
        udp = rng.random() < 0.6
        reply = resolve(views[key], 1000, wire, udp)
        lines.append(resolve_case(key, 1000, udp, wire, reply))
    for _ in range(300):
        wire = query(rng) if rng.random() < 0.8 else rng.randbytes(rng.randrange(20))
        reply = refused(wire)
        lines.append({"op": "refused", "query": wire.hex(), "response": None if reply is None else reply.hex()})
    return "\n".join(json.dumps(line, sort_keys=True, ensure_ascii=False) for line in lines) + "\n"


def main(argv) -> int:
    text = build()
    if "--check" in argv:
        # The text is compared, not the compressed bytes: zlib of another version compresses the same text to other bytes.
        held = gzip.decompress(TARGET.read_bytes()).decode("utf-8") if TARGET.exists() else ""
        if held != text:
            mine, theirs = held.splitlines(), text.splitlines()
            line = next((i for i, (a, b) in enumerate(zip(mine, theirs)) if a != b), min(len(mine), len(theirs)))
            print("%s is out of date at line %d: run tests/golden/build_resolver_cases.py" % (TARGET.name, line + 1), file=sys.stderr)
            return 1
        return 0
    TARGET.write_bytes(gzip.compress(text.encode("utf-8"), mtime=0))
    print("%s: %d bytes, %d cases" % (TARGET.name, TARGET.stat().st_size, text.count("\n")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
