"""Builds tests/golden/masterfile-cases.jsonl.gz: what masterfile.py does with many seeded inputs, for the Go port to repeat.

    PYTHONPATH=src python3 tests/golden/build_masterfile_cases.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_masterfile_cases.py --check  # fail if it is out of date

The inputs are seeded: zone files built from pieces that are mostly valid and often not (bad names, TTLs, classes, types, rdata,
directives, quotes, parentheses, line endings), random character soups, and single values for the helpers of the administrative
interface. Each line is one case, with the result under ``ok`` or ``error``:

- ``load``: a ``text``, an ``origin`` (null for none) and a ``version``; what ``load_zone`` gives. ``ok`` holds the zone written back by
  ``format_zone``, its digest sum (64 hex digits), its record count and its record sets in the order the zone keeps them; ``error`` is
  ``[code, detail]``.
- ``rdata``: a ``type``, a ``text`` and an ``origin``; what ``parse_rdata_text`` gives (the value, and the value written back by
  ``format_rdata``) or its error.
- ``name``: a ``text`` and an ``origin``; what ``parse_name_text`` gives (the labels and the name written back) or its error.
- ``time``: a JSON ``value``; what ``parse_time`` gives, as a decimal string, capped at 2^64 - 1 (the Go port saturates there), or null.
- ``type``: a ``text``; what ``type_number`` gives, or null.
- ``aaaa``: an address as ``hex``; what ``format_rdata`` writes for it.

Not covered, on purpose: digits other than ASCII in a time with units (Python's \\d reads them, the Go port does not), text that is not
UTF-8 (Python never receives it) and an empty origin string (the Go port takes "" as no origin). The Go test is
native/internal/zone/masterfile_cases_test.go.
"""
from __future__ import annotations

import gzip
import json
import pathlib
import random
import sys

from p18.core.codec import AAAA, MX, SOA, TXT, A, NameData
from p18.core.masterfile import format_rdata, format_zone, load_zone, parse_name_text, parse_rdata_text, parse_time, type_number
from p18.core.names import parse_name

HERE = pathlib.Path(__file__).resolve().parent
TARGET = HERE / "masterfile-cases.jsonl.gz"
CAP = 2**64 - 1


def name_json(name):
    return [label.hex() for label in name.labels]


def rdata_json(rd):
    kind = type(rd).__name__
    if isinstance(rd, (A, AAAA)):
        return [kind, rd.address.hex()]
    if isinstance(rd, NameData):
        return [kind, name_json(rd.name)]
    if isinstance(rd, MX):
        return [kind, rd.preference, name_json(rd.exchange)]
    if isinstance(rd, SOA):
        return [kind, name_json(rd.mname), name_json(rd.rname), rd.serial, rd.refresh, rd.retry, rd.expire, rd.minimum]
    if isinstance(rd, TXT):
        return [kind, [s.hex() for s in rd.strings]]
    raise TypeError(kind)


def origin_name(text):
    return None if text is None else parse_name(text)[0]


# --- the pieces of a zone file ----------------------------------------------------------------------------------------------------------

GOOD_OWNERS = ["@", "www", "WwW", "mail", "a.b.c", "x.example.com.", "sub.example.com.", "ns1", "deep.er.name", "a\\.b", "sp\\032ace",
               "\\255x", "Mixed.Case", "-dash", "under_score", "t", "v6"]
BAD_OWNERS = ["a..b", "a.other.org.", "*.wild", "w*", "\\", "a\\", "\\25", "\\256", "\"q\"", "a" * 64, ".", "@x", "\u00dcn\u00ef",
              "ex\\ample", "..", "a.", "\\.", "x" * 63 + "." + "y" * 63 + "." + "z" * 63 + "." + "w" * 63, "example.com", '""']
GOOD_TTLS = ["", "", "", "300", "0", "60", "1h", "1h30m", "1W", "2d", "2147483647", "3600s", "1w1d1h1m1s"]
BAD_TTLS = ["2147483648", "99999999999999999999", "999999999999999999999", "99999999999999999999w", "1x", "h", "5m5", "\"300\"",
            "4294967296s", "1" + "1s" * 40, "-1", "1.5"]
GOOD_CLASSES = ["", "", "IN", "in", "In"]
BAD_CLASSES = ["CH", "hs", "NONE", "any", "cs", "\u0131n", "IN IN", "CLASS1", "hS"]
GOOD_TYPES = ["A", "a", "AAAA", "NS", "CNAME", "MX", "TXT", "txt", "Mx"]
BAD_TYPES = ["PTR", "LOC", "\u017foa", "TYPE1", "\"A\"", "SRV", "SOA", "soa", "ANY", "*"]


def compressed(words):
    """The longest run of two or more zero hextets as "::". Written here, not taken from ipaddress, whose text of the IPv4-mapped
    addresses changed in the patch releases of 2025: the inputs must not depend on the release that builds them."""
    hextets = ["%x" % w for w in words]
    best, best_len, start = -1, 0, -1
    for i, h in enumerate(hextets):
        if h != "0":
            start = -1
            continue
        start = i if start == -1 else start
        if i - start + 1 > best_len:
            best, best_len = start, i - start + 1
    if best_len < 2:
        return ":".join(hextets)
    return ":".join(hextets[:best]) + "::" + ":".join(hextets[best + best_len:])


def ipv6_text(rng):
    """An IPv6 address as text: valid in several spellings, often damaged."""
    words = [rng.choice([0, 0, 0, 1, 0xFFFF, 0xDB8, 0x2001, rng.randrange(0x10000)]) for _ in range(8)]
    packed = b"".join(w.to_bytes(2, "big") for w in words)
    form = rng.randrange(5)
    if form == 0:
        text = ":".join("%04x" % w for w in words)
    elif form == 1:
        text = compressed(words)
    elif form == 2:
        text = ":".join("%x" % w for w in words)
    elif form == 3:
        text = compressed(words).upper()
    else:
        v4 = ".".join(str(b) for b in packed[12:])
        text = ":".join("%x" % w for w in words[:6]) + ":" + v4
        if rng.random() < 0.5:
            text = "::" + ("ffff:" if rng.random() < 0.5 else "") + v4
    if rng.random() < 0.4:
        damage = rng.randrange(9)
        if damage == 0:
            text += "%eth0"
        elif damage == 1:
            text += "/64"
        elif damage == 2:
            text = text.replace(":", "::", 1)
        elif damage == 3 and text:
            i = rng.randrange(len(text))
            text = text[:i] + text[i + 1:]
        elif damage == 4:
            i = rng.randrange(len(text) + 1)
            text = text[:i] + rng.choice(":.g0f+-_ x1") + text[i:]
        elif damage == 5:
            text = ":" + text
        elif damage == 6:
            text = text + ":"
        elif damage == 7:
            text = text.replace(".", ".0", 1)
        else:
            text = rng.choice(["", ":", "::::", "1:2", "12345::", "::0x1", "::1_0", "::+1", "1.2.3.4", "::1.2.3", "::256.0.0.0",
                               "1:2:3:4:5:6:7:8:9", "1::2::3", ":1::2", "1::2:", "::\u0661"])
    return text


def name_text(rng):
    return rng.choice(GOOD_OWNERS if rng.random() < 0.93 else BAD_OWNERS)


def rdata_text(rng, kind):
    """The rdata of one record, as text, for the type word kind."""
    upper = kind.upper()
    if upper == "A":
        return rng.choice(["192.0.2.1", "192.0.2.2", "10.0.0.010", "0.0.0.0", "255.255.255.255"] * 6 +
                          ["256.1.1.1", "1.2.3", "1.2.3.4 5", "", "\u0661.2.3.4", "0x1.2.3.4", "1.2.3.4.", "1..2.3", "1.2.3.0001",
                           "\"1.2.3.4\""])
    if upper == "AAAA":
        return ipv6_text(rng)
    if upper in ("NS", "CNAME"):
        return rng.choice([name_text(rng)] * 10 + ["", "a b"])
    if upper == "MX":
        pref = rng.choice(["10", "0", "65535", "20"] * 6 + ["65536", "ten", "-1", "99999999999999999999", "1h", "\"5\""])
        return rng.choice([pref + " " + name_text(rng)] * 14 + [pref, ""])
    if upper == "SOA":
        fields = [name_text(rng), name_text(rng)] + [rng.choice(["1", "2024010101", "3600", "1h", "10m", "4294967295"]) for _ in range(5)]
        if rng.random() < 0.3:
            fields[rng.randrange(7)] = rng.choice(["4294967296", "x", "1h" if rng.random() < 0.5 else "1y", "-1", "\"1\""])
        if rng.random() < 0.15:
            del fields[rng.randrange(7)]
        if rng.random() < 0.3:
            fields.insert(rng.randrange(8), "(")
            fields.append(")")
        return " ".join(fields)
    good = ['"hello"', "bare", '"a b" "c"', '"\\"q\\""', '"\\255\\000"', '"x" ""', '"\u00e9"', '"(p)"', '"tab\\009end"', "x\\;y",
            "\\\\", '""', "semi;colon"]
    bad = ['"\\256"', '"\\1"', '"' + "a" * 256 + '"', "\\1x", '"a\\', "w\"q\""]
    count = rng.choice([0] + [1] * 6 + [2] * 3 + [3] * 2)
    return " ".join(rng.choice(good if rng.random() < 0.9 else bad) for _ in range(count))


def record(rng, blank_ok):
    """One record line: owner, TTL and class in either order, type, rdata."""
    owner = "   " if blank_ok and rng.random() < 0.15 else name_text(rng)
    ttl = rng.choice(GOOD_TTLS if rng.random() < 0.97 else BAD_TTLS)
    klass = rng.choice(GOOD_CLASSES if rng.random() < 0.97 else BAD_CLASSES)
    kind = rng.choice(GOOD_TYPES if rng.random() < 0.97 else BAD_TYPES)
    middle = [ttl, klass] if rng.random() < 0.5 else [klass, ttl]
    rdata = rdata_text(rng, kind)
    if rng.random() < 0.1:
        rdata = "( " + rdata.replace(" ", "\n  ", 1) + " )"
    line = owner + " " + " ".join([w for w in middle if w] + [kind, rdata])
    if rng.random() < 0.1:
        line += " ; a comment ( \" with odd characters"
    return line


def directive(rng):
    return rng.choice(["$ORIGIN example.com.", "$ORIGIN sub", "$origin sub.example.com.", "$TTL 300", "$ttl 1h", "$TTL 0",
                       "$TTL 2147483648", "$TTL", "$TTL 1 2", "$TTL x", "$ORIGIN", "$ORIGIN a b", "$ORIGIN a..b", "$INCLUDE other.zone",
                       "$GENERATE 1-3 h$ A 192.0.2.$", "$ORIGIN @", "\"$TTL\" 60", "$", "$TTL \"60\""])


HEADS = [
    "$ORIGIN example.com.\n$TTL 300\n@   IN SOA ns1 admin ( 2024010101 ; serial\n                       1h 10m 1d 5m )\n    IN NS ns1\n",
    "$ORIGIN example.com.\n@ 600 IN SOA ns1 admin 1 1 1 1 1\n@ IN NS ns1\n",
    "@ 300 IN SOA ns1 admin 1 1 1 1 1\n@ 300 IN NS ns1\n",
    "$ORIGIN example.com.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\n@ NS ns2.example.net.\n",
    "$TTL 60\nexample.com. SOA ns1.example.com. admin.example.com. 1 1h 1h 1w 1h\nexample.com. NS ns1.example.com.\n",
]


# The texts of tests/test_masterfile.py and a few more, so that every refusal of zone.py is reached at least once.
FIXED = [HEADS[0] + tail for tail in [
    "www        A     192.0.2.1\n           A     192.0.2.2\n           AAAA  2001:db8::1\n"
    "alias      CNAME www\n@          MX    10 mail\n",
    "$ORIGIN sub.example.com.\nhost A 192.0.2.5\n$ORIGIN example.com.\nbox A 192.0.2.6\n",
    "a 1h IN A 192.0.2.1\nb IN 2d A 192.0.2.2\nc 1w1d A 192.0.2.3\nd 0 A 192.0.2.4\ne IN A 192.0.2.5\n",
    't1 TXT "v=spf1 -all" "second ; not a comment"\nt2 TXT bare\n'
    't3 TXT "say \\"hi\\" \\\\ done" "tab\\009end" ""\nt4 TXT "(not a paren)"\n',
    "WwW A 192.0.2.1\nwww A 192.0.2.1\nwww TXT hello\na\\.b A 192.0.2.1\nsp\\032ace A 192.0.2.2\na.b.c A 192.0.2.1\n",
    "www CNAME other\nwww A 192.0.2.1\n", "@ CNAME other\n", "sub NS ns.sub\n", "*.wild A 192.0.2.1\n", "a.other.org. A 192.0.2.1\n",
    "other.example.com. SOA ns1 admin 1 1 1 1 1\n", "www 60 A 192.0.2.1\nwww 120 A 192.0.2.2\n", "x A 192.0.2.1\nx A 192.0.2.1\n",
    "big TXT " + " ".join(['"' + "a" * 255 + '"'] * 70) + "\n", "many A " + "\nmany A ".join("10.0.0.%d" % i for i in range(65)) + "\n",
    "@ CNAME other\n@ A 192.0.2.1\n", "w*x A 192.0.2.1\n", "x.\\* A 192.0.2.1\n",
]] + ["$ORIGIN example.com.\n$TTL 60\n@ NS ns1\n", "$ORIGIN example.com.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n",
      "$ORIGIN example.com.\n@ SOA ns1 admin 1 1 1 1 1\n", "$TTL 2147483648\n", "", "; nothing here\n\n   \n", "  A 192.0.2.1\n",
      HEADS[0].replace("\n", "\r\n") + "\r\n\r\nwww in a 192.0.2.1\r\n",
      "$ORIGIN example.test.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n"
      "weird\\;one CNAME target\\(x\\)\ntarget\\(x\\) A 192.0.2.2\n"]


def zone_text(rng):
    lines = []
    if rng.random() < 0.85:
        lines.append(rng.choice(HEADS).rstrip("\n"))
    for _ in range(rng.randint(0, 6)):
        lines.append(directive(rng) if rng.random() < 0.06 else record(rng, bool(lines)))
        if rng.random() < 0.05:
            lines.append(rng.choice(["", "   ", "; only a comment", "\t"]))
    text = "\n".join(lines) + rng.choice(["\n", "\n", ""])
    if rng.random() < 0.1:
        text = text.replace("\n", "\r\n")
    if rng.random() < 0.05:
        text = text.replace(" ", "\t")
    if rng.random() < 0.1 and text:
        i = rng.randrange(len(text))
        text = text[:i] + rng.choice(["(", ")", "\"", "\\", ";", "\n", " ", "\\\n", "\\0", "@", "$"]) + text[i:]
    return text


def soup(rng):
    alphabet = ["a", "b", "1", "0", " ", "\t", "\n", "\r", "(", ")", "\"", "\\", ";", "@", "$", ".", "IN", "A", "SOA", "NS", "TXT",
                "\u00e9", "60", "1h", "192.0.2.1", "::1"]
    return "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 40)))


# --- the cases --------------------------------------------------------------------------------------------------------------------------


def load_case(text, origin, version):
    zone, error = load_zone(text, origin, version)
    case = {"op": "load", "text": text, "origin": origin, "version": version}
    if error:
        return {**case, "error": [error.code, error.detail]}
    rrsets = [[rs.name.to_text(), rs.rtype, rs.ttl, [rdata_json(rd) for rd in rs.rdata]] for rs in zone.rrsets()]
    return {**case, "ok": {"text": format_zone(zone), "sum": "%064x" % zone.digest_sum, "records": zone.record_count, "rrsets": rrsets}}


def load_cases(rng):
    origins = [None] * 10 + ["example.com."] * 8 + ["example.net", "bad..name", ".", "\\255."]
    yield load_case((HERE / "example.test.zone").read_text(encoding="utf-8"), None, 0)
    for text in FIXED:
        yield load_case(text, None, 0)
    for _ in range(4000):
        yield load_case(zone_text(rng), rng.choice(origins), rng.choice([0, 0, 1, 12, 2**40]))
    for _ in range(300):
        yield load_case(soup(rng), rng.choice(origins), 0)


def rdata_case(rtype, text, origin):
    value, error = parse_rdata_text(rtype, text, origin_name(origin))
    case = {"op": "rdata", "type": rtype, "text": text, "origin": origin}
    return {**case, "error": error} if error else {**case, "ok": [rdata_json(value), format_rdata(rtype, value)]}


def rdata_cases(rng):
    kinds = {1: "A", 28: "AAAA", 2: "NS", 5: "CNAME", 15: "MX", 6: "SOA", 16: "TXT", 12: "PTR"}
    for _ in range(3000):
        rtype = rng.choice(list(kinds))
        text = rdata_text(rng, kinds[rtype]) if rng.random() < 0.9 else soup(rng)
        yield rdata_case(rtype, text, rng.choice([None, "example.com.", "example.com."]))
    for _ in range(1500):
        yield rdata_case(28, ipv6_text(rng), None)


def name_cases(rng):
    pieces = ["a", "b", "\\", ".", "@", "0", "9", "\\0", "\\.", "\u00e9", " ", "*", "(", "\u00dc", "\\255", "\\256", "x" * 63]
    for text in GOOD_OWNERS + BAD_OWNERS:
        for origin in (None, "example.com."):
            yield name_case(text, origin)
    for _ in range(1500):
        text = "".join(rng.choice(pieces) for _ in range(rng.randint(0, 8)))
        yield name_case(text, rng.choice([None, "example.com.", "example.com.", "."]))


def name_case(text, origin):
    name, error = parse_name_text(text, origin_name(origin))
    case = {"op": "name", "text": text, "origin": origin}
    return {**case, "error": error} if error else {**case, "ok": [name_json(name), name.to_text()]}


def time_cases(rng):
    values = [0, 300, -1, 2**63 - 1, -(2**63), True, False, None, [], {}, "", "300", "1h", "1h30m", "1w", "1x", "soon", "1H", "0s",
              "99999999999999999999", "999999999999999999999", "99999999999999999999w", "1" * 20 + "w" + "1" * 20 + "d", "1h1h",
              "h1", " 1", "1 ", "+1", "\u00e9"]
    for _ in range(300):
        values.append("".join(rng.choice("0123456789smhdwSMHDWx ") for _ in range(rng.randint(1, 12))))
    for value in values:
        seconds = parse_time(value)
        yield {"op": "time", "value": value, "ok": None if seconds is None else str(min(seconds, CAP))}


def type_cases():
    for text in ["A", "a", "AAAA", "aaaa", "Ns", "CNAME", "soa", "MX", "txt", "PTR", "", "ANY", "\u017foa", "\u0131n", "TXT ", "TYPE1"]:
        yield {"op": "type", "text": text, "ok": type_number(text)}


def aaaa_cases(rng):
    for _ in range(1000):
        address = b"".join(rng.choice([b"\0\0", b"\0\0", b"\0\1", b"\xff\xff", rng.randbytes(2)]) for _ in range(8))
        yield {"op": "aaaa", "hex": address.hex(), "ok": format_rdata(28, AAAA(address))}


def build() -> str:
    rng = random.Random(18)
    lines = []
    for producer in (load_cases(rng), rdata_cases(rng), name_cases(rng), time_cases(rng), type_cases(), aaaa_cases(rng)):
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
            print("%s is out of date at line %d: run tests/golden/build_masterfile_cases.py" % (TARGET.name, line + 1), file=sys.stderr)
            return 1
        return 0
    TARGET.write_bytes(gzip.compress(text.encode("utf-8"), mtime=0))
    print("%s: %d bytes, %d cases" % (TARGET.name, TARGET.stat().st_size, text.count("\n")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
