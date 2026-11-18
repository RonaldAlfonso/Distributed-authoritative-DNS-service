"""Builds tests/golden/example.test.zone and tests/golden/vectors.json.

    PYTHONPATH=src python3 tests/golden/build.py          # write both files
    PYTHONPATH=src python3 tests/golden/build.py --check  # fail if the files are out of date

Each vector is a case of docs/testing/test-plan.md section 4.1. The query bytes
and the expectations (``expect``) are written by hand here, from the test plan
and the RFCs. The response bytes are produced by the resolver once and then
frozen in the file, so they catch any later change; they are not an independent
oracle. The independent checks are the hand-written expectations (also run
against ``dig``) and the optional differential test against BIND (test plan
section 4.3).

The file format is described in tests/golden/README.md.
"""
from __future__ import annotations

import json
import pathlib
import sys

from p18.core.codec import CLASS_IN, Header, Message, Question, Raw, ResourceRecord, ROOT, encode_message
from p18.core.masterfile import load_zone
from p18.core.names import parse_name
from p18.core.resolver import resolve
from p18.core.view import View

HERE = pathlib.Path(__file__).resolve().parent
TYPES = {"A": 1, "NS": 2, "CNAME": 5, "SOA": 6, "MX": 15, "TXT": 16, "AAAA": 28, "ANY": 255}

BIG_STRINGS = ["a" * 225, "b" * 225, "c" * 225, "d" * 225]  # one TXT of 900 octets
BIGMX_ADDRESSES = ["10.7.0.%d" % i for i in range(1, 36)]  # 35 x 16 octets: more than 512 octets of additional data

ZONE = (
    "$ORIGIN example.test.\n"
    "$TTL 300\n"
    "@ SOA ns1 hostmaster 2024111701 7200 3600 1209600 120\n"
    "@ NS ns1\n"
    "@ NS ns2\n"
    "@ MX 10 mail\n"
    '@ TXT "v=spf1 -all"\n'
    "ns1 A 192.0.2.1\n"
    "ns2 A 192.0.2.2\n"
    "ns2 AAAA 2001:db8::2\n"
    "mail A 192.0.2.25\n"
    "mail AAAA 2001:db8::25\n"
    "www A 192.0.2.10\n"
    "www A 192.0.2.11\n"
    "v6 AAAA 2001:db8::6\n"
    "alias CNAME www\n"
    "chain1 CNAME chain2\n"
    "chain2 CNAME chain3\n"
    "chain3 CNAME www\n"
    'onlytxt TXT "just text"\n'
    "multi A 192.0.2.50\n"
    "multi MX 5 mail\n"
    'multi TXT "multi" "strings"\n'
    "loop1 CNAME loop2\n"
    "loop2 CNAME loop1\n"
    "big TXT " + " ".join('"%s"' % s for s in BIG_STRINGS) + "\n"
    "bigmx MX 10 bigmx-host\n"
    + "".join("bigmx-host A %s\n" % a for a in BIGMX_ADDRESSES)
)

SOA_TEXT = "ns1.example.test. hostmaster.example.test. 2024111701 7200 3600 1209600 120"
SOA_300 = "example.test. 300 IN SOA " + SOA_TEXT
SOA_120 = "example.test. 120 IN SOA " + SOA_TEXT
MAIL_ADDITIONAL = ["mail.example.test. 300 IN A 192.0.2.25", "mail.example.test. 300 IN AAAA 2001:db8::25"]
BIG_LINE = "big.example.test. 300 IN TXT " + " ".join('"%s"' % s for s in BIG_STRINGS)
WWW_LINES = ["www.example.test. 300 IN A 192.0.2.10", "www.example.test. 300 IN A 192.0.2.11"]


def line(name, ttl, rtype, rdata):
    return "%s %d IN %s %s" % (name, ttl, rtype, rdata)


def opt_record(payload=1232, version=0, do=False):
    return ResourceRecord(ROOT, 41, payload, version << 16 | int(do) << 15, Raw(b""))


def make_query(msg_id, name, qtype="A", qclass=CLASS_IN, rd=False, opcode=0, ad=False, opts=()):
    header = Header(id=msg_id, rd=rd, opcode=opcode, z=0x2 if ad else 0)  # the AD bit is the middle one of the three reserved bits
    wire, error = encode_message(Message(header, (Question(parse_name(name)[0], TYPES[qtype], qclass),), additional=tuple(opts)))
    assert error is None, error
    return wire


CASES: list[dict] = []


def case(cid, behavior, description, query, rcode, flags, counts, answer=(), authority=(), additional=(), transport="udp", dig=None, no_response=False):
    CASES.append(dict(id=cid, behavior=behavior, description=description, transport=transport, query=query,
                      expect=dict(rcode=rcode, flags=flags, counts=list(counts), answer=list(answer), authority=list(authority), additional=list(additional)),
                      dig=dig, no_response=no_response))


def dig_args(name, qtype, *args):
    return dict(name=name, type=qtype, args=list(args))


def define_cases() -> None:
    n = iter(range(0x1001, 0x1100))

    def nid():
        return next(n)

    # Positive answers (R2, B1, B4, B5)
    case("DNS-01", "B1 B4 B5", "A of a name with two A records", make_query(nid(), "www.example.test.", "A"),
         "NOERROR", "qr aa", (1, 2, 0, 0), answer=WWW_LINES, dig=dig_args("www.example.test", "A", "+noedns"))
    case("DNS-02", "R2", "AAAA", make_query(nid(), "v6.example.test.", "AAAA"),
         "NOERROR", "qr aa", (1, 1, 0, 0), answer=["v6.example.test. 300 IN AAAA 2001:db8::6"], dig=dig_args("v6.example.test", "AAAA", "+noedns"))
    case("DNS-03", "R2", "MX with the addresses of the exchange in additional", make_query(nid(), "example.test.", "MX"),
         "NOERROR", "qr aa", (1, 1, 0, 2), answer=["example.test. 300 IN MX 10 mail.example.test."], additional=MAIL_ADDITIONAL,
         dig=dig_args("example.test", "MX", "+noedns"))
    case("DNS-04", "R2", "NS with the addresses of the servers in additional", make_query(nid(), "example.test.", "NS"),
         "NOERROR", "qr aa", (1, 2, 0, 3), answer=["example.test. 300 IN NS ns1.example.test.", "example.test. 300 IN NS ns2.example.test."],
         additional=["ns1.example.test. 300 IN A 192.0.2.1", "ns2.example.test. 300 IN A 192.0.2.2", "ns2.example.test. 300 IN AAAA 2001:db8::2"],
         dig=dig_args("example.test", "NS", "+noedns"))
    case("DNS-05", "R2", "TXT", make_query(nid(), "example.test.", "TXT"),
         "NOERROR", "qr aa", (1, 1, 0, 0), answer=['example.test. 300 IN TXT "v=spf1 -all"'], dig=dig_args("example.test", "TXT", "+noedns"))
    case("DNS-06", "R2", "SOA with every field exact", make_query(nid(), "example.test.", "SOA"),
         "NOERROR", "qr aa", (1, 1, 0, 0), answer=[SOA_300], dig=dig_args("example.test", "SOA", "+noedns"))

    # CNAME (B11)
    case("DNS-07", "B11", "CNAME query on a CNAME name returns the CNAME only", make_query(nid(), "alias.example.test.", "CNAME"),
         "NOERROR", "qr aa", (1, 1, 0, 0), answer=["alias.example.test. 300 IN CNAME www.example.test."], dig=dig_args("alias.example.test", "CNAME", "+noedns"))
    case("DNS-08", "B11", "A query on a CNAME to an A name in the zone: the CNAME, then the A records", make_query(nid(), "alias.example.test.", "A"),
         "NOERROR", "qr aa", (1, 3, 0, 0), answer=["alias.example.test. 300 IN CNAME www.example.test."] + WWW_LINES, dig=dig_args("alias.example.test", "A", "+noedns"))
    case("DNS-09", "B11", "A chain of three CNAMEs", make_query(nid(), "chain1.example.test.", "A"),
         "NOERROR", "qr aa", (1, 5, 0, 0),
         answer=["chain1.example.test. 300 IN CNAME chain2.example.test.", "chain2.example.test. 300 IN CNAME chain3.example.test.",
                 "chain3.example.test. 300 IN CNAME www.example.test."] + WWW_LINES,
         dig=dig_args("chain1.example.test", "A", "+noedns"))
    case("DNS-10", "B11 [proposal]", "Two CNAMEs that point to each other: SERVFAIL, no hang", make_query(nid(), "loop1.example.test.", "A"),
         "SERVFAIL", "qr", (1, 0, 0, 0), dig=dig_args("loop1.example.test", "A", "+noedns"))

    # Negative answers (B6, B7, B8)
    case("DNS-11", "B7 B8", "NODATA: SOA in authority with TTL = min(SOA TTL, MINIMUM)", make_query(nid(), "onlytxt.example.test.", "A"),
         "NOERROR", "qr aa", (1, 0, 1, 0), authority=[SOA_120], dig=dig_args("onlytxt.example.test", "A", "+noedns"))
    case("DNS-12", "B6 B8", "NXDOMAIN with the SOA in authority", make_query(nid(), "nope.example.test.", "A"),
         "NXDOMAIN", "qr aa", (1, 0, 1, 0), authority=[SOA_120], dig=dig_args("nope.example.test", "A", "+noedns"))

    # Names, scope, recursion bits, ANY (B18, B3, B2, B1)
    case("DNS-13", "B18 R3.6", "Mixed-case query name: same answer; the question keeps the query case, the answer keeps the stored case",
         make_query(nid(), "WwW.ExAmPlE.TeSt.", "A"),
         "NOERROR", "qr aa", (1, 2, 0, 0), answer=WWW_LINES,
         dig=dig_args("WwW.ExAmPlE.TeSt", "A", "+noedns"))
    case("DNS-14", "B3 R3.3", "A name outside every zone: REFUSED, no AA", make_query(nid(), "www.other.test.", "A"),
         "REFUSED", "qr", (1, 0, 0, 0), dig=dig_args("www.other.test", "A", "+noedns"))
    case("DNS-15", "B2", "RD set: copied, RA clear, no recursion", make_query(nid(), "www.example.test.", "A", rd=True),
         "NOERROR", "qr aa", (1, 2, 0, 0), answer=WWW_LINES, dig=dig_args("www.example.test", "A", "+noedns", "+recurse"))
    case("DNS-16", "B1 R3.13", "ANY on a name with several types", make_query(nid(), "multi.example.test.", "ANY"),
         "NOERROR", "qr aa", (1, 3, 0, 2),
         answer=["multi.example.test. 300 IN A 192.0.2.50", "multi.example.test. 300 IN MX 5 mail.example.test.", 'multi.example.test. 300 IN TXT "multi" "strings"'],
         additional=MAIL_ADDITIONAL, dig=dig_args("multi.example.test", "ANY", "+noedns"))

    # Opcodes and malformed messages (R3.9, R3.10)
    case("DNS-20a", "R3.9", "Opcode UPDATE", make_query(nid(), "www.example.test.", "A", opcode=5), "NOTIMP", "qr", (1, 0, 0, 0))
    case("DNS-20b", "R3.9", "Opcode NOTIFY", make_query(nid(), "www.example.test.", "A", opcode=4), "NOTIMP", "qr", (1, 0, 0, 0))
    case("DNS-21a", "R3.10", "A 5-byte datagram gets no answer", "0102030405", None, "", (0, 0, 0, 0), no_response=True)
    case("DNS-21b", "R3.10", "A header that announces 500 questions",
         "%04x0000%04x000000000000" % (nid(), 500), "FORMERR", "qr", (0, 0, 0, 0))
    case("DNS-21c", "R3.10", "A name that is a compression pointer to itself",
         "%04x" % nid() + "00000001000000000000" + "c00c00010001", "FORMERR", "qr", (0, 0, 0, 0))
    case("DNS-22", "R3.3", "CH class", make_query(nid(), "www.example.test.", "A", qclass=3), "REFUSED", "qr", (1, 0, 0, 0))

    # EDNS (R3.7, R3.8)
    case("DNS-23", "R3.7 R3.8", "What dig sends by default: RD, AD and an OPT record", make_query(nid(), "www.example.test.", "A", rd=True, ad=True, opts=[opt_record(1232)]),
         "NOERROR", "qr aa", (1, 2, 0, 1), answer=WWW_LINES, dig=dig_args("www.example.test", "A", "+recurse"))
    case("DNS-24a", "R3.7", "OPT version 1 gets BADVERS", make_query(nid(), "www.example.test.", "A", opts=[opt_record(1232, version=1)]),
         "BADVERS", "qr", (1, 0, 0, 1))
    case("DNS-24b", "R3.7", "Two OPT records get FORMERR, with the question echoed and no OPT",
         make_query(nid(), "www.example.test.", "A", opts=[opt_record(), opt_record()]), "FORMERR", "qr", (1, 0, 0, 0))
    case("DNS-25", "R3.7", "A requested payload of 100 counts as 512: the 900-octet TXT is truncated",
         make_query(nid(), "big.example.test.", "TXT", opts=[opt_record(100)]), "NOERROR", "qr aa tc", (1, 0, 0, 1))

    # Size, truncation, TCP (B14, B15, B16)
    case("DNS-30a", "B14 B15", "A TXT set of 900 octets over UDP without EDNS: TC", make_query(nid(), "big.example.test.", "TXT"),
         "NOERROR", "qr aa tc", (1, 0, 0, 0), dig=dig_args("big.example.test", "TXT", "+noedns", "+ignore"))
    case("DNS-30b", "B14 B16", "The same query over TCP returns the whole set", make_query(nid(), "big.example.test.", "TXT"),
         "NOERROR", "qr aa", (1, 1, 0, 0), answer=[BIG_LINE], transport="tcp", dig=dig_args("big.example.test", "TXT", "+noedns", "+tcp"))
    case("DNS-31a", "B15", "The answer fits but the additional data does not: TC clear, additional left out", make_query(nid(), "bigmx.example.test.", "MX"),
         "NOERROR", "qr aa", (1, 1, 0, 0), answer=["bigmx.example.test. 300 IN MX 10 bigmx-host.example.test."], dig=dig_args("bigmx.example.test", "MX", "+noedns"))
    case("DNS-31b", "B15 B16", "Over TCP the additional data is all there", make_query(nid(), "bigmx.example.test.", "MX"),
         "NOERROR", "qr aa", (1, 1, 0, 35), answer=["bigmx.example.test. 300 IN MX 10 bigmx-host.example.test."],
         additional=["bigmx-host.example.test. 300 IN A %s" % a for a in BIGMX_ADDRESSES], transport="tcp", dig=dig_args("bigmx.example.test", "MX", "+noedns", "+tcp"))
    case("DNS-32", "B16", "An ordinary query over TCP", make_query(nid(), "www.example.test.", "A"),
         "NOERROR", "qr aa", (1, 2, 0, 0), answer=WWW_LINES, transport="tcp", dig=dig_args("www.example.test", "A", "+noedns", "+tcp"))


def build() -> dict:
    zone, error = load_zone(ZONE)
    assert error is None, error
    view = View(zones={zone.apex: zone}, fresh_until=2**62, last_current=0, stale_window_ms=0)
    define_cases()
    vectors = []
    for c in CASES:
        query = bytes.fromhex(c["query"]) if isinstance(c["query"], str) else c["query"]
        reply = resolve(view, 0, query, udp=c["transport"] == "udp")
        assert (reply is None) == c["no_response"], c["id"]
        vectors.append(dict(id=c["id"], behavior=c["behavior"], description=c["description"], transport=c["transport"],
                            query=query.hex(), response=reply.hex() if reply is not None else None, expect=c["expect"], dig=c["dig"]))
    return {"zone": "example.test.zone", "vectors": vectors}


def main(argv) -> int:
    document = json.dumps(build(), indent=1) + "\n"
    files = {HERE / "example.test.zone": ZONE, HERE / "vectors.json": document}
    if "--check" in argv:
        stale = [p.name for p, text in files.items() if not p.exists() or p.read_text() != text]
        if stale:
            print("out of date: " + ", ".join(stale), file=sys.stderr)
            return 1
        return 0
    for path, text in files.items():
        path.write_text(text)
    print("wrote %s" % ", ".join(p.name for p in files))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
