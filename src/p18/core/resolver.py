"""Authoritative resolver (component C3).

``resolve(view, now_ms, query, udp)`` is a pure function of a published view,
the time and the bytes of a query. It returns the bytes of the response, or
``None`` when the right answer is to say nothing (a datagram too short to hold
a header, or one that is itself a response). It never raises on any input.

What it answers (RQ-01 R3, standards survey B1 to B21):

- The nearest hosted zone of the query name is the one that answers. Names
  outside every hosted zone get REFUSED. A name with data gets the whole record
  set, a name without data of the type gets NOERROR with no answer, and a name
  that does not exist gets NXDOMAIN, both with the zone SOA in the authority
  section (TTL is the smaller of the SOA TTL and its MINIMUM, RFC 2308).
  A name that only has names below it exists (RFC 8020).
- A CNAME is followed inside the zones this node hosts. A loop, or a chain
  longer than MAX_CNAME_CHAIN, is SERVFAIL. QTYPE CNAME and ANY do not follow.
- NS and MX answers bring the addresses of their targets in the additional
  section when this node hosts them.
- RD is copied and RA is cleared. The reserved header bits (AD, CD) are
  accepted and cleared. Opcodes other than QUERY get NOTIMP, classes other than
  IN get REFUSED, zone transfers get REFUSED, and a message that cannot be read
  gets FORMERR.
- Minimal EDNS(0) (RFC 6891): one OPT record is answered with an OPT of version
  0, unknown options and the DO bit are ignored, a second OPT or a damaged one
  is FORMERR, and a version above 0 is BADVERS.
- Over TCP a response is limited to 65 535 octets, the most its length prefix can say, and is cut down like a UDP one.
- Over UDP a response is limited to 512 octets, or to the size the client
  announced, between 512 and EDNS_PAYLOAD. Additional records go first. If an
  answer record set still does not fit, TC is set and whole record sets are
  removed from the end.
- The regime of the view decides whether the node may answer from its data
  (docs/design/semantics.md section 6): Starting is SERVFAIL, Expired is
  SERVFAIL for hosted names and REFUSED for others, a divergent zone is
  SERVFAIL, and Fresh and Stale answer. Extended errors (RFC 8914) are added
  only when the query carried an OPT record.
"""
from __future__ import annotations

from dataclasses import dataclass

from .codec import (
    CLASS_IN,
    OPCODE_QUERY,
    RCODE_FORMERR,
    RCODE_NOERROR,
    RCODE_NOTIMP,
    RCODE_NXDOMAIN,
    RCODE_REFUSED,
    RCODE_SERVFAIL,
    ROOT,
    TYPE_A,
    TYPE_AAAA,
    TYPE_CNAME,
    TYPE_MX,
    TYPE_NS,
    Header,
    Message,
    Question,
    Raw,
    ResourceRecord,
    decode_message,
    encode_message,
)
from .names import Name
from .view import Regime, View, regime
from .zone import RRset, Zone

TYPE_OPT = 41
TYPE_IXFR = 251
TYPE_AXFR = 252
TYPE_ANY = 255

RCODE_BADVERS = 16

MIN_UDP_SIZE = 512
EDNS_PAYLOAD = 1232  # the size this server announces and the most it sends over UDP [proposal]
MAX_TCP_SIZE = 65535  # a reply over TCP has a two-octet length in front of it: nothing larger can be sent, so it is cut down like a UDP one
MAX_CNAME_CHAIN = 16

EDE_OTHER = 0
EDE_NOT_READY = 14
EDE_NOT_AUTHORITATIVE = 20
EDE_INVALID_DATA = 24

_EDE_OPTION = 15
_HEADER_BYTES = 12


@dataclass(slots=True)
class _Reply:
    rcode: int
    aa: bool = False
    answer: list | None = None
    authority: list | None = None
    additional: list | None = None
    ede: tuple | None = None  # (info code, text)

    def __post_init__(self) -> None:
        self.answer = [] if self.answer is None else self.answer
        self.authority = [] if self.authority is None else self.authority
        self.additional = [] if self.additional is None else self.additional


@dataclass(frozen=True, slots=True)
class _Edns:
    payload: int
    version: int


def _options_well_formed(data: bytes) -> bool:
    pos = 0
    while pos < len(data):
        if pos + 4 > len(data):
            return False
        pos += 4 + int.from_bytes(data[pos + 2:pos + 4], "big")
    return pos == len(data)


def _opt_record(edns: _Edns | None, reply: _Reply) -> ResourceRecord | None:
    if edns is None:
        return None
    options = b""
    if reply.ede is not None:
        code, text = reply.ede
        body = code.to_bytes(2, "big") + text.encode("utf-8")
        options = _EDE_OPTION.to_bytes(2, "big") + len(body).to_bytes(2, "big") + body
    extended = reply.rcode >> 4
    return ResourceRecord(ROOT, TYPE_OPT, EDNS_PAYLOAD, extended << 24, Raw(options))


def _flatten(sets) -> tuple:
    return tuple(record for rrset in sets for record in rrset.records())


def _render(request: _Request, reply: _Reply, answer, authority, additional, tc: bool) -> bytes | None:
    opt = _opt_record(request.edns, reply)
    extra = _flatten(additional) + ((opt,) if opt is not None else ())
    message = Message(
        Header(id=request.id, qr=True, opcode=request.opcode, aa=reply.aa, tc=tc, rd=request.rd, rcode=reply.rcode & 0xF),
        request.questions,
        _flatten(answer),
        _flatten(authority),
        extra,
    )
    wire, error = encode_message(message)
    return None if error else wire


def _fit(request: _Request, reply: _Reply, limit: int | None) -> bytes:
    """Render the reply and, over UDP, cut it down to the limit: additional records first, then answer sets."""
    answer, authority, additional = list(reply.answer), list(reply.authority), list(reply.additional)
    wire = _render(request, reply, answer, authority, additional, False)
    if wire is None:
        return _simple(request.id, request.opcode, request.rd, RCODE_SERVFAIL)
    if limit is None or len(wire) <= limit:
        return wire
    if additional:
        shorter = _render(request, reply, answer, authority, [], False)
        if shorter is not None and len(shorter) <= limit:
            return shorter
    authority = []
    while True:
        shorter = _render(request, reply, answer, authority, [], True)
        if shorter is None:
            return _simple(request.id, request.opcode, request.rd, RCODE_SERVFAIL)
        if len(shorter) <= limit or not answer:
            return shorter
        answer.pop()


def _simple(msg_id: int, opcode: int, rd: bool, rcode: int) -> bytes:
    """A header-only response, for messages from which nothing else can be read."""
    flags = 1 << 15 | opcode << 11 | int(rd) << 8 | rcode
    return msg_id.to_bytes(2, "big") + flags.to_bytes(2, "big") + bytes(8)


def refused(query: bytes) -> bytes | None:
    """A header-only REFUSED for a datagram the node has no room to process (R3.12).

    Reads only the header. Returns None for a datagram that is too short or is itself a response.
    """
    if len(query) < _HEADER_BYTES or query[2] & 0x80:
        return None
    flags = int.from_bytes(query[2:4], "big")
    return _simple(int.from_bytes(query[0:2], "big"), flags >> 11 & 0xF, bool(flags >> 8 & 1), RCODE_REFUSED)


@dataclass(slots=True)
class _Request:
    id: int
    opcode: int
    rd: bool
    questions: tuple
    edns: _Edns | None


def _find_zone(zones, name: Name) -> Zone | None:
    node = name
    while True:
        zone = zones.get(node)
        if zone is not None:
            return zone
        if not node.key:
            return None
        node = node.parent()


def _soa_for_authority(zone: Zone) -> RRset:
    soa = zone.soa
    return RRset(soa.name, soa.rtype, min(soa.ttl, soa.rdata[0].minimum), soa.rdata)


def _address_sets(zones, divergent, rrsets) -> list:
    """Addresses of the NS and MX targets that this node hosts, without repeats."""
    found: list[RRset] = []
    for rrset in rrsets:
        if rrset.rtype not in (TYPE_NS, TYPE_MX):
            continue
        for rd in rrset.rdata:
            target = rd.name if rrset.rtype == TYPE_NS else rd.exchange
            zone = _find_zone(zones, target)
            if zone is None or zone.apex in divergent:
                continue
            for rtype in (TYPE_A, TYPE_AAAA):
                candidate = zone.rrset(target, rtype)
                if candidate is not None and candidate not in found and candidate not in rrsets:
                    found.append(candidate)
    return found


def _answer_from_zones(zones, divergent, zone: Zone, qname: Name, qtype: int) -> _Reply:
    answer: list[RRset] = []
    seen: set = set()
    name = qname
    while True:
        if not zone.name_exists(name):
            return _Reply(RCODE_NXDOMAIN, True, answer, [_soa_for_authority(zone)])
        here = zone.rrsets_at(name)
        cname = here.get(TYPE_CNAME)
        if cname is not None and qtype not in (TYPE_CNAME, TYPE_ANY):
            answer.append(cname)
            seen.add(name)
            target = cname.rdata[0].name
            next_zone = _find_zone(zones, target)
            if len(seen) > MAX_CNAME_CHAIN or target in seen:
                return _Reply(RCODE_SERVFAIL, False, ede=(EDE_OTHER, "CNAME loop"))
            if next_zone is None or next_zone.apex in divergent:
                return _Reply(RCODE_NOERROR, True, answer, additional=_address_sets(zones, divergent, answer))
            name, zone = target, next_zone
            continue
        if qtype == TYPE_ANY:
            matches = [here[rtype] for rtype in sorted(here)]  # by type: the order a replica built its zone in is not the answer's business
        else:
            match = here.get(qtype)
            matches = [match] if match is not None else []
        answer.extend(matches)
        if matches:
            return _Reply(RCODE_NOERROR, True, answer, additional=_address_sets(zones, divergent, answer))
        return _Reply(RCODE_NOERROR, True, answer, [_soa_for_authority(zone)])


def _regime_reply(view: View, state: Regime, zone: Zone | None) -> _Reply | None:
    """The answer the regime forces, or None if the node may answer from its data."""
    if state is Regime.STARTING:
        return _Reply(RCODE_SERVFAIL, False, ede=(EDE_NOT_READY, "node is starting"))
    if zone is None:
        return _Reply(RCODE_REFUSED, False, ede=(EDE_NOT_AUTHORITATIVE, "not authoritative for this name"))
    if state is Regime.EXPIRED or zone.apex in view.divergent:
        return _Reply(RCODE_SERVFAIL, False, ede=(EDE_INVALID_DATA, "zone data is not current"))
    return None


def resolve(view: View, now_ms: int, query: bytes, udp: bool = True) -> bytes | None:
    """Answer one query. ``udp`` selects the size limit of the transport."""
    if len(query) < _HEADER_BYTES:
        return None
    msg_id = int.from_bytes(query[0:2], "big")
    flags = int.from_bytes(query[2:4], "big")
    if flags & 0x8000:
        return None  # a response, not a query: never answer it
    opcode = flags >> 11 & 0xF
    rd = bool(flags >> 8 & 1)
    message, _ = decode_message(query)
    if message is None:
        return _simple(msg_id, opcode, rd, RCODE_NOTIMP if opcode != OPCODE_QUERY else RCODE_FORMERR)
    request = _Request(msg_id, opcode, rd, message.questions if len(message.questions) == 1 else (), None)

    opts = [r for r in message.additional if r.rtype == TYPE_OPT]
    if opts:
        opt = opts[0]
        if len(opts) > 1 or opt.name != ROOT or not _options_well_formed(opt.rdata.data):
            return _fit(request, _Reply(RCODE_FORMERR), None)  # no OPT, but the question is echoed so the client can match it
        request.edns = _Edns(opt.rclass, opt.ttl >> 16 & 0xFF)
    if request.edns is not None and request.edns.version > 0:
        return _fit(request, _Reply(RCODE_BADVERS), None)
    if opcode != OPCODE_QUERY:
        return _fit(request, _Reply(RCODE_NOTIMP), None)
    if len(message.questions) != 1:
        return _simple(msg_id, opcode, rd, RCODE_FORMERR)

    question: Question = message.questions[0]
    if question.qtype == TYPE_OPT:
        return _fit(request, _Reply(RCODE_FORMERR), None)
    limit = MAX_TCP_SIZE
    if udp:
        limit = MIN_UDP_SIZE
        if request.edns is not None:
            limit = min(max(request.edns.payload, MIN_UDP_SIZE), EDNS_PAYLOAD)
    if question.qclass != CLASS_IN or question.qtype in (TYPE_AXFR, TYPE_IXFR):
        return _fit(request, _Reply(RCODE_REFUSED), limit)

    zone = _find_zone(view.zones, question.name)
    forced = _regime_reply(view, regime(view, now_ms), zone)
    if forced is not None:
        return _fit(request, forced, limit)
    reply = _answer_from_zones(view.zones, view.divergent, zone, question.name, question.qtype)
    return _fit(request, reply, limit)
