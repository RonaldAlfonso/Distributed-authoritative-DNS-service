"""DNS message codec (component C1).

Converts between wire bytes and typed messages, following RFC 1035 sections
4.1 to 4.2 and the clarifications of RFC 2181.

- Decoding never raises: ``decode_message`` returns ``(message, error)``.
  A decoder must understand compression pointers (RFC 1035 section 4.1.4).
  Bytes after the last section are ignored.
- Encoding validates its input and returns ``(bytes, error)``. Names of the
  RFC 1035 types (NS, CNAME, SOA, PTR, MX) are compressed when ``compress`` is
  true. Compression matches the exact labels, so every name keeps its own case
  on the wire (a server answers with the case of its stored data, R3.6).
- The codec does not limit message size. Truncation belongs to the resolver and
  the front end.
- Types outside the supported set keep their RDATA as opaque bytes (``Raw``).
- Header counts are derived from the sections, so they cannot disagree.
"""
from __future__ import annotations

from dataclasses import dataclass

from .names import ROOT, MAX_WIRE_LENGTH, Name, make_name

TYPE_A = 1
TYPE_NS = 2
TYPE_CNAME = 5
TYPE_SOA = 6
TYPE_PTR = 12
TYPE_MX = 15
TYPE_TXT = 16
TYPE_AAAA = 28
CLASS_IN = 1

OPCODE_QUERY = 0
OPCODE_NOTIFY = 4

RCODE_NOERROR = 0
RCODE_FORMERR = 1
RCODE_SERVFAIL = 2
RCODE_NXDOMAIN = 3
RCODE_NOTIMP = 4
RCODE_REFUSED = 5

HEADER_LENGTH = 12


@dataclass(frozen=True, slots=True)
class Header:
    id: int = 0
    qr: bool = False
    opcode: int = 0
    aa: bool = False
    tc: bool = False
    rd: bool = False
    ra: bool = False
    z: int = 0  # the three reserved bits, kept raw
    rcode: int = 0


@dataclass(frozen=True, slots=True)
class Question:
    name: Name
    qtype: int
    qclass: int = CLASS_IN


@dataclass(frozen=True, slots=True)
class A:
    address: bytes  # 4 octets


@dataclass(frozen=True, slots=True)
class AAAA:
    address: bytes  # 16 octets


@dataclass(frozen=True, slots=True)
class NameData:
    """RDATA that is a single name: NS, CNAME and PTR."""

    name: Name


@dataclass(frozen=True, slots=True)
class MX:
    preference: int
    exchange: Name


@dataclass(frozen=True, slots=True)
class SOA:
    mname: Name
    rname: Name
    serial: int
    refresh: int
    retry: int
    expire: int
    minimum: int


@dataclass(frozen=True, slots=True)
class TXT:
    strings: tuple[bytes, ...]


@dataclass(frozen=True, slots=True)
class Raw:
    data: bytes


@dataclass(frozen=True, slots=True)
class ResourceRecord:
    name: Name
    rtype: int
    rclass: int
    ttl: int  # raw 32-bit value; the RFC 2181 reading of the top bit is left to the caller
    rdata: object


@dataclass(frozen=True, slots=True)
class Message:
    header: Header = Header()
    questions: tuple[Question, ...] = ()
    answers: tuple[ResourceRecord, ...] = ()
    authority: tuple[ResourceRecord, ...] = ()
    additional: tuple[ResourceRecord, ...] = ()


# Expected RDATA class for each supported type.
_RDATA_CLASS = {
    TYPE_A: A,
    TYPE_NS: NameData,
    TYPE_CNAME: NameData,
    TYPE_SOA: SOA,
    TYPE_PTR: NameData,
    TYPE_MX: MX,
    TYPE_TXT: TXT,
    TYPE_AAAA: AAAA,
}

# Smallest wire sizes, used to reject absurd counts before reading.
_MIN_QUESTION = 5
_MIN_RECORD = 11


class _Reader:
    """Cursor over a message with a sticky error: after the first failure every read returns zero values."""

    __slots__ = ("data", "pos", "err", "hops")

    def __init__(self, data: bytes, hops: int = 0) -> None:
        self.data = data
        self.pos = 0
        self.err: str | None = None
        self.hops = hops  # compression pointers the message may still follow, all names together

    def fail(self, message: str) -> None:
        if self.err is None:
            self.err = message

    def _need(self, n: int) -> bool:
        if self.err is not None:
            return False
        if self.pos + n > len(self.data):
            self.fail("message ends inside a field")
            return False
        return True

    def u8(self) -> int:
        if not self._need(1):
            return 0
        value = self.data[self.pos]
        self.pos += 1
        return value

    def u16(self) -> int:
        if not self._need(2):
            return 0
        value = (self.data[self.pos] << 8) | self.data[self.pos + 1]
        self.pos += 2
        return value

    def u32(self) -> int:
        if not self._need(4):
            return 0
        value = int.from_bytes(self.data[self.pos:self.pos + 4], "big")
        self.pos += 4
        return value

    def take(self, n: int) -> bytes:
        if not self._need(n):
            return b""
        value = self.data[self.pos:self.pos + n]
        self.pos += n
        return value


# Compression pointers a whole message may follow: a few for each name it holds, and some to spare. A compressor points a name at the first
# earlier name with the same ending, and that one may itself end in a pointer, so a name needs a hop for each level it shares: a handful in
# any real zone. A pointer that leads to another pointer reads no label, so the 255 octet limit does not count it, and without a bound a few
# thousand octets make a decoder do millions of hops: 340 questions that each point at the one before took 54 ms, 900 times an ordinary query.
POINTERS_PER_NAME = 8
POINTERS_SPARE = 64


def _read_name(r: _Reader) -> Name | None:
    """Read a possibly compressed name at the cursor.

    Every pointer must point strictly backwards, so a chain cannot loop. How many a message may follow is bounded
    too (``_Reader.hops``).
    The cursor ends after the first pointer, or after the terminating zero octet.
    """
    if r.err is not None:
        return None
    data = r.data
    labels: list[bytes] = []
    p = r.pos
    end = -1
    total = 1  # the root octet
    while True:
        if p >= len(data):
            r.fail("name runs past the end of the message")
            return None
        length = data[p]
        kind = length & 0xC0
        if kind == 0x00:
            if length == 0:
                p += 1
                break
            if p + 1 + length > len(data):
                r.fail("label runs past the end of the message")
                return None
            total += length + 1
            if total > MAX_WIRE_LENGTH:
                r.fail("name longer than 255 octets")
                return None
            labels.append(data[p + 1:p + 1 + length])
            p += 1 + length
        elif kind == 0xC0:
            if p + 1 >= len(data):
                r.fail("compression pointer runs past the end of the message")
                return None
            target = ((length & 0x3F) << 8) | data[p + 1]
            if end < 0:
                end = p + 2
            if target >= p:
                r.fail("compression pointer does not point backwards")
                return None
            r.hops -= 1
            if r.hops < 0:
                r.fail("too many compression pointers")
                return None
            p = target
        else:
            r.fail("reserved label type")
            return None
    r.pos = end if end >= 0 else p
    name, err = make_name(labels)
    if err is not None:
        r.fail(err)
        return None
    return name


def _read_rdata(r: _Reader, rtype: int, length: int) -> object | None:
    end = r.pos + length
    if end > len(r.data):
        r.fail("RDATA runs past the end of the message")
        return None
    rdata: object | None
    if rtype == TYPE_A:
        if length != 4:
            r.fail("A RDATA is not 4 octets")
            return None
        rdata = A(r.take(4))
    elif rtype == TYPE_AAAA:
        if length != 16:
            r.fail("AAAA RDATA is not 16 octets")
            return None
        rdata = AAAA(r.take(16))
    elif rtype in (TYPE_NS, TYPE_CNAME, TYPE_PTR):
        name = _read_name(r)
        rdata = NameData(name) if name is not None else None
    elif rtype == TYPE_MX:
        preference = r.u16()
        exchange = _read_name(r)
        rdata = MX(preference, exchange) if exchange is not None else None
    elif rtype == TYPE_SOA:
        mname = _read_name(r)
        rname = _read_name(r)
        numbers = [r.u32() for _ in range(5)]
        rdata = SOA(mname, rname, *numbers) if mname is not None and rname is not None else None
    elif rtype == TYPE_TXT:
        strings = []
        while r.err is None and r.pos < end:
            size = r.u8()
            if r.pos + size > end:
                r.fail("TXT string runs past the RDATA")
                return None
            strings.append(r.take(size))
        rdata = TXT(tuple(strings))
    else:
        return Raw(r.take(length))
    if r.err is not None:
        return None
    if r.pos != end:
        r.fail("RDATA length does not match its content")
        return None
    return rdata


def _read_record(r: _Reader) -> ResourceRecord | None:
    name = _read_name(r)
    rtype = r.u16()
    rclass = r.u16()
    ttl = r.u32()
    length = r.u16()
    if r.err is not None or name is None:
        return None
    rdata = _read_rdata(r, rtype, length)
    if rdata is None:
        return None
    return ResourceRecord(name, rtype, rclass, ttl, rdata)


def decode_message(data: bytes) -> tuple[Message | None, str | None]:
    """Decode a wire message. Returns ``(message, None)`` or ``(None, error)``."""
    if len(data) < HEADER_LENGTH:
        return None, "message shorter than the 12 octet header"
    r = _Reader(data)
    msg_id = r.u16()
    flags = r.u16()
    qdcount, ancount, nscount, arcount = r.u16(), r.u16(), r.u16(), r.u16()
    r.hops = POINTERS_SPARE + POINTERS_PER_NAME * (qdcount + ancount + nscount + arcount)
    header = Header(
        id=msg_id,
        qr=bool(flags >> 15 & 1),
        opcode=flags >> 11 & 0xF,
        aa=bool(flags >> 10 & 1),
        tc=bool(flags >> 9 & 1),
        rd=bool(flags >> 8 & 1),
        ra=bool(flags >> 7 & 1),
        z=flags >> 4 & 0x7,
        rcode=flags & 0xF,
    )
    if qdcount * _MIN_QUESTION + (ancount + nscount + arcount) * _MIN_RECORD > len(data) - HEADER_LENGTH:
        return None, "section counts exceed the message size"
    questions = []
    for _ in range(qdcount):
        name = _read_name(r)
        qtype = r.u16()
        qclass = r.u16()
        if r.err is not None or name is None:
            return None, r.err or "bad question"
        questions.append(Question(name, qtype, qclass))
    sections = []
    for count in (ancount, nscount, arcount):
        records = []
        for _ in range(count):
            record = _read_record(r)
            if record is None:
                return None, r.err or "bad resource record"
            records.append(record)
        sections.append(tuple(records))
    return Message(header, tuple(questions), sections[0], sections[1], sections[2]), None


class _Writer:
    __slots__ = ("buf", "offsets", "compress", "err")

    def __init__(self, compress: bool) -> None:
        self.buf = bytearray()
        self.offsets: dict[tuple[bytes, ...], int] = {}
        self.compress = compress
        self.err: str | None = None

    def fail(self, message: str) -> None:
        if self.err is None:
            self.err = message

    def u8(self, value: int) -> None:
        if not 0 <= value <= 0xFF:
            self.fail("value %d does not fit in 8 bits" % value)
            value = 0
        self.buf.append(value)

    def u16(self, value: int) -> None:
        if not 0 <= value <= 0xFFFF:
            self.fail("value %d does not fit in 16 bits" % value)
            value = 0
        self.buf += value.to_bytes(2, "big")

    def u32(self, value: int) -> None:
        if not 0 <= value <= 0xFFFFFFFF:
            self.fail("value %d does not fit in 32 bits" % value)
            value = 0
        self.buf += value.to_bytes(4, "big")

    def name(self, name: Name, compress: bool) -> None:
        labels = name.labels
        for i in range(len(labels)):
            if compress and self.compress:
                suffix = labels[i:]  # exact labels: a name keeps its own case on the wire
                offset = self.offsets.get(suffix)
                if offset is not None:
                    self.u16(0xC000 | offset)
                    return
                if len(self.buf) < 0x4000:
                    self.offsets[suffix] = len(self.buf)
            self.u8(len(labels[i]))
            self.buf += labels[i]
        self.u8(0)


def _write_rdata(w: _Writer, rtype: int, rdata: object) -> None:
    expected = _RDATA_CLASS.get(rtype, Raw)
    if not isinstance(rdata, expected):
        w.fail("RDATA of type %d must be %s" % (rtype, expected.__name__))
        return
    if isinstance(rdata, A):
        if len(rdata.address) != 4:
            w.fail("A address is not 4 octets")
        w.buf += rdata.address
    elif isinstance(rdata, AAAA):
        if len(rdata.address) != 16:
            w.fail("AAAA address is not 16 octets")
        w.buf += rdata.address
    elif isinstance(rdata, NameData):
        w.name(rdata.name, True)
    elif isinstance(rdata, MX):
        w.u16(rdata.preference)
        w.name(rdata.exchange, True)
    elif isinstance(rdata, SOA):
        w.name(rdata.mname, True)
        w.name(rdata.rname, True)
        for number in (rdata.serial, rdata.refresh, rdata.retry, rdata.expire, rdata.minimum):
            w.u32(number)
    elif isinstance(rdata, TXT):
        for text in rdata.strings:
            if len(text) > 255:
                w.fail("TXT string longer than 255 octets")
                return
            w.u8(len(text))
            w.buf += text
    else:
        w.buf += rdata.data


def _write_record(w: _Writer, record: ResourceRecord) -> None:
    w.name(record.name, True)
    w.u16(record.rtype)
    w.u16(record.rclass)
    w.u32(record.ttl)
    length_at = len(w.buf)
    w.u16(0)
    start = len(w.buf)
    _write_rdata(w, record.rtype, record.rdata)
    length = len(w.buf) - start
    if length > 0xFFFF:
        w.fail("RDATA longer than 65535 octets")
        return
    w.buf[length_at:length_at + 2] = length.to_bytes(2, "big")


def encode_message(message: Message, compress: bool = True) -> tuple[bytes | None, str | None]:
    """Encode a message. Returns ``(bytes, None)`` or ``(None, error)``."""
    w = _Writer(compress)
    h = message.header
    if not 0 <= h.opcode <= 0xF:
        return None, "opcode does not fit in 4 bits"
    if not 0 <= h.z <= 0x7:
        return None, "z does not fit in 3 bits"
    if not 0 <= h.rcode <= 0xF:
        return None, "rcode does not fit in 4 bits"
    flags = (
        int(h.qr) << 15 | h.opcode << 11 | int(h.aa) << 10 | int(h.tc) << 9
        | int(h.rd) << 8 | int(h.ra) << 7 | h.z << 4 | h.rcode
    )
    w.u16(h.id)
    w.u16(flags)
    w.u16(len(message.questions))
    w.u16(len(message.answers))
    w.u16(len(message.authority))
    w.u16(len(message.additional))
    for question in message.questions:
        w.name(question.name, True)
        w.u16(question.qtype)
        w.u16(question.qclass)
    for section in (message.answers, message.authority, message.additional):
        for record in section:
            _write_record(w, record)
    if w.err is not None:
        return None, w.err
    return bytes(w.buf), None


def encode_rdata(rtype: int, rdata: object) -> tuple[bytes | None, str | None]:
    """The RDATA of one record in wire form, with no name compression: the form that is stored and hashed."""
    w = _Writer(False)
    _write_rdata(w, rtype, rdata)
    if w.err is not None:
        return None, w.err
    return bytes(w.buf), None


def decode_rdata(rtype: int, data: bytes) -> tuple[object | None, str | None]:
    """The inverse of ``encode_rdata``. Compressed names and any other form that ``encode_rdata`` would not write are refused."""
    r = _Reader(bytes(data))
    rdata = _read_rdata(r, rtype, len(data))
    if rdata is None or r.err is not None:
        return None, r.err or "bad RDATA"
    again, error = encode_rdata(rtype, rdata)
    if error is not None or again != bytes(data):
        return None, "RDATA is not in the uncompressed form"
    return rdata, None


__all__ = [
    "A", "AAAA", "CLASS_IN", "HEADER_LENGTH", "Header", "MX", "Message", "NameData", "OPCODE_NOTIFY",
    "OPCODE_QUERY", "Question", "RCODE_FORMERR", "RCODE_NOERROR", "RCODE_NOTIMP", "RCODE_NXDOMAIN",
    "RCODE_REFUSED", "RCODE_SERVFAIL", "ROOT", "Raw", "ResourceRecord", "SOA", "TXT", "TYPE_A",
    "TYPE_AAAA", "TYPE_CNAME", "TYPE_MX", "TYPE_NS", "TYPE_PTR", "TYPE_SOA", "TYPE_TXT",
    "decode_message", "decode_rdata", "encode_message", "encode_rdata",
]
