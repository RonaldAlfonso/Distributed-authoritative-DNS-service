"""Master-file loader and writer for zones (component C2).

Reads the text form of RFC 1035 section 5 and builds a validated zone. The
core does no input or output: the caller reads the file and passes its text.

Supported: ``$ORIGIN`` and ``$TTL``, ``@``, relative names, a blank owner that
repeats the previous one, parentheses that continue a record over lines,
comments, quoted strings with ``\\"`` and ``\\DDD`` escapes, classes in either
order with the TTL, and TTLs with units (``1h30m``). Only class IN and the
types of SUPPORTED_TYPES are accepted. ``$INCLUDE`` and ``$GENERATE`` are
refused. The apex is the owner of the SOA record.

A record that omits its TTL takes ``$TTL``, or else the last TTL written.
``load_zone`` returns ``(zone, error)``. The error detail starts with the line
number when the problem is in one record.
"""
from __future__ import annotations

import ipaddress
import re
from dataclasses import dataclass

from .codec import A, AAAA, MX, SOA, TXT, NameData
from .codec import TYPE_A, TYPE_AAAA, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, TYPE_TXT
from .dnscanon import name_order_key
from .names import Name, make_name, parse_name
from .zone import MAX_TTL, Zone, ZoneError, make_rrset, make_zone

_TYPE_NUMBERS = {
    "A": TYPE_A,
    "AAAA": TYPE_AAAA,
    "NS": TYPE_NS,
    "CNAME": TYPE_CNAME,
    "SOA": TYPE_SOA,
    "MX": TYPE_MX,
    "TXT": TYPE_TXT,
}
_TYPE_NAMES = {number: name for name, number in _TYPE_NUMBERS.items()}
_OTHER_CLASSES = {"CH", "HS", "CS", "NONE", "ANY"}
_TTL_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
_TTL_WITH_UNITS = re.compile(r"(?:\d+[smhdwSMHDW])+")


@dataclass(slots=True)
class _Entry:
    line: int
    starts_blank: bool
    tokens: list  # of (text, quoted)


class _Fail(Exception):
    def __init__(self, code: str, detail: str) -> None:
        self.error = ZoneError(code, detail)


def _syntax(line: int, detail: str) -> _Fail:
    return _Fail("parse_error", "line %d: %s" % (line, detail))


def _tokenize(text: str) -> list[_Entry]:
    """Split the text into logical entries. Parentheses join physical lines."""
    entries: list[_Entry] = []
    tokens: list = []
    buf: list[str] = []
    in_token = False
    quoted = False
    depth = 0
    opened_at = 1
    line = 1
    entry_line = 1
    starts_blank = False
    at_line_start = True
    i = 0
    n = len(text)

    def end_token() -> None:
        nonlocal in_token, quoted
        if in_token:
            tokens.append(("".join(buf), quoted))
            buf.clear()
            in_token = False
            quoted = False

    while i < n:
        ch = text[i]
        if at_line_start and depth == 0 and not tokens:
            starts_blank = ch in " \t"
            entry_line = line
        at_line_start = False
        if ch == "\\":
            if i + 1 >= n:
                raise _syntax(line, "backslash at the end of the text")
            if text[i + 1] == "\n":
                raise _syntax(line, "backslash before a line break")
            buf.append(ch + text[i + 1])
            in_token = True
            i += 2
        elif ch == '"':
            if in_token and not quoted:
                raise _syntax(line, "quote inside a word")
            i += 1
            quoted = True
            in_token = True
            while True:
                if i >= n or text[i] == "\n":
                    raise _syntax(line, "unterminated quoted string")
                if text[i] == "\\":
                    if i + 1 >= n or text[i + 1] == "\n":
                        raise _syntax(line, "unterminated quoted string")
                    buf.append(text[i:i + 2])
                    i += 2
                elif text[i] == '"':
                    i += 1
                    break
                else:
                    buf.append(text[i])
                    i += 1
            end_token()
        elif ch == ";":
            end_token()
            while i < n and text[i] != "\n":
                i += 1
        elif ch == "(":
            end_token()
            if depth == 0:
                opened_at = line
            depth += 1
            i += 1
        elif ch == ")":
            end_token()
            if depth == 0:
                raise _syntax(line, "unmatched )")
            depth -= 1
            i += 1
        elif ch in " \t\r":
            end_token()
            i += 1
        elif ch == "\n":
            end_token()
            i += 1
            line += 1
            at_line_start = True
            if depth == 0 and tokens:
                entries.append(_Entry(entry_line, starts_blank, tokens))
                tokens = []
        else:
            buf.append(ch)
            in_token = True
            i += 1
    end_token()
    if depth != 0:
        raise _syntax(opened_at, "unclosed (")
    if tokens:
        entries.append(_Entry(entry_line, starts_blank, tokens))
    return entries


def _resolve_name(token: str, origin: Name | None, line: int) -> Name:
    if token == "@":
        if origin is None:
            raise _Fail("no_origin", "line %d: '@' used before an origin is known" % line)
        return origin
    body = token[:-1]
    escaped_dot = len(body) - len(body.rstrip("\\"))  # backslashes right before a final dot
    absolute = token.endswith(".") and escaped_dot % 2 == 0
    name, error = parse_name(token)
    if error:
        raise _syntax(line, "bad name %r: %s" % (token, error))
    if absolute:
        return name
    if origin is None:
        raise _Fail("no_origin", "line %d: relative name %r before an origin is known" % (line, token))
    joined, error = make_name(name.labels + origin.labels)
    if error:
        raise _syntax(line, "bad name %r: %s" % (token, error))
    return joined


MAX_NUMBER_DIGITS = 20  # no number of this format needs more; the limit keeps ``int`` away from strings of thousands of digits, which it refuses by raising


def _decimal(token: str) -> bool:
    return token.isascii() and token.isdigit() and len(token) <= MAX_NUMBER_DIGITS


def _parse_ttl(token: str) -> int | None:
    """Seconds, or the units form of BIND. None if the token is not a time."""
    if _decimal(token):
        return int(token)
    if len(token) <= 4 * MAX_NUMBER_DIGITS and _TTL_WITH_UNITS.fullmatch(token) and all(len(num) <= MAX_NUMBER_DIGITS for num in re.findall(r"\d+", token)):
        return sum(int(num) * _TTL_UNITS[unit.lower()] for num, unit in re.findall(r"(\d+)([smhdwSMHDW])", token))
    return None


def _number(token: str, upper: int, what: str, line: int, units: bool = False) -> int:
    value = _parse_ttl(token) if units else (int(token) if _decimal(token) else None)
    if value is None or value > upper:
        raise _syntax(line, "bad %s %r" % (what, token))
    return value


def _unescape(raw: str, line: int) -> bytes:
    try:
        raw.encode("utf-8")
    except UnicodeEncodeError:  # a lone surrogate
        raise _syntax(line, "a character that cannot be encoded as UTF-8") from None
    out = bytearray()
    i = 0
    n = len(raw)
    while i < n:
        ch = raw[i]
        if ch != "\\":
            out.extend(ch.encode("utf-8"))
            i += 1
        elif i + 1 < n and "0" <= raw[i + 1] <= "9":
            digits = raw[i + 1:i + 4]
            if len(digits) < 3 or not all("0" <= d <= "9" for d in digits) or int(digits) > 255:
                raise _syntax(line, "bad \\DDD escape in a string")
            out.append(int(digits))
            i += 4
        elif i + 1 < n:
            out.extend(raw[i + 1].encode("utf-8"))
            i += 2
        else:
            raise _syntax(line, "dangling backslash in a string")
    return bytes(out)


def _ipv4(token: str, line: int) -> bytes:
    parts = token.split(".")
    if len(parts) != 4 or not all(p.isascii() and p.isdigit() and len(p) <= 3 and int(p) <= 255 for p in parts):
        raise _syntax(line, "bad IPv4 address %r" % token)
    return bytes(int(p) for p in parts)


def _ipv6(token: str, line: int) -> bytes:
    try:
        if "%" in token:
            raise ValueError(token)
        return ipaddress.IPv6Address(token).packed
    except ValueError:
        raise _syntax(line, "bad IPv6 address %r" % token) from None


def _parse_rdata(rtype: int, tokens: list, origin: Name | None, line: int):
    texts = [t for t, _ in tokens]

    def expect(count: int) -> None:
        if len(texts) != count:
            raise _syntax(line, "%s needs %d fields, found %d" % (_TYPE_NAMES[rtype], count, len(texts)))

    if rtype == TYPE_A:
        expect(1)
        return A(_ipv4(texts[0], line))
    if rtype == TYPE_AAAA:
        expect(1)
        return AAAA(_ipv6(texts[0], line))
    if rtype in (TYPE_NS, TYPE_CNAME):
        expect(1)
        return NameData(_resolve_name(texts[0], origin, line))
    if rtype == TYPE_MX:
        expect(2)
        return MX(_number(texts[0], 0xFFFF, "MX preference", line), _resolve_name(texts[1], origin, line))
    if rtype == TYPE_SOA:
        expect(7)
        return SOA(
            _resolve_name(texts[0], origin, line),
            _resolve_name(texts[1], origin, line),
            _number(texts[2], 0xFFFFFFFF, "SOA serial", line),
            _number(texts[3], 0xFFFFFFFF, "SOA refresh", line, units=True),
            _number(texts[4], 0xFFFFFFFF, "SOA retry", line, units=True),
            _number(texts[5], 0xFFFFFFFF, "SOA expire", line, units=True),
            _number(texts[6], 0xFFFFFFFF, "SOA minimum", line, units=True),
        )
    if not texts:
        raise _syntax(line, "TXT needs at least one string")
    return TXT(tuple(_unescape(t, line) for t in texts))


def _load(text: str, origin: Name | None, version: int):
    default_ttl: int | None = None
    last_ttl: int | None = None
    last_owner: Name | None = None
    groups: dict = {}  # (owner, rtype) -> [ttl, ttl line, [rdata]]
    for entry in _tokenize(text):
        line = entry.line
        first = entry.tokens[0][0]
        if not entry.starts_blank and first.startswith("$"):
            directive = first.upper()
            args = [t for t, _ in entry.tokens[1:]]
            if directive == "$ORIGIN":
                if len(args) != 1:
                    raise _syntax(line, "$ORIGIN needs one name")
                origin = _resolve_name(args[0], origin, line)
            elif directive == "$TTL":
                if len(args) != 1 or _parse_ttl(args[0]) is None:
                    raise _syntax(line, "$TTL needs one time value")
                default_ttl = _parse_ttl(args[0])
                if default_ttl > MAX_TTL:
                    raise _Fail("invalid_ttl", "line %d: TTL above %d" % (line, MAX_TTL))
            else:
                raise _syntax(line, "%s is not supported" % first)
            continue
        tokens = entry.tokens
        if entry.starts_blank:
            if last_owner is None:
                raise _syntax(line, "record without an owner name")
            owner = last_owner
            pos = 0
        else:
            owner = _resolve_name(first, origin, line)
            pos = 1
        ttl = None
        seen_class = False
        while pos < len(tokens):
            word = tokens[pos][0]
            if ttl is None and _parse_ttl(word) is not None and not tokens[pos][1]:
                ttl = _parse_ttl(word)
            elif not seen_class and word.upper() == "IN":
                seen_class = True
            elif word.upper() in _OTHER_CLASSES:
                raise _Fail("invalid_rdata", "line %d: class %s is not supported, only IN" % (line, word.upper()))
            else:
                break
            pos += 1
        if pos >= len(tokens):
            raise _syntax(line, "record without a type")
        type_word = tokens[pos][0].upper()
        if type_word not in _TYPE_NUMBERS:
            raise _Fail("invalid_rdata", "line %d: type %s is not supported" % (line, tokens[pos][0]))
        rtype = _TYPE_NUMBERS[type_word]
        if ttl is not None:
            last_ttl = ttl
        else:
            ttl = default_ttl if default_ttl is not None else last_ttl
            if ttl is None:
                raise _Fail("missing_ttl", "line %d: no TTL and no $TTL before it" % line)
        if ttl > MAX_TTL:
            raise _Fail("invalid_ttl", "line %d: TTL above %d" % (line, MAX_TTL))
        rdata = _parse_rdata(rtype, tokens[pos + 1:], origin, line)
        last_owner = owner
        group = groups.setdefault((owner, rtype), [ttl, line, []])
        if group[0] != ttl:
            raise _Fail(
                "ttl_mismatch",
                "line %d: %s type %s has TTL %d, but line %d gave %d"
                % (line, owner.to_text(), type_word, ttl, group[1], group[0]),
            )
        group[2].append(rdata)
    rrsets = []
    for (owner, rtype), (ttl, line, values) in groups.items():
        rrset, error = make_rrset(owner, rtype, ttl, values)
        if error:
            raise _Fail(error.code, "line %d: %s" % (line, error.detail))
        rrsets.append(rrset)
    soa_owners = [rs.name for rs in rrsets if rs.rtype == TYPE_SOA]
    if len(soa_owners) != 1:
        raise _Fail("soa_invalid", "a zone file needs exactly one SOA record, found %d owners" % len(soa_owners))
    zone, error = make_zone(soa_owners[0], rrsets, version)
    if error:
        raise _Fail(error.code, error.detail)
    return zone


def load_zone(text: str, origin: Name | str | None = None, version: int = 0) -> tuple[Zone | None, ZoneError | None]:
    """Build a zone from master-file text. ``origin`` is the starting ``$ORIGIN``, if any."""
    if isinstance(origin, str):
        origin, problem = parse_name(origin)
        if problem:
            return None, ZoneError("parse_error", "bad origin: %s" % problem)
    try:
        return _load(text, origin, version), None
    except _Fail as failure:
        return None, failure.error


def _quote(data: bytes) -> str:
    out = ['"']
    for b in data:
        if b in (0x22, 0x5C):
            out.append("\\" + chr(b))
        elif 0x20 <= b <= 0x7E:
            out.append(chr(b))
        else:
            out.append("\\%03d" % b)
    out.append('"')
    return "".join(out)


def _rdata_text(rtype: int, rd) -> str:
    if rtype == TYPE_A:
        return ".".join(str(b) for b in rd.address)
    if rtype == TYPE_AAAA:
        address = ipaddress.IPv6Address(rd.address)
        if address.ipv4_mapped is not None:
            # RFC 5952 section 5. Python writes it so since the patch releases of 2025 (3.10.17, 3.12.10 and on), and as ::ffff:102:304
            # before them: written here, the text does not depend on the patch release.
            return "::ffff:" + str(address.ipv4_mapped)
        return str(address)
    if rtype in (TYPE_NS, TYPE_CNAME):
        return rd.name.to_text()
    if rtype == TYPE_MX:
        return "%d %s" % (rd.preference, rd.exchange.to_text())
    if rtype == TYPE_SOA:
        return "%s %s %d %d %d %d %d" % (
            rd.mname.to_text(), rd.rname.to_text(), rd.serial, rd.refresh, rd.retry, rd.expire, rd.minimum,
        )
    return " ".join(_quote(s) for s in rd.strings)


def format_zone(zone: Zone) -> str:
    """Master-file text of the zone: the SOA first, then the other record sets in canonical order (names as in RFC 4034 6.1, then type). The order
    does not depend on how the node came to hold the zone, so the text is the same on every replica that holds the same version. ``load_zone`` reads
    it back."""
    rrsets = sorted(zone.rrsets(), key=lambda rs: (not (rs.name == zone.apex and rs.rtype == TYPE_SOA), name_order_key(rs.name), rs.rtype))
    lines = ["$ORIGIN " + zone.apex.to_text()]
    for rs in rrsets:
        for rd in rs.rdata:
            lines.append("%s %d IN %s %s" % (rs.name.to_text(), rs.ttl, _TYPE_NAMES[rs.rtype], _rdata_text(rs.rtype, rd)))
    return "\n".join(lines) + "\n"


# --- the pieces other modules need to read and write the text form of single values ----------------
# The administrative interface takes a name or an rdata value as text, in the same form as a master file.


def type_number(mnemonic: str) -> int | None:
    """The number of a record type from its mnemonic (``"A"``, ``"MX"``), or None if it is not supported."""
    return _TYPE_NUMBERS.get(mnemonic.upper()) if isinstance(mnemonic, str) else None


def type_name(number: int) -> str | None:
    return _TYPE_NAMES.get(number)


def parse_time(text) -> int | None:
    """Seconds from an integer or from the master-file form (``"300"``, ``"1h30m"``). None if it is not a time."""
    if isinstance(text, bool):
        return None
    if isinstance(text, int):
        return text if text >= 0 else None
    return _parse_ttl(text) if isinstance(text, str) else None


def parse_name_text(text: str, origin: Name | None) -> tuple[Name | None, str | None]:
    """A name as in a master file: absolute with a final dot, ``@`` for the origin, otherwise relative to it."""
    if not isinstance(text, str):
        return None, "a name is a string"
    try:
        return _resolve_name(text, origin, 1), None
    except _Fail as failure:
        return None, failure.error.detail.split(": ", 1)[-1]


def parse_rdata_text(rtype: int, text: str, origin: Name | None) -> tuple[object | None, str | None]:
    """The rdata of one record from its text form (``"10 mail"``, ``"192.0.2.1"``, ``'"a" "b"'``). Names are
    relative to ``origin``."""
    if not isinstance(text, str):
        return None, "rdata is a string"
    try:
        entries = _tokenize(text)
        if len(entries) != 1 or not entries[0].tokens:
            return None, "rdata is one value on one line"
        return _parse_rdata(rtype, entries[0].tokens, origin, 1), None
    except _Fail as failure:
        return None, failure.error.detail.split(": ", 1)[-1]


def format_rdata(rtype: int, rdata) -> str:
    """The text form of one value, as ``parse_rdata_text`` reads it."""
    return _rdata_text(rtype, rdata)
