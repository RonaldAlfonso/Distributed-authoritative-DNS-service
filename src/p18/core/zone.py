"""Zone model (component C2).

A zone is an immutable value: a name (the apex), a version, and record sets
keyed by owner name and type. A change builds a new value that shares the
record sets it did not touch, so a reader holding the old value never sees a
partial change (R5.3). The caller publishes the new value by replacing one
reference.

The validity rules are those of docs/design/data-persistence-security.md
section 2.2. Every constructor validates the whole result and returns
``(value, error)``; ``error`` is ``None`` on success. The same input gives the
same result on every node.

Record sets have one TTL, no duplicate values, and class IN. Rdata uses the
typed classes of the codec. Order of values is kept as written but carries no
meaning.
"""
from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType

from .codec import (
    A,
    AAAA,
    MX,
    SOA,
    TXT,
    CLASS_IN,
    NameData,
    ResourceRecord,
    TYPE_A,
    TYPE_AAAA,
    TYPE_CNAME,
    TYPE_MX,
    TYPE_NS,
    TYPE_SOA,
    TYPE_TXT,
)
from .codec import encode_rdata
from .dnscanon import DIGEST_MODULUS, rrset_digest
from .names import Name

# Record types a zone may hold. PTR and the rest are out of scope (RQ-01 section 5).
SUPPORTED_TYPES = (TYPE_A, TYPE_NS, TYPE_CNAME, TYPE_SOA, TYPE_MX, TYPE_TXT, TYPE_AAAA)

# Limits [proposal of DS-03 section 2.3].
MAX_RECORDS_PER_ZONE = 10_000
MAX_VALUES_PER_RRSET = 64
# What every consumer of a zone can carry: the octets of rdata in one record set. A record is limited to 65 535 octets by the
# 16-bit RDLENGTH, and a reply to 65 535 by its TCP length prefix. This bound keeps one set far inside both, so that
# anything the apply function accepts can be hashed, snapshotted and answered (DS-03 section 2.3).
MAX_RRSET_RDATA_OCTETS = 16_384

MAX_TTL = 2**31 - 1  # RFC 2181 section 8
_U16 = 0xFFFF
_U32 = 0xFFFFFFFF

_RDATA_CLASS = {
    TYPE_A: A,
    TYPE_AAAA: AAAA,
    TYPE_NS: NameData,
    TYPE_CNAME: NameData,
    TYPE_MX: MX,
    TYPE_SOA: SOA,
    TYPE_TXT: TXT,
}


@dataclass(frozen=True, slots=True)
class ZoneError:
    """Why a zone or a record set was refused. ``code`` is the stable identifier of DS-03."""

    code: str
    detail: str = ""

    def __str__(self) -> str:
        return "%s: %s" % (self.code, self.detail) if self.detail else self.code


@dataclass(frozen=True, slots=True)
class RRset:
    """Records with the same owner name and type, all with one TTL. Build with make_rrset."""

    name: Name
    rtype: int
    ttl: int
    rdata: tuple

    def records(self) -> tuple[ResourceRecord, ...]:
        """The set as codec records, ready for a message section."""
        return tuple(ResourceRecord(self.name, self.rtype, CLASS_IN, self.ttl, rd) for rd in self.rdata)


def _check_rdata(rtype: int, rd: object) -> str | None:
    expected = _RDATA_CLASS[rtype]
    if not isinstance(rd, expected):
        return "rdata is not %s" % expected.__name__
    if rtype == TYPE_A and len(rd.address) != 4:
        return "A address must have 4 octets"
    if rtype == TYPE_AAAA and len(rd.address) != 16:
        return "AAAA address must have 16 octets"
    if rtype == TYPE_MX and not 0 <= rd.preference <= _U16:
        return "MX preference out of range"
    if rtype == TYPE_SOA:
        for value in (rd.serial, rd.refresh, rd.retry, rd.expire, rd.minimum):
            if not 0 <= value <= _U32:
                return "SOA number out of range"
    if rtype == TYPE_TXT:
        if not rd.strings:
            return "TXT needs at least one string"
        if any(len(s) > 255 for s in rd.strings):
            return "TXT string longer than 255 octets"
    return None


def _check_rrset(rrset: RRset) -> ZoneError | None:
    where = "%s type %d" % (rrset.name.to_text(), rrset.rtype)
    if rrset.rtype not in SUPPORTED_TYPES:
        return ZoneError("invalid_rdata", "%s: type not supported" % where)
    if not isinstance(rrset.ttl, int) or not 0 <= rrset.ttl <= MAX_TTL:
        return ZoneError("invalid_ttl", "%s: TTL must be between 0 and %d" % (where, MAX_TTL))
    if not rrset.rdata:
        return ZoneError("invalid_rdata", "%s: empty record set" % where)
    if len(rrset.rdata) > MAX_VALUES_PER_RRSET:
        return ZoneError("limit_exceeded", "%s: more than %d values" % (where, MAX_VALUES_PER_RRSET))
    if rrset.rtype in (TYPE_CNAME, TYPE_SOA) and len(rrset.rdata) != 1:
        code = "cname_conflict" if rrset.rtype == TYPE_CNAME else "soa_invalid"
        return ZoneError(code, "%s: exactly one value is allowed" % where)
    octets = 0
    for rd in rrset.rdata:
        problem = _check_rdata(rrset.rtype, rd)
        if problem:
            return ZoneError("invalid_rdata", "%s: %s" % (where, problem))
        wire, problem = encode_rdata(rrset.rtype, rd)
        if problem:
            return ZoneError("invalid_rdata", "%s: %s" % (where, problem))
        octets += len(wire)
    if octets > MAX_RRSET_RDATA_OCTETS:
        return ZoneError("limit_exceeded", "%s: %d octets of rdata, more than %d" % (where, octets, MAX_RRSET_RDATA_OCTETS))
    return None


def make_rrset(name: Name, rtype: int, ttl: int, rdata) -> tuple[RRset | None, ZoneError | None]:
    """Validate the values, drop duplicates (the first spelling wins) and build a record set."""
    unique = []
    for rd in rdata:
        if rd not in unique:
            unique.append(rd)
    rrset = RRset(name, rtype, ttl, tuple(unique))
    error = _check_rrset(rrset)
    return (None, error) if error else (rrset, None)


def _placement_error(apex: Name, rs: RRset) -> ZoneError | None:
    """The rules that look at one record set alone: where its owner may be and what NS may be."""
    if not rs.name.is_subdomain_of(apex):
        return ZoneError("name_outside_zone", "%s is not inside %s" % (rs.name.to_text(), apex.to_text()))
    if b"*" in rs.name.key:
        return ZoneError("wildcard_name", "%s: wildcard owner names are not supported" % rs.name.to_text())
    if rs.rtype == TYPE_NS and rs.name != apex:
        return ZoneError("ns_below_apex", "%s: delegations are not supported" % rs.name.to_text())
    if rs.rtype == TYPE_SOA and rs.name != apex:  # a zone has one SOA, at its apex (R1.5): another one is a record the zone file cannot be read back with
        return ZoneError("soa_invalid", "%s: the SOA belongs to the apex" % rs.name.to_text())
    return None


def _above(apex: Name, owner: Name) -> set:
    """The names above an owner, up to and including the apex (RFC 8020: they exist, with no data)."""
    found = set()
    node = owner
    while node != apex and node.key:
        node = node.parent()
        found.add(node)
    return found


def _name_error(apex: Name, name: Name, types: dict) -> ZoneError | None:
    """The rules about what one owner name holds: a CNAME is alone, and not at the apex."""
    if TYPE_CNAME in types:
        if name == apex:
            return ZoneError("apex_cname", "the apex cannot have a CNAME")
        if len(types) > 1:
            return ZoneError("cname_conflict", "%s has a CNAME and other data" % name.to_text())
    return None


class Zone:
    """An immutable zone. Build with make_zone; change with with_rrset, without_rrset, with_version."""

    __slots__ = ("apex", "version", "_by_name", "_count", "_names", "_sets", "_sum")

    def __init__(self, apex: Name, version: int, by_name: dict, count: int, sets: int, digest_sum: int, names: frozenset | None = None) -> None:
        self.apex = apex
        self.version = version
        self._by_name = by_name
        self._count = count
        self._sets = sets  # record sets
        self._sum = digest_sum  # the digests of the record sets, added modulo 2^256 (zonehash.py)
        self._names: frozenset | None = names  # the names above an owner, built when first needed and kept from one version to the next

    @property
    def record_count(self) -> int:
        return self._count

    @property
    def rrset_count(self) -> int:
        return self._sets

    @property
    def digest_sum(self) -> int:
        """The sum of the digests of the record sets: what the zone hash is made of, kept up to date by every change."""
        return self._sum

    @property
    def soa(self) -> RRset:
        return self._by_name[self.apex][TYPE_SOA]

    def rrset(self, name: Name, rtype: int) -> RRset | None:
        return self._by_name.get(name, {}).get(rtype)

    def rrsets_at(self, name: Name):
        """Read-only map from type to record set for an owner name. Empty if there is none."""
        return MappingProxyType(self._by_name.get(name, {}))

    def rrsets(self) -> tuple[RRset, ...]:
        """Every record set, grouped by owner in the order the owners were first written."""
        return tuple(rs for types in self._by_name.values() for rs in types.values())

    def name_exists(self, name: Name) -> bool:
        """True if the name owns a record set or lies above one (an empty non-terminal, RFC 8020)."""
        if name in self._by_name:
            return True
        names = self._names
        if names is None:
            found = set()
            for owner in self._by_name:
                found |= _above(self.apex, owner)
            names = self._names = frozenset(found)
        return name in names

    def with_version(self, version: int) -> Zone:
        return Zone(self.apex, version, self._by_name, self._count, self._sets, self._sum, self._names)

    def with_rrset(self, rrset: RRset) -> tuple[Zone | None, ZoneError | None]:
        """Add the record set or replace the one with the same owner and type.

        Only what the change can break is checked, because the zone before it was valid: the new set, the
        record count, and the other data at the same owner. The result is the one ``make_zone`` would accept
        or refuse, with the same error, in time that does not grow with the size of the zone.
        """
        error = _check_rrset(rrset) or _placement_error(self.apex, rrset)
        if error:
            return None, error
        old_types = self._by_name.get(rrset.name, {})
        replaced = old_types.get(rrset.rtype)
        count = self._count - (len(replaced.rdata) if replaced is not None else 0) + len(rrset.rdata)
        if count > MAX_RECORDS_PER_ZONE:
            return None, ZoneError("limit_exceeded", "more than %d records in a zone" % MAX_RECORDS_PER_ZONE)
        types = dict(old_types)
        types[rrset.rtype] = rrset
        error = _name_error(self.apex, rrset.name, types)
        if error:
            return None, error
        by_name = dict(self._by_name)
        by_name[rrset.name] = types
        total = self._sum + rrset_digest(rrset.name, rrset.rtype, rrset.ttl, rrset.rdata)
        if replaced is not None:
            total -= rrset_digest(replaced.name, replaced.rtype, replaced.ttl, replaced.rdata)
        names = self._names
        if names is not None and rrset.name not in self._by_name:
            names = names | _above(self.apex, rrset.name)  # a new owner adds the names above it, and nothing else changes
        return Zone(self.apex, self.version, by_name, count, self._sets + (0 if replaced is not None else 1), total % DIGEST_MODULUS, names), None

    def apex_error(self) -> ZoneError | None:
        """The rules about the apex, which a finished change must satisfy: it has its SOA and at least one NS."""
        apex_types = self._by_name.get(self.apex, {})
        if TYPE_SOA not in apex_types:
            return ZoneError("soa_invalid", "the apex has no SOA record")
        if TYPE_NS not in apex_types:
            return ZoneError("last_apex_ns", "the apex has no NS record")
        return None

    def without_rrset(self, name: Name, rtype: int, transient: bool = False) -> tuple[Zone | None, ZoneError | None]:
        """Remove a record set. The result must still be a valid zone, unless ``transient``: a step of a batch, whose invariants are those of the
        zone it ends with (``apex_error``), because nobody sees the zone in between."""
        old_types = self._by_name.get(name, {})
        removed = old_types.get(rtype)
        if removed is None:
            return None, ZoneError("no_such_rrset", "%s type %d" % (name.to_text(), rtype))
        if not transient and name == self.apex and rtype == TYPE_SOA:
            return None, ZoneError("soa_invalid", "the apex has no SOA record")
        if not transient and name == self.apex and rtype == TYPE_NS:
            return None, ZoneError("last_apex_ns", "the apex has no NS record")
        types = {t: rs for t, rs in old_types.items() if t != rtype}
        by_name = dict(self._by_name)
        names = self._names
        if types:
            by_name[name] = types
        else:
            del by_name[name]
            names = None  # a name above it may be needed by another owner: counted again when a query asks
        total = (self._sum - rrset_digest(removed.name, removed.rtype, removed.ttl, removed.rdata)) % DIGEST_MODULUS
        return Zone(self.apex, self.version, by_name, self._count - len(removed.rdata), self._sets - 1, total, names), None


def make_zone(apex: Name, rrsets, version: int = 0) -> tuple[Zone | None, ZoneError | None]:
    """Check every validity rule and build a zone from record sets."""
    by_name: dict[Name, dict[int, RRset]] = {}
    count = 0
    sets = 0
    total = 0
    for rs in rrsets:
        error = _check_rrset(rs)
        if error:
            return None, error
        error = _placement_error(apex, rs)
        if error:
            return None, error
        types = by_name.setdefault(rs.name, {})
        if rs.rtype in types:
            return None, ZoneError("duplicate_rrset", "%s type %d" % (rs.name.to_text(), rs.rtype))
        types[rs.rtype] = rs
        count += len(rs.rdata)
        sets += 1
        total += rrset_digest(rs.name, rs.rtype, rs.ttl, rs.rdata)
        if count > MAX_RECORDS_PER_ZONE:
            return None, ZoneError("limit_exceeded", "more than %d records in a zone" % MAX_RECORDS_PER_ZONE)
    for name, types in by_name.items():
        error = _name_error(apex, name, types)
        if error:
            return None, error
    apex_types = by_name.get(apex, {})
    if TYPE_SOA not in apex_types:
        return None, ZoneError("soa_invalid", "the apex has no SOA record")
    if TYPE_NS not in apex_types:
        return None, ZoneError("last_apex_ns", "the apex has no NS record")
    return Zone(apex, version, by_name, count, sets, total % DIGEST_MODULUS), None
