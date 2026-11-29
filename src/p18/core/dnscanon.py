"""Canonical forms of DNS data, as in RFC 4034 section 6 (docs/design/data-persistence-security.md section 5.2).

Two values that mean the same thing have the same canonical bytes. The names inside
NS, CNAME, MX and SOA data are lower-cased and nothing is compressed. The stored data
of a zone keeps the case the administrator wrote; only comparisons and hashes use
these forms.
"""
from __future__ import annotations

import hashlib

from .codec import CLASS_IN, MX, SOA, NameData, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, encode_rdata
from .names import Name, fold


def lower_name(name: Name) -> Name:
    return Name(tuple(fold(label) for label in name.labels))


def wire_name_lower(name: Name) -> bytes:
    """The name in wire form, uncompressed, with ASCII letters lower-cased."""
    out = bytearray()
    for label in name.labels:
        out.append(len(label))
        out += fold(label)
    out.append(0)
    return bytes(out)


def name_order_key(name: Name) -> tuple:
    """Sort key of the canonical name order (RFC 4034 section 6.1): label by label from the right, a shorter name first."""
    return tuple(fold(label) for label in reversed(name.labels))


def canonical_rdata(rtype: int, rdata: object) -> bytes:
    """The canonical RDATA bytes. The input must already be valid for its type."""
    if rtype in (TYPE_NS, TYPE_CNAME):
        rdata = NameData(lower_name(rdata.name))
    elif rtype == TYPE_MX:
        rdata = MX(rdata.preference, lower_name(rdata.exchange))
    elif rtype == TYPE_SOA:
        rdata = SOA(lower_name(rdata.mname), lower_name(rdata.rname), rdata.serial, rdata.refresh, rdata.retry, rdata.expire, rdata.minimum)
    data, error = encode_rdata(rtype, rdata)
    if error is not None:
        raise ValueError(error)  # a caller bug: the value was not validated
    return data


RRSET_MAGIC = b"P18-RS1"
DIGEST_MODULUS = 1 << 256


def rrset_digest(name: Name, rtype: int, ttl: int, rdata) -> int:
    """The digest of one record set as a 256-bit integer, so that the digests of a whole zone can be added.

    SHA-256 over the owner name (wire form, lower case), type, class IN, TTL and number of values, then each value as
    its canonical RDATA with a four-octet length, the values ordered as unsigned byte strings. It depends on the set
    alone, so a zone keeps the sum of the digests of its sets and a change costs two digests (docs/design/
    data-persistence-security.md section 5.2).
    """
    digest = hashlib.sha256()
    digest.update(RRSET_MAGIC)
    digest.update(wire_name_lower(name))
    digest.update(rtype.to_bytes(2, "big") + CLASS_IN.to_bytes(2, "big") + ttl.to_bytes(4, "big") + len(rdata).to_bytes(4, "big"))
    for value in sorted(canonical_rdata(rtype, rd) for rd in rdata):
        digest.update(len(value).to_bytes(4, "big") + value)
    return int.from_bytes(digest.digest(), "big")
