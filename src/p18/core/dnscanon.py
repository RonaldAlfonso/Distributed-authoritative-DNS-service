"""Canonical forms of DNS data, as in RFC 4034 section 6 (docs/design/data-persistence-security.md section 5.2).

Two values that mean the same thing have the same canonical bytes. The names inside
NS, CNAME, MX and SOA data are lower-cased and nothing is compressed. The stored data
of a zone keeps the case the administrator wrote; only comparisons and hashes use
these forms.
"""
from __future__ import annotations

from .codec import MX, SOA, NameData, TYPE_CNAME, TYPE_MX, TYPE_NS, TYPE_SOA, encode_rdata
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
