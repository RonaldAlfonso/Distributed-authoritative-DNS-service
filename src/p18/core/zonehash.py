"""The hash of a zone (docs/design/data-persistence-security.md section 5.2).

Every node computes the hash of each zone it holds. The leader sends the list of
(zone, version, hash) with its heartbeats, and a follower compares the zones where its
version equals the leader's. A difference means the copies diverged, and the node stops
answering for that zone (DS-02 4.5).

The hash does not depend on JSON. It is SHA-256 over this sequence of bytes, built in
the canonical form of DNS (RFC 4034 section 6):

    "P18-ZH1"
    the apex name, wire form, lower case
    for each record set, ordered by owner name (canonical name order) and then by type:
        owner name, wire form, lower case
        type (2 octets), class IN (2), TTL (4), number of values (2)
        for each value, ordered as unsigned byte strings of its canonical form:
            length (2), canonical RDATA

The SOA serial is the derived one, so two nodes at different versions hash differently. The
case in which names were written is not part of the hash: it is the same data (R3.6).
"""
from __future__ import annotations

import hashlib

from .codec import CLASS_IN
from .dnscanon import canonical_rdata, name_order_key, wire_name_lower
from .zone import Zone

MAGIC = b"P18-ZH1"


def zone_hash(zone: Zone) -> bytes:
    """The 32 octets of the hash."""
    digest = hashlib.sha256()
    digest.update(MAGIC)
    digest.update(wire_name_lower(zone.apex))
    for rrset in sorted(zone.rrsets(), key=lambda rs: (name_order_key(rs.name), rs.rtype)):
        digest.update(wire_name_lower(rrset.name))
        digest.update(rrset.rtype.to_bytes(2, "big") + CLASS_IN.to_bytes(2, "big") + rrset.ttl.to_bytes(4, "big") + len(rrset.rdata).to_bytes(2, "big"))
        for value in sorted(canonical_rdata(rrset.rtype, rd) for rd in rrset.rdata):
            digest.update(len(value).to_bytes(2, "big") + value)
    return digest.digest()


def zone_hash_hex(zone: Zone) -> str:
    return zone_hash(zone).hex()
