"""The hash of a zone (docs/design/data-persistence-security.md section 5.2).

Every node computes the hash of each zone it holds. The leader sends the list of
(zone, version, hash) with its heartbeats, and a follower compares the zones where its
version equals the leader's. A difference means the copies diverged, and the node stops
answering for that zone (DS-02 4.5).

The hash does not depend on JSON. It is SHA-256 over this sequence of bytes:

    "P18-ZH2"
    the apex name, wire form, lower case
    the number of record sets (4 octets)
    the sum, modulo 2^256, of the digests of the record sets (32 octets)

The digest of a record set (``dnscanon.rrset_digest``) is built in the canonical form of DNS (RFC 4034
section 6) and depends on that set alone. Because the digests are added, they do not depend on the order,
and a zone keeps the running sum: a change of one record set costs two digests and not a pass over the
zone. The zone itself does that bookkeeping (``Zone.digest_sum``); this module only closes the sum.

The SOA serial is the derived one, so two nodes at different versions hash differently. The case in which
names were written is not part of the hash: it is the same data (R3.6).

The sum is a check for bugs and damage between copies that are not adversaries (the failure model leaves out
a node that lies, ADR 0001 5.2 N1), not a defence against someone who chooses record sets to collide.
"""
from __future__ import annotations

import hashlib

from .dnscanon import wire_name_lower
from .zone import Zone

MAGIC = b"P18-ZH2"


def zone_hash(zone: Zone) -> bytes:
    """The 32 octets of the hash. Constant time: the zone holds the sum of the digests of its record sets."""
    digest = hashlib.sha256()
    digest.update(MAGIC)
    digest.update(wire_name_lower(zone.apex))
    digest.update(zone.rrset_count.to_bytes(4, "big"))
    digest.update(zone.digest_sum.to_bytes(32, "big"))
    return digest.digest()


def zone_hash_hex(zone: Zone) -> str:
    return zone_hash(zone).hex()
