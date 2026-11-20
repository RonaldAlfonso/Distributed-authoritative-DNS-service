"""Who may administer the zones: identities, keys and grants (C7; DS-03 section 8.3).

Every node reads the same file, ``admin-keys.json``, written by hand by whoever runs the group:

    {"format": 1,
     "identities": [
       {"principal": "alice",
        "keys": {"alice-2026-11": "<64 lowercase hexadecimal digits: 32 random bytes>"},
        "grants": [{"zone": "example.com.", "allow": ["read", "write"]},
                   {"zone": "*", "allow": ["read"]}]}]}

An identity is the principal written into the log entries it makes. It may hold more than one key, so a key can be
replaced without a pause: add the new key on every node, move the clients to it, then remove the old one. A key ID
names exactly one key in the whole file, and no secret appears twice: two identities that shared a secret could sign
as each other.

A grant names one zone, or ``*`` for every zone, and a set of permissions. A grant on a zone covers that zone only,
not the zones below it. The permissions are independent of each other:

    read         GET requests for the zone; status and the lists need read on some zone
    write        put_rrset, delete_rrset and batch in the zone
    zone_admin   create_zone and delete_zone for the zone

The file is refused as a whole when anything in it is wrong, with the place of the first fault, so that a typing
mistake never leaves a node with other permissions than the operator meant. Pure functions: the caller reads the file
and the clock.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from types import MappingProxyType
from typing import Mapping

from .names import Name, parse_name

FORMAT_VERSION = 1
SECRET_BYTES = 32

READ = "read"
WRITE = "write"
ZONE_ADMIN = "zone_admin"
PERMISSIONS = (READ, WRITE, ZONE_ADMIN)
EVERY_ZONE = "*"

_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")  # key IDs and principals: the characters of an operation ID (DS-03 4.1)
_SECRET = re.compile(r"[0-9a-f]{%d}" % (2 * SECRET_BYTES))


@dataclass(frozen=True)
class Grant:
    zone: Name | None  # None is every zone
    allow: frozenset


@dataclass(frozen=True)
class Identity:
    principal: str
    grants: tuple

    def may(self, permission: str, zone: Name | None = None) -> bool:
        """Whether a grant allows ``permission`` on ``zone``. With no zone, on some zone: what the status, the list of
        zones and the state of an operation need."""
        return any(permission in grant.allow and (grant.zone is None or zone is None or grant.zone == zone)
                   for grant in self.grants)


class Keys:
    """The identities of ``admin-keys.json``, by key ID. Its text never shows a secret, so it can be logged."""

    def __init__(self, by_key: Mapping[str, tuple]) -> None:
        self._by_key = MappingProxyType(dict(by_key))

    def lookup(self, key_id: str) -> tuple | None:
        """``(secret, identity)`` for a key ID, or None if no identity has it."""
        return self._by_key.get(key_id)

    def key_ids(self) -> tuple:
        return tuple(sorted(self._by_key))

    def __repr__(self) -> str:
        pairs = ("%s=%s" % (key_id, self._by_key[key_id][1].principal) for key_id in self.key_ids())
        return "Keys(%s)" % ", ".join(pairs)


def required(op) -> tuple:
    """``(permission, zone)`` that an operation needs [DS-03 8.3]."""
    return (ZONE_ADMIN if op.kind in ("create_zone", "delete_zone") else WRITE), op.zone


def read_keys(data: bytes) -> tuple:
    """Read ``admin-keys.json``. Returns ``(Keys, None)``, or ``(None, error)`` naming the first fault."""
    document, error = _parse(data)
    if error is not None:
        return None, error
    problem = _exact(document, {"format", "identities"}, "the file")
    if problem is not None:
        return None, problem
    if type(document["format"]) is not int or document["format"] != FORMAT_VERSION:
        return None, "format: unknown version %r, expected %d" % (document["format"], FORMAT_VERSION)
    if not isinstance(document["identities"], list):
        return None, "identities: not a list"
    by_key, principals, secrets = {}, set(), set()
    for number, raw in enumerate(document["identities"]):
        where = "identities[%d]" % number
        identity, keys, error = _identity(raw, where)
        if error is not None:
            return None, error
        if identity.principal in principals:
            return None, "%s.principal: %r appears twice" % (where, identity.principal)
        principals.add(identity.principal)
        for key_id, secret in keys:
            if key_id in by_key:
                return None, "%s.keys: the key ID %r appears twice" % (where, key_id)
            if secret in secrets:
                return None, "%s.keys.%s: the same secret is used by another key" % (where, key_id)
            secrets.add(secret)
            by_key[key_id] = (secret, identity)
    return Keys(by_key), None


def _identity(raw, where: str) -> tuple:
    problem = _exact(raw, {"principal", "keys", "grants"}, where)
    if problem is not None:
        return None, None, problem
    principal = raw["principal"]
    if not _is_id(principal):
        return None, None, "%s.principal: 1 to 64 characters from A-Z a-z 0-9 - _" % where
    if not isinstance(raw["keys"], dict) or not raw["keys"]:
        return None, None, "%s.keys: an object with at least one key" % where
    keys = []
    for key_id, text in raw["keys"].items():
        if not _is_id(key_id):
            return None, None, "%s.keys: the key ID %r is not 1 to 64 characters from A-Z a-z 0-9 - _" % (where, key_id)
        if not isinstance(text, str) or _SECRET.fullmatch(text) is None:
            return None, None, "%s.keys.%s: %d lowercase hexadecimal digits" % (where, key_id, 2 * SECRET_BYTES)
        keys.append((key_id, bytes.fromhex(text)))
    if not isinstance(raw["grants"], list):
        return None, None, "%s.grants: not a list" % where
    grants = []
    for number, grant in enumerate(raw["grants"]):
        found, error = _grant(grant, "%s.grants[%d]" % (where, number))
        if error is not None:
            return None, None, error
        grants.append(found)
    return Identity(principal, tuple(grants)), keys, None


def _grant(raw, where: str) -> tuple:
    problem = _exact(raw, {"zone", "allow"}, where)
    if problem is not None:
        return None, problem
    text, allow = raw["zone"], raw["allow"]
    zone = None
    if text != EVERY_ZONE:
        if not isinstance(text, str) or not text.endswith("."):
            return None, "%s.zone: a name with a final dot, or %r" % (where, EVERY_ZONE)
        zone, error = parse_name(text)
        if error is not None:
            return None, "%s.zone: %s" % (where, error)
    if not isinstance(allow, list) or not allow:
        return None, "%s.allow: a list with at least one of %s" % (where, ", ".join(PERMISSIONS))
    for permission in allow:
        if permission not in PERMISSIONS:
            return None, "%s.allow: unknown permission %r" % (where, permission)
    if len(set(allow)) != len(allow):
        return None, "%s.allow: a permission appears twice" % where
    return Grant(zone, frozenset(allow)), None


def _is_id(text) -> bool:
    return isinstance(text, str) and _ID.fullmatch(text) is not None


def _exact(obj, fields: set, where: str) -> str | None:
    if not isinstance(obj, dict):
        return "%s: not an object" % where
    faults = []
    if fields - set(obj):
        faults.append("missing " + ", ".join(sorted(fields - set(obj))))
    if set(obj) - fields:
        faults.append("unknown " + ", ".join(sorted(set(obj) - fields)))
    return "%s: %s" % (where, "; ".join(faults)) if faults else None


def _parse(data: bytes) -> tuple:
    """Plain JSON, as a person writes it. A repeated key, a fraction and NaN are refused."""
    try:
        return json.loads(data.decode("utf-8"), object_pairs_hook=_pairs, parse_float=_no_fraction,
                          parse_constant=_no_fraction), None
    except (ValueError, RecursionError) as exc:  # UnicodeDecodeError is a ValueError
        return None, "not JSON: %s" % exc


def _pairs(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("the key %r appears twice in one object" % key)
        out[key] = value
    return out


def _no_fraction(text):
    raise ValueError("%s: numbers are integers" % text)
