"""Who may administer the zones: signed requests, identities, keys and grants (C7; DS-03 sections 8.2 to 8.4).

**Signed requests.** Every administrative request carries three headers: the key ID, the time in seconds, and an
HMAC-SHA256 under the key of five lines (``string_to_sign``): the method, the path and query, the time, the key ID and
the SHA-256 of the body. ``authenticate`` checks a request in the order of DS-03 8.2: the size of the body, a known key
ID, the signature (compared in constant time), then the time, which must be within 300 seconds of the node's clock.
Every field has one form only and none can hold a line feed, so two requests never give the same signed text. The
answer carries ``response_signature``, an HMAC of the request signature, the status and the hash of the answer, so
an old answer cannot pass for the answer to a new request. A replay inside the window is the business of the
operation ID (DS-03 8.4), not of this module.

**Identities.** Every node reads the same file, ``admin-keys.json``, written by hand by whoever runs the group:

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

import hashlib
import hmac
import json
import re
from dataclasses import dataclass
from types import MappingProxyType
from typing import Mapping

from .admin import MAX_REQUEST_BYTES
from .names import Name, parse_name

HEADER_KEY = "X-P18-Key"
HEADER_TIME = "X-P18-Time"
HEADER_SIGNATURE = "X-P18-Signature"
HEADER_RESPONSE_SIGNATURE = "X-P18-Response-Signature"
TIME_WINDOW_S = 300  # F of DS-03 8.4, the tolerance RFC 8945 recommends

TOO_LARGE = "too_large"
UNAUTHENTICATED = "unauthenticated"
BAD_TIME = "bad_time"
RATE_LIMITED = "rate_limited"

FAILURES_ALLOWED = 20  # DS-03 8.6: after this many failed authentications from one address in a window...
FAILURE_WINDOW_S = 60  # ...of one minute...
BLOCK_S = 60  # ...the address gets rate_limited for one minute, with no signature checked
MAX_ADDRESSES = 4096  # addresses watched at once, so that many addresses cannot make the table grow without end

FORMAT_VERSION = 1
SECRET_BYTES = 32

READ = "read"
WRITE = "write"
ZONE_ADMIN = "zone_admin"
PERMISSIONS = (READ, WRITE, ZONE_ADMIN)
EVERY_ZONE = "*"

_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")  # key IDs and principals: the characters of an operation ID (DS-03 4.1)
_SECRET = re.compile(r"[0-9a-f]{%d}" % (2 * SECRET_BYTES))
_METHOD = re.compile(r"[A-Z]{1,16}")
_TARGET = re.compile(r"/[!-~]*")  # the path and query as sent: printable ASCII with no space
_TIME = re.compile(r"0|[1-9][0-9]{0,11}")  # whole seconds since the Unix epoch, with no leading zero
_SIGNATURE = re.compile(r"[0-9a-f]{64}")


# --- signed requests (DS-03 8.2, 8.4) ------------------------------------------------------------


@dataclass(frozen=True)
class Verdict:
    """What ``authenticate`` found. ``code`` is None when the request may go on, else its refusal (DS-03 7.1).

    ``reason`` says which check failed, for the audit and the node's log. The client gets only the code."""

    code: str | None
    reason: str = ""
    key_id: str | None = None  # the key ID the request claimed, when it is well formed
    identity: Identity | None = None  # who signed: set when the signature is right, even if the time is not
    signature: str | None = None  # the request signature, when right: what the response signature covers


def string_to_sign(method: str, target: str, time_text: str, key_id: str, body: bytes) -> bytes:
    """The text an administrator signs [DS-03 8.2]: five lines joined by a line feed, in ASCII.

        METHOD \\n path-and-query \\n time \\n key-id \\n hex(SHA-256(body))

    The fields must have the form ``authenticate`` checks."""
    return "\n".join((method, target, time_text, key_id, hashlib.sha256(body).hexdigest())).encode("ascii")


def request_signature(secret: bytes, method: str, target: str, time_text: str, key_id: str, body: bytes) -> str:
    """The value of the X-P18-Signature header: the HMAC-SHA256 of ``string_to_sign``, in lowercase hexadecimal.

    For a client. A field that ``authenticate`` would refuse is a mistake of the caller, and raises ValueError."""
    problem = _form_problem(method, target, time_text, key_id)
    if problem is not None:
        raise ValueError(problem)
    return _hmac(secret, string_to_sign(method, target, time_text, key_id, body))


def response_signature(secret: bytes, signature: str, status: int, body: bytes) -> str:
    """The value of the X-P18-Response-Signature header [DS-03 8.2]: the HMAC-SHA256 under the same key of

        request signature \\n status \\n hex(SHA-256(answer body))

    It ties the answer to the one request it answers."""
    text = "\n".join((signature, "%d" % status, hashlib.sha256(body).hexdigest()))
    return _hmac(secret, text.encode("ascii"))


def authenticate(keys: Keys, method: str, target: str, key_id: str | None, time_text: str | None,
                 signature: str | None, body: bytes, now_s: float, max_body: int = MAX_REQUEST_BYTES) -> Verdict:
    """The checks of DS-03 8.2 and 8.4 on one request, in order: the size of the body, a known key ID, the signature,
    and the time against ``now_s``, the node's wall clock in seconds. Header values are given as received, or None.

    A request that fails before its signature is right is ``unauthenticated``, whatever the cause, so it learns
    nothing about the keys. Only a request signed with a right key learns that its time is off (``bad_time``)."""
    if len(body) > max_body:
        return Verdict(TOO_LARGE, "the body has %d bytes, more than %d" % (len(body), max_body))
    claimed = key_id if valid_id(key_id) else None
    for header, value in ((HEADER_KEY, key_id), (HEADER_TIME, time_text), (HEADER_SIGNATURE, signature)):
        if value is None:
            return Verdict(UNAUTHENTICATED, "no %s header" % header, claimed)
    problem = _form_problem(method, target, time_text, key_id)
    if problem is None and (not isinstance(signature, str) or _SIGNATURE.fullmatch(signature) is None):
        problem = "the signature is not 64 lowercase hexadecimal digits"
    if problem is not None:
        return Verdict(UNAUTHENTICATED, problem, claimed)
    found = keys.lookup(key_id)
    if found is None:
        return Verdict(UNAUTHENTICATED, "unknown key ID", claimed)
    secret, identity = found
    if not hmac.compare_digest(_hmac(secret, string_to_sign(method, target, time_text, key_id, body)), signature):
        return Verdict(UNAUTHENTICATED, "wrong signature", claimed)
    skew = int(now_s) - int(time_text)  # both in whole seconds, as the header is (and as Go's Unix() gives)
    if abs(skew) > TIME_WINDOW_S:
        return Verdict(BAD_TIME, "the time is %d s off, more than %d" % (skew, TIME_WINDOW_S), claimed, identity,
                       signature)
    return Verdict(None, "", claimed, identity, signature)


def _form_problem(method, target, time_text, key_id) -> str | None:
    if not isinstance(method, str) or _METHOD.fullmatch(method) is None:
        return "the method is not 1 to 16 capital letters"
    if not isinstance(target, str) or _TARGET.fullmatch(target) is None:
        return "the path is not printable ASCII that starts with /"
    if not isinstance(time_text, str) or _TIME.fullmatch(time_text) is None:
        return "the time is not whole seconds with no leading zero"
    if not valid_id(key_id):
        return "the key ID is not 1 to 64 characters from A-Z a-z 0-9 - _"
    return None


def _hmac(secret: bytes, text: bytes) -> str:
    return hmac.new(secret, text, hashlib.sha256).hexdigest()


# --- limits on failed requests (DS-03 8.6) -------------------------------------------------------


class FailureLimit:
    """Failed authentications per remote address [DS-03 8.6].

    After ``limit`` failures from one address within ``window_s`` seconds, the address is blocked for ``block_s``
    seconds: the endpoint answers ``rate_limited`` to it at once, without reading the body or checking a signature.
    That bounds the cost of guessing a key and of a flood of bad signatures. Other addresses are not affected. When
    the block ends, the count starts again from zero.

    The time is a value given by the caller, so the rule is the same on every run. Not thread-safe: the endpoint
    holds a lock around it. At most ``max_addresses`` addresses are watched: past that, those whose failures are
    old are forgotten first, then the ones watched longest.
    """

    def __init__(self, limit: int = FAILURES_ALLOWED, window_s: float = FAILURE_WINDOW_S, block_s: float = BLOCK_S,
                 max_addresses: int = MAX_ADDRESSES) -> None:
        self._limit, self._window_s, self._block_s, self._max = limit, window_s, block_s, max_addresses
        self._failures: dict = {}  # address -> times of its recent failures, oldest first (at most limit - 1)
        self._blocked: dict = {}  # address -> time at which its block ends

    def blocked(self, address: str, now_s: float) -> bool:
        """Whether requests from ``address`` are refused now."""
        until = self._blocked.get(address)
        if until is None:
            return False
        if now_s < until:
            return True
        del self._blocked[address]
        return False

    def failed(self, address: str, now_s: float) -> bool:
        """Count one failed authentication from ``address``. Returns True if it blocks the address."""
        recent = [t for t in self._failures.pop(address, ()) if t > now_s - self._window_s]
        recent.append(now_s)
        if len(recent) >= self._limit:
            self._blocked[address] = now_s + self._block_s
        else:
            self._failures[address] = recent  # re-inserted, so the dict stays ordered by last failure
        self._bound(now_s)
        return address in self._blocked

    def watched(self) -> int:
        """How many addresses the limit remembers now."""
        return len(self._failures) + len(self._blocked)

    def _bound(self, now_s: float) -> None:
        if self.watched() <= self._max:
            return
        for address in [a for a, until in self._blocked.items() if until <= now_s]:
            del self._blocked[address]
        for address in [a for a, times in self._failures.items() if times[-1] <= now_s - self._window_s]:
            del self._failures[address]
        while self.watched() > self._max and self._failures:
            del self._failures[next(iter(self._failures))]  # the address whose last failure is the oldest
        while self.watched() > self._max:
            del self._blocked[next(iter(self._blocked))]


# --- identities and grants (DS-03 8.3) -----------------------------------------------------------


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
    if not valid_id(principal):
        return None, None, "%s.principal: 1 to 64 characters from A-Z a-z 0-9 - _" % where
    if not isinstance(raw["keys"], dict) or not raw["keys"]:
        return None, None, "%s.keys: an object with at least one key" % where
    keys = []
    for key_id, text in raw["keys"].items():
        if not valid_id(key_id):
            return None, None, "%s.keys: the key ID %r is not 1 to 64 characters from A-Z a-z 0-9 - _" % (where, key_id)
        secret = decode_secret(text)
        if secret is None:
            return None, None, "%s.keys.%s: %d lowercase hexadecimal digits" % (where, key_id, 2 * SECRET_BYTES)
        keys.append((key_id, secret))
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


def valid_id(text) -> bool:
    """Whether ``text`` may be a principal or a key ID: 1 to 64 characters from ``A-Z a-z 0-9 - _``."""
    return isinstance(text, str) and _ID.fullmatch(text) is not None


def decode_secret(text) -> bytes | None:
    """The 32 bytes of a secret written as 64 lowercase hexadecimal digits, or None if it is written otherwise."""
    if not isinstance(text, str) or _SECRET.fullmatch(text) is None:
        return None
    return bytes.fromhex(text)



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
