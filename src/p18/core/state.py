"""The replicated state machine: log entries and how a node applies them (docs/design/data-persistence-security.md sections 2 to 4).

Every node applies the same committed entries in the same order and reaches the same
zones, the same deduplication table and the same hashes. That holds because ``apply``
uses nothing but the entry and the state: no clock, no randomness, no input or output.

- The **version** of a zone is the index of the last entry that changed it. The SOA
  serial that nodes publish is that index modulo 2^32, and an SOA serial sent by the
  administrator is ignored (section 3). An entry that changes nothing leaves both as
  they were.
- An operation **fails as a whole**. A batch either changes the zone once or is rejected
  and says which item broke it. A rejected entry is still a committed entry: every node
  rejects it with the same code.
- The **deduplication table** is part of the state. An ID applied twice with the same
  principal and content gives the first outcome again. The same ID with other content is
  rejected with ``id_reused``.

``apply`` raises ``ValueError`` only when it is called out of order, which is a bug of the
caller. A damaged entry is not a bug of the caller: it is rejected as ``malformed``.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Mapping

from . import canonical, ops
from .codec import NameData, TYPE_NS, TYPE_SOA
from .dedup import CAP, RETAIN_MS, DedupRecord, DedupTable
from .dnscanon import canonical_rdata, name_order_key
from .names import Name
from .names import parse_name
from .zone import RRset, Zone, ZoneError, make_rrset, make_zone
from .zonehash import zone_hash_hex

SNAPSHOT_VERSION = 1
MAX_ZONES = 64
MAX_ID_LENGTH = 64
MAX_PRINCIPAL_LENGTH = 256
_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
_SERIAL_MASK = 0xFFFFFFFF

OP = "op"
NOOP = "noop"


@dataclass(frozen=True, slots=True)
class Command:
    """What a log entry carries besides its index and term (the fields ``k id p at op`` of DS-03 4.4)."""

    kind: str  # "op" or "noop"
    op_id: str = ""
    principal: str = ""
    at: int = 0  # the leader's time in milliseconds when it received the request: used only to evict old IDs
    op: ops.Operation | None = None
    malformed: str = ""  # why an operation entry could not be read; apply rejects it


NOOP_COMMAND = Command(NOOP)


def valid_op_id(text) -> bool:
    """An operation ID is 1 to 64 characters from ``A-Z a-z 0-9 - _`` (DS-03 4.1)."""
    return isinstance(text, str) and _ID.fullmatch(text) is not None


@dataclass(frozen=True, slots=True)
class Outcome:
    """The result of applying one operation entry."""

    accepted: bool
    code: str  # "applied" or "no_change" when accepted, else the rejection code of DS-03 2.2
    version: int | None  # the version of the zone after the entry, when the zone still exists
    index: int  # the log index this outcome belongs to (the first one for a duplicate)
    detail: str = ""  # for a batch, which item failed
    duplicate: bool = False  # the ID had been applied before: this is the recorded outcome


# --- entries as bytes ----------------------------------------------------------------------------


def make_operation_command(op_id: str, principal: str, at: int, op: ops.Operation) -> tuple[Command | None, str | None]:
    if not isinstance(op_id, str) or _ID.fullmatch(op_id) is None:
        return None, "an operation ID has 1 to %d characters from A-Z a-z 0-9 - _" % MAX_ID_LENGTH
    if not isinstance(principal, str) or not 1 <= len(principal) <= MAX_PRINCIPAL_LENGTH:
        return None, "a principal has 1 to %d characters" % MAX_PRINCIPAL_LENGTH
    if not isinstance(at, int) or isinstance(at, bool) or not 0 <= at <= canonical.INT_MAX:
        return None, "at must be a non-negative integer"
    if not isinstance(op, ops.Operation):
        return None, "op is not an Operation"
    return Command(OP, op_id, principal, at, op), None


def command_to_json(command: Command) -> dict:
    if command.kind == NOOP:
        return {"k": NOOP}
    return {"k": OP, "id": command.op_id, "p": command.principal, "at": command.at, "op": ops.to_json(command.op)}


def entry_to_json(index: int, term: int, command: Command) -> dict:
    """The entry as a JSON-ready dict: the fields ``i t k id p at op`` of DS-03 4.4."""
    return {"i": index, "t": term, **command_to_json(command)}


def encode_entry(index: int, term: int, command: Command) -> bytes:
    """The canonical bytes of a log entry: what the log file holds."""
    data, error = canonical.encode_json(entry_to_json(index, term, command))
    if error is not None:
        raise ValueError(error)
    return data


def entry_from_json(obj) -> tuple[tuple[int, int, Command] | None, str | None]:
    """Read an entry from a decoded JSON object. An entry whose operation cannot be read still comes back, with
    ``malformed`` set, because if it is in the log every node must reject it the same way. An entry whose
    frame is damaged does not."""
    if not isinstance(obj, dict):
        return None, "an entry must be an object"
    index, term, kind = obj.get("i"), obj.get("t"), obj.get("k")
    for name, value in (("i", index), ("t", term)):
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            return None, "field %s must be a non-negative integer" % name
    if kind == NOOP:
        if set(obj) != {"i", "t", "k"}:
            return None, "a no-op entry has only the fields i t k"
        return (index, term, NOOP_COMMAND), None
    if kind != OP:
        return None, "unknown entry kind %r" % (kind,)
    if set(obj) != {"i", "t", "k", "id", "p", "at", "op"}:
        return None, "an operation entry has the fields i t k id p at op"
    op, problem = ops.from_json(obj["op"])
    if problem is not None:
        op_id, principal, at = obj["id"], obj["p"], obj["at"]
        valid = isinstance(op_id, str) and isinstance(principal, str) and isinstance(at, int) and not isinstance(at, bool)
        return (index, term, Command(OP, op_id if valid else "", principal if valid else "", at if valid else 0, None, problem)), None
    command, problem = make_operation_command(obj["id"], obj["p"], obj["at"], op)
    if problem is not None:
        return (index, term, Command(OP, "", "", 0, None, problem)), None
    return (index, term, command), None


def decode_entry(data: bytes) -> tuple[tuple[int, int, Command] | None, str | None]:
    """Read an entry from its canonical bytes. See ``entry_from_json``."""
    obj, error = canonical.decode_json(data)
    return (None, error) if error is not None else entry_from_json(obj)


def command_to_bytes(command: Command) -> bytes:
    """The bytes the Raft log carries for an operation entry: the canonical JSON object ``{"id","p","at","op"}``.

    Raft never reads them; it stores and replicates them. It is exactly the payload of a log record of DS-03 4.4 without
    the three fields the store adds (``i``, ``t``, ``k``), which is how the store builds and splits the record. A no-op
    entry carries no command at all (``None``).
    """
    if command.kind != OP or command.op is None:
        raise ValueError("only an operation entry has command bytes")
    data, error = canonical.encode_json({"id": command.op_id, "p": command.principal, "at": command.at, "op": ops.to_json(command.op)})
    if error is not None:
        raise ValueError(error)
    return data


def command_from_bytes(data) -> Command:
    """The command in the bytes of an entry. Never raises: bytes nobody can read give a ``malformed`` command, which
    every node rejects the same way when the entry is applied."""
    if data is None:
        return NOOP_COMMAND
    fields, error = canonical.decode_json(data) if isinstance(data, (bytes, bytearray)) else (None, "the command is not bytes")
    if error is not None:
        return Command(OP, malformed=error)
    if not isinstance(fields, dict) or set(fields) != {"id", "p", "at", "op"}:
        return Command(OP, malformed="a command has the fields id p at op")
    decoded, _ = entry_from_json({"i": 0, "t": 0, "k": OP, **fields})
    return decoded[2]


# --- zone changes --------------------------------------------------------------------------------


def _same_rrset(old: RRset, new: RRset) -> bool:
    """Equal as data. The SOA serial is derived, so it does not count."""
    if old.rtype != new.rtype or old.ttl != new.ttl or len(old.rdata) != len(new.rdata):
        return False
    if old.rtype == TYPE_SOA:
        return replace(old.rdata[0], serial=0) == replace(new.rdata[0], serial=0)
    return {canonical_rdata(old.rtype, v) for v in old.rdata} == {canonical_rdata(new.rtype, v) for v in new.rdata}


def _unchanged(old: Zone, new: Zone, items) -> bool:
    """True if every record set the operation touched is as it was. The rest of the zone cannot have changed."""
    for key in {(item.name, item.rtype) for item in items}:
        before, after = old.rrset(*key), new.rrset(*key)
        if (before is None) != (after is None) or (before is not None and not _same_rrset(before, after)):
            return False
    return True


def _stamp(zone: Zone, index: int) -> tuple[Zone | None, ZoneError | None]:
    """Give a changed zone its version and the serial derived from it."""
    soa = zone.soa
    stamped, error = make_rrset(soa.name, TYPE_SOA, soa.ttl, (replace(soa.rdata[0], serial=index & _SERIAL_MASK),))
    if error is not None:
        return None, error
    changed, error = zone.with_rrset(stamped)
    return (None, error) if error else (changed.with_version(index), None)


class _Fail(Exception):
    def __init__(self, code: str, detail: str = "") -> None:
        self.code, self.detail = code, detail


def _put(zone: Zone, item: ops.Put) -> Zone:
    rrset, error = make_rrset(item.name, item.rtype, item.ttl, item.rdata)
    if error is not None:
        raise _Fail(error.code, error.detail)
    existing = zone.rrset(item.name, item.rtype)
    if existing is not None and _same_rrset(existing, rrset):
        return zone
    changed, error = zone.with_rrset(rrset)
    if error is not None:
        raise _Fail(error.code, error.detail)
    return changed


def _delete(zone: Zone, item: ops.Delete) -> Zone:
    changed, error = zone.without_rrset(item.name, item.rtype)
    if error is not None:
        raise _Fail(error.code, error.detail)
    return changed


# --- the state -----------------------------------------------------------------------------------


class ReplicatedState:
    """The zones and the deduplication table of one node, changed only by ``apply``."""

    def __init__(self, retain_ms: int = RETAIN_MS, cap: int = CAP, max_zones: int = MAX_ZONES) -> None:
        self._zones: dict[Name, Zone] = {}
        self._max_zones = max_zones
        self._dedup = DedupTable(retain_ms, cap)
        self._hashes: dict[Name, tuple[Zone, str]] = {}
        self.clock_hi = 0
        self.last_applied = 0
        self.generation = 0  # grows every time the zones change, so a caller can tell cheaply

    def zones(self) -> Mapping[Name, Zone]:
        """A read-only snapshot of the zones. It never changes afterwards: a later change builds a new mapping."""
        return MappingProxyType(self._zones)

    def lookup(self, op_id: str) -> DedupRecord | None:
        return self._dedup.get(op_id)

    def dedup_size(self) -> int:
        return len(self._dedup)

    def dedup_items(self) -> list:
        """The remembered IDs and their records in the order applied: what a snapshot of the table holds."""
        return self._dedup.items()

    def digests(self) -> list[tuple[str, int, str]]:
        """``(zone, version, hash)`` for every zone, in canonical name order: what a leader sends in its heartbeats."""
        out = []
        for apex in sorted(self._zones, key=name_order_key):
            zone = self._zones[apex]
            cached = self._hashes.get(apex)
            if cached is None or cached[0] is not zone:
                cached = self._hashes[apex] = (zone, zone_hash_hex(zone))
            out.append((apex.to_text(), zone.version, cached[1]))
        return out

    def apply(self, index: int, term: int, command: Command) -> Outcome | None:
        """Apply the next committed entry. Returns its outcome, or None for a no-op entry."""
        if index != self.last_applied + 1:
            raise ValueError("entries must be applied in order: expected %d, got %d" % (self.last_applied + 1, index))
        self.last_applied = index
        if command.kind == NOOP:
            return None
        if command.malformed or command.op is None:
            return Outcome(False, "malformed", None, index, command.malformed)
        self.clock_hi = max(self.clock_hi, command.at)
        digest = ops.digest(command.op)
        seen = self._dedup.get(command.op_id)
        if seen is not None:
            outcome = (
                Outcome(seen.accepted, seen.code, seen.version, seen.index, duplicate=True)
                if seen.principal == command.principal and seen.digest == digest
                else Outcome(False, "id_reused", None, index)
            )
            self._dedup.evict(self.clock_hi)
            return outcome
        outcome = self._execute(command.op, index)
        self._dedup.add(command.op_id, DedupRecord(command.principal, digest, outcome.accepted, outcome.code, outcome.version, index, command.at))
        self._dedup.evict(self.clock_hi)
        return outcome

    def _execute(self, op: ops.Operation, index: int) -> Outcome:
        try:
            if op.kind == "create_zone":
                return self._create(op, index)
            zone = self._zones.get(op.zone)
            if zone is None:
                raise _Fail("no_such_zone", op.zone.to_text())
            if op.if_version is not None and zone.version != op.if_version:
                raise _Fail("version_mismatch", "the zone is at version %d" % zone.version)
            if op.kind == "delete_zone":
                self._replace_zones(lambda zones: zones.pop(op.zone))
                return Outcome(True, "applied", None, index)
            working = zone
            for position, item in enumerate(op.items):
                try:
                    working = _put(working, item) if isinstance(item, ops.Put) else _delete(working, item)
                except _Fail as failure:
                    raise _Fail(failure.code, "item %d: %s" % (position, failure.detail) if op.kind == "batch" else failure.detail) from None
            if _unchanged(zone, working, op.items):
                return Outcome(True, "no_change", zone.version, index)
            stamped, error = _stamp(working, index)
            if error is not None:
                raise _Fail(error.code, error.detail)
            self._replace_zones(lambda zones: zones.__setitem__(op.zone, stamped))
            return Outcome(True, "applied", index, index)
        except _Fail as failure:
            return Outcome(False, failure.code, None, index, failure.detail)

    def _create(self, op: ops.Operation, index: int) -> Outcome:
        if op.zone in self._zones:
            raise _Fail("zone_exists", op.zone.to_text())
        if len(self._zones) >= self._max_zones:
            raise _Fail("limit_exceeded", "a group has at most %d zones" % self._max_zones)
        soa, error = make_rrset(op.zone, TYPE_SOA, op.soa_ttl, (replace(op.soa, serial=index & _SERIAL_MASK),))
        if error is not None:
            raise _Fail(error.code, error.detail)
        ns, error = make_rrset(op.zone, TYPE_NS, op.ns_ttl, tuple(NameData(name) for name in op.ns))
        if error is not None:
            raise _Fail(error.code, error.detail)
        zone, error = make_zone(op.zone, [soa, ns], index)
        if error is not None:
            raise _Fail(error.code, error.detail)
        self._replace_zones(lambda zones: zones.__setitem__(op.zone, zone))
        return Outcome(True, "applied", index, index)

    def _replace_zones(self, change) -> None:
        """Copy, change, and swap, so a mapping handed out by ``zones()`` is never altered."""
        copy = dict(self._zones)
        change(copy)
        self._zones = copy
        self.generation += 1

    # --- snapshots -----------------------------------------------------------------------------

    def snapshot_body(self) -> bytes:
        """The whole state as canonical JSON: what C6 wraps in the snapshot envelope (DS-03 6.4).

        It is deterministic. Zones and record sets are in canonical order, and the deduplication table is in the order
        its entries were applied, so two nodes at the same index write the same bytes. A node that restored from a
        snapshot writes, at the same index, the bytes it was given.
        """
        zones = []
        for apex in sorted(self._zones, key=name_order_key):
            zone = self._zones[apex]
            rrsets = sorted(zone.rrsets(), key=lambda rs: (name_order_key(rs.name), rs.rtype))
            zones.append({
                "zone": apex.to_text(),
                "version": zone.version,
                "hash": zone_hash_hex(zone),
                "rrsets": [{"name": rs.name.to_text(), "type": rs.rtype, "ttl": rs.ttl, "rdata": [ops.rdata_to_hex(rs.rtype, v) for v in rs.rdata]} for rs in rrsets],
            })
        dedup = [
            {"id": op_id, "p": r.principal, "digest": r.digest, "accepted": r.accepted, "code": r.code, "version": r.version, "index": r.index, "at": r.at}
            for op_id, r in self._dedup.items()
        ]
        body = {"version": SNAPSHOT_VERSION, "last_applied": self.last_applied, "clock_hi": self.clock_hi, "zones": zones, "dedup": dedup}
        data, error = canonical.encode_json(body)
        if error is not None:
            raise ValueError(error)  # the state holds only what the encoder accepts: a failure here is a bug
        return data

    @classmethod
    def from_snapshot(cls, data: bytes, retain_ms: int = RETAIN_MS, cap: int = CAP, max_zones: int = MAX_ZONES) -> tuple["ReplicatedState | None", str | None]:
        """Rebuild a state from ``snapshot_body``. Everything is checked: the form, every zone against the rules of DS-03
        2.2, the serial against the version, and the hash of every zone against the hash the snapshot carries."""
        body, error = canonical.decode_json(data)
        if error is not None:
            return None, error
        if not isinstance(body, dict) or set(body) != {"version", "last_applied", "clock_hi", "zones", "dedup"}:
            return None, "a snapshot body has the fields version last_applied clock_hi zones dedup"
        if body["version"] != SNAPSHOT_VERSION:
            return None, "snapshot version %r is not supported" % (body["version"],)
        last_applied, clock_hi = body["last_applied"], body["clock_hi"]
        if not _non_negative(last_applied) or not _non_negative(clock_hi):
            return None, "last_applied and clock_hi are non-negative integers"
        if not isinstance(body["zones"], list) or not isinstance(body["dedup"], list):
            return None, "zones and dedup are lists"
        if len(body["zones"]) > max_zones:
            return None, "a snapshot has at most %d zones" % max_zones
        state = cls(retain_ms, cap, max_zones)
        zones: dict[Name, Zone] = {}
        for raw in body["zones"]:
            zone, error = _zone_from_json(raw, last_applied)
            if error is not None:
                return None, error
            if zone.apex in zones:
                return None, "zone %s appears twice" % zone.apex.to_text()
            zones[zone.apex] = zone
        for raw in body["dedup"]:
            record, error = _dedup_from_json(raw, last_applied)
            if error is not None:
                return None, error
            if not state._dedup.add(raw["id"], record):
                return None, "operation ID %s appears twice" % raw["id"]
        state._zones = zones
        state.last_applied, state.clock_hi = last_applied, clock_hi
        return state, None


def _non_negative(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= canonical.INT_MAX


def _zone_from_json(raw, last_applied: int) -> tuple[Zone | None, str | None]:
    if not isinstance(raw, dict) or set(raw) != {"zone", "version", "hash", "rrsets"}:
        return None, "a zone has the fields zone version hash rrsets"
    apex, error = parse_name(raw["zone"]) if isinstance(raw["zone"], str) else (None, "a zone name is a string")
    if error is not None:
        return None, "zone: %s" % error
    version = raw["version"]
    if not _non_negative(version) or not 1 <= version <= last_applied:
        return None, "zone %s: the version must be between 1 and last_applied" % apex.to_text()
    if not isinstance(raw["rrsets"], list):
        return None, "zone %s: rrsets is a list" % apex.to_text()
    rrsets = []
    for item in raw["rrsets"]:
        if not isinstance(item, dict) or set(item) != {"name", "type", "ttl", "rdata"}:
            return None, "zone %s: a record set has the fields name type ttl rdata" % apex.to_text()
        name, error = parse_name(item["name"]) if isinstance(item["name"], str) else (None, "a name is a string")
        if error is not None:
            return None, "zone %s: %s" % (apex.to_text(), error)
        rtype = item["type"]
        if not isinstance(item["rdata"], list) or isinstance(rtype, bool) or not isinstance(rtype, int):
            return None, "zone %s: bad record set" % apex.to_text()
        values = []
        for text in item["rdata"]:
            value, error = ops.rdata_from_hex(rtype, text)
            if error is not None:
                return None, "zone %s: %s" % (apex.to_text(), error)
            values.append(value)
        rrset, error = make_rrset(name, rtype, item["ttl"], values)
        if error is not None:
            return None, "zone %s: %s" % (apex.to_text(), error)
        if len(rrset.rdata) != len(values):
            return None, "zone %s: a record set has repeated values" % apex.to_text()
        rrsets.append(rrset)
    zone, error = make_zone(apex, rrsets, version)
    if error is not None:
        return None, "zone %s: %s" % (apex.to_text(), error)
    if zone.soa.rdata[0].serial != version & _SERIAL_MASK:
        return None, "zone %s: the SOA serial is not derived from the version" % apex.to_text()
    if zone_hash_hex(zone) != raw["hash"]:
        return None, "zone %s: the hash does not match its content" % apex.to_text()
    return zone, None


def _dedup_from_json(raw, last_applied: int) -> tuple[DedupRecord | None, str | None]:
    if not isinstance(raw, dict) or set(raw) != {"id", "p", "digest", "accepted", "code", "version", "index", "at"}:
        return None, "a deduplication record has the fields id p digest accepted code version index at"
    if not isinstance(raw["id"], str) or _ID.fullmatch(raw["id"]) is None:
        return None, "a deduplication record has a bad operation ID"
    if not isinstance(raw["p"], str) or not 1 <= len(raw["p"]) <= MAX_PRINCIPAL_LENGTH:
        return None, "a deduplication record has a bad principal"
    if not isinstance(raw["digest"], str) or re.fullmatch(r"[0-9a-f]{64}", raw["digest"]) is None:
        return None, "a deduplication record has a bad digest"
    if not isinstance(raw["accepted"], bool) or not isinstance(raw["code"], str):
        return None, "a deduplication record has a bad outcome"
    if raw["version"] is not None and not _non_negative(raw["version"]):
        return None, "a deduplication record has a bad version"
    if not _non_negative(raw["index"]) or not 1 <= raw["index"] <= last_applied or not _non_negative(raw["at"]):
        return None, "a deduplication record has a bad index or time"
    return DedupRecord(raw["p"], raw["digest"], raw["accepted"], raw["code"], raw["version"], raw["index"], raw["at"]), None
