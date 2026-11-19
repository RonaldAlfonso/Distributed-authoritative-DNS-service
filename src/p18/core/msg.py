"""The inter-node protocol: frames and messages (docs/architecture/architecture.md section 4, component C8).

A **frame** is one message on the wire:

    offset  size  field
    0       4     magic "P18N"
    4       1     version = 1
    5       1     type (1 to 8)
    6       2     flags: bit 0 = a MAC follows the body
    8       4     body length, unsigned, big-endian, at most MAX_BODY
    12      N     body: a canonical JSON object (canonical.py)
    12+N    32    MAC, if flag bit 0: HMAC-SHA256 of the bytes before it, under the cluster key

Every body starts with four fields: ``cluster`` (the group, so a frame of another group is
dropped), ``from`` (the sender), ``boot`` (the sender's start time: a larger value is a newer
process) and ``seq`` (a counter that starts at 1 in each boot).

Rules of the receiver, all of them returning an error value and never raising:

- a frame with a wrong magic, version, length, MAC or cluster, or an unknown type, is dropped;
- a field the receiver does not know is ignored, so a newer sender does not break an older receiver;
  a field it needs that is missing or of the wrong type drops the frame;
- ``PeerTracker`` drops frames from an old boot of a sender, and marks an AppendEntries whose
  ``seq`` is not above the highest seen as not extending the lease, so a duplicate or reordered
  old heartbeat cannot keep a lease alive.

Integers are exact (no floating point), times between nodes are integers in microseconds with the
suffix ``_us``, and binary values are lowercase hexadecimal (hashes) or base64 (snapshot data).
There is no retry at this level: the protocol resends state every heartbeat.

Authentication is optional. With a key configured every frame must carry a valid MAC.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import re
from dataclasses import dataclass

from . import canonical
from .state import Command, entry_from_json, entry_to_json

MAGIC = b"P18N"
VERSION = 1
HEADER = 12
MAC_LENGTH = 32
FLAG_MAC = 1
MAX_BODY = 1024 * 1024 + 64 * 1024
MAX_ENTRIES = 64
MAX_ENTRIES_BYTES = 1024 * 1024
MAX_DIGESTS = 64
MAX_SNAPSHOT_CHUNK = 256 * 1024
MAX_NAME = 128
MAX_INT = 2**63 - 1

_HEX64 = re.compile(r"[0-9a-f]{64}")


# --- messages ----------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PreVote:
    term: int
    candidate: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True, slots=True)
class PreVoteReply:
    term: int
    for_term: int
    granted: bool


@dataclass(frozen=True, slots=True)
class RequestVote:
    term: int
    candidate: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True, slots=True)
class VoteReply:
    term: int
    granted: bool


@dataclass(frozen=True, slots=True)
class AppendEntries:
    term: int
    leader: str
    prev_index: int
    prev_term: int
    entries: tuple  # of (index, term, Command), at most MAX_ENTRIES
    commit: int
    ready: bool  # the leader has committed an entry of its own term, so ``commit`` is exact
    sent_us: int  # the leader's own time, echoed back so it can date the acknowledgement
    digests: tuple = ()  # of (zone, version, hash), at most MAX_DIGESTS


@dataclass(frozen=True, slots=True)
class AppendReply:
    term: int
    success: bool
    match_index: int
    sent_us: int  # the value of the AppendEntries being answered
    hint: int  # on failure: where the leader should retry


@dataclass(frozen=True, slots=True)
class InstallSnapshot:
    term: int
    leader: str
    index: int
    snap_term: int
    total: int  # size of the whole snapshot in octets
    sha256: str  # of the whole snapshot, lowercase hexadecimal
    offset: int
    data: bytes  # this chunk, at most MAX_SNAPSHOT_CHUNK octets
    done: bool


@dataclass(frozen=True, slots=True)
class SnapshotReply:
    term: int
    index: int
    next_offset: int
    ok: bool


@dataclass(frozen=True, slots=True)
class Envelope:
    """A message with what the four common fields say about it."""

    cluster: str
    sender: str
    boot: int
    seq: int
    message: object


@dataclass(frozen=True, slots=True)
class FrameError:
    """Why a frame was dropped. ``code`` is meant for a counter, ``detail`` for a log line."""

    code: str  # bad_magic bad_version bad_length bad_mac wrong_cluster unknown_type malformed too_large
    detail: str = ""

    def __str__(self) -> str:
        return "%s: %s" % (self.code, self.detail) if self.detail else self.code


TYPES = {
    1: PreVote,
    2: PreVoteReply,
    3: RequestVote,
    4: VoteReply,
    5: AppendEntries,
    6: AppendReply,
    7: InstallSnapshot,
    8: SnapshotReply,
}
TYPE_NUMBER = {cls: number for number, cls in TYPES.items()}

# Wire field of each message field, and how to read it. u: unsigned integer, s: node name, b: boolean,
# h: SHA-256 in hexadecimal, e: entries, d: digests, x: base64 data.
_FIELDS = {
    PreVote: (("term", "u"), ("candidate", "s"), ("last_log_index", "u"), ("last_log_term", "u")),
    PreVoteReply: (("term", "u"), ("for_term", "u"), ("granted", "b")),
    RequestVote: (("term", "u"), ("candidate", "s"), ("last_log_index", "u"), ("last_log_term", "u")),
    VoteReply: (("term", "u"), ("granted", "b")),
    AppendEntries: (("term", "u"), ("leader", "s"), ("prev_index", "u"), ("prev_term", "u"), ("entries", "e"), ("commit", "u"), ("ready", "b"), ("sent_us", "u"), ("digests", "d")),
    AppendReply: (("term", "u"), ("success", "b"), ("match_index", "u"), ("sent_us", "u"), ("hint", "u")),
    InstallSnapshot: (("term", "u"), ("leader", "s"), ("index", "u"), ("snap_term", "u"), ("total", "u"), ("sha256", "h"), ("offset", "u"), ("data", "x"), ("done", "b")),
    SnapshotReply: (("term", "u"), ("index", "u"), ("next_offset", "u"), ("ok", "b")),
}
_OPTIONAL = {(AppendEntries, "digests")}  # a sender that does not send digests is still understood


def _is_uint(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= MAX_INT


def _is_name(value) -> bool:
    return isinstance(value, str) and 1 <= len(value) <= MAX_NAME


# --- encoding ----------------------------------------------------------------------------------


def _field_to_json(kind: str, value):
    if kind == "e":
        return [entry_to_json(index, term, command) for index, term, command in value]
    if kind == "d":
        return [{"zone": zone, "version": version, "hash": digest} for zone, version, digest in value]
    if kind == "x":
        return base64.b64encode(value).decode("ascii")
    return value


def _check_message(message) -> str | None:
    """What a sender must not send. The receiver checks the same things again on what arrives."""
    cls = type(message)
    if cls not in _FIELDS:
        return "not a message of the protocol"
    for name, kind in _FIELDS[cls]:
        value = getattr(message, name)
        if kind == "u" and not _is_uint(value):
            return "%s must be an integer from 0 to 2^63-1" % name
        if kind == "s" and not _is_name(value):
            return "%s must be a node name of 1 to %d characters" % (name, MAX_NAME)
        if kind == "b" and not isinstance(value, bool):
            return "%s must be a boolean" % name
        if kind == "h" and not (isinstance(value, str) and _HEX64.fullmatch(value)):
            return "%s must be 64 lowercase hexadecimal characters" % name
        if kind == "e":
            if not isinstance(value, (tuple, list)) or len(value) > MAX_ENTRIES:
                return "an AppendEntries carries at most %d entries" % MAX_ENTRIES
            for item in value:
                if not (isinstance(item, tuple) and len(item) == 3 and _is_uint(item[0]) and _is_uint(item[1]) and isinstance(item[2], Command)):
                    return "an entry is (index, term, Command)"
        if kind == "d":
            if not isinstance(value, (tuple, list)) or len(value) > MAX_DIGESTS:
                return "a message carries at most %d digests" % MAX_DIGESTS
            for item in value:
                if not (isinstance(item, tuple) and len(item) == 3 and isinstance(item[0], str) and _is_uint(item[1]) and isinstance(item[2], str) and _HEX64.fullmatch(item[2])):
                    return "a digest is (zone, version, hash)"
        if kind == "x" and (not isinstance(value, (bytes, bytearray)) or len(value) > MAX_SNAPSHOT_CHUNK):
            return "data is at most %d octets" % MAX_SNAPSHOT_CHUNK
    return None


def encode_frame(message, cluster: str, sender: str, boot: int, seq: int, key: bytes | None = None) -> tuple[bytes | None, FrameError | None]:
    """Build the frame of one message. With a key the frame carries its MAC."""
    problem = _check_message(message)
    if problem:
        return None, FrameError("malformed", problem)
    if not _is_name(cluster) or not _is_name(sender) or not _is_uint(boot) or not _is_uint(seq):
        return None, FrameError("malformed", "cluster, sender, boot and seq are required")
    body = {"cluster": cluster, "from": sender, "boot": boot, "seq": seq}
    for name, kind in _FIELDS[type(message)]:
        body[name] = _field_to_json(kind, getattr(message, name))
    if isinstance(message, AppendEntries):
        size, error = canonical.encode_json(body["entries"])
        if error or len(size) > MAX_ENTRIES_BYTES:
            return None, FrameError("too_large", "the entries of one message are at most %d octets" % MAX_ENTRIES_BYTES)
    data, error = canonical.encode_json(body)
    if error:
        return None, FrameError("malformed", error)
    if len(data) > MAX_BODY:
        return None, FrameError("too_large", "a body is at most %d octets" % MAX_BODY)
    flags = FLAG_MAC if key else 0
    frame = MAGIC + bytes([VERSION, TYPE_NUMBER[type(message)]]) + flags.to_bytes(2, "big") + len(data).to_bytes(4, "big") + data
    if key:
        frame += hmac.new(key, frame, hashlib.sha256).digest()
    return frame, None


# --- decoding ----------------------------------------------------------------------------------


def total_length(header: bytes) -> int | None:
    """The length of the whole frame, from its first 12 octets: what a reader of a byte stream needs. None if the
    header is not one of ours or its length is out of bounds."""
    if len(header) < HEADER or header[:4] != MAGIC or header[4] != VERSION:
        return None
    length = int.from_bytes(header[8:12], "big")
    if length > MAX_BODY:
        return None
    return HEADER + length + (MAC_LENGTH if int.from_bytes(header[6:8], "big") & FLAG_MAC else 0)


def _read_field(kind: str, value):
    if kind == "u":
        return (value, None) if _is_uint(value) else (None, "must be an integer from 0 to 2^63-1")
    if kind == "s":
        return (value, None) if _is_name(value) else (None, "must be a node name")
    if kind == "b":
        return (value, None) if isinstance(value, bool) else (None, "must be a boolean")
    if kind == "h":
        return (value, None) if isinstance(value, str) and _HEX64.fullmatch(value) else (None, "must be 64 lowercase hexadecimal characters")
    if kind == "e":
        if not isinstance(value, list) or len(value) > MAX_ENTRIES:
            return None, "must be a list of at most %d entries" % MAX_ENTRIES
        entries = []
        for position, raw in enumerate(value):
            decoded, error = entry_from_json(raw)
            if error:
                return None, "entry %d: %s" % (position, error)
            if decoded[2].malformed:
                return None, "entry %d has an operation that cannot be read: %s" % (position, decoded[2].malformed)
            entries.append(decoded)
        return tuple(entries), None
    if kind == "d":
        if not isinstance(value, list) or len(value) > MAX_DIGESTS:
            return None, "must be a list of at most %d digests" % MAX_DIGESTS
        digests = []
        for raw in value:
            if not (isinstance(raw, dict) and isinstance(raw.get("zone"), str) and _is_uint(raw.get("version")) and isinstance(raw.get("hash"), str) and _HEX64.fullmatch(raw["hash"])):
                return None, "a digest is {zone, version, hash}"
            digests.append((raw["zone"], raw["version"], raw["hash"]))
        return tuple(digests), None
    if not isinstance(value, str):  # "x"
        return None, "must be a base64 string"
    try:
        data = base64.b64decode(value.encode("ascii"), validate=True)
    except (ValueError, UnicodeEncodeError):
        return None, "is not valid base64"
    if len(data) > MAX_SNAPSHOT_CHUNK:
        return None, "is more than %d octets" % MAX_SNAPSHOT_CHUNK
    return data, None


def decode_frame(data: bytes, cluster: str, key: bytes | None = None) -> tuple[Envelope | None, FrameError | None]:
    """Read one frame addressed to ``cluster``. With a key the MAC is required and checked first."""
    if not isinstance(data, (bytes, bytearray)):
        return None, FrameError("malformed", "a frame is bytes")
    data = bytes(data)
    if len(data) < HEADER:
        return None, FrameError("bad_length", "shorter than the 12 octet header")
    if data[:4] != MAGIC:
        return None, FrameError("bad_magic")
    if data[4] != VERSION:
        return None, FrameError("bad_version", "version %d" % data[4])
    kind = data[5]
    flags = int.from_bytes(data[6:8], "big")
    length = int.from_bytes(data[8:12], "big")
    if length > MAX_BODY:
        return None, FrameError("bad_length", "body of %d octets" % length)
    has_mac = bool(flags & FLAG_MAC)
    expected = HEADER + length + (MAC_LENGTH if has_mac else 0)
    if len(data) != expected:
        return None, FrameError("bad_length", "the header says %d octets, the frame has %d" % (expected, len(data)))
    if key is not None:
        if not has_mac:
            return None, FrameError("bad_mac", "a MAC is required")
        if not hmac.compare_digest(hmac.new(key, data[:-MAC_LENGTH], hashlib.sha256).digest(), data[-MAC_LENGTH:]):
            return None, FrameError("bad_mac", "the MAC does not match")
    elif has_mac:
        return None, FrameError("bad_mac", "a MAC came but no key is configured")
    cls = TYPES.get(kind)
    if cls is None:
        return None, FrameError("unknown_type", "type %d" % kind)
    body, error = canonical.decode_json(data[HEADER:HEADER + length])
    if error:
        return None, FrameError("malformed", error)
    if not isinstance(body, dict):
        return None, FrameError("malformed", "the body is not an object")
    if body.get("cluster") != cluster:
        return None, FrameError("wrong_cluster", "%r" % (body.get("cluster"),))
    sender, boot, seq = body.get("from"), body.get("boot"), body.get("seq")
    if not _is_name(sender) or not _is_uint(boot) or not _is_uint(seq):
        return None, FrameError("malformed", "from, boot and seq are required")
    values = {}
    for name, field_kind in _FIELDS[cls]:
        if name not in body:
            if (cls, name) in _OPTIONAL:
                values[name] = ()
                continue
            return None, FrameError("malformed", "missing field %s" % name)
        value, error = _read_field(field_kind, body[name])
        if error:
            return None, FrameError("malformed", "%s %s" % (name, error))
        values[name] = value
    return Envelope(cluster, sender, boot, seq, cls(**values)), None


# --- the sender and the receiver's memory --------------------------------------------------------


class Sender:
    """Numbers the frames of one node in one boot."""

    def __init__(self, cluster: str, node: str, boot: int, key: bytes | None = None) -> None:
        self.cluster, self.node, self.boot, self.key = cluster, node, boot, key
        self.seq = 0

    def frame(self, message) -> tuple[bytes | None, FrameError | None]:
        data, error = encode_frame(message, self.cluster, self.node, self.boot, self.seq + 1, self.key)
        if error is None:
            self.seq += 1  # a frame that could not be built does not use a number
        return data, error


@dataclass(frozen=True, slots=True)
class Verdict:
    process: bool  # False: drop the frame
    extend_lease: bool  # False: handle an AppendEntries but do not count it as a sign of life


class PeerTracker:
    """What a node remembers about each sender to tell old frames from new ones."""

    def __init__(self) -> None:
        self._latest: dict[str, list] = {}  # sender -> [boot, highest seq]

    def check(self, envelope: Envelope) -> Verdict:
        seen = self._latest.get(envelope.sender)
        if seen is None or envelope.boot > seen[0]:
            self._latest[envelope.sender] = [envelope.boot, envelope.seq]  # a new process: its counter starts again
            return Verdict(True, True)
        if envelope.boot < seen[0]:
            return Verdict(False, False)  # a frame from a process that has since been replaced
        fresh = envelope.seq > seen[1]
        if fresh:
            seen[1] = envelope.seq
        return Verdict(True, fresh or not isinstance(envelope.message, AppendEntries))
