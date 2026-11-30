"""Store core (C6): the on-disk formats of DS-03 section 6.

This module holds the record framing, the encoding of log entries, snapshots, the hint
and `meta`, the `Store` that keeps them in files, and `recover`, which reads them all
back when a node starts.

Every file of a node except snapshots is a sequence of records [DS-03 6.2]:

    length   4 bytes, big-endian   size of the payload, at most MAX_PAYLOAD
    crc      4 bytes, big-endian   CRC-32 (IEEE) of the length bytes and the payload
    payload  length bytes          canonical JSON

The CRC covers the length, so a damaged length is detected, and a length above
MAX_PAYLOAD is treated as damage without allocating anything. CRC-32 IEEE is `zlib.crc32`
in Python and `hash/crc32` in Go.

The payload of a log entry is one JSON object [DS-03 4.4]: the fields of the command,
which the node writes (`id`, `p`, `at`, `op`), plus the index `i`, the term `t` and the
kind `k` that the store adds. A no-op entry has only `i`, `t` and `k`.

A snapshot is not a record [DS-03 6.2]:

    magic    8 bytes               "P18SNAP1"
    length   8 bytes, big-endian   size of the body
    body     length bytes          canonical JSON
    digest   32 bytes              SHA-256 of everything before it

The body is the state the node writes (the zones and the deduplication table)
plus the `index` and `term` of the last entry it includes, which the store adds.
"""
import dataclasses
import enum
import hashlib
import re
import struct
import zlib
from dataclasses import dataclass
from typing import List, Optional, Sequence, Tuple

from p18.core.canonical import decode_json, encode_json
from p18.core.raft import Entry, Restored
from p18.ports.filestore import TMP_SUFFIX, FileStore

HEADER_SIZE = 8
MAX_PAYLOAD = 1024 * 1024 + 4 * 1024  # one log entry (1 MiB) plus room for its fields

_HEADER = struct.Struct(">II")
_LENGTH = struct.Struct(">I")
_NONZERO = re.compile(rb"[^\x00]")

NOOP, OP = "noop", "op"
_ENTRY_FIELDS = frozenset(("i", "t", "k"))  # added by the store, so a command cannot use them

HARDSTATE = "hardstate"
LOG_DIR = "log/"
SEGMENT_SIZE = 8 * 1024 * 1024  # a segment that reaches this size is closed [DS-03 6.2]
_SEGMENT_NAME = re.compile(r"log/([0-9]{20})\.seg")

SNAPSHOT_DIR = "snapshots/"
SNAPSHOT_MAGIC = b"P18SNAP1"
SNAPSHOTS_KEPT = 2  # DS-03 6.4
_SNAPSHOT_LENGTH = struct.Struct(">Q")
_DIGEST_SIZE = 32
_SNAPSHOT_NAME = re.compile(r"snapshots/([0-9]{20})\.snap")
_SNAPSHOT_FIELDS = frozenset(("index", "term"))  # added by the store, so the state cannot use them

HINT = "hint"
META = "meta"
FORMAT_VERSION = 1  # of the files of a node; `meta` holds it


@dataclass(frozen=True, slots=True)
class StoreError:
    """Why the store refused something. ``code`` is the stable identifier of DS-03."""

    code: str
    detail: str = ""

    def __str__(self) -> str:
        return "%s: %s" % (self.code, self.detail) if self.detail else self.code


class Tail(enum.Enum):
    CLEAN = "clean"  # the data ends exactly after the last whole record
    TORN = "torn"  # an interrupted write: nothing valid follows the bad bytes
    DAMAGED = "damaged"  # bad bytes with a valid record after them: never truncate


@dataclass(frozen=True, slots=True)
class Record:
    offset: int  # where the record starts in the file
    payload: bytes


@dataclass(frozen=True, slots=True)
class Scan:
    """What `read_records` found in a file.

    ``records`` are the whole records with a good CRC from the start of the file, and
    ``end`` is the offset just after the last of them. The caller decides what to do
    with a TORN tail: in the file being appended to it is truncated at ``end``, because
    entries are acknowledged only after `fsync` [DS-03 6.5]. In any other file a torn
    tail is damage too.
    """

    records: Tuple[Record, ...]
    end: int
    tail: Tail


def encode_record(payload: bytes) -> Tuple[Optional[bytes], Optional[StoreError]]:
    if len(payload) > MAX_PAYLOAD:
        return None, StoreError("too_large", "payload of %d bytes, the limit is %d" % (len(payload), MAX_PAYLOAD))
    length = _LENGTH.pack(len(payload))
    return length + _LENGTH.pack(zlib.crc32(payload, zlib.crc32(length))) + payload, None


def read_records(data: bytes) -> Scan:
    records = []
    offset = 0
    while offset < len(data):
        payload = _record_at(data, offset)
        if payload is None:
            tail = Tail.DAMAGED if _valid_record_after(data, offset + 1) else Tail.TORN
            return Scan(tuple(records), offset, tail)
        records.append(Record(offset, payload))
        offset += HEADER_SIZE + len(payload)
    return Scan(tuple(records), offset, Tail.CLEAN)


def _record_at(data: bytes, offset: int) -> Optional[bytes]:
    """The payload of a whole record with a good CRC at offset, or None."""
    if len(data) - offset < HEADER_SIZE:
        return None
    length, crc = _HEADER.unpack_from(data, offset)
    end = offset + HEADER_SIZE + length
    if length > MAX_PAYLOAD or end > len(data):
        return None
    payload = data[offset + HEADER_SIZE:end]
    if zlib.crc32(payload, zlib.crc32(data[offset:offset + 4])) != crc:
        return None
    return payload


def _valid_record_after(data: bytes, start: int) -> bool:
    """Whether a whole record with a good CRC starts anywhere at or after start.

    This tells a torn tail from damage in the middle. A length damaged in the middle of
    a file can point past its end and look like an interrupted write; the records that
    follow it show that it is not. The search only runs after a bad record is found.

    Two facts keep it fast. MAX_PAYLOAD is below 2**24, so the first byte of a valid
    record is zero, and the JSON text of payloads never contains one. And a valid
    header is never all zeros (an empty payload has CRC 0x2144df1c), so inside a run
    of zeros a record can only start in the last 7 bytes of the run.
    """
    q = start
    while True:
        q = data.find(b"\x00", q)
        if q < 0 or len(data) - q < HEADER_SIZE:
            return False
        if not any(data[q:q + HEADER_SIZE]):
            nonzero = _NONZERO.search(data, q)
            if nonzero is None:
                return False
            q = max(q + 1, nonzero.start() - HEADER_SIZE + 1)
            continue
        if _record_at(data, q) is not None:
            return True
        q += 1


def encode_entry(index: int, entry: Entry) -> Tuple[Optional[bytes], Optional[StoreError]]:
    """The payload of the record of a log entry.

    The command must be a canonical JSON object without the fields `i`, `t` and `k`.
    The node builds it, so an error here is a bug in the node.
    """
    if entry.command is None:
        fields: dict = {"k": NOOP}
    else:
        command, error = decode_json(entry.command)
        if error is not None:
            return None, StoreError("bad_command", error)
        if not isinstance(command, dict):
            return None, StoreError("bad_command", "the command is not a JSON object")
        clash = sorted(_ENTRY_FIELDS.intersection(command))
        if clash:
            return None, StoreError("bad_command", "the command uses the entry fields %s" % ", ".join(clash))
        fields = dict(command, k=OP)
    fields.update(i=index, t=entry.term)
    payload, error = encode_json(fields)
    if error is not None:
        return None, StoreError("bad_command", error)
    return payload, None


def decode_entry(payload: bytes) -> Tuple[Optional[Tuple[int, Entry]], Optional[StoreError]]:
    """The index and the entry in the payload of a record, or why it is not a log entry."""
    fields, error = decode_json(payload)
    if error is not None:
        return None, StoreError("bad_entry", error)
    if not isinstance(fields, dict):
        return None, StoreError("bad_entry", "not a JSON object")
    index, term, kind = fields.pop("i", None), fields.pop("t", None), fields.pop("k", None)
    if not (_is_int(index) and index >= 1 and _is_int(term) and term >= 1):
        return None, StoreError("bad_entry", "the index and the term must be integers from 1")
    if kind == NOOP:
        if fields:
            return None, StoreError("bad_entry", "a no-op entry has the fields %s" % ", ".join(sorted(fields)))
        return (index, Entry(term, None)), None
    if kind == OP:
        command, _ = encode_json(fields)  # cannot fail: these fields were read as canonical JSON
        return (index, Entry(term, command)), None
    return None, StoreError("bad_entry", "unknown kind %r" % (kind,))


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)  # True is an int in Python


@dataclass(frozen=True, slots=True)
class Snapshot:
    """The applied state of a node at an index [DS-03 6.4].

    ``state`` is what the node builds, a canonical JSON object with the zones
    and the deduplication table. The store never looks inside it.
    """

    index: int  # the last entry the state includes
    term: int  # the term of that entry
    state: bytes


def encode_snapshot(snapshot: Snapshot) -> Tuple[Optional[bytes], Optional[StoreError]]:
    """The content of a snapshot file. An error here is a bug in the node."""
    if not (_is_int(snapshot.index) and snapshot.index >= 1 and _is_int(snapshot.term) and snapshot.term >= 1):
        return None, StoreError("bad_state", "the index and the term must be integers from 1")
    state, error = decode_json(snapshot.state)
    if error is not None:
        return None, StoreError("bad_state", error)
    if not isinstance(state, dict):
        return None, StoreError("bad_state", "the state is not a JSON object")
    clash = sorted(_SNAPSHOT_FIELDS.intersection(state))
    if clash:
        return None, StoreError("bad_state", "the state uses the snapshot fields %s" % ", ".join(clash))
    body, error = encode_json(dict(state, index=snapshot.index, term=snapshot.term))
    if error is not None:
        return None, StoreError("bad_state", error)
    data = SNAPSHOT_MAGIC + _SNAPSHOT_LENGTH.pack(len(body)) + body
    return data + hashlib.sha256(data).digest(), None


def decode_snapshot(data: bytes) -> Tuple[Optional[Snapshot], Optional[StoreError]]:
    """The snapshot in the content of a file, or why it is damaged."""
    start = len(SNAPSHOT_MAGIC) + _SNAPSHOT_LENGTH.size
    if len(data) < start + _DIGEST_SIZE or not data.startswith(SNAPSHOT_MAGIC):
        return None, StoreError("bad_snapshot", "not a snapshot")
    (length,) = _SNAPSHOT_LENGTH.unpack_from(data, len(SNAPSHOT_MAGIC))
    if length != len(data) - start - _DIGEST_SIZE:
        return None, StoreError("bad_snapshot", "the length does not match the size of the file")
    if hashlib.sha256(data[:-_DIGEST_SIZE]).digest() != data[-_DIGEST_SIZE:]:
        return None, StoreError("bad_snapshot", "the SHA-256 does not match")
    body, error = decode_json(data[start:-_DIGEST_SIZE])
    if error is not None:
        return None, StoreError("bad_snapshot", error)
    if not isinstance(body, dict):
        return None, StoreError("bad_snapshot", "the body is not a JSON object")
    index, term = body.pop("index", None), body.pop("term", None)
    if not (_is_int(index) and index >= 1 and _is_int(term) and term >= 1):
        return None, StoreError("bad_snapshot", "the index and the term must be integers from 1")
    state, _ = encode_json(body)  # cannot fail: these fields were read as canonical JSON
    return Snapshot(index, term, state), None


def snapshot_path(index: int) -> str:
    return "%s%020d.snap" % (SNAPSHOT_DIR, index)


def snapshot_indexes(files: FileStore) -> List[int]:
    """The indexes of the snapshot files, in order. Other names, such as `.tmp` files, are left out."""
    matches = (_SNAPSHOT_NAME.fullmatch(path) for path in files.list(SNAPSHOT_DIR))
    return sorted(int(match.group(1)) for match in matches if match is not None)


@dataclass(frozen=True, slots=True)
class Hint:
    """What a node knew when it was last current [DS-03 6.2]. It is never needed for safety."""

    last_current_ms: int  # wall-clock time in ms of the end of the last freshness lease
    commit: int  # the highest commit index the node had learned


def decode_hint(data: Optional[bytes]) -> Optional[Hint]:
    """The hint in the file, or None if it is missing or damaged.

    A lost hint is not an error [DS-03 6.5 step 6]: the node starts Expired, which errs
    toward not answering, and replays nothing until a leader announces the commit.
    """
    value = _single_record(data)
    if not (isinstance(value, dict) and value.keys() == {"last_current_ms", "commit"}
            and _is_int(value["last_current_ms"]) and value["last_current_ms"] >= 0
            and _is_int(value["commit"]) and value["commit"] >= 0):
        return None
    return Hint(value["last_current_ms"], value["commit"])


@dataclass(frozen=True, slots=True)
class Meta:
    """Whose files these are, written when the node is created and rewritten when it joins and when it starts [DS-03 6.1].

    ``joining`` says that the node was created in a group that already exists, so it has not been given the state of the group yet: it must
    not vote until it has (a member that comes back with no state cannot tell what it acknowledged before, and a vote from it can elect a leader
    that lacks entries it was part of the majority for). ``boot_ms`` is the highest boot number the node has used: the next start takes a
    larger one, so the number never goes down even when the clock of the host does."""

    node: str
    group: str
    joining: bool = False
    boot_ms: int = 0


def encode_meta(meta: Meta) -> bytes:
    if not (isinstance(meta.node, str) and meta.node and isinstance(meta.group, str) and meta.group):
        raise ValueError("the node and the group must be names")
    if not (isinstance(meta.joining, bool) and _is_int(meta.boot_ms) and meta.boot_ms >= 0):
        raise ValueError("joining is a boolean and boot_ms a non-negative integer")
    payload, error = encode_json({"format": FORMAT_VERSION, "node": meta.node, "group": meta.group, "joining": meta.joining, "boot": meta.boot_ms})
    return _framed(payload, error)


def decode_meta(data: bytes) -> Tuple[Optional[Meta], Optional[StoreError]]:
    """The owner of the files, or why they cannot be used.

    The format is checked first and alone, so that a later version of `meta` with other
    fields is reported as `unknown_format` and not as damage.
    """
    value = _single_record(data)
    if not (isinstance(value, dict) and _is_int(value.get("format")) and value["format"] >= 1):
        return None, StoreError("damaged_meta", "not a record with a format version")
    if value["format"] != FORMAT_VERSION:
        return None, StoreError("unknown_format", "format %d, this version reads %d"
                                % (value["format"], FORMAT_VERSION))
    # The first version wrote only the node and the group; a file without the other two fields is that one, and means a member of a group that
    # was created with it (not joining) and no boot number yet.
    if value.keys() not in ({"format", "node", "group"}, {"format", "node", "group", "joining", "boot"}):
        return None, StoreError("damaged_meta", "not a node and a group")
    if not (isinstance(value["node"], str) and value["node"] and isinstance(value["group"], str) and value["group"]):
        return None, StoreError("damaged_meta", "not a node and a group")
    joining, boot = value.get("joining", False), value.get("boot", 0)
    if not (isinstance(joining, bool) and _is_int(boot) and boot >= 0):
        return None, StoreError("damaged_meta", "joining and boot are a boolean and a non-negative integer")
    return Meta(value["node"], value["group"], joining, boot), None


def _single_record(data: Optional[bytes]) -> object:
    """The JSON value of a file that holds one record, or None if it is missing or damaged.

    These files are written with an atomic replace, so a torn record is damage too.
    """
    if data is None:
        return None
    scan = read_records(data)
    if scan.tail is not Tail.CLEAN or len(scan.records) != 1:
        return None
    value, error = decode_json(scan.records[0].payload)
    return value if error is None else None


def segment_path(first: int) -> str:
    """The file of the segment whose first entry is `first`. The fixed width keeps names in index order."""
    return "%s%020d.seg" % (LOG_DIR, first)


@dataclass
class _Segment:
    first: int  # index of its first entry, the number in its name
    path: str
    starts: List[int]  # offset of the record of each entry
    size: int  # bytes in the file

    @property
    def last(self) -> int:
        return self.first + len(self.starts) - 1


class Store:
    """The term, the vote and the log of Raft in files: implements `p18.ports.raft.RaftStorage`.

    `hardstate` holds one record {"term", "voted_for"}. The log is a list of segments,
    `log/<index of the first entry>.seg`, each a sequence of entry records [DS-03 6.1, 6.2].

    Every call is durable when it returns [DS-03 6.3]. Two rules keep a crash in the
    middle of a call from leaving a gap in the indexes, which recovery would take for
    damage and stop the node:

      * when a cut drops whole segments, they are removed from the last one backwards;
      * a segment is flushed before anything is written to the next one, so a crash
        cannot keep the bytes of a later segment and lose those of an earlier one.

    The snapshots, the hint and `meta` are written by the node through this store too.
    `recover` reads all the files back and builds it.
    """

    def __init__(self, files: FileStore, segments: List[_Segment], segment_size: int, base: int = 0, meta: Optional[Meta] = None):
        """Use `recover`, which reads the segments first. ``base`` is the index of the last entry that is not in the log any more
        because a snapshot holds it (DS-03 6.4): the first entry the log holds is ``base + 1``."""
        self._files = files
        self._segments = segments
        self._segment_size = segment_size
        self._base = base
        self._meta = meta

    @property
    def meta(self) -> Optional[Meta]:
        """Whose files these are, as they are on disk now."""
        return self._meta

    def update_meta(self, **changes) -> None:
        """Rewrite ``meta`` with some fields changed (``joining``, ``boot_ms``). It is an atomic replace, durable when it returns."""
        if self._meta is None:
            raise ValueError("this store was not opened with a meta")
        updated = dataclasses.replace(self._meta, **changes)
        self._files.replace(META, encode_meta(updated))
        self._meta = updated

    def last_index(self) -> int:
        return self._segments[-1].last if self._segments else self._base

    def save_hard_state(self, term: int, voted_for: Optional[str]) -> None:
        payload, error = encode_json({"term": term, "voted_for": voted_for})
        self._files.replace(HARDSTATE, _framed(payload, error))

    def replace_log_suffix(self, from_index: int, entries: Sequence[Entry]) -> None:
        last = self.last_index()
        if not self._base + 1 <= from_index <= last + 1:
            raise ValueError("cannot write from entry %d: the log holds entries %d to %d" % (from_index, self._base + 1, last))
        # Encode everything before touching a file, so that a bad entry changes nothing.
        records = [_framed(*encode_entry(from_index + k, entry)) for k, entry in enumerate(entries)]
        pending = self._cut(from_index) if from_index <= last else None  # the segment not yet flushed
        for k, record in enumerate(records):
            current = self._segments[-1] if self._segments else None
            if current is None or current.size >= self._segment_size:
                if pending is not None:
                    self._files.flush(pending.path)  # durable before the next segment exists
                current = _Segment(from_index + k, segment_path(from_index + k), [], 0)
                self._segments.append(current)
            self._files.append(current.path, record)
            current.starts.append(current.size)
            current.size += len(record)
            pending = current
        if pending is not None:
            self._files.flush(pending.path)  # one flush for the whole batch

    def save_snapshot(self, snapshot: Snapshot) -> None:
        """Write a snapshot, then delete the older ones beyond the latest SNAPSHOTS_KEPT.

        `replace` writes a `.tmp` file, flushes it, renames it and flushes the directory, so
        a crash leaves the old snapshot or the new one, never half of one. The older files
        are deleted only after that [DS-03 6.3].
        """
        self.save_snapshot_bytes(snapshot.index, _or_raise(*encode_snapshot(snapshot)))

    def save_snapshot_bytes(self, index: int, data: bytes) -> None:
        """``save_snapshot`` for a snapshot that was already encoded (``encode_snapshot``): the encoding is the work that grows with the state, so
        a node does it on another thread and brings the bytes here, where the files are written by the one thread that owns them."""
        existing = snapshot_indexes(self._files)
        if existing and index < existing[-1]:
            raise ValueError("snapshot at %d is older than the one at %d" % (index, existing[-1]))
        self._files.replace(snapshot_path(index), data)
        kept = sorted(set(existing) | {index})[-SNAPSHOTS_KEPT:]
        for old in existing:
            if old not in kept:
                self._files.remove(snapshot_path(old))

    def snapshot_file(self, index: int) -> Optional[bytes]:
        """The bytes of the snapshot file at ``index`` as they are on disk (what the leader sends in chunks), or None."""
        return self._files.read(snapshot_path(index))

    def snapshot_indexes(self) -> List[int]:
        """The indexes of the snapshot files, oldest first (whole or not: the node that wrote them knows they are whole)."""
        return snapshot_indexes(self._files)

    def compact(self, keep_from: int) -> int:
        """Remove the whole segments that hold only entries before ``keep_from`` (DS-03 6.4), oldest first so that what remains has no gap.
        The segment that holds ``keep_from``, and every later one, stays. Returns how many segments were removed. The caller has written
        a snapshot at or after ``keep_from`` first, because recovery without one stops (`damaged_snapshot`)."""
        removed = 0
        while len(self._segments) > 1 and self._segments[0].last < keep_from:
            self._files.remove(self._segments.pop(0).path)
            removed += 1
        if removed:
            self._base = self._segments[0].first - 1
        return removed

    def install_snapshot(self, snapshot: Snapshot) -> None:
        """Take a snapshot received from the leader as the whole state of the node: write it, then remove the log, which is behind it or does
        not agree with it. The snapshot is durable before anything is removed, so a crash in between leaves a snapshot ahead of a log that
        `recover` knows to drop."""
        self.save_snapshot(snapshot)
        while self._segments:  # newest first: a crash in between leaves the first entries of the old log, a log that still has no gap, behind the snapshot
            self._files.remove(self._segments.pop().path)
        self._base = snapshot.index

    def save_hint(self, hint: Hint) -> None:
        """Replace the hint. The node calls it at most once per second (tau) while it is fresh,
        and when it stops being fresh [DS-03 6.3]: the store has no clock to limit it."""
        if not (_is_int(hint.last_current_ms) and hint.last_current_ms >= 0
                and _is_int(hint.commit) and hint.commit >= 0):
            raise ValueError("the hint holds integers from 0")
        payload, error = encode_json({"last_current_ms": hint.last_current_ms, "commit": hint.commit})
        self._files.replace(HINT, _framed(payload, error))

    def _cut(self, from_index: int) -> Optional[_Segment]:
        """Drop the entries from `from_index` on. Returns the segment that was truncated, if any."""
        while self._segments and self._segments[-1].first >= from_index:
            self._files.remove(self._segments.pop().path)  # the last one first: never a gap
        if not self._segments or self._segments[-1].last < from_index:
            return None
        segment = self._segments[-1]
        keep = from_index - segment.first
        segment.size = segment.starts[keep]
        del segment.starts[keep:]
        self._files.truncate(segment.path, segment.size)
        return segment


@dataclass(frozen=True)
class Recovered:
    """What a node reads back when it starts [DS-03 6.5].

    The node loads ``snapshot`` (or starts from an empty state), applies the entries of
    ``restored.log`` after it up to ``restored.applied``, builds each zone as one value,
    and passes ``restored`` to Raft.
    """

    store: Store
    restored: Restored  # the term, the vote, the log from entry 1, and the index the state will hold
    snapshot: Optional[Snapshot]  # the newest good snapshot that matches the log
    last_current_ms: Optional[int]  # None if unknown: the node starts Expired
    notes: Tuple[str, ...]  # what recovery repaired or skipped, for the node to log


def recover(files: FileStore, meta: Meta, segment_size: int = SEGMENT_SIZE, joining: bool = False
            ) -> Tuple[Optional[Recovered], Optional[StoreError]]:
    """Read back everything a node keeps, as DS-03 6.5 says, or why it must not start.

    Every check comes before any repair, so a node that stops leaves its files exactly as
    they were, for an operator to look at. The repairs are deleting the `.tmp` files a
    crash left, cutting a torn tail off the last segment, and writing `meta` for a new node.

    ``joining`` is for a node with no files: it is written into its `meta`, and says that the node is entering a group that already exists
    (see `Meta`). A node that has files reads its own `meta` and ignores the argument: what a node is does not change because a configuration
    says it again at the next start.
    """
    encode_meta(meta)  # a bad name in the configuration fails before any file is touched
    paths = files.list("")
    leftovers = [path for path in paths if path.endswith(TMP_SUFFIX)]
    kept = [path for path in paths if not path.endswith(TMP_SUFFIX)]
    new_node = not kept

    found_meta = dataclasses.replace(meta, joining=joining, boot_ms=0)
    if not new_node:
        found_meta, error = _check_meta(files.read(META), meta)
        if error is not None:
            return None, error
    log_paths = [path for path in kept if path.startswith(LOG_DIR)]
    snapshots = snapshot_indexes(files)
    hard, error = _read_hardstate(files.read(HARDSTATE), has_data=bool(log_paths or snapshots))
    if error is not None:
        return None, error
    log, error = _read_log(files, log_paths)
    if error is not None:
        return None, error
    (term, voted_for), (segments, entries, torn) = hard, log
    base = segments[0].first - 1 if segments else 0  # the log starts after the entries a snapshot holds

    # The newest snapshot that is whole and matches the log. A log that does not start at entry 1 needs one (the entries before it were
    # compacted), and without one the node stops: `damaged_snapshot`.
    notes: List[str] = []
    snapshot = None
    conflict = False
    for index in reversed(snapshots):
        found, error = decode_snapshot(files.read(snapshot_path(index)) or b"")
        problem = str(error) if found is None else _mismatch(found, index, entries, base)
        if problem is None:
            snapshot = found
            break
        if found is not None and _conflicts(found, index, entries, base):
            # A whole snapshot inside the log with another term at its entry. The log of a node never disagrees with its own snapshot, because a
            # snapshot holds applied entries and those are never replaced. What is left is an installation from the leader that a crash cut:
            # the snapshot is written first, then the old log is removed, and what remains is a piece of a log the snapshot replaced.
            snapshot, conflict = found, True
            notes.append("%s disagrees with the log (%s): an installation was interrupted" % (snapshot_path(index), problem))
            break
        notes.append("skipped %s: %s" % (snapshot_path(index), problem))
    if base > 0 and snapshot is None:
        return None, StoreError("damaged_snapshot", "the log starts at entry %d and no snapshot is whole and agrees with it" % (base + 1))
    behind = snapshot is not None and bool(segments) and (conflict or snapshot.index > base + len(entries))  # the snapshot replaces the whole log
    if behind:
        notes.append("dropped the log, which ends at entry %d, behind or against the snapshot at %d" % (base + len(entries), snapshot.index))
    if snapshot is not None and (behind or not segments):
        entries, base = [], snapshot.index  # the snapshot is all the node has: the log starts after it
    base_term = snapshot.term if snapshot is not None and snapshot.index == base else None

    hint_data = files.read(HINT)
    hint = decode_hint(hint_data)
    if hint is None and hint_data is not None:
        notes.append("ignored a damaged hint: the node starts Expired")
    commit = hint.commit if hint is not None else 0
    last = base + len(entries)
    if commit > last:
        # The hint is written after the commit index moves, and the commit index only covers entries that are on this node's disk (a node
        # acknowledges an entry after its fsync, and a leader commits after its own). So the log cannot end before the hint: entries that
        # this node acknowledged, which may be part of a majority, are gone, and a node that votes with them missing can elect a leader
        # without them. It must not start; an operator decides (DS-03 6.5).
        return None, StoreError("damaged_log", "the hint says entry %d is committed, but the log ends at entry %d: acknowledged entries are missing" % (commit, last))
    top = snapshots[-1] if snapshots else 0
    if top > last:
        # A snapshot file exists that the log cannot stand in for: the node had applied entries up to there and cannot rebuild them.
        # Starting would take a rollback for a clean start, with its vote and term kept.
        return None, StoreError("damaged_snapshot", "the snapshot at entry %d cannot be used and the log ends at entry %d: applied entries are missing" % (top, last))
    applied = max(snapshot.index if snapshot is not None else 0, min(commit, last))

    for path in leftovers:
        files.remove(path)
        notes.append("deleted %s, left by a crash in the middle of a replace" % path)
    if behind:
        while segments:  # newest first, as ``install_snapshot`` does
            files.remove(segments.pop().path)
    elif segments and not segments[-1].starts:
        files.remove(segments[-1].path)
        notes.append("deleted %s: no whole entry reached it" % segments.pop().path)
    elif torn:
        files.truncate(segments[-1].path, segments[-1].size)
        files.flush(segments[-1].path)
        notes.append("cut a torn tail off %s at offset %d" % (segments[-1].path, segments[-1].size))
    if new_node:
        files.replace(META, encode_meta(found_meta))

    return Recovered(
        store=Store(files, segments, segment_size, base, found_meta),
        restored=Restored(term, voted_for, tuple(entries), applied, base, base_term),
        snapshot=snapshot,
        last_current_ms=hint.last_current_ms if hint is not None else None,
        notes=tuple(notes),
    ), None


def _check_meta(data: Optional[bytes], meta: Meta) -> Tuple[Optional[Meta], Optional[StoreError]]:
    """The `meta` on disk, or why the node must not start on these files. Only the node and the group are compared with the configuration."""
    if data is None:
        return None, StoreError("damaged_meta", "missing while other files exist")
    found, error = decode_meta(data)
    if error is not None:
        return None, error
    if (found.node, found.group) != (meta.node, meta.group):
        # Another node's votes must not be inherited: it could vote twice in one term.
        return None, StoreError("wrong_node", "the files are of node %r in group %r, not of node %r in group %r"
                                % (found.node, found.group, meta.node, meta.group))
    return found, None


def _mismatch(snapshot: Snapshot, index: int, entries: List[Entry], base: int = 0) -> Optional[str]:
    """Why a whole snapshot cannot be used with this log, or None. The log holds entries ``base + 1`` on. A snapshot ahead of the end of the log
    is fine (the log is behind it), one that ends before the log starts leaves a gap, and one inside the log must agree with the entry there."""
    if snapshot.index != index:
        return "it holds the state at entry %d" % snapshot.index
    if snapshot.index < base:
        return "the log starts at entry %d, after it" % (base + 1)
    if base < snapshot.index <= base + len(entries) and entries[snapshot.index - base - 1].term != snapshot.term:
        return "entry %d has term %d in the log, not %d" % (index, entries[index - base - 1].term, snapshot.term)
    return None


def _conflicts(snapshot: Snapshot, index: int, entries: List[Entry], base: int) -> bool:
    """A whole snapshot that sits inside the log and disagrees with the entry there."""
    return snapshot.index == index and base < index <= base + len(entries) and entries[index - base - 1].term != snapshot.term


def _framed(payload: Optional[bytes], error: object) -> bytes:
    """The record of a payload the store built."""
    return _or_raise(*encode_record(_or_raise(payload, error)))


def _or_raise(value: Optional[bytes], error: object) -> bytes:
    """The value of an encoding the caller asked for. An error here is a bug in the caller."""
    if error is not None or value is None:
        raise ValueError(str(error))
    return value


def _read_hardstate(data: Optional[bytes], has_data: bool
                    ) -> Tuple[Optional[Tuple[int, Optional[str]]], Optional[StoreError]]:
    if data is None:
        if has_data:  # a node writes entries and snapshots only after it saved a term
            return None, StoreError("damaged_hardstate", "missing while a log or a snapshot exists")
        return (0, None), None  # a new node
    value = _single_record(data)
    if not (isinstance(value, dict) and value.keys() == {"term", "voted_for"}
            and _is_int(value["term"]) and value["term"] >= 0
            and (value["voted_for"] is None or isinstance(value["voted_for"], str))):
        return None, StoreError("damaged_hardstate", "not one record with a term and a vote")
    return (value["term"], value["voted_for"]), None


def _read_log(files: FileStore, paths: List[str]
              ) -> Tuple[Optional[Tuple[List[_Segment], List[Entry], bool]], Optional[StoreError]]:
    """The segments, the entries, and whether the last segment has a torn tail."""
    segments: List[_Segment] = []
    entries: List[Entry] = []
    first_index = 1
    torn = False
    for position, path in enumerate(paths):
        match = _SEGMENT_NAME.fullmatch(path)
        if match is None:
            return None, StoreError("damaged_log", "unexpected file %s" % path)
        if position == 0:
            first_index = int(match.group(1))  # a log that was compacted starts after entry 1
            if first_index < 1:
                return None, StoreError("damaged_log", "%s names an entry before 1" % path)
        expected = first_index + len(entries)
        if int(match.group(1)) != expected:
            return None, StoreError("damaged_log", "%s where the segment of entry %d was expected" % (path, expected))
        data = files.read(path) or b""  # it was listed just before
        scan = read_records(data)
        is_last = position == len(paths) - 1
        if scan.tail is Tail.DAMAGED or (scan.tail is Tail.TORN and not is_last):
            return None, StoreError("damaged_log", "%s: bad record at offset %d" % (path, scan.end))
        if not scan.records and not is_last:
            return None, StoreError("damaged_log", "%s is empty and is not the last segment" % path)
        for record in scan.records:
            decoded, error = decode_entry(record.payload)
            if error is not None:
                return None, StoreError("damaged_log", "%s at offset %d: %s" % (path, record.offset, error.detail))
            index, entry = decoded
            if index != first_index + len(entries):
                return None, StoreError("damaged_log", "%s at offset %d: entry %d where %d was expected"
                                        % (path, record.offset, index, first_index + len(entries)))
            entries.append(entry)
        segments.append(_Segment(expected, path, [record.offset for record in scan.records], scan.end))
        torn = scan.tail is Tail.TORN
    return (segments, entries, torn), None
