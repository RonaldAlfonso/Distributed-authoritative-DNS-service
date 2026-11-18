"""Store core (C6): the on-disk formats of DS-03 section 6.

This module holds the record framing, the encoding of log entries, and the `Store` that
keeps the term, the vote and the log of Raft in files. Snapshots, the hint and the rest of
the recovery procedure come next, in the same module.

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
"""
import enum
import re
import struct
import zlib
from dataclasses import dataclass
from typing import List, Optional, Sequence, Tuple

from p18.core.canonical import decode_json, encode_json
from p18.core.raft import Entry, Restored
from p18.ports.filestore import FileStore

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

    Snapshots, the hint, `meta` and the cleanup of `.tmp` files come with the rest of the
    recovery procedure of DS-03 6.5.
    """

    def __init__(self, files: FileStore, segments: List[_Segment], segment_size: int):
        """Use `Store.open`, which reads the segments first."""
        self._files = files
        self._segments = segments
        self._segment_size = segment_size

    @classmethod
    def open(cls, files: FileStore, segment_size: int = SEGMENT_SIZE
             ) -> Tuple[Optional[Tuple["Store", Restored]], Optional[StoreError]]:
        """Read the term, the vote and the log back. Returns the store and what it read.

        A torn tail of the last segment is cut off: those entries were never acknowledged,
        because entries are acknowledged only after `flush` [DS-03 6.5]. Any other damage is
        an error, `damaged_hardstate` or `damaged_log`, and then no file is changed.
        """
        paths = files.list(LOG_DIR)
        hard, error = _read_hardstate(files.read(HARDSTATE), has_log=bool(paths))
        if error is not None:
            return None, error
        log, error = _read_log(files, paths)
        if error is not None:
            return None, error
        (term, voted_for), (segments, entries, torn) = hard, log
        if segments and not segments[-1].starts:
            files.remove(segments.pop().path)  # started, but no whole entry reached it
        elif torn:
            files.truncate(segments[-1].path, segments[-1].size)
            files.flush(segments[-1].path)
        return (cls(files, segments, segment_size), Restored(term, voted_for, tuple(entries))), None

    def last_index(self) -> int:
        return self._segments[-1].last if self._segments else 0

    def save_hard_state(self, term: int, voted_for: Optional[str]) -> None:
        payload, error = encode_json({"term": term, "voted_for": voted_for})
        self._files.replace(HARDSTATE, _framed(payload, error))

    def replace_log_suffix(self, from_index: int, entries: Sequence[Entry]) -> None:
        last = self.last_index()
        if not 1 <= from_index <= last + 1:
            raise ValueError("cannot write from entry %d: the log ends at %d" % (from_index, last))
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


def _framed(payload: Optional[bytes], error: object) -> bytes:
    """The record of a payload the store built. An error here is a bug in the caller."""
    if error is None:
        data, error = encode_record(payload)
        if error is None:
            return data
    raise ValueError(str(error))


def _read_hardstate(data: Optional[bytes], has_log: bool
                    ) -> Tuple[Optional[Tuple[int, Optional[str]]], Optional[StoreError]]:
    if data is None:
        if has_log:  # a node appends entries only after it saved a term
            return None, StoreError("damaged_hardstate", "missing while a log exists")
        return (0, None), None  # a new node
    scan = read_records(data)
    if scan.tail is not Tail.CLEAN or len(scan.records) != 1:
        return None, StoreError("damaged_hardstate", "not one whole record")  # it is replaced, never torn
    value, error = decode_json(scan.records[0].payload)
    if error is not None:
        return None, StoreError("damaged_hardstate", error)
    if not (isinstance(value, dict) and value.keys() == {"term", "voted_for"}
            and _is_int(value["term"]) and value["term"] >= 0
            and (value["voted_for"] is None or isinstance(value["voted_for"], str))):
        return None, StoreError("damaged_hardstate", "not a term and a vote")
    return (value["term"], value["voted_for"]), None


def _read_log(files: FileStore, paths: List[str]
              ) -> Tuple[Optional[Tuple[List[_Segment], List[Entry], bool]], Optional[StoreError]]:
    """The segments, the entries, and whether the last segment has a torn tail."""
    segments: List[_Segment] = []
    entries: List[Entry] = []
    torn = False
    for position, path in enumerate(paths):
        match = _SEGMENT_NAME.fullmatch(path)
        if match is None:
            return None, StoreError("damaged_log", "unexpected file %s" % path)
        expected = len(entries) + 1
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
            if index != len(entries) + 1:
                return None, StoreError("damaged_log", "%s at offset %d: entry %d where %d was expected"
                                        % (path, record.offset, index, len(entries) + 1))
            entries.append(entry)
        segments.append(_Segment(expected, path, [record.offset for record in scan.records], scan.end))
        torn = scan.tail is Tail.TORN
    return (segments, entries, torn), None
