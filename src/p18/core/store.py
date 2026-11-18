"""Store core (C6): the on-disk formats of DS-03 section 6.

This module holds the record framing and the encoding of log entries. Segments,
snapshots and the recovery procedure come next, in the same module.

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
from typing import Optional, Tuple

from p18.core.canonical import decode_json, encode_json
from p18.core.raft import Entry

HEADER_SIZE = 8
MAX_PAYLOAD = 1024 * 1024 + 4 * 1024  # one log entry (1 MiB) plus room for its fields

_HEADER = struct.Struct(">II")
_LENGTH = struct.Struct(">I")
_NONZERO = re.compile(rb"[^\x00]")

NOOP, OP = "noop", "op"
_ENTRY_FIELDS = frozenset(("i", "t", "k"))  # added by the store, so a command cannot use them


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
