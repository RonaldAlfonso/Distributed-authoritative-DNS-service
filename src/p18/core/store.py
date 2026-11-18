"""Store core (C6): the on-disk formats of DS-03 section 6.

This module holds the record framing, the first piece of C6. Segments, snapshots and the
recovery procedure come next, in the same module.

Every file of a node except snapshots is a sequence of records [DS-03 6.2]:

    length   4 bytes, big-endian   size of the payload, at most MAX_PAYLOAD
    crc      4 bytes, big-endian   CRC-32 (IEEE) of the length bytes and the payload
    payload  length bytes          canonical JSON

The CRC covers the length, so a damaged length is detected, and a length above
MAX_PAYLOAD is treated as damage without allocating anything. CRC-32 IEEE is `zlib.crc32`
in Python and `hash/crc32` in Go.
"""
import enum
import re
import struct
import zlib
from dataclasses import dataclass
from typing import Optional, Tuple

HEADER_SIZE = 8
MAX_PAYLOAD = 1024 * 1024 + 4 * 1024  # one log entry (1 MiB) plus room for its fields

_HEADER = struct.Struct(">II")
_LENGTH = struct.Struct(">I")
_NONZERO = re.compile(rb"[^\x00]")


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
