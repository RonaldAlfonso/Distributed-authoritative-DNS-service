"""The audit record of the administrative interface (C7; DS-03 section 8.5).

Each node writes one record for every administrative request it handles, refused and unauthenticated ones included,
before it answers. The file, ``audit.log``, has one record per line: canonical JSON, which escapes every line feed
inside a text, so a line is always exactly one record, whatever a request held. The fields:

    seq, time_ms     the number of the record (1, 2, ...) and the node's wall clock in milliseconds
    node, remote     the node, and the address the request came from
    key, principal   the key ID the request claimed, and the identity if its signature was right (else null)
    request          method, path, and the operation's id, kind and zone when it was a write that could be read
    status           the HTTP status of the answer
    outcome, code    accepted, rejected or unknown for a write the node took; refused for any refusal; read for a
                     read that was answered. The code of the answer, if it had one
    version, index   for an accepted or rejected write
    prev             the SHA-256 of the previous line, in lowercase hexadecimal; null for the first record

``prev`` chains the records. ``check_chain`` walks the file and reports where the chain first breaks: a line that was
changed, removed or inserted shows at the next line, whose ``prev`` or ``seq`` no longer fits. The chain is not
signed, so it shows a casual change, not one by someone who controls the node and rebuilds it (DS-03 8.5). Two
changes it cannot show at all: removing whole records from the end, and changing the last record, which has no next
line to witness it.

A last line with no line feed is a write that a crash interrupted. Since the record of a write is flushed before the
answer, that request was never answered, so the writer cuts the line off when the node starts (``read_tail``). The
record of a read is flushed lazily (``adapters.audit_log``), so a power cut can also cut off the reads of the last second.

``read_tail`` is given the end of the file or all of it, and in both cases the buffer must start at a line boundary.

Pure functions: the endpoint (A4) gathers the fields, and the file goes through the ``FileStore`` port.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass

from . import canonical

OUTCOMES = ("accepted", "rejected", "unknown", "refused", "read")
MAX_PATH = 256  # a longer path is cut: a request must not make the audit file grow by its own size
_FIELDS = {"seq", "time_ms", "node", "remote", "key", "principal", "request", "status", "outcome", "code", "version",
           "index", "prev"}
_REQUEST_FIELDS = {"method", "path", "id", "kind", "zone"}


@dataclass(frozen=True)
class Entry:
    """What the endpoint knows about one request and its answer. ``encode_record`` adds ``seq`` and ``prev``."""

    time_ms: int
    node: str
    remote: str
    method: str
    path: str
    status: int
    outcome: str
    key: str | None = None
    principal: str | None = None
    op_id: str | None = None
    kind: str | None = None
    zone: str | None = None
    code: str | None = None
    version: int | None = None
    index: int | None = None


def encode_record(entry: Entry, seq: int, prev: str | None) -> bytes:
    """One line of the file, with its line feed. Raises ValueError for an entry the endpoint should never make."""
    if entry.outcome not in OUTCOMES:
        raise ValueError("unknown outcome %r" % entry.outcome)
    path = entry.path if len(entry.path) <= MAX_PATH else entry.path[:MAX_PATH] + "..."
    record = {
        "seq": seq, "time_ms": entry.time_ms, "node": entry.node, "remote": entry.remote,
        "key": entry.key, "principal": entry.principal,
        "request": {"method": entry.method, "path": path, "id": entry.op_id, "kind": entry.kind, "zone": entry.zone},
        "status": entry.status, "outcome": entry.outcome, "code": entry.code,
        "version": entry.version, "index": entry.index, "prev": prev,
    }
    data, error = canonical.encode_json(record)
    if error is not None:
        raise ValueError(error)
    return data + b"\n"


def line_hash(line: bytes) -> str:
    """The SHA-256 of one line without its line feed: what the next record's ``prev`` holds."""
    return hashlib.sha256(line.rstrip(b"\n")).hexdigest()


@dataclass(frozen=True)
class Tail:
    """Where a writer goes on after a restart."""

    seq: int  # the seq of the next record
    prev: str | None  # the prev of the next record
    size: int  # the bytes of whole lines: anything after them is a torn line to cut off


def read_tail(data: bytes) -> Tail:
    """Where to go on writing after the records in ``data``. It reads only the last whole line, so a node starts
    whatever the rest of the file holds; ``check_chain`` is the tool that judges the file."""
    size = data.rfind(b"\n") + 1
    if size == 0:
        return Tail(1, None, 0)
    start = data.rfind(b"\n", 0, size - 1) + 1
    last = data[start:size]
    value, error = canonical.decode_json(last.rstrip(b"\n"))
    seq = value.get("seq") if error is None and isinstance(value, dict) else None
    if not _is_count(seq):
        seq = data.count(b"\n", 0, size)  # a damaged last line: number the next one by its place
    return Tail(seq + 1, line_hash(last), size)


@dataclass(frozen=True)
class Report:
    """What ``check_chain`` found. ``broken`` is the 1-based line where the chain first breaks, or None."""

    records: int  # whole lines read before the chain broke, or all of them
    broken: int | None = None
    reason: str = ""
    torn: bool = False  # the last line has no line feed: a write that a crash interrupted


def check_chain(data: bytes) -> Report:
    """Walk the whole file and report the first place where the chain breaks [DS-03 8.5; test plan SEC-10]."""
    lines = data.split(b"\n")
    torn = lines[-1] != b""
    whole = lines[:-1]
    prev = None
    for number, line in enumerate(whole, start=1):
        problem = _line_problem(line, number, prev)
        if problem is not None:
            return Report(number - 1, number, problem, torn)
        prev = line_hash(line)
    return Report(len(whole), None, "", torn)


def _line_problem(line: bytes, number: int, prev: str | None) -> str | None:
    value, error = canonical.decode_json(line)
    if error is not None:
        return "not a record in canonical JSON: %s" % error
    if not isinstance(value, dict) or set(value) != _FIELDS:
        return "not a record: the fields are not those of DS-03 8.5"
    request = value["request"]
    if not isinstance(request, dict) or set(request) != _REQUEST_FIELDS:
        return "not a record: the request fields are not those of DS-03 8.5"
    if value["outcome"] not in OUTCOMES:
        return "unknown outcome %r" % (value["outcome"],)
    if not _is_count(value["seq"]) or value["seq"] != number:  # true == 1 in Python, so the type is checked first
        if number == 1:
            return "the first record has seq %r, not 1: records were removed from the start" % (value["seq"],)
        return "seq %r where %d was due: a record was removed or inserted before this one" % (value["seq"], number)
    if value["prev"] != prev:
        if number == 1:
            return "the first record has a prev: records were removed from the start"
        return "prev is not the hash of line %d: that line was changed, or a line was removed or inserted" % (
            number - 1)
    return None


def _is_count(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1
