"""The audit file of one node, ``audit.log``, written through the node's ``FileStore`` (DS-03 8.5).

``write`` appends one record and flushes it before it returns, so the endpoint answers only once the record is
durable: a power cut right after an answer keeps its record. The endpoint answers requests on several threads, so
one lock makes each record take the next ``seq`` and the hash of the record before it.

When the node starts, the writer goes on from the last whole record (``p18.core.audit.read_tail``). A last line with
no line feed is a write that a crash interrupted before the answer, so it is cut off, and a note says so. The rest of
the file is not judged here: a broken chain does not stop a node, and ``p18.adapters.audit_check`` reports it.

The file lives next to the Raft store, on the same disk; ``p18.core.store.recover`` leaves it alone. Without a data
directory the ``FileStore`` is in memory and so is the audit file, like the log.
"""
from __future__ import annotations

import threading

from p18.core import audit

PATH = "audit.log"


class AuditLog:
    def __init__(self, files, node: str) -> None:
        """Open the file on ``files`` (a ``FileStore``) for the node ``node``. Raises what the ``FileStore`` raises:
        a node that cannot keep its audit file must not take administrative requests."""
        self._files, self.node = files, node
        self._lock = threading.Lock()
        data = files.read(PATH) or b""
        tail = audit.read_tail(data)
        notes = []
        if tail.size < len(data):
            files.truncate(PATH, tail.size)
            files.flush(PATH)
            notes.append("cut a torn last line off %s at offset %d" % (PATH, tail.size))
        self.notes = tuple(notes)  # what opening repaired, for the node to log
        self._seq, self._prev = tail.seq, tail.prev

    def write(self, entry: audit.Entry) -> int:
        """Append the record of one request and make it durable. Returns its ``seq``."""
        with self._lock:
            line = audit.encode_record(entry, self._seq, self._prev)
            self._files.append(PATH, line)
            self._files.flush(PATH)
            seq, self._seq, self._prev = self._seq, self._seq + 1, audit.line_hash(line)
        return seq
