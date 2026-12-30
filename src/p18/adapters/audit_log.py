"""The audit files of one node, ``audit.log`` and the files after it, written through the node's ``FileStore`` (DS-03 8.5).

``write`` appends one record and, for a record that must be, flushes it before it returns: the endpoint answers only once the
record is durable, so a power cut right after an answer keeps its record. The endpoint answers requests on several threads, so
one lock makes each record take the next ``seq`` and the hash of the record before it.

**Reads are made durable lazily.** The record of a read that was answered (``write(entry, durable=False)``) is appended and not
flushed: a poller that reads the status every few milliseconds doubled the cost of a write, since every request paid an ``fsync``
on the disk of the Raft log. Such a record becomes durable with the next flush of the file (any record that is written with
``durable=True`` flushes everything before it), or at the first ``write`` of any record after ``FLUSH_AFTER_S`` has passed since the
oldest record that is not flushed, or when ``flush()`` is called (the runtime does it when it stops). There is no timer thread: a node
that has no requests has nothing to flush. What a power cut can lose is the read records of the last second, and nothing else; a
process that is killed loses nothing, since the bytes are already in the page cache.

When the node starts, the writer goes on from the last whole record (``p18.core.audit.read_tail``). A last line with
no line feed is a write that a crash interrupted before the answer, so it is cut off, and a note says so. The rest of
the file is not judged here: a broken chain does not stop a node, and ``p18.adapters.audit_check`` reports it. Only the last
``TAIL_BYTES`` of the file are read to find the tail, if the ``FileStore`` has ``read_tail``, so a start does not cost the length
of the file; the whole file is read when the end does not tell enough (a last line that is damaged, or a file that is all one line).

**The file is cut in segments.** A record that would take the file past ``max_bytes`` goes to a new file instead,
``audit.log.<its seq>`` (``p18.core.audit.segment_name``); the chain goes on across the files. The file it leaves is flushed first,
and the first record of a new file is always flushed, so the files before the newest are whole on the disk. Then, if there are
more than ``keep`` files, the oldest are removed: the audit trail of a node is bounded to about ``keep * max_bytes`` bytes, and
``audit_check`` shows from which ``seq`` the records still kept start. A file that cannot be removed is tried again at the next
change of file; it does not stop the writes. When the node starts, it goes on in the file whose first ``seq`` is the highest.

The file lives next to the Raft store, on the same disk; ``p18.core.store.recover`` leaves it alone. Without a data
directory the ``FileStore`` is in memory and so is the audit file, like the log.
"""
from __future__ import annotations

import threading
import time

from p18.core import audit, canonical

PATH = audit.FILE  # the first file; the next ones are named by ``audit.segment_name``
MAX_BYTES = 64 * 1024 * 1024  # the size past which a record starts a new file
KEEP = 8  # how many files are kept: the oldest beyond these are removed
TAIL_BYTES = 64 * 1024  # how much of the end of the file is read to find where to go on
FLUSH_AFTER_S = 1.0  # how long a record that was not flushed may wait for another write to flush it


class AuditLog:
    def __init__(self, files, node: str, clock=time.monotonic, max_bytes: int = MAX_BYTES, keep: int = KEEP) -> None:
        """Open the files on ``files`` (a ``FileStore``) for the node ``node``. Raises what the ``FileStore`` raises:
        a node that cannot keep its audit file must not take administrative requests. ``clock`` is a monotonic clock in
        seconds, for the delay of the lazy flush; ``max_bytes`` and ``keep`` bound the files (module docstring)."""
        if max_bytes < 1 or keep < 2:
            raise ValueError("an audit file needs max_bytes >= 1 and keep >= 2, not %r and %r" % (max_bytes, keep))
        self._files, self.node, self._clock = files, node, clock
        self._max_bytes, self._keep = max_bytes, keep
        self._lock = threading.Lock()
        firsts = _segments(files)
        first = firsts[-1] if firsts else 1
        self._path = audit.segment_name(first)
        tail, size_on_disk = self._find_tail(files, self._path, first)
        notes = []
        if tail.size < size_on_disk:
            files.truncate(self._path, tail.size)
            files.flush(self._path)
            notes.append("cut a torn last line off %s at offset %d" % (self._path, tail.size))
        if tail.prev is None and len(firsts) > 1:  # a new file with no whole record yet: the chain goes on from the file before
            before = files.read(audit.segment_name(firsts[-2])) or b""
            tail = audit.Tail(first, audit.read_tail(before, firsts[-2]).prev, 0)
        self.notes = tuple(notes)  # what opening repaired, for the node to log
        self._seq, self._prev = tail.seq, tail.prev
        self._size = tail.size  # the bytes of whole records: where the file is cut back to when a write fails
        self._broken = False
        self._unflushed_since: float | None = None  # when the oldest record that was appended and not flushed was written, if there is one

    @staticmethod
    def _find_tail(files, path: str, first: int):
        """``(Tail, size of the file)`` for the file ``path`` whose first record has seq ``first``, the tail's ``size`` counted from the start of the
        file. Reads the end of the file when the store can, and the whole file when that does not tell enough."""
        reader = getattr(files, "read_tail", None)
        if reader is not None:
            found = reader(path, TAIL_BYTES)
            if found is None:
                return audit.read_tail(b"", first), 0
            offset, data = found
            if offset == 0:
                return audit.read_tail(data, first), len(data)  # the buffer is the whole file
            # The buffer is the end of a longer file and starts anywhere in a line: leave out that first part-line, so that what is left starts at a
            # line boundary, as ``read_tail`` needs.
            skip = data.find(b"\n") + 1
            whole = data[skip:]
            tail = audit.read_tail(whole, first)
            if skip > 0 and tail.size > 0 and _last_line_has_seq(whole, tail.size):
                return audit.Tail(tail.seq, tail.prev, offset + skip + tail.size), offset + len(data)
        data = files.read(path) or b""
        return audit.read_tail(data, first), len(data)

    def write(self, entry: audit.Entry, durable: bool = True) -> int:
        """Append the record of one request. Returns its ``seq``.

        With ``durable`` (the default) the record is flushed before this returns, and so is every record before it. Without it the record is only
        appended, and a later flush makes it durable: see the module docstring."""
        with self._lock:
            if self._broken:  # the file could not be put back to its last whole record: no answer may go out without a record, so none goes out
                raise OSError("the audit file is not in a state to be written")
            line = audit.encode_record(entry, self._seq, self._prev)
            moved = self._size > 0 and self._size + len(line) > self._max_bytes
            if moved:  # the record starts a new file; the file it leaves is made whole on the disk first
                if self._unflushed_since is not None:
                    self._files.flush(self._path)
                    self._unflushed_since = None
                self._path, self._size = audit.segment_name(self._seq), 0
            starts = self._size == 0 and self._path != PATH  # the first record of a new file is flushed: it is never left with none on the disk
            try:
                self._files.append(self._path, line)
                if durable or starts or self._overdue():
                    self._files.flush(self._path)
                    self._unflushed_since = None
                elif self._unflushed_since is None:
                    self._unflushed_since = self._clock()
            except Exception:
                # The line may be in the file whole (a flush that failed) or in part (an append cut short). Either way it has no place in the chain:
                # the next record would reuse its ``seq`` or be glued to its end, and ``audit_check`` would report tampering where there was a full
                # disk. Cut the file back to the last whole record (a file that had none is removed, as if it was never made); if that fails
                # too, stop writing rather than go on.
                try:
                    if self._size == 0:
                        self._files.remove(self._path)
                    else:
                        self._files.truncate(self._path, self._size)
                        self._files.flush(self._path)
                    self._unflushed_since = None
                except Exception:
                    self._broken = True
                raise
            seq, self._seq, self._prev = self._seq, self._seq + 1, audit.line_hash(line)
            self._size += len(line)
            if starts:
                self._drop_old()
        return seq

    def _drop_old(self) -> None:
        """Remove the oldest files beyond ``keep``. A file that cannot be removed now is tried again at the next change of file."""
        try:
            firsts = _segments(self._files)
            for first in firsts[:max(0, len(firsts) - self._keep)]:
                self._files.remove(audit.segment_name(first))
        except Exception:
            pass

    def flush(self) -> None:
        """Make durable every record written so far. Does nothing if they all are."""
        with self._lock:
            if self._unflushed_since is not None and not self._broken:
                self._files.flush(self._path)
                self._unflushed_since = None

    def _overdue(self) -> bool:
        """Whether the oldest record that was not flushed has waited ``FLUSH_AFTER_S``: the write in progress then flushes it too."""
        return self._unflushed_since is not None and self._clock() - self._unflushed_since >= FLUSH_AFTER_S


def _segments(files) -> list:
    """The first seqs of the audit files on ``files``, from the oldest."""
    return sorted(first for first in (audit.segment_first(name) for name in files.list(PATH)) if first is not None)


def _last_line_has_seq(data: bytes, size: int) -> bool:
    """Whether the last whole line of ``data[:size]`` is a record with a ``seq``. ``read_tail`` numbers the record after a damaged last line by
    counting the lines of the buffer, which is only right when the buffer is the whole file, so a buffer that is the end of the file is not used then."""
    start = data.rfind(b"\n", 0, size - 1) + 1
    value, error = canonical.decode_json(data[start:size].rstrip(b"\n"))
    return error is None and isinstance(value, dict) and isinstance(value.get("seq"), int) and not isinstance(value.get("seq"), bool) and value["seq"] >= 1
