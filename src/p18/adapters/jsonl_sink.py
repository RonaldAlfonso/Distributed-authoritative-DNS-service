"""A ``Sink`` that writes the events of a node as JSON lines (requirement R10; docs/testing/test-plan.md section 8.1).

Each event becomes one line with the time ``t`` (from ``clock``) added. Metrics are not written line by line, which would be a line per
frame: they are counted in ``totals``, and the node's own counters are what a test reads. Without a ``path`` the events stay in memory in
``records``, which is what the simulator uses.

What it really does, so that nobody counts on more:

- **It writes synchronously.** ``log`` encodes the line, writes it and flushes it to the operating system on the thread that called it, under one
  lock, so a slow disk slows that thread. It does not ``fsync``: the events are for finding out what happened, and a power cut may lose the last ones.
- **It is bounded.** A file that would pass ``max_bytes`` (64 MiB) is renamed to ``<path>.1``, replacing any older ``.1``, and a new file is started,
  so the events of a node take at most about twice that on disk. A stream that has no position (a pipe or a terminal, such as ``/dev/stdout`` of a
  container that ``docker logs`` reads) cannot be measured or renamed: it is written and never rotated. Without a path, ``records`` is a ``deque`` that keeps the newest ``max_records``
  (100 000) events and drops the oldest.
- **It never raises.** An event that cannot be written (a disk that failed, a sink that was closed, a value that cannot be encoded) is counted in
  ``write_errors`` and lost, so a disk that fails costs events and not the node. ``stats()`` says how many events were ``written``, how many were lost
  (``write_errors``) and how many times the file was ``rotated``; the runtime shows the failures in its own stats as ``sink_write_errors``.
"""
from __future__ import annotations

import collections
import json
import os
import threading
import time

MAX_BYTES = 64 * 1024 * 1024  # the file is rotated when the next line would take it past this
MAX_RECORDS = 100_000  # events kept in memory when there is no file


def wall_ms() -> float:
    return time.time() * 1000.0


def _size(handle) -> int:
    """The bytes in an open file, or 0 for none or for a stream with no position (a pipe or a terminal), which is never rotated."""
    if handle is None or not handle.seekable():
        return 0
    return handle.tell()


class JsonlSink:
    def __init__(self, path: str | None = None, clock=wall_ms, max_bytes: int = MAX_BYTES, max_records: int = MAX_RECORDS) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._path, self._max_bytes = path, max_bytes
        self._file = open(path, "a", encoding="utf-8") if path else None
        self._size = _size(self._file)  # bytes in the file now: a file that is appended to starts with what it had
        self._to_file = bool(path)
        self._closed = False
        self.records: collections.deque = collections.deque(maxlen=max_records)  # the events, when there is no file: the newest ``max_records``
        self.totals: collections.Counter = collections.Counter()
        self.write_errors = 0
        self._written = 0
        self._rotated = 0

    def log(self, record: dict) -> None:
        try:
            line = {"t": self._clock(), **record}
            with self._lock:
                if not self._to_file:
                    self.records.append(line)
                else:
                    self._write(json.dumps(line, sort_keys=True, default=str) + "\n")  # ASCII only, so its length in characters is its length in bytes
                self._written += 1
        except Exception:  # a sink never raises
            with self._lock:
                self.write_errors += 1

    def _write(self, text: str) -> None:
        """Write one line to the file, after rotating it if the line would take it past the limit. Called with the lock held."""
        if self._closed:
            raise OSError("the sink is closed")
        if self._file is None:  # an earlier rotation could not open the new file: try again
            self._file = open(self._path, "a", encoding="utf-8")
            self._size = _size(self._file)
        if self._size > 0 and self._size + len(text) > self._max_bytes and self._file.seekable():
            self._rotate()
        self._file.write(text)
        self._file.flush()
        self._size += len(text)

    def _rotate(self) -> None:
        """Rename the file to ``<path>.1`` (over an older one) and start a new file. If the rename fails the old file is kept and written to, and the
        failure is counted: the next try comes after another whole limit of bytes, so a failing disk is not asked at every line."""
        self._file.close()
        self._file = None
        try:
            os.replace(self._path, self._path + ".1")
            self._rotated += 1
        except OSError:
            self.write_errors += 1
        self._size = 0
        self._file = open(self._path, "a", encoding="utf-8")  # if this raises, the event is lost and counted, and the next one tries again

    def metric(self, name: str, value: float, labels: dict | None = None) -> None:
        with self._lock:
            self.totals[name] += value

    def stats(self) -> dict:
        """``written`` (events written, to the file or to memory), ``write_errors`` (events lost) and ``rotated`` (how many times the file was started anew)."""
        with self._lock:
            return {"written": self._written, "write_errors": self.write_errors, "rotated": self._rotated}

    def close(self) -> None:
        with self._lock:
            self._closed = True
            if self._file is not None:
                try:
                    self._file.close()
                except OSError:
                    self.write_errors += 1
                self._file = None
