"""A ``Sink`` that writes the events of a node as JSON lines (requirement R10; docs/testing/test-plan.md section 8.1).

Each event becomes one line with the time ``t`` (from ``clock``) added. Metrics are not written line by line, which would be a line per
frame: they are counted in ``totals``, and the node's own counters are what a test reads. Without a ``path`` the events stay in memory in
``records``, which is what the simulator uses.

A sink must never block and never raise, so a disk that fails costs events, not the node: the failures are counted in ``write_errors``.
"""
from __future__ import annotations

import collections
import json
import threading
import time


def wall_ms() -> float:
    return time.time() * 1000.0


class JsonlSink:
    def __init__(self, path: str | None = None, clock=wall_ms) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._file = open(path, "a", encoding="utf-8") if path else None
        self._to_file = bool(path)
        self.records: list = []
        self.totals: collections.Counter = collections.Counter()
        self.write_errors = 0

    def log(self, record: dict) -> None:
        try:
            line = {"t": self._clock(), **record}
            with self._lock:
                if not self._to_file:
                    self.records.append(line)
                elif self._file is None:
                    raise OSError("the sink is closed")
                else:
                    self._file.write(json.dumps(line, sort_keys=True, default=str) + "\n")
                    self._file.flush()
        except Exception:  # a sink never raises
            self.write_errors += 1

    def metric(self, name: str, value: float, labels: dict | None = None) -> None:
        with self._lock:
            self.totals[name] += value

    def close(self) -> None:
        with self._lock:
            if self._file is not None:
                try:
                    self._file.close()
                except OSError:
                    self.write_errors += 1
                self._file = None
