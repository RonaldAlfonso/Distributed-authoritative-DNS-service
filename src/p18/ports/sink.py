"""The port through which a node reports what happens inside it (requirement R10).

The core never formats, ships or stores logs and metrics: it hands records to a sink and moves on. A sink
must never block and never raise. The runtime decides what a sink does (a file, a counter table, nothing).
"""
from typing import Optional, Protocol


class Sink(Protocol):
    def log(self, record: dict) -> None:
        """A structured event: at least ``event`` (a short name) and ``node``."""

    def metric(self, name: str, value: float, labels: Optional[dict] = None) -> None:
        """One observation. Counters are sent as increments of 1 and gauges as their current value."""


class NullSink:
    def log(self, record: dict) -> None:
        pass

    def metric(self, name: str, value: float, labels: Optional[dict] = None) -> None:
        pass
