"""The hook that the catch-all handlers of the adapters call, so that an exception is counted and also seen.

A server thread that catches ``Exception`` does it so that one bad request cannot end the thread. Before this, most of those handlers kept a counter
and dropped the exception: the counter said that something failed, never what. Now every one of them calls ``on_error(where, failure)``, with a short
``where`` that names the handler (``"http.handler"``, ``"dns.udp_worker"``) and the exception itself. ``on_error`` is optional (default ``None``: nothing
is reported) and ``report`` calls it guarded, since the code that reports a failure is in the middle of handling another one and must never raise.

``SinkReporter`` is the hook of a node: it writes an ``error`` event to the node's sink. A defect that fails on every request would otherwise write a
line for each of them, on the thread that serves the request, so it writes at most ``BUDGET_PER_SECOND`` a second and the next line says how many were left out.
"""
from __future__ import annotations

import threading
import time
import traceback

TRACE_LINES = 6  # the last lines of the traceback: the exception, and the frames nearest to it
MAX_MESSAGE = 300
BUDGET_PER_SECOND = 20


def report(on_error, where: str, failure: BaseException) -> None:
    """Tell ``on_error`` (if there is one) that the handler ``where`` caught ``failure``. Never raises."""
    if on_error is None:
        return
    try:
        on_error(where, failure)
    except Exception:  # the hook is somebody else's code, and this runs inside a handler of a failure
        pass


def trace_of(failure: BaseException) -> str:
    """The last ``TRACE_LINES`` lines of the traceback of ``failure``."""
    lines = "".join(traceback.format_exception(type(failure), failure, failure.__traceback__)).splitlines()
    return "\n".join(lines[-TRACE_LINES:])


class SinkReporter:
    """An ``on_error`` hook that writes ``{"event": "error", "node", "where", "error", "message", "trace"}`` to ``sink.log``."""

    def __init__(self, sink, node: str, clock=time.monotonic, budget: int = BUDGET_PER_SECOND) -> None:
        self._sink, self._node, self._clock, self._budget = sink, node, clock, budget
        self._lock = threading.Lock()
        self._second, self._written, self._left_out = 0, 0, 0
        self.reported = 0  # errors written to the sink
        self.suppressed = 0  # errors not written because the budget of the second was spent

    def __call__(self, where: str, failure: BaseException) -> None:
        with self._lock:
            second = int(self._clock())
            if second != self._second:
                self._second, self._written = second, 0
            if self._written >= self._budget:
                self.suppressed += 1
                self._left_out += 1
                return
            self._written += 1
            self.reported += 1
            left_out, self._left_out = self._left_out, 0
        record = {"event": "error", "node": self._node, "where": where, "error": type(failure).__name__, "message": str(failure)[:MAX_MESSAGE], "trace": trace_of(failure)}
        if left_out:
            record["left_out"] = left_out  # errors since the last line that were not written
        self._sink.log(record)
