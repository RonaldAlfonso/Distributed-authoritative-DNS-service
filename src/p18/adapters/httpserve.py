"""A small HTTP/1.0 server on sockets, with a fixed pool of workers and a bounded queue (docs/architecture/architecture.md, component A4).

It serves the administrative interface (``admin_http.py``). The wire format is ``core/httpwire.py`` (pure); this module does the sockets, the
threads and the clocks, and nothing else: it knows nothing of zones, keys or operations. The standard library only, and not ``http.server``.

    server = HttpServer("127.0.0.1", 8800, handler)      # handler(request) -> Response
    server.start() ... server.stop()

**Backpressure is the design.** The server never makes a thread for a request. A connection is accepted by one thread and put in a queue of
``queue_size`` places; ``workers`` threads take them one by one. When the queue is full the connection gets ``overload()`` (a 429 by default) at
once and is closed, so the load on whatever is behind the handler is at most ``workers`` requests at a time and the wait of the others is bounded.
Before this the administrative endpoint made a thread for each request, and sixteen writers at once starved the loop of the node, which then
lost its leadership (experiment EXP-6).

**Time is bounded everywhere.** The head of a request must arrive whole within ``timeout`` seconds counted from the connection, not from each read
(a client that sends a byte at a time is cut off the same), and so must the body, counted from the first read of it. A head over the limits of
``httpwire`` is answered with the status that says why and the connection closes; so does a handler that raises (500).

The handler is given a ``Request``:

    command, path, version     the method, the target as sent (still percent-encoded) and the HTTP version
    headers                    a case-insensitive ``Headers``
    client_address             ``(host, port)`` of the peer
    rfile.read(n)              the next ``n`` bytes of the body (fewer if the peer closed). Only the handler decides whether to read it, so a body
                               that is refused as too large is never read. If the client asked ``Expect: 100-continue`` it is told to go on
                               at the first read, and not before
    audit_info                 a dict for the handler's own use

and returns a ``Response(status, headers, body)``.
"""
from __future__ import annotations

import json
import queue
import socket
import threading
import time
from dataclasses import dataclass, field

from p18.core import httpwire

WORKERS = 8
QUEUE_SIZE = 32
TIMEOUT_S = 10.0
LINGER_S = 0.25  # how long a connection that was answered without reading all of it may go on sending before it is closed
LINGER_BYTES = 1 << 20


@dataclass
class Response:
    status: int
    headers: list = field(default_factory=list)  # (name, value) pairs
    body: bytes = b""


class _Body:
    """The body of a request, read on demand from what came with the head and then from the socket."""

    def __init__(self, sock, rest: bytes, timeout: float, expect_continue: bool, declared: int = 0) -> None:
        self._sock, self._buffer, self._timeout, self._expect = sock, rest, timeout, expect_continue
        self.unread = declared  # bytes the head promised that the handler has not asked for

    def read(self, count: int = -1) -> bytes:
        if count is None or count < 0:
            raise ValueError("read(n): a body is read for the length that Content-Length says")
        if self._expect:
            self._expect = False
            try:
                self._sock.sendall(b"HTTP/1.1 100 Continue\r\n\r\n")
            except OSError:
                return b""
        deadline = time.monotonic() + self._timeout
        while len(self._buffer) < count:
            left = deadline - time.monotonic()
            if left <= 0:
                break
            self._sock.settimeout(left)
            try:
                chunk = self._sock.recv(min(65536, count - len(self._buffer)))
            except OSError:  # a timeout, or the peer reset
                break
            if not chunk:
                break
            self._buffer += chunk
        data, self._buffer = self._buffer[:count], self._buffer[count:]
        self.unread = max(0, self.unread - len(data))
        return data


class Request:
    def __init__(self, head: httpwire.RequestHead, client_address: tuple, rfile: _Body) -> None:
        self.command, self.path, self.version, self.headers = head.method, head.target, head.version, head.headers
        self.client_address, self.rfile = client_address, rfile
        self.audit_info: dict = {}


def _json(status: int, text: str) -> bytes:
    return httpwire.encode_response(status, [("Content-Type", "application/json")], json.dumps({"error": text}, sort_keys=True).encode("utf-8") + b"\n")


class HttpServer:
    def __init__(self, host: str, port: int, handler, workers: int = WORKERS, queue_size: int = QUEUE_SIZE, timeout: float = TIMEOUT_S, overload=None) -> None:
        """``overload()`` returns the ``Response`` for a connection that finds the queue full (default: 429, ``too many requests``)."""
        if workers < 1 or queue_size < 1:
            raise ValueError("workers and queue_size are at least 1")
        self._handler, self._timeout = handler, timeout
        self._overload = overload or (lambda: Response(429, [("Content-Type", "application/json")], b'{"error": "too many requests"}\n'))
        self._listener = socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind((host, port))
        self._listener.listen(64)
        self._listener.settimeout(0.1)  # so that the accept loop sees the stop signal
        self._queue: queue.Queue = queue.Queue(maxsize=queue_size)
        self._stopping = threading.Event()
        self._lock = threading.Lock()
        self._counts = {"served": 0, "overloaded": 0, "refused": 0, "timeouts": 0, "failed_handlers": 0, "in_flight": 0}
        self._acceptor = threading.Thread(target=self._accept, name="p18-http-accept", daemon=True)
        self._workers = [threading.Thread(target=self._work, name="p18-http-%d" % i, daemon=True) for i in range(workers)]

    @property
    def address(self) -> tuple:
        return self._listener.getsockname()[:2]

    def start(self) -> None:
        for worker in self._workers:
            worker.start()
        self._acceptor.start()

    def stop(self) -> None:
        """Stop serving and release the port. Safe on a server that was never started, and at any moment after."""
        self._stopping.set()
        if self._acceptor.is_alive():
            self._acceptor.join(timeout=2.0)
        try:
            self._listener.close()
        except OSError:
            pass
        while True:  # connections that were waiting are closed, not left to the workers
            try:
                waiting = self._queue.get_nowait()
            except queue.Empty:
                break
            if waiting is not None:  # None is the sign to a worker that it is time to end
                self._close(waiting[0])
        for _ in self._workers:
            try:
                self._queue.put_nowait(None)
            except queue.Full:
                break
        for worker in self._workers:
            if worker.is_alive():
                worker.join(timeout=2.0)

    def stats(self) -> dict:
        """Counters since start: ``served`` and ``refused`` (a request that could not be read or was not valid HTTP), ``overloaded`` (the queue was
        full), ``timeouts``, ``failed_handlers``; and now: ``in_flight`` (workers busy) and ``queued``."""
        with self._lock:
            out = dict(self._counts)
        out["queued"] = self._queue.qsize()
        return out

    # --- accepting ---------------------------------------------------------------------------

    def _count(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._counts[name] += amount

    @staticmethod
    def _linger(sock) -> None:
        """Close the sending side and swallow what the peer is still sending, for a moment. A socket closed with unread bytes in it makes the
        system reset the connection, and the reset can destroy the answer before the peer reads it (a 431 or a 413 would then arrive as an error)."""
        try:
            sock.shutdown(socket.SHUT_WR)
            deadline, taken = time.monotonic() + LINGER_S, 0
            while taken < LINGER_BYTES:
                left = deadline - time.monotonic()
                if left <= 0:
                    break
                sock.settimeout(left)
                chunk = sock.recv(65536)
                if not chunk:
                    break
                taken += len(chunk)
        except OSError:
            pass

    @staticmethod
    def _close(sock) -> None:
        try:
            sock.close()
        except OSError:
            pass

    def _accept(self) -> None:
        while not self._stopping.is_set():
            try:
                sock, address = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                self._queue.put_nowait((sock, address[:2]))
            except queue.Full:
                self._count("overloaded")
                response = self._overload()
                try:
                    sock.settimeout(0.2)
                    sock.sendall(httpwire.encode_response(response.status, response.headers, response.body))
                except OSError:
                    pass
                self._close(sock)  # the accept thread must not wait for a peer, so no lingering here

    # --- a connection ------------------------------------------------------------------------

    def _work(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                return
            sock, address = item
            self._count("in_flight")
            try:
                self._connection(sock, address)
            except Exception:  # a bug here must not end a worker: the pool would shrink with each one
                self._count("failed_handlers")
            finally:
                self._close(sock)
                self._count("in_flight", -1)

    def _read_head(self, sock):
        """``(head, rest, None)`` when a whole head arrived within the time, ``(None, None, Problem)`` if it did not (or is too long), and
        ``(None, None, None)`` if the peer closed before sending anything."""
        deadline, buffer = time.monotonic() + self._timeout, b""
        while True:
            end = httpwire.find_head_end(buffer)
            if end >= 0:
                return buffer[:end], buffer[end:], None
            if len(buffer) > httpwire.MAX_HEAD:
                return None, None, httpwire.Problem(431, "the head is too long")
            left = deadline - time.monotonic()
            if left <= 0:
                self._count("timeouts")
                return None, None, httpwire.Problem(408, "the head did not arrive in time")
            sock.settimeout(left)
            try:
                chunk = sock.recv(4096)
            except socket.timeout:
                self._count("timeouts")
                return None, None, httpwire.Problem(408, "the head did not arrive in time")
            except OSError:
                return None, None, None
            if not chunk:
                return None, None, None if not buffer else httpwire.Problem(400, "the connection closed in the middle of the head")
            buffer += chunk

    def _connection(self, sock, address) -> None:
        head, rest, problem = self._read_head(sock)
        if head is None:
            if problem is not None:
                self._count("refused")
                self._send(sock, _json(problem.status, problem.reason))
                if problem.status != 408:  # a peer that stopped sending has nothing to swallow
                    self._linger(sock)
            return
        parsed, problem = httpwire.parse_request_head(head)
        if parsed is None:
            self._count("refused")
            self._send(sock, _json(problem.status, problem.reason))
            self._linger(sock)
            return
        body = _Body(sock, rest, self._timeout, parsed.headers.get("Expect") is not None, (parsed.content_length or 0) - len(rest))
        request = Request(parsed, address, body)
        try:
            response = self._handler(request)
        except Exception:
            self._count("failed_handlers")
            self._send(sock, _json(500, "internal error"))
            self._linger(sock)
            return
        self._count("served")
        self._send(sock, httpwire.encode_response(response.status, response.headers, response.body))
        if body.unread > 0:  # answered before the whole body was read (too large, not authorized...)
            self._linger(sock)

    @staticmethod
    def _send(sock, data: bytes) -> None:
        try:
            sock.settimeout(TIMEOUT_S)
            sock.sendall(data)
        except OSError:
            pass
