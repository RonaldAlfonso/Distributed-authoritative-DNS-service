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

**A connection that sends nothing costs a place in a table, never a worker.** One thread (``_serve_io``) accepts connections and reads their heads without
blocking, with a selector. Only a connection whose head has arrived whole is put in the queue for the workers. So connections that say nothing,
or a byte at a time, wait in the table until ``head_timeout`` cuts them off, and the workers serve whoever has a request. The table holds at most
``max_pending`` connections, of which one address may have ``max_per_address``: a connection beyond either gets 429 at once. Before this the head
was read by the workers, and eight idle connections from one address stopped the interface for everyone.

**Time is bounded everywhere.** The head of a request must arrive whole within ``head_timeout`` seconds counted from the connection, not from each
read (a client that sends a byte at a time is cut off the same), and the body within ``timeout``, counted from the first read of it. A head over the limits of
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

**Nothing ends a thread, and nothing is lost.** The io thread and the workers catch every exception, count it (``failed_handlers`` for a handler or a
worker, ``io_errors`` for the io thread) and pass it to ``on_error(where, failure)`` when the owner gave one (``errorhook.report``), so the counter
says how many and the hook says what.
"""
from __future__ import annotations

import errno
import json
import queue
import selectors
import socket
import threading
import time
from dataclasses import dataclass, field

from p18.core import httpwire

from .errorhook import report

WORKERS = 8
QUEUE_SIZE = 32
TIMEOUT_S = 10.0
HEAD_TIMEOUT_S = 5.0  # a client that means to send a request sends its head at once; this is how long a connection may take to send it
MAX_PENDING = 256  # connections that have not finished their head, all addresses together
MAX_PER_ADDRESS = 32  # and of one address
ACCEPT_BACKOFF_S = (0.05, 1.0)  # first and longest wait after an accept that failed
IO_ERROR_WAIT_S = 0.05  # how long the io thread waits after an exception it did not expect, so that one that repeats does not spin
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
    def __init__(self, host: str, port: int, handler, workers: int = WORKERS, queue_size: int = QUEUE_SIZE, timeout: float = TIMEOUT_S, overload=None,
                 max_per_address: int = MAX_PER_ADDRESS, max_pending: int = MAX_PENDING, head_timeout: float | None = None, refusal=None, on_error=None) -> None:
        """``overload()`` returns the ``Response`` for a connection that finds the queue full or its address over its share (default: 429, ``too many
        requests``). ``refusal(address, status, reason)`` is told of every request the server itself refuses, before the handler sees it: a head that is
        malformed, too long or late, and a connection turned away. The handler never sees these, so this is how the owner can account for them.
        ``on_error(where, failure)`` is called, if given, for every exception a catch-all of the server caught: ``http.handler``, ``http.worker``,
        ``http.refusal`` and ``http.io``. It is called on the thread that caught it and must not block; one that raises is ignored."""
        if workers < 1 or queue_size < 1 or max_per_address < 1 or max_pending < 1:
            raise ValueError("workers, queue_size, max_per_address and max_pending are at least 1")
        self._handler, self._timeout = handler, timeout
        self._head_timeout = min(timeout, HEAD_TIMEOUT_S) if head_timeout is None else head_timeout
        self._max_per_address, self._max_pending, self._refusal = max_per_address, max_pending, refusal
        self.on_error = on_error  # an attribute, so that the owner may set it after the server is made
        self._overload = overload or (lambda: Response(429, [("Content-Type", "application/json")], b'{"error": "too many requests"}\n'))
        self._listener = socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind((host, port))
        self._listener.listen(64)
        self._listener.setblocking(False)  # read by the io thread with a selector
        self._queue: queue.Queue = queue.Queue(maxsize=queue_size)
        self._stopping = threading.Event()
        self._lock = threading.Lock()
        self._counts = {"served": 0, "overloaded": 0, "refused": 0, "timeouts": 0, "failed_handlers": 0, "in_flight": 0, "refused_per_address": 0, "accept_errors": 0, "pending": 0, "io_errors": 0}
        self._acceptor = threading.Thread(target=self._serve_io, name="p18-http-io", daemon=True)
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
                self._close(waiting[1])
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
        full), ``timeouts``, ``failed_handlers``, ``accept_errors`` and ``io_errors`` (exceptions the io thread caught and went on after); and now: ``in_flight``
        (workers busy) and ``queued``."""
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

    def _report(self, where: str, failure: BaseException) -> None:
        report(self.on_error, where, failure)

    def _told_of(self, address, status: int, reason: str) -> None:
        if self._refusal is not None:
            try:
                self._refusal(address, status, reason)
            except Exception as failure:  # accounting must never stop the server
                self._count("failed_handlers")
                self._report("http.refusal", failure)

    def _turn_away(self, sock, address, counter: str, reason: str) -> None:
        """Answer 429 at once and close, without waiting for the peer: this runs on the io thread."""
        self._count(counter)
        try:
            self._told_of(address, 429, reason)
            response = self._overload()
            try:
                sock.settimeout(0.2)
                sock.sendall(httpwire.encode_response(response.status, response.headers, response.body))
            except OSError:
                pass
        finally:
            self._close(sock)  # also when the callback of the owner raised: the connection is not left open for ever

    def _serve_io(self) -> None:
        """Accept connections and read their heads, all on this thread, until the server stops (see the module docstring).

        Whatever one turn of the loop raises (a ``register`` that fails, the overload callback of the owner, a bug) is counted, reported and gone
        past: an exception that ended this thread would leave the port bound and nobody serving it."""
        selector = selectors.DefaultSelector()
        selector.register(self._listener, selectors.EVENT_READ, None)
        pending: dict = {}  # socket -> [address, accepted at, bytes of the head so far]
        per_host: dict = {}
        failures = 0
        try:
            while not self._stopping.is_set():
                failed = False
                try:
                    events = selector.select(0.1)
                except OSError:
                    events = []
                for key, _ in events:
                    try:
                        if key.data is None:
                            failures = self._accept_ready(selector, pending, per_host, failures)
                        else:
                            self._read_ready(selector, key.fileobj, pending, per_host)
                    except Exception as failure:  # noqa: BLE001 see above
                        failed = True
                        self._io_failed(failure, selector, key.fileobj if key.data is not None else None, pending, per_host)
                now = time.monotonic()
                for sock, entry in list(pending.items()):
                    if now - entry[1] > self._head_timeout:  # the head did not come in time: one answer, and the place is free
                        try:
                            self._count("timeouts")
                            self._leave(selector, sock, pending, per_host)
                            self._hand_over(sock, entry[0], entry[1], None, None, httpwire.Problem(408, "the head did not arrive in time"))
                        except Exception as failure:  # noqa: BLE001
                            failed = True
                            self._io_failed(failure, selector, sock, pending, per_host)
                with self._lock:
                    self._counts["pending"] = len(pending)
                if failed:
                    self._stopping.wait(IO_ERROR_WAIT_S)
        finally:
            for sock in list(pending):
                self._close(sock)
            selector.close()

    def _io_failed(self, failure: BaseException, selector, sock, pending: dict, per_host: dict) -> None:
        """Account for an exception of the io thread, and close the connection it was handling if it is known: a connection that raised once would
        raise again on the next turn, and it is not served by anyone else."""
        self._count("io_errors")
        self._report("http.io", failure)
        if sock is not None:
            self._leave(selector, sock, pending, per_host)
            self._close(sock)

    def _accept_ready(self, selector, pending: dict, per_host: dict, failures: int) -> int:
        """Take the connections that are waiting at the door. An accept that fails for a reason that will pass (no file descriptors left, a connection
        reset before it was taken, no memory) is counted and tried again after a wait: this is the only door of the interface, and a thread that
        ended on the first error would leave the node running with its port dead."""
        for _ in range(64):
            try:
                sock, address = self._listener.accept()
            except (BlockingIOError, socket.timeout):
                return 0
            except OSError as failure:
                if self._stopping.is_set() or failure.errno in (errno.EBADF, errno.ENOTSOCK, errno.EINVAL):  # the listener was closed
                    return failures
                self._count("accept_errors")
                first, longest = ACCEPT_BACKOFF_S
                self._stopping.wait(min(longest, first * 2 ** min(failures, 8)))
                return failures + 1
            host = address[0]
            if len(pending) >= self._max_pending or per_host.get(host, 0) >= self._max_per_address:
                self._turn_away(sock, address[:2], "refused_per_address", "too many connections waiting to send a request")
                continue
            try:
                sock.setblocking(False)
                selector.register(sock, selectors.EVENT_READ, True)
            except Exception:
                self._close(sock)  # accepted and not in the table: nobody else knows of it
                raise
            pending[sock] = [address[:2], time.monotonic(), b""]
            per_host[host] = per_host.get(host, 0) + 1
        return 0

    def _leave(self, selector, sock, pending: dict, per_host: dict) -> None:
        entry = pending.pop(sock, None)
        try:
            selector.unregister(sock)
        except (KeyError, ValueError, OSError):
            pass
        if entry is not None:
            host = entry[0][0]
            left = per_host.get(host, 0) - 1
            if left > 0:
                per_host[host] = left
            else:
                per_host.pop(host, None)

    def _read_ready(self, selector, sock, pending: dict, per_host: dict) -> None:
        entry = pending.get(sock)
        if entry is None:
            return
        try:
            chunk = sock.recv(4096)
        except (BlockingIOError, socket.timeout):
            return
        except OSError:  # the peer reset
            self._leave(selector, sock, pending, per_host)
            self._close(sock)
            return
        if not chunk:  # the peer closed: before sending anything that is no request, and in the middle of a head it is a bad one
            self._leave(selector, sock, pending, per_host)
            if entry[2]:
                self._hand_over(sock, entry[0], entry[1], None, None, httpwire.Problem(400, "the connection closed in the middle of the head"))
            else:
                self._close(sock)
            return
        entry[2] += chunk
        end = httpwire.find_head_end(entry[2])
        if end >= 0:
            self._leave(selector, sock, pending, per_host)
            self._hand_over(sock, entry[0], entry[1], entry[2][:end], entry[2][end:], None)
        elif len(entry[2]) > httpwire.MAX_HEAD:
            self._leave(selector, sock, pending, per_host)
            self._hand_over(sock, entry[0], entry[1], None, None, httpwire.Problem(431, "the head is too long"))

    def _hand_over(self, sock, address, accepted: float, head, rest, problem) -> None:
        """Give a connection to the workers: its head, or what is wrong with it. A full queue gets 429 at once."""
        try:
            self._queue.put_nowait(("conn", sock, address, accepted, head, rest, problem))
        except queue.Full:
            self._turn_away(sock, address, "overloaded", "the queue is full")

    # --- a connection ------------------------------------------------------------------------

    def _work(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                return
            _, sock, address, accepted, head, rest, problem = item
            self._count("in_flight")
            try:
                self._connection(sock, address, head, rest, problem)
            except Exception as failure:  # a bug here must not end a worker: the pool would shrink with each one
                self._count("failed_handlers")
                self._report("http.worker", failure)
            finally:
                self._close(sock)
                self._count("in_flight", -1)

    def _connection(self, sock, address, head, rest, problem) -> None:
        """Serve one connection: answer what is wrong with its head, or hand its request to the handler."""
        if problem is not None:
            self._count("refused")
            self._told_of(address, problem.status, problem.reason)
            self._send(sock, _json(problem.status, problem.reason))
            if problem.status != 408:  # a peer that stopped sending has nothing to swallow
                self._linger(sock)
            return
        parsed, problem = httpwire.parse_request_head(head)
        if parsed is None:
            self._count("refused")
            self._told_of(address, problem.status, problem.reason)
            self._send(sock, _json(problem.status, problem.reason))
            self._linger(sock)
            return
        body = _Body(sock, rest, self._timeout, parsed.headers.get("Expect") is not None, (parsed.content_length or 0) - len(rest))
        request = Request(parsed, address, body)
        try:
            response = self._handler(request)
        except Exception as failure:
            self._count("failed_handlers")
            self._report("http.handler", failure)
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
