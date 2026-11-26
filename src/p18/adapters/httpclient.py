"""One HTTP/1.0 request to a server, on a socket, with the standard library only and not ``http.client`` (docs/architecture/architecture.md, A4).

``call`` sends a request, reads the whole answer within a time, and returns ``(Reply, None)`` or ``(None, why)``. It never raises for what a
network or a server can do. The wire format is ``core/httpwire.py``. The client reads a body of ``Content-Length`` bytes, or until the server closes
the connection if there is no length (HTTP/1.0); an answer larger than ``max_response`` is an error, so a server cannot make the client hold what
it wants.
"""
from __future__ import annotations

import socket
import time
from dataclasses import dataclass

from p18.core import httpwire

MAX_RESPONSE = 8 * 1024 * 1024


@dataclass(frozen=True)
class Reply:
    status: int
    headers: httpwire.Headers
    body: bytes


def call(host: str, port: int, method: str, target: str, headers=(), body: bytes = b"", timeout: float = 15.0, max_response: int = MAX_RESPONSE):
    """The answer to one request, as ``(Reply, None)``, or ``(None, why)`` if there is no answer that can be read."""
    deadline = time.monotonic() + timeout
    try:
        sock = socket.create_connection((host, port), timeout=timeout)
    except OSError as failure:
        return None, "no answer from %s:%d: %s" % (host, port, failure)
    try:
        sock.settimeout(max(0.01, deadline - time.monotonic()))
        sock.sendall(httpwire.encode_request(method, target, "%s:%d" % (host, port), headers, body))
        buffer = b""
        while httpwire.find_head_end(buffer) < 0:
            if len(buffer) > httpwire.MAX_HEAD:
                return None, "the answer of %s:%d has a head that is too long" % (host, port)
            chunk = _recv(sock, deadline, 65536)
            if chunk is None:
                return None, "no answer from %s:%d: it did not answer in %.0f s" % (host, port, timeout)
            if not chunk:
                return None, "no answer from %s:%d: it closed the connection without an answer" % (host, port)
            buffer += chunk
        end = httpwire.find_head_end(buffer)
        head, problem = httpwire.parse_response_head(buffer[:end])
        if head is None:
            return None, "the answer of %s:%d is not HTTP: %s" % (host, port, problem.reason)
        data, length = buffer[end:], head.content_length
        while (length is None or len(data) < length) and len(data) <= max_response:
            chunk = _recv(sock, deadline, 65536)
            if chunk is None:
                return None, "no answer from %s:%d: the answer did not arrive in %.0f s" % (host, port, timeout)
            if not chunk:
                break
            data += chunk
        if len(data) > max_response:
            return None, "the answer of %s:%d is longer than %d bytes" % (host, port, max_response)
        if length is not None and len(data) < length:
            return None, "the answer of %s:%d was cut: %d of %d bytes" % (host, port, len(data), length)
        return Reply(head.status, head.headers, data[:length] if length is not None else data), None
    except OSError as failure:
        return None, "no answer from %s:%d: %s" % (host, port, failure)
    finally:
        try:
            sock.close()
        except OSError:
            pass


def _recv(sock, deadline: float, size: int):
    """The next bytes, ``b""`` at the end of the stream, or None if the time ran out."""
    left = deadline - time.monotonic()
    if left <= 0:
        return None
    sock.settimeout(left)
    try:
        return sock.recv(size)
    except socket.timeout:
        return None
