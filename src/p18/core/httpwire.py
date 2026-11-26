"""The subset of HTTP/1.0 that the administrative interface speaks (docs/architecture/architecture.md, component C7; DS-03 7).

This module is the wire format only: bytes in, typed values out, and back. It opens no socket, starts no thread and reads no clock, so every rule
below is tested with plain bytes; ``adapters/httpserve.py`` and ``adapters/httpclient.py`` move the bytes.

**What is spoken.** One request on a connection and then the connection closes, as ``curl`` and every HTTP library do against an HTTP/1.0 server.
A request is a request line ``METHOD SP /target SP HTTP/1.0`` (or 1.1), at most ``MAX_HEADERS`` header lines ``Name: value``, a blank line, and a
body of exactly ``Content-Length`` bytes if there is one. Lines end with CRLF.

**What is refused, with the status that says why**, and never raised: the receiver returns ``(value, Problem)`` and the server answers the problem.

| Problem | Status |
|---------|--------|
| a request line that is not three parts, a method or header name that is not a token, a bare line feed, a control character, a space before the colon, a continued header line, a repeated header, a ``Content-Length`` that is not digits | 400 |
| a target longer than ``MAX_TARGET`` or that does not start with ``/`` | 414, 400 |
| a head longer than ``MAX_HEAD`` bytes or with more than ``MAX_HEADERS`` headers | 431 |
| ``Transfer-Encoding`` (no chunked bodies) | 501 |
| a version other than HTTP/1.0 and HTTP/1.1 | 505 |
| ``Expect`` other than ``100-continue`` | 417 |

A repeated header is refused instead of picking one of its values: the signature of a request is made from some of its headers, and two values for
one of them is an ambiguity that someone could use. The body is not parsed here: the caller reads ``Content-Length`` bytes after the head, and
decides first whether it accepts that length (a body over the limit is refused before it is read).
"""
from __future__ import annotations

import re
from dataclasses import dataclass

MAX_HEAD = 16 * 1024
MAX_HEADERS = 64
MAX_TARGET = 2048
MAX_CONTENT_LENGTH_DIGITS = 12

_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_LENGTH = re.compile(r"[0-9]{1,%d}" % MAX_CONTENT_LENGTH_DIGITS)
_REASONS = {
    100: "Continue", 200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found", 405: "Method Not Allowed",
    408: "Request Timeout", 409: "Conflict", 411: "Length Required", 413: "Payload Too Large", 414: "URI Too Long", 417: "Expectation Failed",
    421: "Misdirected Request", 422: "Unprocessable Entity", 429: "Too Many Requests", 431: "Request Header Fields Too Large",
    500: "Internal Server Error", 501: "Not Implemented", 503: "Service Unavailable", 504: "Gateway Timeout", 505: "HTTP Version Not Supported",
}


@dataclass(frozen=True)
class Problem:
    """Why bytes are not a request or a response we speak: the status to answer, and a short reason that holds nothing the sender wrote."""

    status: int
    reason: str


class Headers:
    """The headers of a message: names compare without regard to case, as HTTP says; the order of arrival is kept."""

    def __init__(self, pairs=()) -> None:
        self._pairs = tuple(pairs)
        self._by_name = {name.lower(): value for name, value in self._pairs}

    def get(self, name: str, default=None):
        return self._by_name.get(name.lower(), default)

    def __contains__(self, name: str) -> bool:
        return name.lower() in self._by_name

    def items(self):
        return self._pairs

    def __len__(self) -> int:
        return len(self._pairs)


@dataclass(frozen=True)
class RequestHead:
    method: str
    target: str  # as sent: path and query, still percent-encoded
    version: str
    headers: Headers

    @property
    def content_length(self) -> int | None:
        """The length of the body, or None if the request has none. Already checked to be digits."""
        value = self.headers.get("Content-Length")
        return None if value is None else int(value)


@dataclass(frozen=True)
class ResponseHead:
    status: int
    reason: str
    headers: Headers

    @property
    def content_length(self) -> int | None:
        value = self.headers.get("Content-Length")
        return int(value) if value is not None and _LENGTH.fullmatch(value) else None


def find_head_end(buffer: bytes) -> int:
    """The index just after the blank line that ends a head, or -1 if the buffer does not hold a whole head yet."""
    at = buffer.find(b"\r\n\r\n")
    return -1 if at < 0 else at + 4


def reason(status: int) -> str:
    return _REASONS.get(status, "Status %d" % status)


def _lines(head: bytes):
    """The lines of a head as text, or a ``Problem``. A head is bytes up to and including the blank line."""
    if len(head) > MAX_HEAD:
        return None, Problem(431, "the head is too long")
    if not head.endswith(b"\r\n\r\n"):
        return None, Problem(400, "the head does not end with a blank line")
    if b"\n" in head.replace(b"\r\n", b""):
        return None, Problem(400, "a line ends with a bare line feed")
    if b"\r" in head.replace(b"\r\n", b""):
        return None, Problem(400, "a carriage return is not followed by a line feed")
    text = head[:-4].decode("latin-1")
    if any(ord(c) < 32 and c not in "\r\n\t" or ord(c) == 127 for c in text):
        return None, Problem(400, "a control character in the head")
    return text.split("\r\n"), None


def _headers(lines) -> tuple:
    """``(Headers, None)`` for the header lines that follow the first line, or ``(None, Problem)``."""
    pairs, seen = [], set()
    for line in lines:
        if not line or line[0] in " \t":
            return None, Problem(400, "a header line is empty or continues the one before")
        name, colon, value = line.partition(":")
        if not colon or not _TOKEN.fullmatch(name):
            return None, Problem(400, "a header has no name that is a token followed by a colon")
        key = name.lower()
        if key in seen:
            return None, Problem(400, "a header is repeated")
        seen.add(key)
        pairs.append((name, value.strip(" \t")))
        if len(pairs) > MAX_HEADERS:
            return None, Problem(431, "too many headers")
    return Headers(pairs), None


def parse_request_head(head: bytes) -> tuple:
    """``(RequestHead, None)`` for the head of a request (the bytes up to and including the blank line), or ``(None, Problem)``."""
    lines, problem = _lines(head)
    if problem is not None:
        return None, problem
    parts = lines[0].split(" ")
    if len(parts) != 3 or not all(parts):
        return None, Problem(400, "the request line is not a method, a target and a version")
    method, target, version = parts
    if not _TOKEN.fullmatch(method) or len(method) > 16:
        return None, Problem(400, "the method is not a token")
    if len(target) > MAX_TARGET:
        return None, Problem(414, "the target is too long")
    if not target.startswith("/"):
        return None, Problem(400, "the target is not a path")
    if version not in ("HTTP/1.0", "HTTP/1.1"):
        return None, Problem(505 if version.startswith("HTTP/") else 400, "the version is not HTTP/1.0 or HTTP/1.1")
    headers, problem = _headers(lines[1:])
    if problem is not None:
        return None, problem
    if "Transfer-Encoding" in headers:
        return None, Problem(501, "a body in chunks is not supported: send Content-Length")
    length = headers.get("Content-Length")
    if length is not None and not _LENGTH.fullmatch(length):
        return None, Problem(400, "Content-Length is not a number")
    expect = headers.get("Expect")
    if expect is not None and expect.lower() != "100-continue":
        return None, Problem(417, "only Expect: 100-continue is supported")
    return RequestHead(method, target, version, headers), None


def parse_response_head(head: bytes) -> tuple:
    """``(ResponseHead, None)`` for the head of a response, or ``(None, Problem)``. A client uses it on what a server sent."""
    lines, problem = _lines(head)
    if problem is not None:
        return None, problem
    parts = lines[0].split(" ", 2)
    if len(parts) < 2 or parts[0] not in ("HTTP/1.0", "HTTP/1.1") or not re.fullmatch(r"[1-5][0-9]{2}", parts[1]):
        return None, Problem(502, "the status line is not HTTP/1.x and a three-digit status")
    headers, problem = _headers(lines[1:])
    if problem is not None:
        return None, Problem(502, problem.reason)
    return ResponseHead(int(parts[1]), parts[2] if len(parts) == 3 else "", headers), None


def _clean(text: str) -> str:
    return text.replace("\r", " ").replace("\n", " ")


def encode_response(status: int, headers=(), body: bytes = b"") -> bytes:
    """A whole response: status line, the headers given plus ``Content-Length`` and ``Connection: close``, a blank line and the body. A line feed
    in a header value is made a space: what we send can never split a response in two."""
    lines = ["HTTP/1.0 %d %s" % (status, reason(status))]
    given = {name.lower() for name, _ in headers}
    lines += ["%s: %s" % (_clean(name), _clean(value)) for name, value in headers]
    if "content-length" not in given:
        lines.append("Content-Length: %d" % len(body))
    lines.append("Connection: close")
    return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1", "replace") + body


def encode_request(method: str, target: str, host: str, headers=(), body: bytes = b"") -> bytes:
    """A whole request as a client sends it. ``Host``, ``Content-Length`` (for a body) and ``Connection: close`` are added."""
    lines = ["%s %s HTTP/1.0" % (_clean(method), _clean(target)), "Host: %s" % _clean(host)]
    given = {name.lower() for name, _ in headers}
    lines += ["%s: %s" % (_clean(name), _clean(value)) for name, value in headers]
    if body and "content-length" not in given:
        lines.append("Content-Length: %d" % len(body))
    lines.append("Connection: close")
    return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1", "replace") + body
