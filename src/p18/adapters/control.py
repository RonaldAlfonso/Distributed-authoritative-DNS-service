"""The control channel of a node started for failure tests: one JSON request per line over TCP, one JSON answer per line (test plan section 7).

It exists so that a test harness can do to a real process what the scenarios of the test plan ask for and the process cannot see from
outside: put a fault into its network, its clock, its disk, or its loop (``fault``), read its status without going through the
administrative endpoint (``status``), ask it a DNS question and learn in which regime it answered (``observe``), read its counters
(``stats``), and make it stop (``stop``).

**It is not part of the service.** A node opens it only when started with ``--control`` and ``--faults``, and every request must carry the
token of ``--control-token-file`` (compared in constant time). A node started the way ``deploy up`` starts it has no control channel.

    {"token": "...", "cmd": "status", "wait": 0.4}                 -> {"ok": true, "data": {...}}  (data is null if the node did not answer)
    {"token": "...", "cmd": "fault", "command": {"do": "pause"}}   -> {"ok": true, "data": {"ok": true, ...}}
    {"token": "...", "cmd": "observe", "wire": "<hex of a query>"}  -> {"ok": true, "data": {"reply": "<hex>", "regime": "fresh", "divergent": false}}
    {"token": "...", "cmd": "stats"}                               -> {"ok": true, "data": {...}}
    {"token": "...", "cmd": "stop"}                                -> {"ok": true, "data": {}}, then the process ends as it would on SIGTERM

A wrong token, a request that is not JSON or too long, or a command that does not exist is ``{"ok": false, "error": "..."}``.
"""
from __future__ import annotations

import hmac
import json
import socket
import threading

MAX_REQUEST = 64 * 1024
IO_TIMEOUT_S = 15.0
MAX_CONNECTIONS = 64  # served at once; one more is told {"ok": false, "error": "busy"} and closed
MAX_WAIT_S = 10.0  # the longest a handler may be asked to wait: the connection itself lasts IO_TIMEOUT_S


def wait_of(request: dict, fallback: float) -> float:
    """The ``wait`` of a request in seconds, or ``fallback``. Not a number from 0 to MAX_WAIT_S is a ValueError."""
    if "wait" not in request:
        return fallback
    value = request["wait"]
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= MAX_WAIT_S:  # NaN fails the range too
        raise ValueError("wait is from 0 to %g seconds" % MAX_WAIT_S)
    return float(value)


class ControlServer:
    def __init__(self, host: str, port: int, token: str, handlers: dict) -> None:
        """``handlers`` maps a command name to ``f(request: dict) -> data``; an exception becomes ``ok: false``."""
        self._token, self._handlers = token.encode("utf-8"), handlers
        self._listener = socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind((host, port))
        self._listener.listen(16)
        self._listener.settimeout(0.2)
        self._stop = threading.Event()
        self._slots = threading.BoundedSemaphore(MAX_CONNECTIONS)
        self._thread = threading.Thread(target=self._accept, name="p18-control", daemon=True)

    @property
    def address(self):
        return self._listener.getsockname()

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        try:
            self._listener.close()
        except OSError:
            pass
        if self._thread.is_alive():
            self._thread.join(timeout=1.0)

    def _accept(self) -> None:
        while not self._stop.is_set():
            try:
                sock, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            if not self._slots.acquire(blocking=False):  # full: say so at once, without reading the request
                try:
                    sock.settimeout(1.0)
                    sock.sendall(b'{"error":"busy","ok":false}\n')
                except OSError:
                    pass
                sock.close()
                continue
            threading.Thread(target=self._serve, args=(sock,), name="p18-control-conn", daemon=True).start()

    def _serve(self, sock) -> None:
        try:
            sock.settimeout(IO_TIMEOUT_S)
            data = b""
            while b"\n" not in data and len(data) <= MAX_REQUEST:
                chunk = sock.recv(4096)
                if not chunk:
                    return
                data += chunk
            sock.sendall(json.dumps(self.answer(data), separators=(",", ":")).encode("utf-8") + b"\n")
        except OSError:
            pass
        finally:
            try:
                sock.close()
            except OSError:
                pass
            self._slots.release()

    def answer(self, data: bytes) -> dict:
        """The answer to one request line (bytes). Pure of the socket, so it can be tried alone."""
        if len(data) > MAX_REQUEST:
            return {"ok": False, "error": "the request is longer than %d bytes" % MAX_REQUEST}
        try:
            request = json.loads(data.decode("utf-8"))
        except ValueError:
            return {"ok": False, "error": "the request is not JSON"}
        if not isinstance(request, dict):
            return {"ok": False, "error": "the request is not an object"}
        given = request.get("token")
        if not isinstance(given, str) or not hmac.compare_digest(given.encode("utf-8"), self._token):
            return {"ok": False, "error": "wrong token"}
        handler = self._handlers.get(request.get("cmd"))
        if handler is None:
            return {"ok": False, "error": "no such command: %r" % (request.get("cmd"),)}
        try:
            data = handler(request)
        except Exception as failure:
            return {"ok": False, "error": "%s: %s" % (type(failure).__name__, failure)}
        return {"ok": True, "data": data}


class ControlClient:
    def __init__(self, host: str, port: int, token: str) -> None:
        self.host, self.port, self._token = host, port, token

    def __repr__(self) -> str:
        return "ControlClient(%s:%d)" % (self.host, self.port)  # never the token

    def call(self, cmd: str, timeout: float = 5.0, **fields):
        """The ``data`` of the answer. Raises ``OSError`` when nobody answers (the node is down) and ``RuntimeError`` for ``ok: false``."""
        request = json.dumps({"token": self._token, "cmd": cmd, **fields}, separators=(",", ":")).encode("utf-8") + b"\n"
        with socket.create_connection((self.host, self.port), timeout=min(timeout, 2.0)) as sock:
            sock.settimeout(timeout)
            sock.sendall(request)
            data = b""
            while not data.endswith(b"\n"):
                chunk = sock.recv(65536)
                if not chunk:
                    raise OSError("the node closed the connection without answering")
                data += chunk
        answer = json.loads(data.decode("utf-8"))
        if not answer.get("ok"):
            raise RuntimeError(answer.get("error", "the node refused"))
        return answer.get("data")
