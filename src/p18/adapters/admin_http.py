"""The administrative HTTP endpoint (component A4; docs/design/data-persistence-security.md section 7.1).

HTTP/1.1 with JSON bodies, on its own port, so that DNS keeps answering when administration is down. It works with ``curl``:

    curl -s -X POST localhost:8800/v1/ops -d '{"id":"r1","op":{"kind":"put_rrset","zone":"example.com.",
         "name":"www","type":"A","ttl":300,"rdata":["192.0.2.1"]}}'
    curl -s localhost:8800/v1/ops/r1
    curl -s localhost:8800/v1/zones/example.com.
    curl -s localhost:8800/v1/status

| Request                   | Meaning                                                     |
|---------------------------|-------------------------------------------------------------|
| ``POST /v1/ops``          | Submit an operation. Only the leader takes it               |
| ``GET /v1/ops/{id}``      | State of an operation, from this node's table               |
| ``GET /v1/zones``         | The zones, with version and hash, and the regime of the node |
| ``GET /v1/zones/{zone}``  | The content and version of one zone                         |
| ``GET /v1/status``        | Role, regime, applied index, zones, divergent zones, counters |

**There is no authentication yet** (layer L5: signed requests, grants, audit). Everyone who can reach the port is the
administrator, so the server listens on the loopback address only and refuses another address unless ``allow_remote`` is
set. The signed requests of DS-03 8.2 will go in front of this handler without changing what is behind it.

The server is a thread per request with a deadline on the socket and a limit on the size of a body, so a client that is slow
or sends too much cannot hold the node. A write waits for its outcome up to ``write_timeout`` seconds; if no outcome comes
the answer is 504, and the administrator reads ``GET /v1/ops/{id}`` or sends the same request again (R5.1).
"""
from __future__ import annotations

import json
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from p18.core import admin
from p18.core.names import parse_name
from p18.core.state import valid_op_id

LOOPBACK = ("127.0.0.1", "::1", "localhost")
SOCKET_TIMEOUT_S = 10.0


def _reject_float(text):
    raise ValueError("numbers must be integers")


def _reject_constant(name):
    raise ValueError("%s is not valid JSON" % name)


def _pairs(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("duplicate key %r" % key)
        out[key] = value
    return out


class AdminHttp:
    def __init__(self, runtime, host: str = "127.0.0.1", port: int = 0, principal: str = "admin", write_timeout: float = 10.0,
                 max_body: int = admin.MAX_REQUEST_BYTES, allow_remote: bool = False) -> None:
        if host not in LOOPBACK and not allow_remote:
            raise ValueError("the administrative interface has no authentication yet: it listens on the loopback address only")
        self._runtime, self._principal, self._write_timeout, self._max_body = runtime, principal, write_timeout, max_body
        self._server = ThreadingHTTPServer((host, port), self._handler())
        self._server.daemon_threads = True
        self._server.timeout = 0.1  # how long ``handle_request`` waits, so the loop below sees the stop signal
        self._stopping = threading.Event()
        self._thread = threading.Thread(target=self._serve, name="p18-admin-http", daemon=True)

    @property
    def address(self) -> tuple:
        return self._server.server_address[:2]

    def start(self) -> None:
        self._thread.start()

    def _serve(self) -> None:
        # Not ``serve_forever`` and ``shutdown``: stopping right after starting can block ``shutdown`` for ever.
        while not self._stopping.is_set():
            self._server.handle_request()

    def stop(self) -> None:
        """Stop serving and release the port. Safe to call on a server that was never started, and at any moment after."""
        self._stopping.set()
        if self._thread.is_alive():
            self._thread.join(timeout=2.0)
        self._server.server_close()

    # --- the handler -------------------------------------------------------------------------

    def _handler(self):
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"  # one request per connection
            timeout = SOCKET_TIMEOUT_S

            def log_message(self, *args):  # the node logs through its sink, not on stderr
                pass

            def do_GET(self):
                self._serve(owner._get)

            def do_POST(self):
                self._serve(owner._post)

            def do_PUT(self):
                self._reply(405, {"error": "method not allowed"})

            do_DELETE = do_PATCH = do_PUT

            def _serve(self, route):
                try:
                    status, body = route(self)
                except Exception as failure:  # a bug in a handler must answer 500, not kill the thread silently
                    status, body = 500, {"error": "internal error", "detail": type(failure).__name__}
                self._reply(status, body)

            def _reply(self, status, body):
                data = json.dumps(body, sort_keys=True, indent=1).encode("utf-8") + b"\n"
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        return Handler

    def _path(self, request):
        return [urllib.parse.unquote(part) for part in request.path.split("?", 1)[0].strip("/").split("/")]

    def _get(self, request):
        parts = self._path(request)
        if parts[:1] != ["v1"]:
            return 404, {"error": "not found"}
        if parts == ["v1", "status"]:
            status = self._runtime.read("status")
            return (200, status) if status is not None else (503, {"error": "the node did not answer"})
        if parts == ["v1", "zones"]:
            status = self._runtime.read("status")
            if status is None:
                return 503, {"error": "the node did not answer"}
            return 200, {"regime": status["regime"], "zones": [{"zone": z, "version": v, "hash": h} for z, v, h in status["zones"]]}
        if len(parts) == 3 and parts[1] == "zones":
            zone, error = parse_name(parts[2])
            if error:
                return 400, {"status": "refused", "code": "malformed", "detail": "zone: %s" % error}
            found, status = self._runtime.read("zone", zone), self._runtime.read("status")
            if status is None:
                return 503, {"error": "the node did not answer"}
            if found is None:
                return 404, {"zone": zone.to_text(), "status": "not_found", "regime": status["regime"]}
            return 200, admin.zone_json(found, status["regime"])
        if len(parts) == 3 and parts[1] == "ops":
            if not valid_op_id(parts[2]):
                return 400, {"status": "refused", "code": "malformed", "detail": "id is 1 to 64 characters from A-Z a-z 0-9 - _"}
            return admin.op_state_response(parts[2], self._runtime.read("op", op_id=parts[2]))
        return 404, {"error": "not found"}

    def _post(self, request):
        if self._path(request) != ["v1", "ops"]:
            return 404, {"error": "not found"}
        length = request.headers.get("Content-Length")
        if length is None or not length.isdigit():
            return 400, {"status": "refused", "code": "malformed", "detail": "a Content-Length header is required"}
        if int(length) > self._max_body:
            return 413, {"status": "refused", "code": "too_large", "detail": "a request is at most %d bytes" % self._max_body}
        raw = request.rfile.read(int(length))
        try:
            body = json.loads(raw.decode("utf-8"), parse_float=_reject_float, parse_constant=_reject_constant, object_pairs_hook=_pairs)
        except (ValueError, RecursionError) as error:
            return 400, {"status": "refused", "code": "malformed", "detail": "not valid JSON: %s" % error}
        parsed, error = admin.parse_request(body)
        if error is not None:
            return 400, {"status": "refused", "code": "malformed", "detail": error}
        outcome = self._runtime.admin(parsed.op, parsed.op_id, self._principal, self._write_timeout)
        return admin.outcome_response(outcome)
