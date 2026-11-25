"""The administrative HTTP endpoint (component A4; docs/design/data-persistence-security.md section 7.1).

HTTP/1.1 with JSON bodies, on its own port, so that DNS keeps answering when administration is down.

| Request                   | Meaning                                                      | Grant needed            |
|---------------------------|--------------------------------------------------------------|-------------------------|
| ``POST /v1/ops``          | Submit an operation. Only the leader takes it                | write or zone_admin     |
| ``GET /v1/ops/{id}``      | State of an operation and who sent it, from this node's table | read on some zone       |
| ``GET /v1/zones``         | The zones, with version and hash, and the regime of the node | read on some zone       |
| ``GET /v1/zones/{zone}``  | The content and version of one zone                          | read on that zone       |
| ``GET /v1/status``        | Role, regime, applied index, zones, divergent zones, counters | read on some zone       |
| ``GET /v1/metrics``       | The metrics of the node (``p18.adapters.observability``)     | read on some zone       |

**Signed requests** (DS-03 8.2 to 8.6). Given the identities of ``admin-keys.json`` (``keys``), the server takes only
signed requests, and may listen on any address. Each request goes through, in order: the address (429
``rate_limited`` for one minute after 20 failed authentications from it in a minute, with nothing read or checked),
the size of the body (413, before it is read), ``p18.core.auth.authenticate`` with the node's wall clock (401
``unauthenticated`` or ``bad_time``), the route and the JSON, then the grant of the identity for the zone and the
kind of request (403 ``forbidden``). The identity is the principal written into the entry. The answer to every
correctly signed request carries ``X-P18-Response-Signature``. The grant is checked on the node that receives the
request, before it reaches the core: on the leader that is before the entry is appended (DS-03 8.3), and any other
node refuses a write anyway.

**Audit** (DS-03 8.5). With an ``AuditLog`` every request gets one record, refused and unauthenticated ones included,
written and flushed before the answer goes out; if it cannot be written the answer is 500. Every method goes through
the same path, so a PUT is audited too.

Without ``keys`` there is no authentication: everyone who can reach the port is the administrator ``principal``. This is
for development and tests only, so the server then listens on the loopback address only. ``curl`` works in that mode:

    curl -s -X POST localhost:8800/v1/ops -d '{"id":"r1","op":{"kind":"put_rrset","zone":"example.com.",
         "name":"www","type":"A","ttl":300,"rdata":["192.0.2.1"]}}'

The server is a thread per request with a deadline on the socket and a limit on the size of a body, so a client that is slow
or sends too much cannot hold the node. A write waits for its outcome up to ``write_timeout`` seconds; if no outcome comes
the answer is 504, and the administrator reads ``GET /v1/ops/{id}`` or sends the same request again (R5.1).
"""
from __future__ import annotations

import json
import os
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from p18.core import admin, audit, auth
from p18.core.names import parse_name
from p18.core.state import valid_op_id

from . import observability

LOOPBACK = ("127.0.0.1", "::1", "localhost")
SOCKET_TIMEOUT_S = 10.0


def load_keys(path: str) -> tuple[auth.Keys | None, str | None]:
    """Read ``admin-keys.json`` for a node that starts (DS-03 8.3). Returns ``(Keys, None)`` or ``(None, why)``.

    A node must not start with a file it refuses: it would turn every administrator away, or take other permissions
    than the operator meant. The file holds every administrator's key, so it must be readable by its owner only, as
    ssh asks of a private key: one that the group or others may read is refused. The file is read once, at start, so
    a change takes effect when the node restarts."""
    try:
        with open(path, "rb") as handle:
            mode = os.fstat(handle.fileno()).st_mode & 0o777
            data = handle.read()
    except OSError as error:
        return None, "%s: %s" % (path, error)
    if mode & 0o077:
        return None, "%s: the group or others may read it (mode %o); it holds secret keys and must be 0600" % (
            path, mode)
    keys, error = auth.read_keys(data)
    if error is not None:
        return None, "%s: %s" % (path, error)
    return keys, None


def _audit_outcome(method: str, status: int, body) -> tuple[str, str | None]:
    """``(outcome, code)`` of an answer, for its audit record (DS-03 8.5). A write the node took keeps the outcome
    of DS-03 4.2; any refusal is ``refused``; an answer with no outcome is ``read`` if it was answered and
    ``unknown`` if the node failed to answer (5xx)."""
    found = body.get("status") if isinstance(body, dict) else None
    code = body.get("code") if isinstance(body, dict) else None
    if found == "refused":
        return "refused", code
    if method == "POST" and found in ("accepted", "rejected", "unknown"):
        return found, code
    if status >= 500:
        return "unknown", code
    if method == "GET":
        return "read", None
    return "refused", code  # a POST to no route, or another method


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
                 max_body: int = admin.MAX_REQUEST_BYTES, keys: auth.Keys | None = None, wall_s=time.time,
                 audit=None) -> None:
        """``keys`` turns on signed requests. ``principal`` is the identity of every request when there are none.
        ``wall_s`` is the node's wall clock in seconds, against which the time of a request is checked. ``audit`` (an
        ``AuditLog``) gets one record for every request, written before the answer (DS-03 8.5)."""
        if keys is None and host not in LOOPBACK:
            raise ValueError("without a key file the administrative interface listens on the loopback address only")
        self._runtime, self._principal, self._write_timeout, self._max_body = runtime, principal, write_timeout, max_body
        self._keys, self._wall_s, self._audit = keys, wall_s, audit
        self._failures = auth.FailureLimit()  # failed authentications per address (DS-03 8.6)
        self._failures_lock = threading.Lock()  # requests are answered on several threads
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
                self._serve(owner._not_allowed)  # through the same checks and the audit as any other request

            do_DELETE = do_PATCH = do_PUT

            def _serve(self, route):
                self.audit_info = {}  # what the checks and the route learn about the request, for its audit record
                signer = None
                try:
                    status, body, signer = owner._answer(self, route)
                except Exception as failure:  # a bug in a handler must answer 500, not kill the thread silently
                    status, body = 500, {"error": "internal error", "detail": type(failure).__name__}
                try:
                    owner._record(self, status, body)
                except Exception as failure:  # no answer goes out without its record (DS-03 8.5)
                    status, body, signer = 500, {"error": "the audit record could not be written",
                                                 "detail": type(failure).__name__}, None
                self._reply(status, body, signer)

            def _reply(self, status, body, signer=None):
                data = json.dumps(body, sort_keys=True, indent=1).encode("utf-8") + b"\n"
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                if signer is not None:
                    self.send_header(auth.HEADER_RESPONSE_SIGNATURE, signer(status, data))
                self.end_headers()
                self.wfile.write(data)

        return Handler

    # --- authentication, then the route --------------------------------------------------------

    def _answer(self, request, route):
        """``(status, body, signer)`` for one request. ``signer(status, data)`` signs the answer, and is None unless
        the request was correctly signed: a node never signs for a client that could not prove it holds a key.

        With keys, an address that failed too often is refused first, before anything is read or checked."""
        now, address = self._wall_s(), request.client_address[0]
        if self._keys is not None:
            with self._failures_lock:
                blocked = self._failures.blocked(address, now)
            if blocked:
                return admin.refusal_response(auth.RATE_LIMITED) + (None,)
        body, refused = self._read_body(request)
        if refused is not None:
            return refused + (None,)
        if self._keys is None:
            request.audit_info["principal"] = self._principal
            return route(request, body, None) + (None,)
        headers = request.headers
        verdict = auth.authenticate(self._keys, request.command, request.path, headers.get(auth.HEADER_KEY),
                                    headers.get(auth.HEADER_TIME), headers.get(auth.HEADER_SIGNATURE), body,
                                    now, self._max_body)
        if verdict.code in (auth.UNAUTHENTICATED, auth.BAD_TIME):
            with self._failures_lock:
                self._failures.failed(address, now)
        request.audit_info["key"] = verdict.key_id  # the key ID claimed, when well formed
        request.audit_info["principal"] = verdict.identity.principal if verdict.identity is not None else None
        signer = None
        if verdict.signature is not None:
            secret = self._keys.lookup(verdict.key_id)[0]
            signer = lambda status, data: auth.response_signature(secret, verdict.signature, status, data)  # noqa: E731
        if verdict.code is not None:
            return admin.refusal_response(verdict.code) + (signer,)  # no detail: the client learns only the code
        return route(request, body, verdict.identity) + (signer,)

    def _read_body(self, request):
        """The body of a POST, read only once its length is known to be within the limit. A GET has none."""
        if request.command != "POST":
            return b"", None
        length = request.headers.get("Content-Length")
        if length is None or not length.isdigit():
            return None, admin.refusal_response("malformed", "a Content-Length header is required")
        if int(length) > self._max_body:
            return None, admin.refusal_response("too_large", "a request is at most %d bytes" % self._max_body)
        return request.rfile.read(int(length)), None

    def _record(self, request, status: int, body) -> None:
        """Write the audit record of a request and its answer, if the node keeps an audit file."""
        if self._audit is None:
            return
        info = request.audit_info
        outcome, code = _audit_outcome(request.command, status, body)
        op_id, kind, zone = info.get("op", (None, None, None))
        written = outcome in ("accepted", "rejected")
        self._audit.write(audit.Entry(
            time_ms=int(self._wall_s() * 1000), node=self._audit.node, remote=request.client_address[0],
            method=request.command, path=request.path, status=status, outcome=outcome, code=code,
            key=info.get("key"), principal=info.get("principal"), op_id=op_id, kind=kind, zone=zone,
            version=body.get("version") if written else None, index=body.get("index") if written else None))

    def _not_allowed(self, request, body, caller):
        return 405, {"error": "method not allowed"}

    def _forbidden(self, caller, permission: str, zone=None):
        """The 403 answer when ``caller`` has no grant for ``permission`` on ``zone`` (or on any zone), else None.
        Without keys there are no grants to check."""
        if self._keys is None or caller.may(permission, zone):
            return None
        where = "zone %s" % zone.to_text() if zone is not None else "any zone"
        return admin.refusal_response("forbidden", "%s has no %s grant on %s" % (caller.principal, permission, where))

    # --- the routes ------------------------------------------------------------------------------

    def _path(self, request):
        return [urllib.parse.unquote(part) for part in request.path.split("?", 1)[0].strip("/").split("/")]

    def _get(self, request, body, caller):
        parts = self._path(request)
        if parts[:1] != ["v1"]:
            return 404, {"error": "not found"}
        if parts == ["v1", "status"]:
            denied = self._forbidden(caller, auth.READ)
            if denied:
                return denied
            status = self._runtime.read("status")
            return (200, status) if status is not None else (503, {"error": "the node did not answer"})
        if parts == ["v1", "metrics"]:
            denied = self._forbidden(caller, auth.READ)
            if denied:
                return denied
            metrics = observability.collect(self._runtime, int(self._wall_s() * 1000))
            return (200, metrics) if metrics is not None else (503, {"error": "the node did not answer"})
        if parts == ["v1", "zones"]:
            denied = self._forbidden(caller, auth.READ)
            if denied:
                return denied
            status = self._runtime.read("status")
            if status is None:
                return 503, {"error": "the node did not answer"}
            return 200, {"regime": status["regime"], "zones": [{"zone": z, "version": v, "hash": h} for z, v, h in status["zones"]]}
        if len(parts) == 3 and parts[1] == "zones":
            zone, error = parse_name(parts[2])
            if error:
                return admin.refusal_response("malformed", "zone: %s" % error)
            denied = self._forbidden(caller, auth.READ, zone)
            if denied:
                return denied
            found, status = self._runtime.read("zone", zone), self._runtime.read("status")
            if status is None:
                return 503, {"error": "the node did not answer"}
            if found is None:
                return 404, {"zone": zone.to_text(), "status": "not_found", "regime": status["regime"]}
            return 200, admin.zone_json(found, status["regime"])
        if len(parts) == 3 and parts[1] == "ops":
            if not valid_op_id(parts[2]):
                return admin.refusal_response("malformed", "id is 1 to 64 characters from A-Z a-z 0-9 - _")
            denied = self._forbidden(caller, auth.READ)
            if denied:
                return denied
            return admin.op_state_response(parts[2], self._runtime.read("op", op_id=parts[2]))
        return 404, {"error": "not found"}

    def _post(self, request, raw, caller):
        if self._path(request) != ["v1", "ops"]:
            return 404, {"error": "not found"}
        try:
            body = json.loads(raw.decode("utf-8"), parse_float=_reject_float, parse_constant=_reject_constant, object_pairs_hook=_pairs)
        except (ValueError, RecursionError) as error:
            return admin.refusal_response("malformed", "not valid JSON: %s" % error)
        parsed, error = admin.parse_request(body)
        if error is not None:
            return admin.refusal_response("malformed", error)
        request.audit_info["op"] = (parsed.op_id, parsed.op.kind, parsed.op.zone.to_text())
        denied = self._forbidden(caller, *auth.required(parsed.op))
        if denied:
            return denied
        principal = self._principal if self._keys is None else caller.principal
        outcome = self._runtime.admin(parsed.op, parsed.op_id, principal, self._write_timeout)
        return admin.outcome_response(outcome)
