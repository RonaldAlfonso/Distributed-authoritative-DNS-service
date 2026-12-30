"""The administrative HTTP endpoint (component A4; docs/design/data-persistence-security.md section 7.1).

HTTP/1.0 with JSON bodies (the wire of ``httpserve``: one request on each connection, ``Connection: close``), on its own port, so that DNS keeps answering when administration is down.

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
written before the answer goes out; if it cannot be written the answer is 500. Every method goes through the same path,
so a PUT is audited too. A record of a request that changed or could have changed something (accepted, rejected, unknown,
refused) is flushed to disk before the answer; the record of a read that was answered is only appended and is made
durable by the next flush or at most a second later (``audit_log``).

Without ``keys`` there is no authentication: everyone who can reach the port is the administrator ``principal``. This is
for development and tests only, so the server then listens on the loopback address only. ``curl`` works in that mode:

    curl -s -X POST localhost:8800/v1/ops -d '{"id":"r1","op":{"kind":"put_rrset","zone":"example.com.",
         "name":"www","type":"A","ttl":300,"rdata":["192.0.2.1"]}}'

The server is ``httpserve.HttpServer``: a fixed pool of workers and a bounded queue (never a thread per request), a deadline on the
head and on the body, and a limit on the size of a body, so a client that is slow or sends too much cannot hold the node, and sixteen writers at
once are at most ``workers`` calls on the loop of the node, the others waiting in the queue or being told 429 ``rate_limited`` (DS-03 8.6, 7.1). A write waits for its outcome up to ``write_timeout`` seconds; if no outcome comes
the answer is 504, and the administrator reads ``GET /v1/ops/{id}`` or sends the same request again (R5.1).

**The body of a zone is encoded once.** ``GET /v1/zones/{zone}`` builds a dictionary of every record and encodes it, which for a zone of ten thousand records
costs tens of milliseconds on a worker, holding the interpreter lock; eight pollers at once made the leader miss its heartbeats. The zone is an immutable
value and its version and hash identify its content, so the encoded body is kept for ``(apex, version, hash, regime)`` in a small LRU, and a miss is built
under a lock so that readers who come at the same moment build it once. The body is encoded compactly (the C encoder; no indentation) for this route only.
``on_error(where, failure)`` is told of every exception a handler caught (``admin.handler``, ``admin.audit``) as well as of those of the server.
"""
from __future__ import annotations

import collections
import json
import os
import threading
import time
import urllib.parse

from p18.core import admin, audit, auth
from p18.core.names import parse_name
from p18.core.state import valid_op_id
from p18.core.zonehash import zone_hash_hex

from . import httpserve, observability
from .errorhook import report
from .noanswer import NoAnswer

LOOPBACK = ("127.0.0.1", "::1", "localhost")
SOCKET_TIMEOUT_S = 10.0
RETRY_AFTER_STATUSES = (429, 503)  # the answers that say "not now": the node is busy, has no leader, or is not ready (DS-02 5.2)
RETRY_AFTER_S = 1  # one second: about a heartbeat and a half of waiting is no use, and an election takes one to two
REFUSAL_AUDIT_PER_SECOND = 20  # records for what the server refuses before the handler, per second; the rest are counted in the next record
ZONE_CACHE_ENTRIES = 8  # encoded bodies of ``GET /v1/zones/{zone}`` that are kept: a few zones, in the regimes a poller sees them in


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


def _compact(body: dict) -> bytes:
    """The body of a big answer, encoded with the C encoder (no indentation, which makes the encoder fall back to Python code: 35 ms against 8 ms for
    ten thousand records), keys sorted, and a line feed at the end like the other answers."""
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n"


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
                 audit=None, workers: int = httpserve.WORKERS, queue_size: int = httpserve.QUEUE_SIZE, on_error=None) -> None:
        """``keys`` turns on signed requests. ``principal`` is the identity of every request when there are none.
        ``wall_s`` is the node's wall clock in seconds, against which the time of a request is checked. ``audit`` (an
        ``AuditLog``) gets one record for every request, written before the answer (DS-03 8.5). ``workers`` requests are served at once and
        ``queue_size`` wait for a worker; a connection that finds the queue full gets 429 at once. ``on_error`` is told of the exceptions the handlers catch."""
        if keys is None and host not in LOOPBACK:
            raise ValueError("without a key file the administrative interface listens on the loopback address only")
        self._runtime, self._principal, self._write_timeout, self._max_body = runtime, principal, write_timeout, max_body
        self._keys, self._wall_s, self._audit = keys, wall_s, audit
        self.on_error = on_error
        self._zone_lock = threading.Lock()  # held while an encoded body is built, so that concurrent misses build it once
        self._zone_cache: collections.OrderedDict = collections.OrderedDict()  # (apex, version, hash, regime) -> encoded body, the least recently used first
        self._failures = auth.FailureLimit()  # failed authentications per address (DS-03 8.6)
        self._failures_lock = threading.Lock()  # requests are answered on several threads
        self._refusal_lock = threading.Lock()
        self._refusal_second, self._refusal_written, self._refusal_suppressed = 0, 0, 0  # the budget of audit records for what the server refuses
        self._server = httpserve.HttpServer(host, port, self._handle, workers=workers, queue_size=queue_size, timeout=SOCKET_TIMEOUT_S, overload=self._overloaded,
                                            refusal=self._refused_before_the_handler, on_error=self._report)

    @property
    def address(self) -> tuple:
        return self._server.address

    def start(self) -> None:
        self._server.start()

    def stop(self) -> None:
        """Stop serving and release the port. Safe to call on a server that was never started, and at any moment after."""
        self._server.stop()

    def stats(self) -> dict:
        """What the server counts: requests served and refused, connections turned away because the queue was full, workers busy and requests waiting."""
        return self._server.stats()

    # --- what the server refuses before the handler sees it -------------------------------------

    def _refused_before_the_handler(self, address: tuple, status: int, reason: str) -> None:
        """A request that never reached ``_handle``: a head that is malformed, too long or late, or a connection turned away. DS-03 8.5 says every request
        has a record, and 8.6 that a peer that keeps sending what cannot be read is counted against its address.

        Writing a record costs an ``fsync`` on the disk of the Raft log, and these requests cost their sender nothing, so a flood of them must not
        become a flood of records: ``REFUSAL_AUDIT_PER_SECOND`` are written each second, and the next record says how many were left out."""
        now = self._wall_s()
        host = address[0]
        if self._keys is not None and status != 429:  # a 429 is the server's own doing, not a failure of the client
            with self._failures_lock:
                self._failures.failed(host, now)
        if self._audit is None:
            return
        second = int(now)
        with self._refusal_lock:
            if second != self._refusal_second:
                left_out, self._refusal_second, self._refusal_written = self._refusal_suppressed, second, 0
                self._refusal_suppressed = 0
            else:
                left_out = 0
            if self._refusal_written >= REFUSAL_AUDIT_PER_SECOND:
                self._refusal_suppressed += 1
                return
            self._refusal_written += 1
        if left_out:
            self._audit.write(audit.Entry(time_ms=int(now * 1000), node=self._audit.node, remote="-", method="-", path="-", status=0, outcome="refused",
                                          code="not_recorded_%d" % left_out), durable=False)
        self._audit.write(audit.Entry(time_ms=int(now * 1000), node=self._audit.node, remote=host, method="-", path="-", status=status, outcome="refused",
                                      code="http_%d" % status), durable=False)

    # --- one request -------------------------------------------------------------------------

    def _overloaded(self) -> httpserve.Response:
        """The answer to a connection that finds the queue full: 429 ``rate_limited``, written before anything of the request is read."""
        status, body = admin.refusal_response(auth.RATE_LIMITED)
        return self._response(status, body, None)

    def _report(self, where: str, failure: BaseException) -> None:
        report(self.on_error, where, failure)

    @staticmethod
    def _response(status: int, body, signer=None) -> httpserve.Response:
        """``body`` is a dictionary, encoded here, or ``bytes`` already encoded (the body of a zone, kept in the cache)."""
        data = body if isinstance(body, bytes) else json.dumps(body, sort_keys=True, indent=1).encode("utf-8") + b"\n"
        headers = [("Content-Type", "application/json")]
        if status in RETRY_AFTER_STATUSES:
            headers.append(("Retry-After", str(RETRY_AFTER_S)))  # no leader yet, or a node that is not ready, or too busy: the client waits and tries again
        if signer is not None:
            headers.append((auth.HEADER_RESPONSE_SIGNATURE, signer(status, data)))
        return httpserve.Response(status, headers, data)

    def _handle(self, request) -> httpserve.Response:
        """Answer one request: authenticate it, route it, write its audit record, and sign the answer. Every method goes the same way."""
        route = {"GET": self._get, "POST": self._post}.get(request.command, self._not_allowed)  # a PUT is audited like any other request
        signer = None
        try:
            status, body, signer = self._answer(request, route)
        except Exception as failure:  # a bug in a handler must answer 500, not kill the thread silently
            self._report("admin.handler", failure)
            status, body = 500, {"error": "internal error", "detail": type(failure).__name__}
            request.audit_info["failure"] = type(failure).__name__  # the audit record says what failed, as the body does and no more
        try:
            self._record(request, status, body)
        except Exception as failure:  # no answer goes out without its record (DS-03 8.5)
            self._report("admin.audit", failure)
            status, body, signer = 500, {"error": "the audit record could not be written", "detail": type(failure).__name__}, None
        return self._response(status, body, signer)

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
        if code is None and "failure" in info:
            code = "internal_error:%s" % info["failure"]
        op_id, kind, zone = info.get("op", (None, None, None))
        written = outcome in ("accepted", "rejected")
        self._audit.write(audit.Entry(
            time_ms=int(self._wall_s() * 1000), node=self._audit.node, remote=request.client_address[0],
            method=request.command, path=request.path, status=status, outcome=outcome, code=code,
            key=info.get("key"), principal=info.get("principal"), op_id=op_id, kind=kind, zone=zone,
            version=body.get("version") if written else None, index=body.get("index") if written else None),
            # Only a write that the node took (accepted, rejected, or unknown when it failed to answer) waits for an fsync of its record. A read or a refusal
            # changed nothing: its record is made durable by the next flush, at most FLUSH_AFTER_S later (audit_log).
            durable=outcome in ("accepted", "rejected", "unknown"))

    def _zone_body(self, zone, regime: str) -> bytes:
        """The encoded body of ``GET /v1/zones/{zone}``: from the cache if this very zone was encoded in this regime, else built (once, whoever asks at
        the same moment) and kept. The key is what identifies the content of the zone: its apex, its version and its hash."""
        key = (zone.apex.to_text(), zone.version, zone_hash_hex(zone), regime)
        with self._zone_lock:
            cached = self._zone_cache.get(key)
            if cached is not None:
                self._zone_cache.move_to_end(key)
                return cached
            body = _compact(admin.zone_json(zone, regime))
            self._zone_cache[key] = body
            while len(self._zone_cache) > ZONE_CACHE_ENTRIES:
                self._zone_cache.popitem(last=False)
            return body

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
        try:
            return self._get_routes(request, caller)
        except NoAnswer:
            # A node that cannot answer is not a node that has no such zone or operation: a 404 on an operation says "never accepted", and the
            # client that gets it may send the change again under another ID. 503 says "not known now" (and carries Retry-After).
            return 503, {"error": "the node did not answer"}

    def _get_routes(self, request, caller):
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
        stopped = self._runtime.stopped_reason
        if stopped is not None and parts[1:2] in (["zones"], ["ops"]):
            # The loop has ended and holds the only copy of the zones and of the table of operations in this process. Say so: a 404 would
            # tell the administrator that an operation was never accepted, and that is the answer he needs most when it is not known.
            return admin.refusal_response("not_ready", "the node has stopped: %s" % stopped)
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
            return 200, self._zone_body(found, status["regime"])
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
