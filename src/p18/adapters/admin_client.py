"""A client of the administrative interface that signs its requests and checks the answers (A4; DS-03 8.2).

    PYTHONPATH=src python3 -m p18.adapters.admin_client --node 127.0.0.1:8800 --credentials alice-1.json status
    PYTHONPATH=src python3 -m p18.adapters.admin_client --node 127.0.0.1:8800 --credentials alice-1.json \
        submit r1 '{"kind":"put_rrset","zone":"example.com.","name":"www","type":"A","ttl":300,"rdata":["192.0.2.1"]}'

The commands are ``status``, ``zones``, ``zone NAME``, ``op ID`` and ``submit ID OPERATION``, where the operation is
the JSON of ``p18.core.admin`` (or ``@file`` to read it from a file). The answer is printed as JSON. The exit status is
0 for a 2xx answer, 1 for any other verified answer, and 2 when there is no answer that can be trusted.

``curl`` cannot compute the signature, so this is how a person administers a group that has a key file. The
credentials file, written by ``p18.adapters.admin_keys``, holds one key: ``{"key_id": "alice-1", "secret": "<64
lowercase hexadecimal digits>"}``.

**No answer is believed before it is checked.** It must carry X-P18-Response-Signature, and the signature must be the
one for this very request under the client's key. An answer that is not signed, or not signed right, is an error and
never an answer, since anyone on the path could have written it: a false Accepted would make an administrator believe
a change was made. A request over the size limit is refused here, before it is sent.
"""
from __future__ import annotations

import argparse
import hmac
import http.client
import json
import sys
import time
import urllib.parse
from dataclasses import dataclass

from p18.core import admin, auth


@dataclass(frozen=True)
class Answer:
    """A verified answer: the HTTP status and the decoded JSON body."""

    status: int
    body: object


class AdminClient:
    def __init__(self, host: str, port: int, key_id: str, secret: bytes, clock=time.time, timeout: float = 15.0):
        """``clock`` is the wall clock in seconds that the signed time comes from."""
        self.host, self.port, self.key_id = host, port, key_id
        self._secret, self._clock, self._timeout = secret, clock, timeout

    def __repr__(self) -> str:
        return "AdminClient(%s:%d, key %s)" % (self.host, self.port, self.key_id)  # never the secret

    def status(self):
        return self.call("GET", "/v1/status")

    def zones(self):
        return self.call("GET", "/v1/zones")

    def zone(self, name: str):
        return self.call("GET", "/v1/zones/" + urllib.parse.quote(name, safe=""))

    def operation(self, op_id: str):
        return self.call("GET", "/v1/ops/" + urllib.parse.quote(op_id, safe=""))

    def submit(self, op_id: str, op: dict):
        """Send an operation. Sending the same ID and operation again is safe: it gets the recorded outcome."""
        body = json.dumps({"id": op_id, "op": op}, separators=(",", ":")).encode("utf-8")
        return self.call("POST", "/v1/ops", body)

    def call(self, method: str, target: str, body: bytes = b"") -> tuple[Answer | None, str | None]:
        """Sign, send and check one request. Returns ``(Answer, None)``, or ``(None, why)`` when there is no answer
        that can be trusted."""
        if len(body) > admin.MAX_REQUEST_BYTES:
            return None, "the request has %d bytes, more than %d" % (len(body), admin.MAX_REQUEST_BYTES)
        when = str(int(self._clock()))
        try:
            signature = auth.request_signature(self._secret, method, target, when, self.key_id, body)
        except ValueError as error:
            return None, "cannot sign the request: %s" % error
        headers = {auth.HEADER_KEY: self.key_id, auth.HEADER_TIME: when, auth.HEADER_SIGNATURE: signature}
        connection = http.client.HTTPConnection(self.host, self.port, timeout=self._timeout)
        try:
            connection.request(method, target, body=body if method == "POST" else None, headers=headers)
            response = connection.getresponse()
            status, raw = response.status, response.read()
            signed = response.getheader(auth.HEADER_RESPONSE_SIGNATURE)
        except (OSError, http.client.HTTPException) as error:
            return None, "no answer from %s:%d: %s" % (self.host, self.port, error)
        finally:
            connection.close()
        if signed is None:
            return None, "the answer (status %d) is not signed, so it cannot be trusted. It says: %s" % (
                status, _excerpt(raw))
        expected = auth.response_signature(self._secret, signature, status, raw)
        if not hmac.compare_digest(expected.encode("ascii"), signed.encode("utf-8", "replace")):
            return None, "the answer (status %d) has a wrong signature, so it cannot be trusted" % status
        try:
            decoded = json.loads(raw.decode("utf-8"))
        except ValueError:
            return None, "the answer (status %d) is signed but is not JSON" % status
        return Answer(status, decoded), None


def read_credentials(data: bytes) -> tuple[tuple[str, bytes] | None, str | None]:
    """``(key_id, secret)`` from the bytes of a credentials file, or ``(None, why)``."""
    try:
        document = json.loads(data.decode("utf-8"))
    except ValueError as error:
        return None, "not JSON: %s" % error
    if not isinstance(document, dict) or set(document) != {"key_id", "secret"}:
        return None, "a credentials file is an object with exactly key_id and secret"
    if not auth.valid_id(document["key_id"]):
        return None, "key_id: 1 to 64 characters from A-Z a-z 0-9 - _"
    secret = auth.decode_secret(document["secret"])
    if secret is None:
        return None, "secret: %d lowercase hexadecimal digits" % (2 * auth.SECRET_BYTES)
    return (document["key_id"], secret), None


def _excerpt(raw: bytes, limit: int = 200) -> str:
    text = raw.decode("utf-8", "replace").strip()
    return text if len(text) <= limit else text[:limit] + "..."


# --- the command line ------------------------------------------------------------------------------


def main(argv=None, out=sys.stdout, err=sys.stderr) -> int:
    parser = argparse.ArgumentParser(prog="p18.adapters.admin_client", description=__doc__.split("\n\n")[0])
    parser.add_argument("--node", required=True, help="HOST:PORT of the administrative endpoint of a node")
    parser.add_argument("--credentials", required=True, help="the credentials file of one key")
    parser.add_argument("--timeout", type=float, default=15.0, help="seconds to wait for an answer")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="role, regime, applied index and zones of the node")
    commands.add_parser("zones", help="the zones, with version and hash")
    commands.add_parser("zone", help="the content and version of one zone").add_argument("name")
    commands.add_parser("op", help="the state of an operation").add_argument("id")
    submit = commands.add_parser("submit", help="send an operation")
    submit.add_argument("id", help="the operation ID: the same ID again is a safe retry")
    submit.add_argument("operation", help="the operation as JSON, or @file")
    args = parser.parse_args(argv)

    host, _, port = args.node.rpartition(":")
    if not host or not port.isdigit():
        print("--node is HOST:PORT", file=err)
        return 2
    try:
        with open(args.credentials, "rb") as handle:
            found, error = read_credentials(handle.read())
    except OSError as failure:
        found, error = None, str(failure)
    if error is not None:
        print("credentials %s: %s" % (args.credentials, error), file=err)
        return 2
    client = AdminClient(host.strip("[]"), int(port), found[0], found[1], timeout=args.timeout)

    if args.command == "submit":
        text = args.operation
        if text.startswith("@"):
            try:
                with open(text[1:], encoding="utf-8") as handle:
                    text = handle.read()
            except OSError as failure:
                print("operation: %s" % failure, file=err)
                return 2
        try:
            op = json.loads(text)
        except ValueError as failure:
            print("operation: not JSON: %s" % failure, file=err)
            return 2
        answer, error = client.submit(args.id, op)
    elif args.command == "zone":
        answer, error = client.zone(args.name)
    elif args.command == "op":
        answer, error = client.operation(args.id)
    else:
        answer, error = getattr(client, args.command)()
    if error is not None:
        print(error, file=err)
        return 2
    print(json.dumps(answer.body, indent=1, sort_keys=True), file=out)
    return 0 if 200 <= answer.status < 300 else 1


if __name__ == "__main__":
    sys.exit(main())
