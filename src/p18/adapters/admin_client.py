"""A client of the administrative interface that signs its requests, checks the answers, and finds the node that can take them (A4, A13;
DS-03 7.1, 8.2).

    PYTHONPATH=src python3 -m p18.adapters.admin_client --node 127.0.0.1:8800 --credentials alice-1.json status
    PYTHONPATH=src python3 -m p18.adapters.admin_client --credentials alice-1.json \
        --node n1=10.0.0.1:8800 --node n2=10.0.0.2:8800 --node n3=10.0.0.3:8800 \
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

**Failover** (A13, ``FailoverClient``). Given the nodes of the group, the client finds the one that can take a request, so that
the administrator need not know which node leads, and a write still goes through when the node it was sent to, or the leader, has
failed. Every ``--node`` is tried; the order changes as the client learns:

- A write goes to the first node, and to the leader as soon as one is named: a node that is not the leader answers ``not_leader``
  with the leader's ID, and the client goes there next if it knows that ID (``--node ID=HOST:PORT``). The node that decided a
  write is asked first by the next request, so a read of the operation goes to the leader, which is never behind. A
  ``not_leader`` that names a node the client was not given is the answer, unless another node is worth waiting for: it says
  which node leads.
- A node that does not answer, whose answer cannot be trusted, or that cannot answer now (it has stopped, is not ready, or its
  loop did not answer) is left for the next one, and goes last.
- ``no_leader`` (an election), ``rate_limited`` and Unknown are tried again once every node has been asked, after a wait that
  doubles from 0.25 s to 2 s.
- Every attempt sends the same operation ID and content, signed again with the time of the attempt. A write whose answer was
  lost may have been applied; the same ID is what makes sending it again safe, since the node answers with the recorded
  outcome (DS-03 4.3, 8.4).
- Any other answer is final, and no other node is asked: accepted, rejected, and the refusals another node would repeat
  (``malformed``, ``forbidden``, ``unauthenticated``, ``bad_time``, ``id_reused``). A read is answered by the first node that
  can, since any node answers reads.
- After ``--deadline`` seconds it gives up with the last answer it could trust (an Unknown is then resolved with ``op ID``), or
  with what each node said.

The command line uses a ``FailoverClient`` even for one node, which then gets the same retries.
"""
from __future__ import annotations

import argparse
import hmac
import json
import math
import sys
import time
import urllib.parse
from dataclasses import dataclass

from p18.core import admin, auth

from . import httpclient

FIRST_WAIT_S = 0.25  # the wait after every node was asked and none gave a final answer...
LONGEST_WAIT_S = 2.0  # ...doubling up to this
DEADLINE_S = 60.0  # how long a request keeps trying, all its attempts together
SHOWN_ATTEMPTS = 12  # the most attempts the command line lists


@dataclass(frozen=True)
class Answer:
    """A verified answer: the HTTP status and the decoded JSON body."""

    status: int
    body: object


def submit_body(op_id: str, op: dict) -> bytes:
    """The body of a write. One body for every attempt: the same ID and content is what makes a retry safe."""
    return json.dumps({"id": op_id, "op": op}, separators=(",", ":")).encode("utf-8")


class AdminClient:
    """The client of one node."""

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
        return self.call("POST", "/v1/ops", submit_body(op_id, op))

    def check(self, method: str, target: str, body: bytes = b"") -> str | None:
        """Why this request cannot be sent to any node (too large, or a field the signature cannot hold), or None."""
        return self._signed(method, target, body)[1]

    def call(self, method: str, target: str, body: bytes = b"", timeout: float | None = None) -> tuple[Answer | None, str | None]:
        """Sign, send and check one request. Returns ``(Answer, None)``, or ``(None, why)`` when there is no answer
        that can be trusted. ``timeout`` replaces the client's own for this request."""
        signed, why = self._signed(method, target, body)
        if signed is None:
            return None, why
        headers, signature = signed
        reply, why = httpclient.call(self.host, self.port, method, target, list(headers.items()), body if method == "POST" else b"",
                                     timeout=self._timeout if timeout is None else timeout)
        if reply is None:
            return None, why
        status, raw = reply.status, reply.body
        signed = reply.headers.get(auth.HEADER_RESPONSE_SIGNATURE)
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

    def _signed(self, method: str, target: str, body: bytes):
        """``((headers, signature), None)`` for a request signed now, or ``(None, why)``."""
        if len(body) > admin.MAX_REQUEST_BYTES:
            return None, "the request has %d bytes, more than %d" % (len(body), admin.MAX_REQUEST_BYTES)
        when = str(int(self._clock()))
        try:
            signature = auth.request_signature(self._secret, method, target, when, self.key_id, body)
        except ValueError as error:
            return None, "cannot sign the request: %s" % error
        return ({auth.HEADER_KEY: self.key_id, auth.HEADER_TIME: when, auth.HEADER_SIGNATURE: signature}, signature), None


# --- failover across the nodes of a group (A13) ---------------------------------------------------


@dataclass(frozen=True)
class Node:
    """A node of the group: its ID, or None when only its address was given, and the address of its administrative endpoint."""

    id: str | None
    host: str
    port: int

    def __str__(self) -> str:
        address = ("[%s]:%d" if ":" in self.host else "%s:%d") % (self.host, self.port)
        return address if self.id is None else "%s (%s)" % (self.id, address)


def parse_node(text: str) -> tuple[Node | None, str | None]:
    """A node from ``ID=HOST:PORT`` or ``HOST:PORT`` (``[HOST]:PORT`` for IPv6), or ``(None, why)``."""
    node_id, given, address = text.partition("=")
    if not given:
        node_id, address = None, text
    host, _, port = address.rpartition(":")
    # str.isdigit() is also true for a superscript two and for the digits of other scripts, which int() refuses
    if node_id == "" or not host or not (port.isascii() and port.isdigit()) or not 0 < int(port) < 65536:
        return None, "--node is HOST:PORT or ID=HOST:PORT, not %r" % text
    return Node(node_id, host[1:-1] if host.startswith("[") and host.endswith("]") else host, int(port)), None


class FailoverClient:
    """The client of a group: the requests of ``AdminClient``, each sent to the node that can take it (A13, the rules in the module's
    text). ``sleep`` and ``monotonic`` are the waits and the clock of the deadline, which a test replaces."""

    def __init__(self, nodes, key_id: str, secret: bytes, clock=time.time, timeout: float = 15.0, deadline: float = DEADLINE_S,
                 sleep=time.sleep, monotonic=time.monotonic):
        nodes = list(nodes)
        if not nodes:
            raise ValueError("a group has at least one node")
        ids = [node.id for node in nodes if node.id is not None]
        if len(set(nodes)) < len(nodes) or len({(node.host, node.port) for node in nodes}) < len(nodes) or len(set(ids)) < len(ids):
            raise ValueError("a node is given twice")
        self.key_id = key_id
        self._clients = {node: AdminClient(node.host, node.port, key_id, secret, clock=clock, timeout=timeout) for node in nodes}
        self._by_id = {node.id: node for node in nodes if node.id is not None}
        self._order = nodes  # the order to ask them in: the leader first once it is known, a node that could not answer last
        self._timeout, self._deadline, self._sleep, self._monotonic = timeout, deadline, sleep, monotonic
        self.attempts: list[tuple[Node, str]] = []  # what each node said to the last request, in order: for whoever asks why

    def __repr__(self) -> str:
        return "FailoverClient(%s, key %s)" % (", ".join(map(str, self._order)), self.key_id)  # never the secret

    @property
    def nodes(self) -> list[Node]:
        """The nodes in the order the next request asks them in."""
        return list(self._order)

    def status(self):
        return self._call("GET", "/v1/status")

    def zones(self):
        return self._call("GET", "/v1/zones")

    def zone(self, name: str):
        return self._call("GET", "/v1/zones/" + urllib.parse.quote(name, safe=""))

    def operation(self, op_id: str):
        return self._call("GET", "/v1/ops/" + urllib.parse.quote(op_id, safe=""))

    def submit(self, op_id: str, op: dict):
        """Send an operation to the leader, wherever it is. The same ID and operation go with every attempt."""
        return self._call("POST", "/v1/ops", submit_body(op_id, op))

    def _call(self, method: str, target: str, body: bytes = b"") -> tuple[Answer | None, str | None]:
        self.attempts = []
        problem = self._clients[self._order[0]].check(method, target, body)
        if problem is not None:  # the same for every node: asking them would only spend the deadline
            return None, problem
        write, end = method == "POST", self._monotonic() + self._deadline
        last, wait = None, FIRST_WAIT_S
        while True:
            tried, failed = set(), set()
            hopeful = False  # whether an answer of this round may change after a wait
            queue = list(self._order)
            while queue:
                node = queue.pop(0)
                if node in tried:
                    continue
                left = end - self._monotonic()
                if left <= 0:
                    return self._give_up(last)
                tried.add(node)
                answer, why = self._clients[node].call(method, target, body, timeout=min(self._timeout, left))
                if answer is None:  # no answer, or none that can be trusted: this node cannot help now
                    self.attempts.append((node, why))
                    failed.add(node)
                    hopeful = True
                    self._move(node, first=False)
                    continue
                fields = answer.body if isinstance(answer.body, dict) else {}
                self.attempts.append((node, _said(answer.status, fields)))
                if answer.status == 421:  # not the leader: ask the one it names next, unless that one just failed
                    last = answer
                    named = fields.get("leader")
                    leader = self._by_id.get(named) if isinstance(named, str) else None
                    if leader is not None:  # a leader the client was not given can never be asked: no wait changes that
                        hopeful = True
                        if leader not in failed:
                            self._move(leader, first=True)
                            queue.insert(0, leader)
                    continue
                if answer.status in (429, 503, 504):  # not now
                    last, hopeful = answer, True
                    if answer.status == 503 and fields.get("code") != "no_leader":  # stopped, not ready or busy: another node may answer
                        failed.add(node)
                        self._move(node, first=False)
                    elif write and answer.status == 504:  # the leader took the write and did not see it through in time: ask it first again
                        self._move(node, first=True)
                    continue
                if write and answer.status in (200, 409):  # only the leader decides a write
                    self._move(node, first=True)
                return answer, None
            if not hopeful or self._monotonic() + wait > end:
                return self._give_up(last)
            self._sleep(wait)
            wait = min(2 * wait, LONGEST_WAIT_S)

    def _move(self, node: Node, first: bool) -> None:
        self._order.remove(node)
        if first:
            self._order.insert(0, node)
        else:
            self._order.append(node)

    def _give_up(self, last: Answer | None) -> tuple[Answer | None, str | None]:
        """The last answer that could be trusted, or what each node said last."""
        if last is not None:
            return last, None
        said = {}
        for node, what in self.attempts:
            said[node] = what
        return None, "no node gave an answer that can be trusted: " + "; ".join("%s: %s" % (node, what) for node, what in said.items())


def _said(status: int, fields: dict) -> str:
    """One line for an attempt that was answered."""
    words = fields.get("code") or fields.get("error") or fields.get("status") or ""
    text = "answered %d %s" % (status, words) if isinstance(words, str) else "answered %d" % status
    leader = fields.get("leader")
    if status == 421 and isinstance(leader, str):
        text += ", the leader is %s" % leader
    return text.rstrip()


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
    parser.add_argument("--node", required=True, action="append", metavar="[ID=]HOST:PORT",
                        help="the administrative endpoint of a node; repeat it for each node of the group, with the node's ID so that "
                             "not_leader can be followed")
    parser.add_argument("--credentials", required=True, help="the credentials file of one key")
    parser.add_argument("--timeout", type=float, default=15.0, help="seconds to wait for one node to answer (default %(default)s)")
    parser.add_argument("--deadline", type=float, default=DEADLINE_S,
                        help="seconds to keep trying, every node and every attempt together (default %(default)s)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="role, regime, applied index and zones of the node")
    commands.add_parser("zones", help="the zones, with version and hash")
    commands.add_parser("zone", help="the content and version of one zone").add_argument("name")
    commands.add_parser("op", help="the state of an operation").add_argument("id")
    submit = commands.add_parser("submit", help="send an operation")
    submit.add_argument("id", help="the operation ID: the same ID again is a safe retry")
    submit.add_argument("operation", help="the operation as JSON, or @file")
    args = parser.parse_args(argv)

    nodes = []
    for text in args.node:
        node, why = parse_node(text)
        if why is not None:
            print(why, file=err)
            return 2
        nodes.append(node)
    if not all(0 < value < math.inf for value in (args.timeout, args.deadline)):  # also refuses nan
        print("--timeout and --deadline are a finite number of seconds above 0", file=err)
        return 2
    try:
        with open(args.credentials, "rb") as handle:
            found, error = read_credentials(handle.read())
    except OSError as failure:
        found, error = None, str(failure)
    if error is not None:
        print("credentials %s: %s" % (args.credentials, error), file=err)
        return 2
    try:
        client = FailoverClient(nodes, found[0], found[1], timeout=args.timeout, deadline=args.deadline)
    except ValueError as failure:
        print("--node: %s" % failure, file=err)
        return 2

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
    if len(client.attempts) > 1:  # say where the answer came from, and what the nodes before it said
        left_out = len(client.attempts) - SHOWN_ATTEMPTS
        if left_out > 0:
            print("(%d earlier attempts not shown)" % left_out, file=err)
        for node, what in client.attempts[-SHOWN_ATTEMPTS:]:
            print("%s: %s" % (node, what), file=err)
    if error is not None:
        print(error, file=err)
        return 2
    print(json.dumps(answer.body, indent=1, sort_keys=True), file=out)
    return 0 if 200 <= answer.status < 300 else 1


if __name__ == "__main__":
    sys.exit(main())
