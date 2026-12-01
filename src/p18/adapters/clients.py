"""Simulated clients of the DNS service: many resolvers asking one node, or all of them, at once.

    PYTHONPATH=src python3 -m p18.adapters.clients \
        --node 127.0.0.1:38496 --node 127.0.0.1:59527 --node 127.0.0.1:58406 \
        --name www.example.test. --clients 8 --seconds 10 --expect 192.0.2.10

Every client is a thread with a socket of its own. It asks one question over UDP, waits for the answer, and asks the next one. The questions go
round the nodes in turn (a resolver spreads its queries over the name servers of a zone) and round the names. ``--qps N`` holds the whole group to
N queries per second; without it every client asks as fast as it is answered. IPv4 only.

An answer counts only when it comes from the node that was asked, with the ID of the question, and it is well formed. A reply with another ID or from
another address is dropped as if it had not come. What happens to each question is one of: answered (and then its RCODE is counted), no answer within
``--timeout`` seconds, or answered with something that is not a DNS message of that question (malformed). A REFUSED that is only a header is how a
node sheds load (R3.12): it is counted as REFUSED and not as malformed.

``--expect VALUE`` (repeat it for a set of records) turns the clients into a check: an answer is *wrong* unless its RCODE is NOERROR and the records
of the type asked are exactly the values given. It needs one ``--name`` and is how to see that every node serves the same data. The questions go
without EDNS, so a set of records that does not fit in the 512 octets of a UDP answer comes back truncated, and these clients do not retry over TCP:
with ``--expect`` such an answer is wrong.

The exit status is 0 when every question got a well-formed answer and no answer was wrong, 1 when some question timed out, was answered with a
malformed message or got a wrong answer, and 2 for arguments that cannot be used.
"""
from __future__ import annotations

import argparse
import json
import socket
import sys
import threading
import time
from collections import Counter

from p18.core.codec import (
    CLASS_IN,
    RCODE_NOERROR,
    RCODE_NXDOMAIN,
    RCODE_REFUSED,
    RCODE_SERVFAIL,
    TYPE_A,
    TYPE_AAAA,
    TYPE_CNAME,
    TYPE_MX,
    TYPE_NS,
    TYPE_SOA,
    TYPE_TXT,
    Header,
    Message,
    Question,
    decode_message,
    encode_message,
)
from p18.core.masterfile import format_rdata
from p18.core.names import parse_name

TYPES = {"A": TYPE_A, "AAAA": TYPE_AAAA, "NS": TYPE_NS, "SOA": TYPE_SOA, "MX": TYPE_MX, "TXT": TYPE_TXT, "CNAME": TYPE_CNAME}
RCODE_NAMES = {RCODE_NOERROR: "NOERROR", RCODE_NXDOMAIN: "NXDOMAIN", RCODE_REFUSED: "REFUSED", RCODE_SERVFAIL: "SERVFAIL"}
MAX_CLIENTS = 256
DEFAULT_NAME = "www.example.test."


def parse_node(text: str) -> tuple[str, int]:
    """``(host, port)`` of a ``--node`` value: ``HOST:PORT``, or a bare port, which is the loopback address. Raises ValueError with the reason."""
    host, colon, port = text.rpartition(":")
    if not colon:
        host, port = "127.0.0.1", text
    if not host:
        raise ValueError("--node %r has no host: write HOST:PORT, or a bare port for 127.0.0.1" % text)
    if not (port.isascii() and port.isdigit()) or not 1 <= int(port) <= 65535:
        raise ValueError("--node is HOST:PORT or a port from 1 to 65535, not %r" % text)
    return host.strip("[]"), int(port)


class Tally:
    """What happened to the questions asked of one node (or of all of them, once added up)."""

    def __init__(self) -> None:
        self.sent = 0
        self.rcodes: Counter = Counter()
        self.timeouts = 0
        self.malformed = 0
        self.wrong = 0
        self.latencies: list = []  # milliseconds, of the answers that came

    @property
    def answered(self) -> int:
        return sum(self.rcodes.values())

    def add(self, other: "Tally") -> None:
        self.sent += other.sent
        self.rcodes.update(other.rcodes)
        self.timeouts += other.timeouts
        self.malformed += other.malformed
        self.wrong += other.wrong
        self.latencies.extend(other.latencies)

    def summary(self) -> dict:
        ordered = sorted(self.latencies)

        def pct(p):  # the nearest rank
            return ordered[min(len(ordered) - 1, max(0, -(-p * len(ordered) // 100) - 1))] if ordered else None

        rcodes = {RCODE_NAMES.get(code, "RCODE%d" % code): count for code, count in sorted(self.rcodes.items())}
        return {"sent": self.sent, "answered": self.answered, "rcodes": rcodes, "timeouts": self.timeouts, "malformed": self.malformed, "wrong": self.wrong,
                "p50_ms": pct(50), "p99_ms": pct(99), "max_ms": ordered[-1] if ordered else None}


def _wire(name, qtype: int, ident: int) -> bytes:
    wire, error = encode_message(Message(Header(id=ident, rd=False), (Question(name, qtype, CLASS_IN),)))
    assert error is None, error
    return wire


def _judge(data: bytes, ident: int, question: Question, expect) -> tuple[str, int]:
    """How one datagram that came from the right address with the right ID counts: ``("malformed", 0)``, ``("wrong", rcode)`` when ``expect`` is
    given and the answer is not what it lists, and ``("answered", rcode)`` otherwise."""
    message, error = decode_message(data)
    if error is not None or message is None or not message.header.qr:
        return "malformed", 0
    shed = message.header.rcode == RCODE_REFUSED and not message.questions  # a node that has no room to read the question (R3.12)
    if not shed and (len(message.questions) != 1 or message.questions[0] != question):
        return "malformed", 0
    if expect is not None:
        got = sorted(format_rdata(r.rtype, r.rdata) for r in message.answers if r.rtype == question.qtype)
        if message.header.rcode != RCODE_NOERROR or got != expect:
            return "wrong", message.header.rcode
    return "answered", message.header.rcode


class _Client(threading.Thread):
    def __init__(self, number, nodes, questions, expect, deadline, interval, timeout):
        super().__init__(daemon=True)
        self._number, self._nodes, self._questions, self._expect = number, nodes, questions, expect
        self._deadline, self._interval, self._timeout = deadline, interval, timeout
        self.tallies = {address: Tally() for address in nodes}

    def run(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(self._timeout)
        started = time.monotonic()
        asked = 0
        try:
            while True:
                due = started + asked * self._interval
                now = time.monotonic()
                if due >= self._deadline or now >= self._deadline:
                    break
                if due > now:
                    time.sleep(due - now)
                n = self._number + asked  # each client starts one step further, so the nodes and the names are spread from the first question
                address = self._nodes[n % len(self._nodes)]
                question = self._questions[(n // len(self._nodes)) % len(self._questions)]
                self._ask(sock, address, question, (self._number * 7919 + asked) & 0xFFFF)
                asked += 1
        finally:
            sock.close()

    def _ask(self, sock, address, question, ident) -> None:
        tally = self.tallies[address]
        tally.sent += 1
        sent_at = time.monotonic()
        try:
            sock.sendto(_wire(question.name, question.qtype, ident), address)
        except OSError:
            tally.timeouts += 1  # nothing could be sent: it counts as a question without an answer
            return
        give_up = sent_at + self._timeout
        while True:
            left = give_up - time.monotonic()
            if left <= 0:
                tally.timeouts += 1
                return
            sock.settimeout(left)
            try:
                data, source = sock.recvfrom(65535)
            except OSError:  # the timeout is one of them
                tally.timeouts += 1
                return
            if source != address or len(data) < 2 or int.from_bytes(data[:2], "big") != ident:
                continue  # a late answer to an earlier question, or from somebody else: it is not the answer to this one
            took = (time.monotonic() - sent_at) * 1000.0
            outcome, rcode = _judge(data, ident, question, self._expect)
            if outcome == "malformed":
                tally.malformed += 1
                return
            tally.rcodes[rcode] += 1
            tally.latencies.append(took)
            if outcome == "wrong":
                tally.wrong += 1
            return


def run_clients(nodes, names, qtype=TYPE_A, clients=4, seconds=10.0, qps=0, timeout=1.0, expect=None) -> dict:
    """Run the clients and return ``{"nodes": {"HOST:PORT": summary}, "all": summary, "clients", "seconds", "qps_achieved"}``.

    ``nodes`` are ``(host, port)`` pairs, ``names`` parsed names; ``expect`` is a list of the record values that every answer must hold, or None."""
    addresses = []
    for host, port in nodes:
        try:
            addresses.append(socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_DGRAM)[0][4])
        except OSError as error:
            raise ValueError("cannot find %s: %s" % (host, error)) from None
    if len(set(addresses)) != len(addresses):
        raise ValueError("a node is given twice")
    questions = [Question(name, qtype, CLASS_IN) for name in names]
    interval = clients / qps if qps else 0.0  # the time between two questions of one client
    begin = time.monotonic()
    deadline = begin + seconds
    threads = [_Client(i, addresses, questions, sorted(expect) if expect is not None else None, deadline, interval, timeout) for i in range(clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.monotonic() - begin
    total = Tally()
    per_node = {}
    for address, (host, port) in zip(addresses, nodes):
        tally = Tally()
        for t in threads:
            tally.add(t.tallies[address])
        per_node["%s:%d" % (host, port)] = tally.summary()
        total.add(tally)
    return {"clients": clients, "seconds": round(elapsed, 2), "qps_achieved": round(total.sent / elapsed, 1) if elapsed > 0 else 0.0,
            "nodes": per_node, "all": total.summary()}


def table(result: dict) -> str:
    """The result as a table, one row for each node and one for all of them."""
    head = ["node", "sent", "answered", "NOERROR", "NXDOMAIN", "REFUSED", "SERVFAIL", "timeout", "malformed", "wrong", "p50 ms", "p99 ms", "max ms"]
    rows = [head]
    for label, s in list(result["nodes"].items()) + [("all", result["all"])]:
        r = s["rcodes"]
        rows.append([label, s["sent"], s["answered"], r.get("NOERROR", 0), r.get("NXDOMAIN", 0), r.get("REFUSED", 0), r.get("SERVFAIL", 0), s["timeouts"],
                     s["malformed"], s["wrong"]] + ["-" if s[k] is None else "%.2f" % s[k] for k in ("p50_ms", "p99_ms", "max_ms")])
    widths = [max(len(str(row[i])) for row in rows) for i in range(len(head))]
    lines = ["  ".join(str(cell).ljust(widths[i]) if i == 0 else str(cell).rjust(widths[i]) for i, cell in enumerate(row)) for row in rows]
    lines.append("%d clients, %.1f s, %.0f questions per second" % (result["clients"], result["seconds"], result["qps_achieved"]))
    return "\n".join(lines)


def succeeded(result: dict) -> bool:
    a = result["all"]
    return a["sent"] > 0 and a["timeouts"] == 0 and a["malformed"] == 0 and a["wrong"] == 0


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="p18.adapters.clients", description="Simulated clients of the DNS service: N resolvers that ask one or several nodes over UDP.")
    p.add_argument("--node", action="append", required=True, metavar="HOST:PORT", help="the DNS port of a node; repeat it for several nodes, or a bare port for 127.0.0.1")
    p.add_argument("--name", action="append", help="a name to ask for; repeat it for several (default %s)" % DEFAULT_NAME)
    p.add_argument("--type", default="A", choices=sorted(TYPES), help="the type of the questions (default A)")
    p.add_argument("--clients", type=int, default=4, help="simulated clients, one thread each (default 4, at most %d)" % MAX_CLIENTS)
    p.add_argument("--seconds", type=float, default=10.0, help="how long they ask (default 10)")
    p.add_argument("--qps", type=int, default=0, help="questions per second for all the clients together (default 0: as fast as they are answered)")
    p.add_argument("--timeout", type=float, default=1.0, help="seconds to wait for an answer (default 1)")
    p.add_argument("--expect", action="append", metavar="VALUE", help="a record value that every answer must hold (repeat for a set); any other answer is wrong")
    p.add_argument("--json", action="store_true", help="print the result as JSON")
    return p


def main(argv=None, out=None) -> int:
    out = out or sys.stdout
    args = _parser().parse_args(argv)

    def fail(why: str) -> int:
        print("error: " + why, file=sys.stderr)
        return 2

    try:
        nodes = [parse_node(text) for text in args.node]
    except ValueError as error:
        return fail(str(error))
    names = []
    for text in args.name or [DEFAULT_NAME]:
        name, why = parse_name(text)
        if name is None:
            return fail("--name %r: %s" % (text, why))
        names.append(name)
    if not 1 <= args.clients <= MAX_CLIENTS:
        return fail("--clients is from 1 to %d" % MAX_CLIENTS)
    if not args.seconds > 0 or not args.timeout > 0 or args.qps < 0:
        return fail("--seconds and --timeout must be above zero and --qps cannot be negative")
    if args.expect is not None and len(names) != 1:
        return fail("--expect needs exactly one --name")
    try:
        result = run_clients(nodes, names, TYPES[args.type], args.clients, args.seconds, args.qps, args.timeout, args.expect)
    except ValueError as error:
        return fail(str(error))
    print(json.dumps(result, indent=1, sort_keys=True) if args.json else table(result), file=out)
    ok = succeeded(result)
    if not ok and not args.json:
        print("some question had no answer, a malformed one or a wrong one", file=out)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
