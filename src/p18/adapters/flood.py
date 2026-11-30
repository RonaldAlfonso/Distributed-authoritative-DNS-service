"""Load generators for the overload scenario (SC-12; DNS-35): a flood of DNS queries over UDP and a flood of administrative requests
over HTTP, each in a process of its own so that it does not share the interpreter lock with the harness, and probes that ask the way
an ordinary client does while the flood goes on.

The flood is capped at ``rate`` requests per second. The probe is one request at a time with a short deadline: what it gets tells
whether the node still serves a client that is not part of the flood.
"""
from __future__ import annotations

import json
import socket
import subprocess
import sys

from . import httpclient

DNS_FLOODER = """
import socket, sys, time
port, seconds, rate, query = int(sys.argv[1]), float(sys.argv[2]), int(sys.argv[3]), bytes.fromhex(sys.argv[4])
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
end = time.monotonic() + seconds
start, sent = time.monotonic(), 0
while True:
    now = time.monotonic()
    if now >= end:
        break
    due = int((now - start) * rate)
    for _ in range(min(due - sent, 2000)):
        try:
            sock.sendto(query, ("127.0.0.1", port))
        except OSError:
            pass
        sent += 1
    if sent >= due:
        time.sleep(0.001)
print(sent)
"""

HTTP_FLOODER = r"""
import json, socket, sys, threading, time
port, seconds, rate, zone = int(sys.argv[1]), float(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
threads, counts, lock = int(sys.argv[5]), {}, threading.Lock()
end = time.monotonic() + seconds
def work(k):
    n = 0
    start = time.monotonic()
    per_thread = rate / threads
    while time.monotonic() < end:
        due = int((time.monotonic() - start) * per_thread)
        if n >= due:
            time.sleep(0.002)
            continue
        n += 1
        body = json.dumps({"id": "flood-%d-%d" % (k, n), "op": {"kind": "put_rrset", "zone": zone, "name": "flood", "type": "A", "ttl": 60, "rdata": ["192.0.2.9"]}})
        try:
            sock = socket.create_connection(("127.0.0.1", port), timeout=3)
            data = body.encode()
            sock.sendall(("POST /v1/ops HTTP/1.0\r\nHost: flood\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % len(data)).encode() + data)
            status = int(sock.recv(64).split()[1])
            sock.close()
        except Exception:
            status = "error"
        with lock:
            counts[str(status)] = counts.get(str(status), 0) + 1
pool = [threading.Thread(target=work, args=(k,)) for k in range(threads)]
for t in pool: t.start()
for t in pool: t.join()
print(json.dumps(counts))
"""


def start_dns_flood(port: int, seconds: float, rate: int, query: bytes) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-c", DNS_FLOODER, str(port), str(seconds), str(rate), query.hex()], stdout=subprocess.PIPE, text=True)


def start_admin_flood(port: int, seconds: float, rate: int, zone: str) -> subprocess.Popen:
    threads = max(16, min(512, rate // 2))  # enough requests in flight to fill the queue of the node when it falls behind
    return subprocess.Popen([sys.executable, "-c", HTTP_FLOODER, str(port), str(seconds), str(rate), zone, str(threads)], stdout=subprocess.PIPE, text=True)


def finish(process: subprocess.Popen, timeout: float) -> str:
    """The output of a flooder (what it sent), after it has ended. Kills it if it does not end in time."""
    try:
        return process.communicate(timeout=timeout)[0].strip()
    except subprocess.TimeoutExpired:
        process.kill()
        return process.communicate()[0].strip()


def dns_probe(port: int, query: bytes, timeout: float = 0.5) -> str:
    """One real UDP query. ``ok`` for NOERROR or NXDOMAIN, ``refused`` for REFUSED, ``error`` for another answer, ``timeout`` for none."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        try:
            sock.sendto(query, ("127.0.0.1", port))
            reply = sock.recvfrom(4096)[0]
        except OSError:
            return "timeout"
    if len(reply) < 4:
        return "error"
    return {0: "ok", 3: "ok", 5: "refused"}.get(reply[3] & 0xF, "error")


def admin_probe(port: int, op_id: str, zone: str, timeout: float = 2.0) -> str:
    """One administrative write over HTTP. ``ok`` when the node decided (accepted, rejected or named the leader), ``refused`` when it
    shed the request (429 or 503), ``error`` for another answer, ``timeout`` for none."""
    body = json.dumps({"id": op_id, "op": {"kind": "put_rrset", "zone": zone, "name": "probe", "type": "A", "ttl": 60, "rdata": ["192.0.2.10"]}})
    reply, _ = httpclient.call("127.0.0.1", port, "POST", "/v1/ops", [("Content-Type", "application/json")], body.encode("utf-8"), timeout=timeout)
    if reply is None:
        return "timeout"
    status = reply.status
    if status in (200, 409, 421):
        return "ok"
    return "refused" if status in (429, 503) else "error"
