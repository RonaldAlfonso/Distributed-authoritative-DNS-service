"""EXP-6 and EXP-7 of the test plan (section 8.2): what administration costs and what one node serves. Both run on the processes of the service (``livecluster``), with real sockets and signed requests, and report numbers
without a threshold of pass or fail, as the plan says.

EXP-6. A client sends 1000 writes to the leader over the administrative HTTP endpoint with 1, 4 and 16 in flight. Reported: accepted writes per second and
the latency of a write (p50, p95, p99, max). Written changes are rare, so it is a sanity check.

EXP-7. A load generator, in a process of its own and with the standard library only, sends A queries over UDP to one node for a time at each of a series of
rates, and reads the answers. Reported at each rate: the rate it achieved, the share answered, the p50 and p99 of the time to an answer, the number of
REFUSED and of malformed answers. The point of the table is the rate at which p99 passes 10 ms or the first REFUSED appears. Zero malformed answers is the one
thing that must hold. A REFUSED that sheds load has no question section on purpose, and is counted as REFUSED.
"""
from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from p18.core import ops
from p18.core.node import NodeConfig
from p18.core.codec import A, SOA, TYPE_A
from p18.core.names import parse_name
from p18.core.scenario_metrics import percentiles


ZONE = "example.test."
WORKERS_LIMIT = 64
P99_LIMIT_MS = 10.0


def _name(text):
    return parse_name(text)[0]


def _group(nodes: int, node_options: dict | None = None):
    """A started group of the processes of the service, with its files in a directory of its own. Returns ``(cluster, directory)``; the caller shuts
    the cluster down and removes the directory (``_drop``). The standard library only: no Ray."""
    from .livecluster import ProcessCluster

    directory = tempfile.mkdtemp(prefix="p18-exp-")
    try:
        return ProcessCluster(nodes, cluster="exp", data_dir=directory, node_options=node_options).start(), directory
    except Exception:
        shutil.rmtree(directory, ignore_errors=True)
        raise


def _drop(cluster, directory: str) -> None:
    cluster.shutdown()
    shutil.rmtree(directory, ignore_errors=True)


# --- EXP-6 -------------------------------------------------------------------------------------------------------------


def _write_over_http(client, op_id: str, k: int) -> tuple:
    """One administrative write: a signed request over HTTP, as an administrator's. Returns ``(seconds, accepted, limited)``: ``limited`` is a write
    that the leader refused for its rate (429 ``rate_limited``)."""
    op = {"kind": "put_rrset", "zone": ZONE, "name": "w%d" % k, "type": "A", "ttl": 60, "rdata": ["10.%d.%d.%d" % (k >> 16 & 255, k >> 8 & 255, k & 255)]}
    started = time.monotonic()
    answer, _ = client.submit(op_id, op)
    body = answer.body if answer is not None and isinstance(answer.body, dict) else {}
    accepted = answer is not None and answer.status == 200 and body.get("status") == "accepted"
    limited = answer is not None and answer.status == 429 and body.get("code") == "rate_limited"
    return time.monotonic() - started, accepted, limited


DEFAULT_RATE = "default"  # the limit that the node has when nobody sets it (``NodeConfig.max_write_rate``)


def exp6_once(writes: int, inflight: tuple, nodes: int = 3, write_rate=DEFAULT_RATE) -> list:
    """One run: a fresh group, and ``writes`` writes at each number of requests in flight. Returns a row per number in flight. ``write_rate`` is the limit
    of the leader in operations a second, ``None`` for no limit, or ``DEFAULT_RATE``. All the numbers in flight go to the same group one after the other,
    so the bucket of the limit is not full at the second one."""
    options = {} if write_rate == DEFAULT_RATE else {"max_write_rate": write_rate}
    cluster, directory = _group(nodes, options)
    try:
        leader = cluster.wait_for_leader(40)
        assert leader is not None and cluster.wait_until(cluster.all_fresh, 30), "no stable group"
        zone = _name(ZONE)
        soa = SOA(_name("ns1." + ZONE), _name("hostmaster." + ZONE), 0, 3600, 600, 86400, 60)
        created = cluster.admin(leader, ops.make_create_zone(zone, soa, 300, [_name("ns1." + ZONE)], 300)[0], "zone")
        assert created.status == "accepted", created
        client, rows, counter = cluster.client(leader, timeout=15), [], [0]
        for n in inflight:
            def task(_):
                counter[0] += 1
                return _write_over_http(client, "e6-%d" % counter[0], counter[0])

            began = time.monotonic()
            with ThreadPoolExecutor(max_workers=n) as pool:
                done = list(pool.map(task, range(writes)))
            elapsed = time.monotonic() - began
            ok = [seconds for seconds, accepted, _ in done if accepted]
            rows.append({"inflight": n, "writes": writes, "accepted": len(ok), "limited": sum(1 for _, _, limited in done if limited), "per_second": len(ok) / elapsed,
                         "latency_ms": percentiles([s * 1000 for s in ok])})
        return rows
    finally:
        _drop(cluster, directory)


def exp6(runs: int = 3, writes: int = 1000, inflight=(1, 4, 16), progress=print, write_rate=DEFAULT_RATE) -> dict:
    by = {n: {"accepted": [], "limited": [], "per_second": [], "latency": []} for n in inflight}
    for k in range(runs):
        for row in exp6_once(writes, tuple(inflight), write_rate=write_rate):
            by[row["inflight"]]["accepted"].append(row["accepted"])
            by[row["inflight"]]["limited"].append(row["limited"])
            by[row["inflight"]]["per_second"].append(row["per_second"])
            by[row["inflight"]]["latency"] += [row["latency_ms"]]
        progress("exp6 run %d/%d" % (k + 1, runs))
    rows = []
    for n, got in by.items():
        rows.append({"inflight": n, "writes": writes, "runs": runs, "accepted": got["accepted"], "limited": got["limited"], "per_second": percentiles(got["per_second"], (50, 100)),
                     "latency_ms_p50_of_runs": percentiles([l[50] for l in got["latency"] if l], (50, 100)), "latency_ms_p99_of_runs": percentiles([l[99] for l in got["latency"] if l], (50, 100)),
                     "pass": all(a + l == writes for a, l in zip(got["accepted"], got["limited"]))})
    return {"experiment": "EXP-6", "question": "What does administration cost?", "level": 3, "write_rate": NodeConfig.max_write_rate if write_rate == DEFAULT_RATE else write_rate, "rows": rows}


# --- EXP-7 -------------------------------------------------------------------------------------------------------------


LOADGEN = r"""
import json, socket, sys, threading, time
from p18.core.codec import CLASS_IN, Header, Message, Question, decode_message, encode_message
from p18.core.names import parse_name
port, rate, seconds, name = int(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3]), sys.argv[4]
wire, _ = encode_message(Message(Header(id=0, rd=True), (Question(parse_name(name)[0], 1, CLASS_IN),)))
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.settimeout(0.2)
sent_at, latencies, counts = {}, [], {"sent": 0, "received": 0, "refused": 0, "malformed": 0, "servfail": 0}
lock, stop = threading.Lock(), threading.Event()
def receive():
    while not stop.is_set():
        try:
            data = sock.recv(4096)
        except OSError:
            continue
        now = time.monotonic()
        message, error = decode_message(data)
        with lock:
            # A REFUSED that sheds load is header only by design (R3.12: the node has no room to read the question), so it is not malformed.
            shed = message is not None and message.header.rcode == 5 and not message.questions
            if error is not None or message is None or not message.header.qr or (len(message.questions) != 1 and not shed):
                counts["malformed"] += 1
                continue
            started = sent_at.pop(message.header.id, None)
            counts["received"] += 1
            if message.header.rcode == 5: counts["refused"] += 1
            elif message.header.rcode == 2: counts["servfail"] += 1
            if started is not None: latencies.append((now - started) * 1000.0)
receiver = threading.Thread(target=receive, daemon=True); receiver.start()
start = time.monotonic(); end = start + seconds; n = 0
while True:
    now = time.monotonic()
    if now >= end: break
    due = int((now - start) * rate)
    while n < due and n < 2000000:
        ident = n & 0xFFFF
        packet = bytes([ident >> 8, ident & 255]) + wire[2:]
        with lock: sent_at[ident] = time.monotonic()
        try: sock.sendto(packet, ("127.0.0.1", port))
        except OSError: pass
        n += 1
        counts["sent"] += 1
        if n % 64 == 0: break
    time.sleep(0.0005 if n >= due else 0)
time.sleep(0.5); stop.set()
latencies.sort()
def pct(p): return latencies[min(len(latencies) - 1, max(0, -(-p * len(latencies) // 100) - 1))] if latencies else None
counts.update({"seconds": seconds, "achieved_rate": counts["sent"] / seconds, "p50_ms": pct(50), "p99_ms": pct(99), "max_ms": latencies[-1] if latencies else None})
print(json.dumps(counts))
"""


def rate_probe(port: int, rate: int, seconds: float, name: str = "www." + ZONE) -> dict:
    """Send A queries over UDP to a node at ``rate`` per second for ``seconds`` and read the answers. Returns the counts and the p50, p99 and max in ms."""
    done = subprocess.run([sys.executable, "-c", LOADGEN, str(port), str(rate), str(seconds), name], capture_output=True, text=True, timeout=seconds + 30)
    if done.returncode != 0:
        raise RuntimeError("the load generator failed: %s" % done.stderr.strip()[-300:])
    return json.loads(done.stdout.strip().splitlines()[-1])


def exp7(rates=(500, 1000, 2000, 4000, 8000, 16000), seconds: int = 10, runs: int = 1, progress=print) -> dict:
    rows = []
    for k in range(runs):
        cluster, directory = _group(1)
        try:
            leader = cluster.wait_for_leader(40)
            assert leader is not None and cluster.wait_until(cluster.all_fresh, 30), "no node"
            zone = _name(ZONE)
            soa = SOA(_name("ns1." + ZONE), _name("hostmaster." + ZONE), 0, 3600, 600, 86400, 60)
            assert cluster.admin(leader, ops.make_create_zone(zone, soa, 300, [_name("ns1." + ZONE)], 300)[0], "zone").status == "accepted"
            put = ops.make_put_rrset(zone, ops.make_put(_name("www." + ZONE), TYPE_A, 60, [A(bytes([192, 0, 2, 1]))])[0])[0]
            assert cluster.admin(leader, put, "www").status == "accepted"
            for rate in rates:
                got = rate_probe(cluster.dns_port(leader), rate, seconds)
                got.update({"rate": rate, "run": k + 1})
                rows.append(got)
                progress("exp7 run %d rate %d: achieved %.0f, answered %.1f%%, p99 %s ms" % (k + 1, rate, got["achieved_rate"], 100.0 * got["received"] / max(1, got["sent"]), got["p99_ms"]))
        finally:
            _drop(cluster, directory)
    return {"experiment": "EXP-7", "question": "What does one node serve?", "level": 3, "seconds": seconds, "rows": [{**r, "pass": r["malformed"] == 0} for r in rows]}


def markdown_rows(result: dict) -> list:
    """The lines of the table of EXP-6 or EXP-7 for the results file."""
    if result["experiment"] == "EXP-6":
        lines = ["| In flight | Writes | Runs | Accepted in each run | Refused by the limit of the leader | Writes per second (median / best of the runs) | Latency of a write, p50 of the runs (median / max, ms) | Latency p99 of the runs (median / max, ms) |", "|---|---|---|---|---|---|---|---|"]
        for r in result["rows"]:
            lines.append("| %d | %d | %d | %s | %s | %.0f / %.0f | %.1f / %.1f | %.1f / %.1f |" % (r["inflight"], r["writes"], r["runs"], ", ".join(str(a) for a in r["accepted"]), ", ".join(str(l) for l in r.get("limited", [0] * len(r["accepted"]))), r["per_second"][50], r["per_second"][100],
                                                                                         r["latency_ms_p50_of_runs"][50], r["latency_ms_p50_of_runs"][100], r["latency_ms_p99_of_runs"][50], r["latency_ms_p99_of_runs"][100]))
        return lines
    lines = ["| Rate asked | Achieved | Answered | REFUSED | SERVFAIL | Malformed | p50 (ms) | p99 (ms) | Max (ms) |", "|---|---|---|---|---|---|---|---|---|"]
    for r in result["rows"]:
        lines.append("| %d /s | %.0f /s | %.1f%% | %d | %d | %d | %s | %s | %s |" % (r["rate"], r["achieved_rate"], 100.0 * r["received"] / max(1, r["sent"]), r["refused"], r["servfail"], r["malformed"],
                                                                                 *("%.2f" % r[k] if r[k] is not None else "-" for k in ("p50_ms", "p99_ms", "max_ms"))))
    return lines
