"""Metrics and the status view of a node, and what can be computed from the event files of a run (A6; R7.1, R10.1 to R10.3).

``collect(runtime)`` is the document of ``GET /v1/metrics``: one JSON object that joins what the core reports in its status (role, term,
indexes, the state of each zone, the lag of each follower, the time of the recovery) with what the runtime and the front end count
(queries by RCODE and the share answered with authority, the queues, the drops, the fsyncs). ``shape`` makes the document from those
two and is pure.

The fields:

    schema, node, time_ms        the version of this document, the node, and its wall clock
    role, term, leader, regime   the state of the node (DS-02); ``starting`` is true until it has been fresh once
    commit_index, last_index, last_applied, log_base, last_snapshot   where the log and the state are
    recovery_ms                  from starting to the first time the node was fresh; null until then
    replication                  on the leader, for each follower, ``match_index`` and ``lag_entries`` (the leader's last index minus it)
    zones                        for each zone, the state of DS-02 4.5: state, reason, since_ms, since_wall_ms, lag_entries, lease_left_ms, version
    queries                      answered, by_rcode (name to count), aa (answered with the AA flag), aa_share, udp, tcp, shed
    operations                   administrative operations applied on this node, by outcome code, and the requests it answered, by status
    runtime                      queues now and their bounds, frames dropped, send errors, the most frames that ever waited
    disk                         flushes and replaces with their time, when the node's files are metered

Counts are since the process started (a restarted node starts again at zero; ``boot_ms`` tells which process).

``propagation`` and ``trace`` read the event files of the nodes of a run (the ``op`` events of ``NodeCore``, written by ``JsonlSink``):
the delay from the leader appending an operation to each node applying it, and the life of one operation across the nodes by its ID.
All the times are wall clocks, so across machines they carry the skew of the clocks; on one machine they are exact to the millisecond.

    python -m p18.adapters.observability events-*.jsonl              # the propagation delay by node
    python -m p18.adapters.observability --op w1 events-*.jsonl      # the life of the operation w1
"""
from __future__ import annotations

import argparse
import json
import sys

from p18.core.scenario_metrics import percentiles

SCHEMA = 1
RCODE_NAMES = {0: "NOERROR", 1: "FORMERR", 2: "SERVFAIL", 3: "NXDOMAIN", 4: "NOTIMP", 5: "REFUSED"}


def shape(status: dict, stats: dict, wall_ms: int) -> dict:
    """The metrics document from the status of the core and the stats of the runtime. Pure."""
    dns = stats.get("dns", {})
    by_rcode = {RCODE_NAMES.get(code, "RCODE%d" % code): n for code, n in sorted(dns.get("rcodes", {}).items())}
    answered = sum(dns.get("rcodes", {}).values())
    aa = dns.get("aa_answers", 0)
    counters = status.get("counters", {})
    applied_by_code = {name.split("code=", 1)[1]: n for name, n in counters.items() if name.startswith("operation,code=")}
    replied_by_status = {}
    for name, n in counters.items():
        if name.startswith("admin_reply,"):
            fields = dict(part.split("=", 1) for part in name.split(",")[1:])
            replied_by_status[fields.get("status")] = replied_by_status.get(fields.get("status"), 0) + n
    queues = stats.get("queues", {})
    out = {
        "schema": SCHEMA,
        "node": status["node"],
        "time_ms": wall_ms,
        "boot_ms": stats.get("boot_ms"),
        "role": status["role"],
        "term": status["term"],
        "leader": status["leader"],
        "regime": status["regime"],
        "starting": status["starting"],
        "commit_index": status["commit_index"],
        "last_index": status["last_index"],
        "last_applied": status["last_applied"],
        "log_base": status.get("base", 0),
        "last_snapshot": status.get("last_snapshot", 0),
        "recovery_ms": status.get("recovery_ms"),
        "replication": status.get("replication", {}),
        "zones": status.get("zone_states", {}),
        "queries": {
            "answered": answered,
            "by_rcode": by_rcode,
            "aa": aa,
            "aa_share": round(aa / answered, 4) if answered else None,
            "udp": dns.get("udp_received", 0),
            "tcp": dns.get("tcp_queries", 0),
            "shed": dns.get("udp_queue_full", 0) + dns.get("tcp_rejected", 0) + dns.get("tcp_refused_per_address", 0),
        },
        "operations": {"applied_by_code": applied_by_code, "answered_by_status": replied_by_status},
        "runtime": {
            "queues": queues,
            "inbox_dropped": stats.get("inbox_dropped", 0),
            "inbox_high_water": stats.get("inbox_high_water", 0),
            "outbound_dropped": stats.get("outbound_dropped", 0),
            "send_errors": stats.get("send_errors", 0),
            "admin_rate_limited": stats.get("admin_rate_limited", 0),
        },
    }
    if "disk" in stats:
        out["disk"] = stats["disk"]
    return out


def collect(runtime, wall_ms=None) -> dict | None:
    """The metrics document of a running node, or None if the node did not answer its status in time."""
    from .noanswer import NoAnswer

    try:
        status = runtime.read("status")
    except NoAnswer:
        return None
    import time

    now = int(time.time() * 1000) if wall_ms is None else wall_ms
    stats = runtime.stats()
    if status.get("stopped") is not None:  # the node has stopped: no core to read, but what the process still knows says why
        return {"schema": SCHEMA, "node": status["node"], "time_ms": now, "boot_ms": stats.get("boot_ms"), "role": None, "regime": status["regime"],
                "stopped": status["stopped"], "dns": stats.get("dns", {}), "queues": stats.get("queues", {}), "admin_http": stats.get("admin_http", {})}
    return shape(status, stats, now)


# --- from the event files of a run ---------------------------------------------------------------------------------------


def read_events(path: str) -> list:
    """The records of one event file (JSON lines). A line that is not JSON is skipped: a node that was killed may leave half a line."""
    out = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if isinstance(record, dict):
                out.append(record)
    return out


def _ops(records):
    return [r for r in records if r.get("event") == "op" and isinstance(r.get("op_id"), str) and isinstance(r.get("t"), (int, float))]


def trace(records, op_id: str) -> list:
    """Every ``op`` record of one operation, from all the nodes, in time order: where it was taken, appended, applied and answered."""
    return sorted((r for r in _ops(records) if r["op_id"] == op_id), key=lambda r: (r["t"], r["node"], r["stage"]))


def propagation(records) -> dict:
    """The delay in ms from the leader appending an accepted operation to each node applying it, for every operation in ``records``
    (the event records of all the nodes together). Returns ``{"operations": n, "by_node": {node: {"count", "p50", "p95", "p99", "max"}}}``.
    An operation applied again after a restart counts once, by its first application; an operation appended twice (the first leader lost
    it) counts from the append that came last before the application; an operation with no ``appended`` record (taken by another
    leader, or its file missing) is skipped."""
    appended, applied = {}, {}
    for r in _ops(records):
        if r["stage"] == "appended":
            appended.setdefault(r["op_id"], []).append(r["t"])
        elif r["stage"] == "applied" and r.get("accepted"):
            applied.setdefault((r["op_id"], r["node"]), r["t"])
    delays: dict = {}
    for (op_id, node), t in applied.items():
        if op_id in appended:
            # An operation lost with a leader and sent again is appended twice and applied once: it counts from the append that came last
            # before the application, the one of the entry that committed.
            before = [a for a in appended[op_id] if a <= t]
            delays.setdefault(node, []).append(max(0.0, t - (max(before) if before else min(appended[op_id]))))
    by_node = {}
    for node, values in sorted(delays.items()):
        got = percentiles(values, (50, 95, 99, 100))
        by_node[node] = {"count": len(values), "p50": got[50], "p95": got[95], "p99": got[99], "max": got[100]}
    return {"operations": len(appended), "by_node": by_node}


def main(argv=None, out=None) -> int:
    parser = argparse.ArgumentParser(description="Read the event files of a run: the propagation delay by node, or the life of one operation.")
    parser.add_argument("files", nargs="+", help="events-<node>.jsonl of each node")
    parser.add_argument("--op", help="print the life of this operation ID instead")
    args = parser.parse_args(argv)
    out = out or sys.stdout
    records = []
    for path in args.files:
        try:
            records += read_events(path)
        except OSError as failure:
            print("cannot read %s: %s" % (path, failure), file=sys.stderr)
            return 2
    if args.op:
        found = trace(records, args.op)
        for r in found:
            print(json.dumps(r, sort_keys=True), file=out)
        return 0 if found else 1
    print(json.dumps(propagation(records), indent=1, sort_keys=True), file=out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
