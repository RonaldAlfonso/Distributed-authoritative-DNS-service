"""Numbers read from the history of a run (docs/testing/test-plan.md section 8.1): the same code for the simulator and for Ray.

Everything is computed from what ``scenario_judge.History`` holds, so the figures are those an outside observer could take. Times
are milliseconds from the stable start, and a time taken from the samples has the resolution of the sampling period.
"""
from __future__ import annotations

import collections

from . import raft

AUTHORITATIVE, STALE, SERVFAIL, REFUSED, OTHER = "authoritative", "stale", "servfail", "refused", "other"


def answer_class(q: dict) -> str:
    if q["rcode"] in (0, 3) and q["aa"]:
        return STALE if q["regime"] == "stale" else AUTHORITATIVE
    return {2: SERVFAIL, 5: REFUSED}.get(q["rcode"], OTHER)


def metrics(h) -> dict:
    answers: dict = {}
    for q in h.queries:
        by_class = answers.setdefault(q["node"], collections.Counter())
        by_class[answer_class(q)] += 1
    total = collections.Counter(c for counts in answers.values() for c in counts.elements())

    aa_by_regime: dict = {}
    for q in h.queries:
        seen = aa_by_regime.setdefault(q["regime"], [0, 0])
        seen[0] += 1
        seen[1] += 1 if q["aa"] else 0

    leaders: list = []  # (term, node, first time seen)
    known: set = set()
    no_leader_ms = 0.0
    period = (h.samples[1]["t"] - h.samples[0]["t"]) if len(h.samples) > 1 else 0.0
    lag: dict = {}
    for row in h.samples:
        fresh_leader = False
        for node, n in row["nodes"].items():
            if n.get("role") == raft.LEADER and n.get("term") is not None and (n["term"], node) not in known:
                known.add((n["term"], node))
                leaders.append({"term": n["term"], "node": node, "t": row["t"]})
            if n.get("role") == raft.LEADER and n["regime"] == "fresh":
                fresh_leader = True
            if n.get("commit") is not None:
                lag[node] = max(lag.get(node, 0), n["commit"] - n["applied"])
        if not fresh_leader:
            no_leader_ms += period

    recoveries = []
    for fault in h.faults:
        if fault["do"] == "restart":
            node = h.node(fault["node"])
            back = next((r["t"] for r in h.samples if r["t"] >= fault["t"] and r["nodes"][node]["regime"] == "fresh"), None)
            recoveries.append({"node": node, "restart_at": fault["t"], "fresh_after_ms": None if back is None else back - fault["t"]})

    requests = collections.Counter()
    for replies in h.writes.values():
        finals = [o for _, _, o in replies if o.status in ("accepted", "rejected")]
        requests[finals[-1].status if finals else ("unanswered" if not replies else replies[-1][2].status)] += 1

    return {
        **({"runtime_by_node": {node: h.runtime[node] for node in sorted(h.runtime)}} if getattr(h, "runtime", None) else {}),
        "answers_by_node": {node: dict(counts) for node, counts in sorted(answers.items())},
        "answers_total": dict(total),
        "aa_share_by_regime": {regime: round(aa / n, 4) for regime, (n, aa) in sorted(aa_by_regime.items())},
        "leaders_seen": leaders,
        "ms_without_a_fresh_leader": round(no_leader_ms),
        "max_commit_minus_applied_by_node": dict(sorted(lag.items())),
        "recoveries": recoveries,
        "requests_by_final_status": dict(requests),
    }


# --- the measures of the experiments (TS-01 section 8.2) --------------------------------------------------------------


def percentiles(values, points=(50, 95, 99, 100)) -> dict:
    """Nearest-rank percentiles of a list of numbers: ``{50: ..., 95: ..., 99: ..., 100: ...}``. Empty list: ``{}``."""
    ordered = sorted(values)
    if not ordered:
        return {}
    return {p: ordered[min(len(ordered) - 1, max(0, -(-p * len(ordered) // 100) - 1))] for p in points}


END_MARGIN_MS = 1000


def visible_delays(h, margin_ms: float = END_MARGIN_MS) -> list:
    """For each accepted change and each node, the time from the Accepted reply until the node first answered an SOA with a serial at
    least the version of the change (0 if it already had). ``None`` when the node never did in the run. A list of
    ``{"id", "node", "delay_ms"}``. The resolution is the period of the SOA queries. A change accepted in the last ``margin_ms`` of the run is
    left out: the run ends before the nodes have been asked about it, which says nothing about how long they took."""
    from .scenario_judge import SERIAL_MOD

    soa = {}
    for q in h.queries:
        if q["serial"] is not None and q["regime"] in ("fresh", "stale"):
            soa.setdefault(q["node"], []).append((q["t"], q["serial"]))
    out = []
    for op_id, replies in sorted(h.writes.items()):
        accepted = next(((t, o) for t, _, o in replies if o.status == "accepted" and o.version is not None and not o.duplicate), None)
        if accepted is None or accepted[0] > h.end - margin_ms:
            continue
        when, version = accepted[0], accepted[1].version % SERIAL_MOD
        for node in h.nodes:
            seen = next((t for t, serial in soa.get(node, ()) if serial >= version and t >= when), None)
            had = any(serial >= version and t < when for t, serial in soa.get(node, ()))
            out.append({"id": op_id, "node": node, "delay_ms": 0.0 if had else (None if seen is None else seen - when)})
    return out


def leaderless_ms(h, fault: str = "kill"):
    """Time from the first ``fault`` of the run until a Fresh leader exists among the nodes that were not its target. ``None`` if there was no such
    fault or the group never had one again."""
    first = next((f for f in h.faults if f["do"] == fault), None)
    if first is None:
        return None
    victim = h.node(first["node"])
    for row in h.samples:
        if row["t"] >= first["t"] and any(n != victim and v.get("role") == raft.LEADER and v["regime"] == "fresh" for n, v in row["nodes"].items()):
            return row["t"] - first["t"]
    return None


def leaderless_gaps(h) -> list:
    """For every ``kill`` of the run: the time until a Fresh leader exists among the nodes other than its target, or None if it never did before the end.
    A kill that did not happen (``skipped``) is not counted."""
    gaps = []
    for fault in h.faults:
        if fault["do"] != "kill" or fault.get("skipped"):
            continue
        victim = h.node(fault["node"])
        gap = next((row["t"] - fault["t"] for row in h.samples if row["t"] >= fault["t"]
                    and any(n != victim and v.get("role") == raft.LEADER and v["regime"] == "fresh" for n, v in row["nodes"].items())), None)
        gaps.append(gap)
    return gaps


def stale_ages(h) -> list:
    """For each Stale answer with a serial: how long the data had been out of date, which is the time since the version after the one served
    was committed (0 if the served version is the newest). "Committed" is read from the samples, so it is never later than it was."""
    commit_time: dict = {}  # version -> first sample time at which the highest commit index seen reached it
    versions = set()
    high = 0
    for row in h.samples:
        for n in row["nodes"].values():
            if n.get("commit") is not None:
                high = max(high, n["commit"])
            for zone, version, _ in n.get("digests") or ():
                if zone == h.zone:
                    versions.add(version)
        for v in versions:
            if v <= high and v not in commit_time:
                commit_time[v] = row["t"]
    ordered = sorted(commit_time)
    ages = []
    for q in h.queries:
        if q["regime"] != "stale" or q["serial"] is None:
            continue
        newer = next((v for v in ordered if v > q["serial"] and commit_time[v] <= q["t"]), None)
        ages.append(0.0 if newer is None else q["t"] - commit_time[newer])
    return ages
