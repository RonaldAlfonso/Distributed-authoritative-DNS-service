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
        "answers_by_node": {node: dict(counts) for node, counts in sorted(answers.items())},
        "answers_total": dict(total),
        "aa_share_by_regime": {regime: round(aa / n, 4) for regime, (n, aa) in sorted(aa_by_regime.items())},
        "leaders_seen": leaders,
        "ms_without_a_fresh_leader": round(no_leader_ms),
        "max_commit_minus_applied_by_node": dict(sorted(lag.items())),
        "recoveries": recoveries,
        "requests_by_final_status": dict(requests),
    }
