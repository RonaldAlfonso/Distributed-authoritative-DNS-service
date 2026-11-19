"""What a scenario run is judged on: the invariants INV-1 to INV-8 and the checks of the scenario
(docs/testing/test-plan.md sections 5 and 6).

``judge(run, report)`` reads what the runner recorded (``scenario_sim._Run``) and fills the ``Report``. It does not change the run.

Invariants hold for every run. A violation names the invariant, the time and the node, so the reader can go to the place.
Some invariants are read from the simulator's own checks (it watches every applied entry and every election); the others are
computed here from what a client could see: its replies, the DNS answers, and the node status sampled every 100 ms.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from p18.core import raft
from p18.core.codec import A, TXT, TYPE_A, TYPE_TXT
from p18.core.resolver import TYPE_ANY
from p18.core.state import command_from_bytes

RCODES = {"NOERROR": 0, "FORMERR": 1, "SERVFAIL": 2, "NXDOMAIN": 3, "NOTIMP": 4, "REFUSED": 5}
EDE_NOT_READY, EDE_INVALID_DATA, EDE_NOT_AUTHORITATIVE = 14, 24, 20
SERIAL_MOD = 1 << 32
SLACK_MS = 500
MAX_REPORTED = 5

# The prefixes of the simulator's own violation messages, by the invariant they break.
SIM_PREFIXES = {
    "INV-1": ("honest answers", "durability", "recovery"),
    "INV-2": ("exactly once",),
    "INV-3": ("state machine safety", "log matching", "committed entry", "after healing", "no stop"),
    "INV-6": ("lease",),
    "INV-7": ("election safety", "leader completeness"),
}


@dataclass
class CheckResult:
    check: str
    ok: bool
    detail: str = ""


@dataclass
class Report:
    name: str
    results: list = field(default_factory=list)
    violations: list = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return all(r.ok for r in self.results) and not self.violations

    def failures(self) -> list:
        return [r for r in self.results if not r.ok]

    def __str__(self) -> str:
        lines = ["%s: %s" % (self.name, "PASS" if self.passed else "FAIL")]
        lines += ["  %s %s %s" % ("ok  " if r.ok else "FAIL", r.check, r.detail) for r in self.results]
        lines += ["  VIOLATION %s" % v for v in self.violations]
        return "\n".join(lines)


def judge(run, report) -> None:
    """Evaluate the invariants and then the checks of the scenario."""
    found = invariants(run)
    report.violations = [text for ids in found.values() for text in ids]
    for check in run.sc.expect:
        report.results.append(evaluate(run, check, found))


# --- invariants ------------------------------------------------------------------------------------------------------


def invariants(run) -> dict:
    """``{"INV-n": [violation, ...]}`` for the invariants that were broken."""
    sim = run.sim
    sim.check_logs()
    found: dict = {}

    def add(inv, text):
        bucket = found.setdefault(inv, [])
        if len(bucket) < MAX_REPORTED:
            bucket.append("%s %s" % (inv, text))

    for text in sim.violations:
        body = text.split(": ", 1)[-1] if ": " in text else text
        owner = next((inv for inv, prefixes in SIM_PREFIXES.items() if any(body.startswith(p) or (" stopped:" in body and p == "no stop") for p in prefixes)), "INV-3")
        add(owner, text)
    _inv1_accepted_is_committed(run, add)
    _inv4_no_partial_change(run, add)
    _inv5_regime_table(run, add)
    _inv6_serial_freshness(run, add)
    _inv8_serial_monotonic(run, add)
    return found


def _replies(run, op_id):
    """Every reply to every attempt of one operation ID, oldest first: ``(time, node, outcome)``."""
    out = []
    for attempt in run.attempts:
        if attempt["id"] == op_id and attempt["req"] is not None:
            out += run.sim.replies.get(attempt["req"], [])
    return sorted(out, key=lambda r: r[0])


def _inv1_accepted_is_committed(run, add) -> None:
    """An accepted operation sits at a committed index of the log, under its own ID, and every node that applied that index agrees."""
    sim = run.sim
    for op_id in sorted({a["id"] for a in run.attempts}):
        for when, node, outcome in _replies(run, op_id):
            if outcome.status != "accepted" or outcome.index is None:
                continue
            entry = sim.committed.get(outcome.index)
            if entry is None:
                add("INV-1", "t=%.0f: %s was accepted at index %d, which is not committed" % (when - run.t0, op_id, outcome.index))
                continue
            command = command_from_bytes(entry.command)
            if command.op_id != op_id:
                add("INV-1", "t=%.0f: %s was accepted at index %d, where the entry is %s" % (when - run.t0, op_id, outcome.index, command.op_id))


def _answer_values(answers, rtype):
    return [r.rdata for r in answers if r.rtype == rtype]


def _inv4_no_partial_change(run, add) -> None:
    """The pair name holds an A and a TXT that always change together in one batch (DNS-41): an answer has both or neither,
    and they carry the same counter."""
    for q in run.queries:
        if q["qtype"] != TYPE_ANY or not q["name"].startswith("pair.") or q["rcode"] != 0:
            continue
        a, txt = _answer_values(q["answers"], TYPE_A), _answer_values(q["answers"], TYPE_TXT)
        if bool(a) != bool(txt):
            add("INV-4", "t=%.0f %s answered a part of a change: A %s, TXT %s" % (q["t"], q["node"], bool(a), bool(txt)))
        elif a and txt:
            counter_a = (a[0].address[2] * 250 + a[0].address[3]) if isinstance(a[0], A) else None
            counter_t = int(txt[0].strings[0]) if isinstance(txt[0], TXT) else None
            if counter_a != counter_t:
                add("INV-4", "t=%.0f %s answered A for change %s and TXT for change %s" % (q["t"], q["node"], counter_a, counter_t))


def _inv5_regime_table(run, add) -> None:
    """Every answer matches the table of DS-02 section 6 for the regime the node was in when it answered."""
    for q in run.queries:
        regime, rcode, aa, ede = q["regime"], q["rcode"], q["aa"], q["ede"]
        where = "t=%.0f %s %s %s in regime %s" % (q["t"], q["node"], q["name"], q["qtype"], regime)
        if regime in ("fresh", "stale"):
            if rcode in (0, 3):
                ok = aa
            elif rcode == 5:
                ok = not aa and ede in (EDE_NOT_AUTHORITATIVE, None)
            elif rcode == 2:  # only a zone found divergent may fail on a node that proves its data
                ok = q.get("divergent") and not aa and ede == EDE_INVALID_DATA
            else:
                ok = False
        elif regime == "expired":
            ok = not aa and ((rcode == 2 and ede == EDE_INVALID_DATA) or (rcode == 5 and ede in (EDE_NOT_AUTHORITATIVE, None)))
        else:  # starting
            ok = not aa and rcode == 2 and ede == EDE_NOT_READY
        if not ok:
            add("INV-5", "%s answered rcode=%s aa=%s ede=%s" % (where, rcode, aa, ede))


def _version_at(run, index, zone_text):
    """The version of a zone after log index ``index``, from the first node that applied it. None if the zone did not exist."""
    applied = run.sim.applied_state
    while index > 0 and index not in applied:
        index -= 1
    if index == 0:
        return None
    for zone, version, _ in applied[index][1]:
        if zone == zone_text or (hasattr(zone, "to_text") and zone.to_text() == zone_text):
            return version
    return None


def _inv6_serial_freshness(run, add) -> None:
    """A node that is Fresh answers with a serial at least as new as the newest one committed more than 500 ms earlier;
    a Stale node, more than W + 500 ms earlier."""
    sim, window = run.sim, run.config.stale_window_ms
    for q in run.queries:
        if q["serial"] is None or q["regime"] not in ("fresh", "stale"):
            continue
        slack = SLACK_MS if q["regime"] == "fresh" else window + SLACK_MS
        index = sim._committed_before(run.t0 + q["t"] - slack)
        needed = _version_at(run, index, run.load_zone.to_text())
        if needed is not None and q["serial"] < needed % SERIAL_MOD:
            add("INV-6", "t=%.0f %s answered serial %d in regime %s, but %d was committed more than %d ms earlier"
                % (q["t"], q["node"], q["serial"], q["regime"], needed, slack))


def _inv8_serial_monotonic(run, add) -> None:
    last: dict = {}
    for q in sorted(run.queries, key=lambda q: q["t"]):
        if q["serial"] is None:
            continue
        before = last.get(q["node"])
        if before is not None and q["serial"] < before[0]:
            add("INV-8", "t=%.0f %s answered serial %d after %d at t=%.0f" % (q["t"], q["node"], q["serial"], before[0], before[1]))
        last[q["node"]] = (q["serial"], q["t"])


# --- the checks of the scenario --------------------------------------------------------------------------------------

def _node(run, ref):
    return run.node(ref)


def _fault_time(run, which):
    """The time a reference such as ``heal`` points at: the first fault of that kind."""
    if isinstance(which, int):
        return which
    if which == "end":
        return run.sc.end
    for fault in run.faults_log:
        if fault["do"] == which:
            return fault["t"]
    return None


def _start_of(run, check):
    """Where a timed check starts counting: its ``after``, or else the first injected fault (time 0 if the run had none)."""
    if "after" in check:
        return _fault_time(run, check["after"])
    injected = [f["t"] for f in run.faults_log if f["do"] not in ("create_zone", "write")]
    return min(injected) if injected else 0


def evaluate(run, check, found) -> CheckResult:
    kind = check["check"]
    name = kind
    try:
        ok, detail = _CHECKS[kind](run, check, found)
    except Exception as failure:  # a check that cannot be evaluated is a failure with a reason, not a crash of the run
        ok, detail = False, "could not evaluate: %s: %s" % (type(failure).__name__, failure)
    shown = {k: v for k, v in check.items() if k != "check"}
    return CheckResult("%s %s" % (name, shown) if shown else name, ok, detail)


def _check_invariants(run, check, found):
    ids = check.get("ids") or sorted({"INV-%d" % i for i in range(1, 9)})
    broken = [text for inv in ids for text in found.get(inv, [])]
    return not broken, "; ".join(broken[:3])


def _check_regime(run, check, found):
    node = _node(run, check["node"])
    low, high = check["between"]
    rows = [(r["t"], r["nodes"][node]["regime"]) for r in run.samples if low <= r["t"] <= high]
    if not rows:
        return False, "no sample of %s between %d and %d" % (node, low, high)
    want, negate = (check["is"], False) if "is" in check else (check["not"], True)
    bad = [(t, regime) for t, regime in rows if (regime == want) == negate]
    return not bad, "" if not bad else "at t=%.0f %s was %s" % (bad[0][0], node, bad[0][1])


def _check_leader_elected(run, check, found):
    start = _start_of(run, check)
    if start is None:
        return False, "the fault %r the check points at did not run" % check["after"]
    among = [_node(run, n) for n in check["among"]] if "among" in check else list(run.sim.ids)
    for row in run.samples:
        if start <= row["t"] <= start + check["within_ms"]:
            if any(row["nodes"][n].get("role") == raft.LEADER and row["nodes"][n]["regime"] == "fresh" for n in among):
                return True, "after %.0f ms" % (row["t"] - start)
    return False, "no fresh leader among %s within %d ms of t=%.0f" % (among, check["within_ms"], start)


def _check_stepped_down(run, check, found):
    start = _start_of(run, check)
    if start is None:
        return False, "the fault %r the check points at did not run" % check["after"]
    node = _node(run, check["node"])
    for row in run.samples:
        if start <= row["t"] <= start + check["within_ms"] and row["nodes"][node].get("role") != raft.LEADER:
            return True, "after %.0f ms" % (row["t"] - start)
    return False, "%s was still a leader %d ms after t=%.0f" % (node, check["within_ms"], start)


def _check_answers(run, check, found):
    node, low, high = _node(run, check["node"]), check["from"], check["to"]
    chosen = [q for q in run.queries if q["node"] == node and low <= q["t"] <= high and ("name" not in check or q["name"] == check["name"]) and ("qtype" not in check or q["qtype"] == check["qtype"])]
    if len(chosen) < check.get("min", 1):
        return False, "%d answers from %s between %d and %d, need %d" % (len(chosen), node, low, high, check.get("min", 1))
    want = {}
    if "rcode" in check:
        want["rcode"] = RCODES[check["rcode"]] if isinstance(check["rcode"], str) else check["rcode"]
    for key in ("aa", "ede", "regime"):
        if key in check:
            want[key] = check[key]
    for q in chosen:
        for key, value in want.items():
            if q[key] != value:
                return False, "at t=%.0f %s answered %s=%r, expected %r" % (q["t"], node, key, q[key], value)
    return True, "%d answers" % len(chosen)


def _check_converged(run, check, found):
    start = _start_of(run, check)
    if start is None:
        return False, "the fault %r the check points at did not run" % check["after"]
    for row in run.samples:
        if not start <= row["t"] <= start + check["within_ms"]:
            continue
        nodes = row["nodes"].values()
        if all(n["regime"] == "fresh" for n in nodes) and len({n["digests"] for n in nodes}) == 1 and len(row["leaders"]) == 1:
            return True, "after %.0f ms" % (row["t"] - start)
    return False, "the group was not whole within %d ms of t=%.0f" % (check["within_ms"], start)


def _check_outcome(run, check, found):
    replies = _replies(run, check["id"])
    if "between" in check:
        low, high = check["between"]
        replies = [r for r in replies if low <= r[0] - run.t0 <= high]
    if not replies:
        return False, "no reply to %s%s" % (check["id"], " in the window" if "between" in check else "")
    outcome = replies[-1][2]  # the last reply, of the window if there is one
    for key in ("status", "code", "duplicate"):
        if key in check and getattr(outcome, key) != check[key]:
            return False, "%s was answered %s=%r, expected %r" % (check["id"], key, getattr(outcome, key), check[key])
    return True, "%s/%s" % (outcome.status, outcome.code)


def _check_accepted_at_least(run, check, found):
    accepted = {a["id"] for a in run.attempts if any(o.status == "accepted" for _, _, o in _replies(run, a["id"]))}
    return len(accepted) >= check["count"], "%d accepted" % len(accepted)


_CHECKS = {
    "invariants": _check_invariants,
    "regime": _check_regime,
    "leader_elected": _check_leader_elected,
    "stepped_down": _check_stepped_down,
    "answers": _check_answers,
    "converged": _check_converged,
    "outcome": _check_outcome,
    "accepted_at_least": _check_accepted_at_least,
}
