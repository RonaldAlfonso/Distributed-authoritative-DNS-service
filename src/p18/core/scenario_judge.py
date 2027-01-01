"""What a scenario run is judged on: the invariants INV-1 to INV-8 and the checks of the scenario
(docs/testing/test-plan.md sections 5 and 6).

The judge reads a ``History``: what a client and an observer could see during a run, and nothing else. The simulator (level 2)
and Ray (level 3) both record one, so the same judge serves both. It has no access to a node's memory, to the simulator's record
of what was committed, or to the logs; at level 3 those do not exist.

A ``History`` holds:

- ``queries``: every DNS answer, as a dict with the time ``t`` (ms from the stable start), the ``node``, the question
  (``name``, ``qtype``), the ``regime`` the node reported when it answered, ``rcode``, ``aa``, ``ede``, the ``answers`` (resource
  records), the ``serial`` of an SOA answer and ``divergent`` (the node had marked that zone divergent);
- ``samples``: the status of every node every 100 ms, ``{"t", "nodes": {id: {...}}, "leaders": [...]}``. A node that is down
  has regime ``down``. A node that is up has ``role``, ``term``, ``commit``, ``applied``, ``last_index`` and ``digests``
  (``(zone, version, hash)`` for every zone). A paused node has regime ``down`` but its true role;
- ``writes``: for each operation ID, every reply to every request sent, ``(t, node, outcome)``, oldest first, where the outcome
  has ``status``, ``code``, ``version``, ``index`` and ``duplicate``;
- ``faults``: the commands that were executed, ``{"t", "do", ...}``. A ``flood`` entry also holds what the run learned about it:
  ``sent`` and ``refused_by_node``, the number of requests the flooded node itself refused;
- ``probes``: a client of a flooded node, asking at a steady pace over the real socket or HTTP and recording whether it got
  a normal answer (``ok``), an explicit refusal (``refused``), another answer (``error``) or nothing (``timeout``).

Timing checks allow ``tolerance_ms``. A window in which something must hold (``regime``, ``answers``) shrinks by that much at both
ends, because the change may come a little late and go a little early; a time within which something must happen (``leader_elected``,
``stepped_down``, ``converged``) grows by it. It is 0 on the simulator, where time is exact.

Invariants hold for every run. A violation names the invariant, the time and the node, so the reader can go to the place.
``judge`` also takes violations found by the simulator's own checks, which see more than a client does, and adds them.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from . import raft
from .codec import A, TXT, TYPE_A, TYPE_TXT
from .resolver import TYPE_ANY

RCODES = {"NOERROR": 0, "FORMERR": 1, "SERVFAIL": 2, "NXDOMAIN": 3, "NOTIMP": 4, "REFUSED": 5}
EDE_NOT_READY, EDE_INVALID_DATA, EDE_NOT_AUTHORITATIVE = 14, 24, 20
SERIAL_MOD = 1 << 32
SLACK_MS = 500
MAX_REPORTED = 5
INVARIANTS = tuple("INV-%d" % i for i in range(1, 9))


@dataclass
class History:
    name: str
    end: int
    stale_window_ms: int
    zone: str  # the zone the load writes to and asks about, as text
    nodes: tuple
    aliases: dict = field(default_factory=dict)  # "$leader" -> "n2" and so on
    queries: list = field(default_factory=list)
    samples: list = field(default_factory=list)
    writes: dict = field(default_factory=dict)
    faults: list = field(default_factory=list)
    expect: tuple = ()
    start_errors: list = field(default_factory=list)  # {"t", "node", "code", "detail"}: a node that refused to start on its files
    stops: list = field(default_factory=list)  # {"t", "node", "reason"}: a node that stopped itself while it ran (a failed write, a broken invariant)
    runtime: dict = field(default_factory=dict)  # level 3: node -> the stats of its runtime at the end (queues, disk, counters), for the metrics of the run
    counters: dict = field(default_factory=dict)  # node -> {counter name: total at the end of the run}
    probes: list = field(default_factory=list)  # level 3, during a flood: {"t", "node", "kind", "result"}; result is ok, refused, error or timeout
    hint_every_ms: int = 1000  # tau (DS-03 6.3): how far behind the commit hint of a node can be when it stops
    tolerance_ms: float = 0  # at level 3 the clocks and the sampling are not exact: one heartbeat plus the sampling period (test-plan 5.1)

    def node(self, ref: str) -> str:
        return self.aliases.get(ref, ref)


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
    history: object = field(default=None, repr=False, compare=False)  # what the run recorded, for whoever wants numbers from it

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


def judge(history: History, report: Report, extra: dict | None = None) -> None:
    """Evaluate the invariants and then the checks of the scenario. ``extra`` is ``{"INV-n": [text, ...]}`` from other sources."""
    found = invariants(history)
    for inv, texts in (extra or {}).items():
        found.setdefault(inv, []).extend("%s %s" % (inv, t) for t in texts)
    report.violations = [text for inv in INVARIANTS for text in found.get(inv, [])]
    for check in history.expect:
        report.results.append(evaluate(history, check, found))


# --- invariants ------------------------------------------------------------------------------------------------------


def invariants(h: History) -> dict:
    """``{"INV-n": [violation, ...]}`` for the invariants that were broken, judged on the history alone."""
    found: dict = {}

    def add(inv, text):
        bucket = found.setdefault(inv, [])
        if len(bucket) < MAX_REPORTED:
            bucket.append("%s %s" % (inv, text))

    _inv1_inv2_replies(h, add)
    _inv3_same_zones_at_one_index(h, add)
    _inv4_no_partial_change(h, add)
    _inv5_regime_table(h, add)
    _inv6_serial_freshness(h, add)
    _inv7_leaders(h, add)
    _inv8_serial_monotonic(h, add)
    return found


def _final(outcome) -> bool:
    return outcome.status in ("accepted", "rejected")


def _inv1_inv2_replies(h: History, add) -> None:
    """From the replies a client got.

    INV-2: an operation ID is executed once. Every final reply to it names the same index, and at most one of them is not marked
    as a repeat.
    INV-1: an accepted change sits at an index that is committed at the end (some node's commit index reached it), and no two
    different operations were accepted at one index.
    """
    last = h.samples[-1] if h.samples else None
    final_commit = max((n["commit"] for n in (last["nodes"].values() if last else ()) if n.get("commit") is not None), default=None)
    by_index: dict = {}
    for op_id in sorted(h.writes):
        finals = [(t, node, o) for t, node, o in h.writes[op_id] if _final(o) and o.index is not None and o.code not in ("id_reused", "malformed")]
        if len({o.index for _, _, o in finals}) > 1:
            add("INV-2", "%s was answered at indexes %s" % (op_id, sorted({o.index for _, _, o in finals})))
        first_runs = [(t, node, o) for t, node, o in finals if not o.duplicate]
        if len(first_runs) > 1:
            add("INV-2", "%s was executed more than once: %s" % (op_id, ", ".join("t=%.0f on %s" % (t, node) for t, node, _ in first_runs)))
        for t, node, o in finals:
            if o.status != "accepted":
                continue
            other = by_index.setdefault(o.index, op_id)
            if other != op_id:
                add("INV-1", "t=%.0f %s and %s were both accepted at index %d" % (t, other, op_id, o.index))
            if final_commit is not None and t <= last["t"] and o.index > final_commit:  # a reply after the last sample cannot be checked against it
                add("INV-1", "t=%.0f %s was accepted at index %d, but no node had committed more than %d at the end" % (t, op_id, o.index, final_commit))


def _inv3_same_zones_at_one_index(h: History, add) -> None:
    """Two nodes that have applied the same index hold the same zones. A node the injector corrupted is not held to this after that."""
    corrupted = {}
    for f in h.faults:
        if f["do"] == "corrupt":
            corrupted.setdefault(h.node(f["node"]), f["t"])
    seen: dict = {}
    for row in h.samples:
        for node, n in row["nodes"].items():
            if n.get("digests") is None or (node in corrupted and row["t"] >= corrupted[node]):
                continue
            first = seen.setdefault(n["applied"], (node, n["digests"], row["t"]))
            if first[1] != n["digests"]:
                add("INV-3", "t=%.0f %s and %s hold different zones at applied index %d (first seen at t=%.0f)" % (row["t"], node, first[0], n["applied"], first[2]))
                return


def _answer_values(answers, rtype):
    return [r.rdata for r in answers if r.rtype == rtype]


def _inv4_no_partial_change(h: History, add) -> None:
    """The pair name holds an A and a TXT that always change together in one batch (DNS-41): an answer has both or neither,
    and they carry the same counter."""
    for q in h.queries:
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


def _inv5_regime_table(h: History, add) -> None:
    """Every answer matches the table of DS-02 section 6 for the regime the node was in when it answered."""
    for q in h.queries:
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


class _Committed:
    """What the samples prove about the log: the highest commit index known at a time, and the version of a zone after an index."""

    def __init__(self, h: History) -> None:
        self.times: list = []
        self.commit: list = []
        high = 0
        self.versions: dict = {}  # zone -> {index: version}
        for row in h.samples:
            for n in row["nodes"].values():
                if n.get("commit") is not None:
                    high = max(high, n["commit"])
                for zone, version, _ in n.get("digests") or ():
                    self.versions.setdefault(zone, {})[n["applied"]] = version
            self.times.append(row["t"])
            self.commit.append(high)
        self._sorted = {zone: sorted(m) for zone, m in self.versions.items()}

    def index_at(self, when: float) -> int:
        """The highest commit index seen in a sample taken at or before ``when``: committed by then."""
        from bisect import bisect_right

        position = bisect_right(self.times, when)
        return self.commit[position - 1] if position else 0

    def version_after(self, zone: str, index: int):
        """The version of the zone at the highest observed applied index that is not above ``index``, or None."""
        from bisect import bisect_right

        known = self._sorted.get(zone, [])
        position = bisect_right(known, index)
        return self.versions[zone][known[position - 1]] if position else None


def _inv6_serial_freshness(h: History, add) -> None:
    """A node that is Fresh answers with a serial at least as new as the newest one committed more than 500 ms earlier;
    a Stale node, more than W + 500 ms earlier. "Committed" is read from the samples, so it is never later than it really was.

    W is counted on the node's own clock (every timer of a node is, docs/report/secciones/5-failures.md), so while a ``drift`` fault makes that clock
    run at rate r < 1, W lasts W / r of real time: the Stale bound is stretched by the slowest rate the node had in the time W can span."""
    known = _Committed(h)
    for q in h.queries:
        if q["serial"] is None or q["regime"] not in ("fresh", "stale"):
            continue
        if q["regime"] == "fresh":
            slack = SLACK_MS
        else:
            rate = _slowest_clock(h, q["node"], q["t"] - 2 * h.stale_window_ms - SLACK_MS, q["t"])  # a drift rate is at least 0.5
            slack = int(h.stale_window_ms / rate) + SLACK_MS
        needed = known.version_after(h.zone, known.index_at(q["t"] - slack))
        if needed is not None and q["serial"] < needed % SERIAL_MOD:
            add("INV-6", "t=%.0f %s answered serial %d in regime %s, but %d was committed more than %d ms earlier"
                % (q["t"], q["node"], q["serial"], q["regime"], needed, slack))


def _slowest_clock(h: History, node: str, start: float, end: float) -> float:
    """The lowest rate the clock of ``node`` ran at between ``start`` and ``end``, from the ``drift`` faults (1.0 when none slowed it)."""
    rate, lowest = 1.0, None
    for f in sorted((f for f in h.faults if f.get("do") == "drift" and "skipped" not in f and h.node(f["node"]) == node), key=lambda f: f["t"]):
        if f["t"] <= start:
            rate = f["rate"]
        elif f["t"] <= end:
            lowest = min(lowest if lowest is not None else rate, f["rate"])
    return min(1.0, rate, rate if lowest is None else lowest)


def _inv7_leaders(h: History, add) -> None:
    """One leader per term, and a leader's log reaches every index that was committed before it was first seen as leader."""
    owner: dict = {}
    seen: set = set()
    committed = 0
    for row in h.samples:
        for node, n in row["nodes"].items():
            if n.get("role") != raft.LEADER or n.get("term") is None:
                continue
            first = owner.setdefault(n["term"], node)
            if first != node:
                add("INV-7", "t=%.0f %s and %s are both leaders of term %d" % (row["t"], first, node, n["term"]))
            if (node, n["term"]) not in seen:
                seen.add((node, n["term"]))
                if n.get("last_index") is not None and n["last_index"] < committed:
                    add("INV-7", "t=%.0f %s leads term %d with a log up to %d, but %d was committed before" % (row["t"], node, n["term"], n["last_index"], committed))
        for n in row["nodes"].values():
            if n.get("commit") is not None:
                committed = max(committed, n["commit"])


HINT_SLACK_MS = 500


def _inv8_serial_monotonic(h: History, add) -> None:
    """The serial of a zone on one node never goes down while the node runs. After a restart it may go back a little: the node replays its log
    up to the commit of its hint, which is written at most every tau (DS-03 6.3), so what it serves again is at most tau older than what it had
    served. It may not go back to anything older than what was committed more than tau plus a slack before the last answer it gave."""
    restarts: dict = {}
    for f in h.faults:
        if f["do"] == "restart" and not f.get("skipped"):
            restarts.setdefault(h.node(f["node"]), []).append(f["t"])
    known = _Committed(h)
    last: dict = {}
    for q in sorted(h.queries, key=lambda q: q["t"]):
        if q["serial"] is None:
            continue
        before = last.get(q["node"])
        if before is not None and q["serial"] < before[0]:
            restarted = any(before[1] < r <= q["t"] for r in restarts.get(q["node"], ()))
            floor = known.version_after(h.zone, known.index_at(before[1] - h.hint_every_ms - HINT_SLACK_MS)) if restarted else None
            if not restarted:
                add("INV-8", "t=%.0f %s answered serial %d after %d at t=%.0f" % (q["t"], q["node"], q["serial"], before[0], before[1]))
            elif floor is not None and q["serial"] < floor % SERIAL_MOD:
                add("INV-8", "t=%.0f %s answered serial %d after a restart, but %d had been committed more than %d ms before it served %d at t=%.0f"
                    % (q["t"], q["node"], q["serial"], floor, h.hint_every_ms + HINT_SLACK_MS, before[0], before[1]))
        last[q["node"]] = (q["serial"], q["t"])


# --- the checks of the scenario --------------------------------------------------------------------------------------


def _fault_time(h, which):
    """The time a reference such as ``heal`` points at: the first fault of that kind."""
    if isinstance(which, int):
        return which
    if which == "end":
        return h.end
    for fault in h.faults:
        if fault["do"] == which:
            return fault["t"]
    return None


def _start_of(h, check):
    """Where a timed check starts counting: its ``after``, or else the first injected fault (time 0 if the run had none)."""
    if "after" in check:
        return _fault_time(h, check["after"])
    injected = [f["t"] for f in h.faults if f["do"] not in ("create_zone", "write")]
    return min(injected) if injected else 0


def evaluate(h, check, found) -> CheckResult:
    kind = check["check"]
    try:
        ok, detail = _CHECKS[kind](h, check, found)
    except Exception as failure:  # a check that cannot be evaluated is a failure with a reason, not a crash of the run
        ok, detail = False, "could not evaluate: %s: %s" % (type(failure).__name__, failure)
    shown = {k: v for k, v in check.items() if k != "check"}
    return CheckResult("%s %s" % (kind, shown) if shown else kind, ok, detail)


def _check_invariants(h, check, found):
    ids = check.get("ids") or list(INVARIANTS)
    broken = [text for inv in ids for text in found.get(inv, [])]
    return not broken, "; ".join(broken[:3])


def _check_regime(h, check, found):
    node = h.node(check["node"])
    low, high = check["between"][0] + h.tolerance_ms, check["between"][1] - h.tolerance_ms
    rows = [(r["t"], r["nodes"][node]["regime"]) for r in h.samples if low <= r["t"] <= high]
    if not rows:
        return False, "no sample of %s between %d and %d" % (node, low, high)
    want, negate = (check["is"], False) if "is" in check else (check["not"], True)
    bad = [(t, regime) for t, regime in rows if (regime == want) == negate]
    return not bad, "" if not bad else "at t=%.0f %s was %s" % (bad[0][0], node, bad[0][1])


def _check_leader_elected(h, check, found):
    start = _start_of(h, check)
    if start is None:
        return False, "the fault %r the check points at did not run" % check["after"]
    among = [h.node(n) for n in check["among"]] if "among" in check else list(h.nodes)
    for row in h.samples:
        if start <= row["t"] <= start + check["within_ms"] + h.tolerance_ms:
            if any(row["nodes"][n].get("role") == raft.LEADER and row["nodes"][n]["regime"] == "fresh" for n in among):
                return True, "after %.0f ms" % (row["t"] - start)
    return False, "no fresh leader among %s within %d ms of t=%.0f" % (among, check["within_ms"], start)


def _check_stepped_down(h, check, found):
    start = _start_of(h, check)
    if start is None:
        return False, "the fault %r the check points at did not run" % check["after"]
    node = h.node(check["node"])
    for row in h.samples:
        if start <= row["t"] <= start + check["within_ms"] + h.tolerance_ms and row["nodes"][node].get("role") != raft.LEADER:
            return True, "after %.0f ms" % (row["t"] - start)
    return False, "%s was still a leader %d ms after t=%.0f" % (node, check["within_ms"], start)


def _check_answers(h, check, found):
    node, low, high = h.node(check["node"]), check["from"] + h.tolerance_ms, check["to"] - h.tolerance_ms
    chosen = [q for q in h.queries if q["node"] == node and low <= q["t"] <= high and ("name" not in check or q["name"] == check["name"]) and ("qtype" not in check or q["qtype"] == check["qtype"])]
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


def _check_converged(h, check, found):
    start = _start_of(h, check)
    if start is None:
        return False, "the fault %r the check points at did not run" % check["after"]
    for row in h.samples:
        if not start <= row["t"] <= start + check["within_ms"] + h.tolerance_ms:
            continue
        nodes = row["nodes"].values()
        # whole: one leader, every node Fresh, the same zones, and the same log (a node that was cut off with entries nobody committed has lost them)
        same_log = len({(n.get("applied"), n.get("last_index")) for n in nodes}) == 1
        if all(n["regime"] == "fresh" for n in nodes) and len({n["digests"] for n in nodes}) == 1 and len(row["leaders"]) == 1 and same_log:
            return True, "after %.0f ms" % (row["t"] - start)
    return False, "the group was not whole within %d ms of t=%.0f" % (check["within_ms"], start)


def _check_outcome(h, check, found):
    replies = list(h.writes.get(check["id"], []))
    if "between" in check:
        low, high = check["between"]
        replies = [r for r in replies if low <= r[0] <= high]
    if check.get("absent"):
        return not replies, "no reply" if not replies else "%d replies, the first at t=%.0f" % (len(replies), replies[0][0])
    if not replies:
        return False, "no reply to %s%s" % (check["id"], " in the window" if "between" in check else "")
    outcome = replies[-1][2]  # the last reply, of the window if there is one
    for key in ("status", "code", "duplicate"):
        if key in check and getattr(outcome, key) != check[key]:
            return False, "%s was answered %s=%r, expected %r" % (check["id"], key, getattr(outcome, key), check[key])
    return True, "%s/%s" % (outcome.status, outcome.code)


def _check_exclusive(h, check, found):
    """Of the requests in ``ids`` exactly one ends with the ``winner`` outcome and every other with the ``loser`` outcome. Two administrators who write
    one name at once are in a race the scenario cannot decide, and the group must give exactly one of them the name."""
    final = {}
    for op_id in check["ids"]:
        replies = h.writes.get(op_id, [])
        if not replies:
            return False, "no reply to %s" % op_id
        final[op_id] = replies[-1][2]

    def matches(outcome, spec):
        return all(getattr(outcome, key) == value for key, value in spec.items())

    winners = [i for i, o in final.items() if matches(o, check["winner"])]
    if len(winners) != 1:
        return False, "%d requests got the winner outcome %s, expected one: %s" % (len(winners), check["winner"], ", ".join("%s=%s/%s" % (i, o.status, o.code) for i, o in final.items()))
    wrong = [i for i, o in final.items() if i not in winners and not matches(o, check["loser"])]
    if wrong:
        return False, "%s did not get the loser outcome %s: %s/%s" % (wrong[0], check["loser"], final[wrong[0]].status, final[wrong[0]].code)
    return True, "%s won, the others %s" % (winners[0], check["loser"].get("code") or check["loser"].get("status"))


def _check_term_unchanged(h, check, found):
    node = h.node(check["node"])
    low, high = check["from"] + h.tolerance_ms, check["to"] - h.tolerance_ms
    terms = [(r["t"], r["nodes"][node]["term"]) for r in h.samples if low <= r["t"] <= high and r["nodes"][node].get("term") is not None]
    if not terms:
        return False, "no sample of the term of %s between %d and %d" % (node, low, high)
    first = terms[0][1]
    moved = next(((t, term) for t, term in terms if term != first), None)
    return moved is None, ("term %d throughout" % first) if moved is None else "the term of %s went from %d to %d at t=%.0f" % (node, first, moved[1], moved[0])


def _check_replies(h, check, found):
    low, high = check["from"] + h.tolerance_ms, check["to"] - h.tolerance_ms
    seen = [(t, node, o) for replies in h.writes.values() for t, node, o in replies if low <= t <= high]
    if len(seen) < check.get("min", 1):
        return False, "%d replies between %d and %d, need %d" % (len(seen), low, high, check.get("min", 1))
    wrong = next(((t, node, o) for t, node, o in seen if o.status not in check["only"]), None)
    if wrong is not None:
        return False, "at t=%.0f %s answered %s/%s, expected only %s" % (wrong[0], wrong[1], wrong[2].status, wrong[2].code, "/".join(check["only"]))
    return True, "%d replies, all %s" % (len(seen), "/".join(check["only"]))


def _check_accepted_at_least(h, check, found):
    accepted = {op_id for op_id, replies in h.writes.items() if any(o.status == "accepted" for _, _, o in replies)}
    return len(accepted) >= check["count"], "%d accepted" % len(accepted)


def _check_probes(h, check, found):
    node, kind = h.node(check["node"]), check["kind"]
    low, high = check["from"] + h.tolerance_ms, check["to"] - h.tolerance_ms
    chosen = [p for p in h.probes if p["node"] == node and p["kind"] == kind and low <= p["t"] <= high]
    if not chosen:
        return False, "no probe of %s between %d and %d" % (node, low, high)
    answered = sum(1 for p in chosen if p["result"] in ("ok", "refused", "error")) / len(chosen)
    ok = sum(1 for p in chosen if p["result"] == "ok") / len(chosen)
    detail = "%d probes: %.0f%% answered, %.0f%% normally" % (len(chosen), answered * 100, ok * 100)
    if "answered_at_least" in check and answered < check["answered_at_least"]:
        return False, detail + ", expected answered at least %.0f%%" % (check["answered_at_least"] * 100)
    if "ok_at_least" in check and ok < check["ok_at_least"]:
        return False, detail + ", expected normal at least %.0f%%" % (check["ok_at_least"] * 100)
    return True, detail


def _check_propagation(h, check, found):
    from .scenario_metrics import percentiles, visible_delays

    delays = visible_delays(h)
    seen = [d["delay_ms"] for d in delays if d["delay_ms"] is not None]
    never = sum(1 for d in delays if d["delay_ms"] is None)
    if not seen:
        return False, "no change was seen by any node"
    p = percentiles(seen)
    detail = "%d changes on every node: p50 %.0f ms, p99 %.0f ms, max %.0f ms, %d never seen" % (len(seen), p[50], p[99], p[100], never)
    if never:
        return False, detail
    if "p99_ms" in check and p[99] > check["p99_ms"] + h.tolerance_ms:
        return False, detail + ", expected p99 at most %d ms" % check["p99_ms"]
    return True, detail


def _check_stopped(h, check, found):
    node = h.node(check["node"])
    found_stops = [e for e in h.stops if e["node"] == node]
    if not found_stops:
        return False, "%s did not stop" % node
    wanted = check.get("reason")
    if wanted and not all(wanted in e["reason"] for e in found_stops):
        return False, "%s stopped with %r, expected a reason with %r" % (node, found_stops[0]["reason"], wanted)
    return True, found_stops[0]["reason"]


def _check_counter(h, check, found):
    node = h.node(check["node"])
    if node not in h.counters:
        return False, "no counters of %s were kept" % node
    value = h.counters[node].get(check["name"], 0)
    if "at_least" in check and value < check["at_least"]:
        return False, "%s counted %d %s, expected at least %d" % (node, value, check["name"], check["at_least"])
    if "at_most" in check and value > check["at_most"]:
        return False, "%s counted %d %s, expected at most %d" % (node, value, check["name"], check["at_most"])
    return True, "%d %s" % (value, check["name"])


def _check_refused_to_start(h, check, found):
    node = h.node(check["node"])
    errors = [e for e in h.start_errors if e["node"] == node]
    if not errors:
        return False, "%s did not refuse to start" % node
    wrong = [e["code"] for e in errors if e["code"] != check["code"]]
    if wrong:
        return False, "%s refused to start with %s, expected %s" % (node, wrong[0], check["code"])
    return True, "%s: %s" % (errors[0]["code"], errors[0]["detail"])


def _check_flood(h, check, found):
    node, kind = h.node(check["node"]), check["kind"]
    floods = [f for f in h.faults if f["do"] == "flood" and h.node(f["node"]) == node and f["kind"] == kind]
    if not floods:
        return False, "no %s flood of %s ran" % (kind, node)
    refused = sum(f.get("refused_by_node", 0) for f in floods)
    detail = "%d requests refused by %s (%d sent)" % (refused, node, sum(f.get("sent", 0) for f in floods))
    ok = refused >= check.get("refused_at_least", 0)
    if "silent_at_most" in check:
        # A query the node read and neither answered nor refused. Those still in its bounded queue when the counters were read are
        # counted too, so the bound to give is the size of that queue.
        if any("read_by_node" not in f for f in floods):
            return False, detail + "; the flood did not record what the node read and answered"
        read = sum(f["read_by_node"] for f in floods)
        silent = sum(f["read_by_node"] - f["answered_by_node"] for f in floods)
        ok = ok and silent <= check["silent_at_most"]
        detail += "; it read %d and left %d with no answer, at most %d allowed" % (read, silent, check["silent_at_most"])
    return ok, detail


_CHECKS = {
    "propagation": _check_propagation,
    "stopped": _check_stopped,
    "counter": _check_counter,
    "refused_to_start": _check_refused_to_start,
    "term_unchanged": _check_term_unchanged,
    "replies": _check_replies,
    "probes": _check_probes,
    "flood": _check_flood,
    "invariants": _check_invariants,
    "regime": _check_regime,
    "leader_elected": _check_leader_elected,
    "stepped_down": _check_stepped_down,
    "answers": _check_answers,
    "converged": _check_converged,
    "outcome": _check_outcome,
    "exclusive": _check_exclusive,
    "accepted_at_least": _check_accepted_at_least,
}
