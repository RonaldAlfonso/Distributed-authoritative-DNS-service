"""Runs a scenario on the node simulator (component T3, level 2; docs/testing/test-plan.md sections 5 to 7).

``run_scenario(scenario)`` starts the group, waits until it is stable (a leader exists and every node is fresh), and calls that
moment time 0. Then it schedules the setup, the faults and the load, runs until the end, and judges the run twice:

- the **checks** of the scenario (``expect``), written by whoever wrote the scenario;
- the **invariants** INV-1 to INV-8, which hold for every run whatever the scenario says.

What it judges is what a client could have seen: the replies to its writes, the answers to its DNS queries with the regime and
the serial, and samples of the status of every node taken every 100 ms. A few invariants also use the simulator's own record of
what was committed, as an oracle.

The runner is deterministic: the seed of the scenario fixes everything, so a failing run can be repeated and becomes a fixed
scenario. It never raises on a bad scenario or a failing run; it returns a ``Report``.
"""
from __future__ import annotations

from p18.core import ops, raft
from p18.core.codec import A, SOA, TXT, NameData, TYPE_A, TYPE_CNAME, TYPE_SOA, TYPE_TXT
from p18.core.resolver import TYPE_ANY
from p18.core.names import parse_name
from p18.core.scenario import Scenario
from p18.core.scenario_judge import CheckResult, History, Report, judge

from .nodesim import NodeSim

SAMPLE_MS = 100
RCODES = {"NOERROR": 0, "SERVFAIL": 2, "NXDOMAIN": 3, "REFUSED": 5}
WARMUP_LIMIT_MS = 30000
RETRY_AFTER_MS = 2500
EDE_NOT_READY, EDE_INVALID_DATA = 14, 24


def _name(text: str):
    name, error = parse_name(text)
    assert error is None, error
    return name


class _Run:
    """One execution of a scenario. Holds the simulator and everything recorded from it."""

    def __init__(self, scenario: Scenario) -> None:
        self.sc = scenario
        params = {k: v for k, v in scenario.params.items()}
        self.config = raft.Config(**params) if params else raft.Config()
        self.sim = NodeSim(scenario.nodes, scenario.seed, self.config, admin_timeout_ms=2000)
        self.t0 = 0.0
        self.aliases: dict = {}
        self.queries: list = []
        self.samples: list = []
        self.faults_log: list = []
        self.attempts: list = []  # one per write request sent: {"t","id","req","target"}
        self.pair_counter = 0
        self.write_counter = 0
        self.pending_writes: dict = {}
        self.load_zone = None

    # --- time and names ----------------------------------------------------------------------

    def now(self) -> float:
        return self.sim.t - self.t0

    def node(self, ref: str) -> str:
        return self.aliases.get(ref, ref)

    def at(self, when_ms: float, fn) -> None:
        self.sim.at(max(0.0, self.t0 + when_ms - self.sim.t), fn)

    # --- the run -----------------------------------------------------------------------------

    def start(self) -> str | None:
        sim = self.sim
        stable = sim.run_until(lambda: sim.leader() is not None and all(sim.regime_of(i) == "fresh" for i in sim.ids), WARMUP_LIMIT_MS)
        if not stable:
            return "the group did not become stable within %d ms" % WARMUP_LIMIT_MS
        self.t0 = sim.t
        leader = sim.leader()
        self.aliases = {"$leader": leader}
        for position, node in enumerate(i for i in sim.ids if i != leader):
            self.aliases["$follower" if position == 0 else "$follower%d" % (position + 1)] = node
        for action in self.sc.setup:
            self.at(action["at"], lambda a=action: self.execute(a))
        for action in self.sc.faults:
            self.at(action["at"], lambda a=action: self.execute(a))
        if self.sc.load:
            self.start_load(self.sc.load)
        self.sample()
        self.at(100, self.retry_pending)
        self.sim.run_for(self.sc.end)
        self.sample()
        return None

    def sample(self) -> None:
        sim = self.sim
        row = {"t": self.now(), "nodes": {}}
        for node_id in sim.ids:
            core = sim.nodes[node_id]
            if core is None:
                row["nodes"][node_id] = {"regime": "down", "role": None}
                continue
            if node_id in sim.paused:
                row["nodes"][node_id] = {"regime": "down", "role": core.raft.role, "paused": True}  # its memory is still there
                continue
            row["nodes"][node_id] = {
                "regime": sim.regime_of(node_id) or "down", "role": core.raft.role, "term": core.raft.term, "applied": core.raft.last_applied,
                "commit": core.raft.commit_index, "last_index": core.raft.last_index(), "digests": tuple(core.state.digests()), "leader": core.raft.leader_id, "divergent": bool(core.divergent),
            }
        row["leaders"] = [n for n, v in row["nodes"].items() if v.get("role") == raft.LEADER]
        self.samples.append(row)
        if self.now() < self.sc.end:
            self.at(self.now() + SAMPLE_MS, self.sample)

    # --- commands ----------------------------------------------------------------------------

    def execute(self, action: dict) -> None:
        sim, command = self.sim, action["do"]
        self.faults_log.append({"t": self.now(), "do": command, **{k: v for k, v in action.items() if k not in ("at", "do")}})
        if command == "create_zone":
            self.create_zone(action)
        elif command == "write":
            self.write(action)
        elif command == "partition":
            sim.partition([[self.node(n) for n in group] for group in action["groups"]])
        elif command == "isolate":
            victim = self.node(action["node"])
            sim.partition([[victim], [i for i in sim.ids if i != victim]])
        elif command == "heal":
            sim.partition(None)
        elif command == "loss":
            sim.loss = action["rate"]
        elif command == "duplicate":
            sim.dup = action["rate"]
        elif command == "delay":
            sim.delay = (action["min"], action["max"])
        elif command == "kill":
            sim.crash(self.node(action["node"]))
        elif command == "restart":
            sim.restart(self.node(action["node"]))
        elif command == "pause":
            sim.pause(self.node(action["node"]))
        elif command == "resume":
            sim.resume(self.node(action["node"]))
        elif command == "drift":
            sim.set_drift(self.node(action["node"]), action["rate"])
        elif command == "corrupt":
            node = self.node(action["node"])
            if sim.is_up(node):
                sim.corrupt(node, _name(action["zone"]), _name(action["name"]), action["value"])

    def target(self, action: dict) -> str | None:
        node = action.get("node")
        if node is not None:
            return self.node(node)
        return self.sim.leader() or (self.sim.ids[0] if self.sim.is_up(self.sim.ids[0]) else None)

    def send(self, op, op_id: str, target: str | None) -> None:
        if target is None:
            return
        req = self.sim.admin(target, op, op_id)
        self.attempts.append({"t": self.now(), "id": op_id, "req": req, "target": target, "op": op})

    def create_zone(self, action: dict) -> None:
        zone = _name(action["zone"])
        ttl = action.get("ttl", 300)
        ns = _name("ns1." + zone.to_text())
        op, error = ops.make_create_zone(zone, SOA(ns, _name("hostmaster." + zone.to_text()), 0, 3600, 600, 86400, 60), ttl, [ns], ttl)
        assert error is None, error
        op_id = "setup-" + zone.to_text().strip(".").replace(".", "-")
        self.pending_writes[op_id] = {"op": op, "tries": 0, "last": None}  # the setup is retried like the load: it must take effect
        self.try_write(op_id)

    def write(self, action: dict) -> None:
        self.write_counter += 1
        zone, name, kind, ttl = _name(action["zone"]), _name(action["name"]), action.get("type", "A"), action.get("ttl", 60)
        if kind == "CNAME":
            put, error = ops.make_put(name, TYPE_CNAME, ttl, [NameData(_name(action["value"]))])
        elif kind == "TXT":
            put, error = ops.make_put(name, TYPE_TXT, ttl, [TXT((action["value"].encode(),))])
        else:
            put, error = ops.make_put(name, TYPE_A, ttl, [A(bytes(int(p) for p in action["value"].split(".")))])
        assert error is None, error
        op, error = ops.make_put_rrset(zone, put, action.get("if_version"))
        assert error is None, error
        op_id = action.get("id") or "write-%d" % self.write_counter
        for _ in range(action.get("tries", 1)):
            self.send(op, op_id, self.target(action))

    # --- load --------------------------------------------------------------------------------

    def start_load(self, load: dict) -> None:
        zone = load.get("zone") or next((a["zone"] for a in self.sc.setup if a["do"] == "create_zone"), "example.test.")
        self.load_zone = _name(zone)
        names = [n for n in load["names"]]
        if load["writes_per_s"] > 0:
            interval = 1000.0 / load["writes_per_s"]
            counter = {"k": 0}

            def writer():
                counter["k"] += 1
                k = counter["k"]
                if load.get("pairs") and k % 2:  # every second write changes two record sets at once; the others are plain
                    self.pair_counter += 1
                    self.paired_write(k)
                else:
                    name = names[k % len(names)]
                    self.load_write(name, k)
                self.at(self.now() + interval, writer)

            self.at(interval, writer)
        if load["queries_per_s"] > 0:
            qinterval = 1000.0 / load["queries_per_s"]

            def asker():
                k = int(self.now() / qinterval)
                for node in self.sim.ids:
                    name = names[k % len(names)]
                    qtype = TYPE_SOA if k % 3 == 0 else TYPE_A
                    seen = self.sim.query(node, self.load_zone.to_text() if qtype == TYPE_SOA else name, qtype)
                    if seen is not None:
                        view = self.sim.views.get(node)
                        seen["divergent"] = bool(view is not None and view.divergent)
                        seen["t"] = self.now()
                        self.queries.append(seen)
                    if load.get("pairs"):
                        pair = self.sim.query(node, "pair." + self.load_zone.to_text(), TYPE_ANY)
                        if pair is not None:
                            pair["t"] = self.now()
                            self.queries.append(pair)
                self.at(self.now() + qinterval, asker)

            self.at(qinterval, asker)

    def load_write(self, name: str, k: int) -> None:
        octets = [10, 1, (k // 250) % 250, k % 250]
        put, _ = ops.make_put(_name(name), TYPE_A, 60, [A(bytes(octets))])
        op, _ = ops.make_put_rrset(self.load_zone, put)
        op_id = "load-%d" % k
        self.pending_writes[op_id] = {"op": op, "tries": 0, "last": None}
        self.try_write(op_id)

    def paired_write(self, k: int) -> None:
        """One request that changes two record sets of one name, both carrying the same counter (DNS-41, INV-4)."""
        name = _name("pair." + self.load_zone.to_text())
        a, _ = ops.make_put(name, TYPE_A, 60, [A(bytes([10, 2, (k // 250) % 250, k % 250]))])
        t, _ = ops.make_put(name, 16, 60, [TXT((b"%d" % k,))])
        op, _ = ops.make_batch(self.load_zone, [a, t])
        op_id = "pair-%d" % k
        self.pending_writes[op_id] = {"op": op, "tries": 0, "last": None}
        self.try_write(op_id)

    def try_write(self, op_id: str) -> None:
        entry = self.pending_writes[op_id]
        entry["tries"] += 1
        target = self.sim.leader() or self.sim.ids[entry["tries"] % len(self.sim.ids)]
        before = len(self.attempts)
        self.send(entry["op"], op_id, target)
        entry["last"] = (self.now(), self.attempts[-1]["req"] if len(self.attempts) > before else None)

    def retry_pending(self) -> None:
        for op_id, entry in list(self.pending_writes.items()):
            when, req = entry["last"] if entry["last"] else (0, None)
            replies = self.sim.outcomes(req) if req is not None else []
            final = bool(replies) and replies[-1].status in ("accepted", "rejected")
            if final or entry["tries"] >= 12:
                del self.pending_writes[op_id]
            elif self.now() - when > RETRY_AFTER_MS or (replies and replies[-1].status in ("refused", "unknown")):
                self.try_write(op_id)
        self.at(self.now() + 200, self.retry_pending)


# The prefixes of the simulator's own violation messages, by the invariant they break. They add to what the judge finds in the history.
SIM_PREFIXES = {
    "INV-1": ("honest answers", "durability", "recovery"),
    "INV-2": ("exactly once",),
    "INV-3": ("state machine safety", "log matching", "committed entry", "after healing"),
    "INV-6": ("lease",),
    "INV-7": ("election safety", "leader completeness"),
}


def _simulator_findings(sim) -> dict:
    sim.check_logs()
    found: dict = {}
    for text in sim.violations:
        body = text.split(": ", 1)[-1]
        owner = next((inv for inv, prefixes in SIM_PREFIXES.items() if body.startswith(prefixes)), "INV-3")  # a node that stopped itself is a broken state machine
        found.setdefault(owner, []).append(text)
    return found


def _history(run: "_Run") -> History:
    writes: dict = {}
    for attempt in run.attempts:
        if attempt["req"] is not None:
            for when, node, outcome in run.sim.replies.get(attempt["req"], []):
                writes.setdefault(attempt["id"], []).append((when - run.t0, node, outcome))
        else:
            writes.setdefault(attempt["id"], [])
    for replies in writes.values():
        replies.sort(key=lambda r: r[0])
    return History(run.sc.name, run.sc.end, run.config.stale_window_ms, run.load_zone.to_text() if run.load_zone else "", tuple(run.sim.ids), dict(run.aliases),
                   run.queries, run.samples, writes, run.faults_log, run.sc.expect)


def run_scenario(scenario: Scenario) -> Report:
    """Run a scenario and judge it. See the module docstring."""
    run = _Run(scenario)
    report = Report(scenario.name)
    problem = run.start()
    if problem:
        report.results.append(CheckResult("start", False, problem))
        return report
    history = _history(run)
    judge(history, report, _simulator_findings(run.sim))
    report.stats = {"queries": len(run.queries), "write_attempts": len(run.attempts), "committed": run.sim.max_commit, "samples": len(run.samples)}
    return report
