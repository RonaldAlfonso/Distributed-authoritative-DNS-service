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

from p18.core import raft, scenario_ops
from p18.core.names import parse_name
from p18.core.scenario import DYNAMIC_NODES, Scenario
from p18.core.scenario_judge import CheckResult, History, Report, judge

from .jsonl_sink import JsonlSink
from .nodesim import NodeSim

SAMPLE_MS = 100
WARMUP_LIMIT_MS = 30000
RETRY_AFTER_MS = 2500
DOWN_RETRY_MS = 300  # a node that is down answers at once with nothing: the client tries another sooner


def _name(text: str):
    name, error = parse_name(text)
    assert error is None, error
    return name


class _Run:
    """One execution of a scenario. Holds the simulator and everything recorded from it."""

    def __init__(self, scenario: Scenario, record_events: bool = False) -> None:
        self.sc = scenario
        from p18.core.scenario import NODE_PARAMS

        params = {k: v for k, v in scenario.params.items() if k not in NODE_PARAMS}
        node_params = {k: v for k, v in scenario.params.items() if k in NODE_PARAMS}
        self.config = raft.Config(**params) if params else raft.Config()
        self.sim = NodeSim(scenario.nodes, scenario.seed, self.config, admin_timeout_ms=2000, **node_params,
                           sink_factory=(lambda node_id, clock: JsonlSink(None, clock)) if record_events else None)
        self.t0 = 0.0
        self.aliases: dict = {}
        self.queries: list = []
        self.samples: list = []
        self.faults_log: list = []
        self.attempts: list = []  # one per write request sent: {"t","id","req","target"}
        self.pair_counter = 0
        self.write_counter = 0
        self.pending_writes: dict = {}
        self.next_target = 0
        self.last_killed = None
        self.load_zone = None

    # --- time and names ----------------------------------------------------------------------

    def now(self) -> float:
        return self.sim.t - self.t0

    def node(self, ref: str) -> str:
        return self.aliases.get(ref, ref)

    def resolve(self, action: dict):
        """The action with a name that is known only now (``$now_leader``, ``$last_killed``) put in its place, or None if there is nobody for it."""
        ref = action.get("node")
        if ref not in DYNAMIC_NODES:
            return action
        who = self.sim.leader() if ref == "$now_leader" else self.last_killed
        return None if who is None else {**action, "node": who}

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
        resolved = self.resolve(action)
        if resolved is None:  # there is no leader (or nobody was killed) at this moment: the fault does not happen, and the log says so
            self.faults_log.append({"t": self.now(), "do": command, "skipped": "no node for %s" % action["node"], **{k: v for k, v in action.items() if k not in ("at", "do")}})
            return
        action = resolved
        self.faults_log.append({"t": self.now(), "do": command, **{k: v for k, v in action.items() if k not in ("at", "do")}})
        if command == "kill":
            self.last_killed = self.node(action["node"])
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
        elif command == "crash_at":
            if sim.is_up(self.node(action["node"])):
                sim.crash_at(self.node(action["node"]), action["point"], action.get("nth", 1))
        elif command == "fail_after":
            if sim.is_up(self.node(action["node"])):
                sim.fail_after(self.node(action["node"]), action["writes"])
        elif command == "damage_disk":
            sim.damage_disk(self.node(action["node"]), action["how"])
        elif command == "reply_loss":
            sim.reply_loss[self.node(action["node"])] = action["rate"]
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
        op, op_id = scenario_ops.create_zone_op(action)
        self.pending_writes[op_id] = {"op": op, "tries": 0, "last": None}  # the setup is retried like the load: it must take effect
        self.try_write(op_id)

    def write(self, action: dict) -> None:
        self.write_counter += 1
        op, op_id = scenario_ops.write_op(action, self.write_counter)
        for _ in range(action.get("tries", 1)):
            self.send(op, op_id, self.target(action))

    # --- load --------------------------------------------------------------------------------

    def start_load(self, load: dict) -> None:
        zone = scenario_ops.setup_zone(load, self.sc.setup)
        self.load_zone = _name(zone)
        if load["writes_per_s"] > 0:
            interval = 1000.0 / load["writes_per_s"]
            counter = {"k": 0}

            def writer():
                if "until_ms" in load and self.now() >= load["until_ms"]:
                    return  # the writes stop here; the queries go on
                counter["k"] += 1
                op, op_id = scenario_ops.load_request(load, zone, counter["k"])
                self.pending_writes[op_id] = {"op": op, "tries": 0, "last": None}
                self.try_write(op_id)
                self.at(self.now() + interval, writer)

            self.at(interval, writer)
        if load["queries_per_s"] > 0:
            qinterval = 1000.0 / load["queries_per_s"]

            def asker():
                k = int(self.now() / qinterval)
                for node in self.sim.ids:
                    for name, qtype in scenario_ops.questions(load, zone, k):
                        seen = self.sim.query(node, name, qtype)
                        if seen is not None:
                            view = self.sim.views.get(node)
                            seen["divergent"] = bool(view is not None and view.divergent)
                            seen["t"] = self.now()
                            self.queries.append(seen)
                self.at(self.now() + qinterval, asker)

            self.at(qinterval, asker)

    def try_write(self, op_id: str) -> None:
        entry = self.pending_writes[op_id]
        entry["tries"] += 1
        self.next_target += 1
        target = self.sim.leader() or self.sim.ids[self.next_target % len(self.sim.ids)]  # nobody known as leader: try the nodes in turn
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
            elif self.now() - when > (DOWN_RETRY_MS if req is None else RETRY_AFTER_MS) or (replies and replies[-1].status in ("refused", "unknown")):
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


def _counters(sim) -> dict:
    """The counters of each node that is running, summed over their labels: ``frame_sent`` counts every type of frame together."""
    out = {}
    for node, core in sim.nodes.items():
        if core is not None:
            totals: dict = {}
            for (name, _), value in core.counters.items():
                totals[name] = totals.get(name, 0) + value
            out[node] = totals
    return out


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
                   run.queries, run.samples, writes, run.faults_log, run.sc.expect, start_errors=list(run.sim.start_errors), stops=list(run.sim.stops), counters=_counters(run.sim), hint_every_ms=run.sc.params.get("hint_every_ms", 1000))


def run_scenario(scenario: Scenario, run_dir: str | None = None) -> Report:
    """Run a scenario and judge it. With ``run_dir`` the files of the run are written there (``run_record``)."""
    report = Report(scenario.name)
    if 2 not in scenario.levels:
        report.results.append(CheckResult("levels", False, "this scenario runs only at level %s" % ", ".join(str(l) for l in scenario.levels)))
        return report
    if run_dir is not None:
        from .run_record import check_new

        check_new(run_dir)  # before the run and not after it: a directory that holds the files of an earlier run is refused at once
    run = _Run(scenario, record_events=run_dir is not None)
    problem = run.start()
    if problem:
        report.results.append(CheckResult("start", False, problem))
        return report
    history = report.history = _history(run)
    judge(history, report, _simulator_findings(run.sim))
    report.stats = {"queries": len(run.queries), "write_attempts": len(run.attempts), "committed": run.sim.max_commit, "samples": len(run.samples)}
    if run_dir is not None:
        from .run_record import write_run

        write_run(run_dir, scenario, history, report, 2, {node: sink.records for node, sink in run.sim.sinks.items()},
                  {"seed": scenario.seed, "clock": "simulated ms; the t of an event is on the same clock, and t0_ms is the stable start", "t0_ms": run.t0})
    return report
