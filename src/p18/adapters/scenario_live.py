"""Runs a scenario on real nodes (component T3, level 3; docs/testing/test-plan.md sections 5 to 7).

The same scenario file as on the simulator, the same judge, but real: each node is a process of its own, time is the clock of this machine, and the
faults are commands to the nodes (``faults``). ``run_scenario_live`` takes the group to run on (``ProcessCluster``: the processes of the service,
standard library only; or ``RayCluster``, the older harness); both have the same surface. What the run records is what an outside observer could see:

- the **replies** to every request, with the time they arrived;
- every **DNS answer** asked of a node every ``1000 / queries_per_s`` ms, with the regime the node was in when it answered (the node
  answers with the same ``resolve`` as the front end and says so; a node that is paused or down answers nothing);
- the **status** of every node every 100 ms;
- the **faults** that were executed, with their real time.

The order of the faults and the times they start are fixed by the scenario; thread scheduling is not, so a run is not repeatable to
the millisecond (the seed fixes which frames the loss and delay faults pick). Timing checks allow one heartbeat plus the sampling
period (``History.tolerance_ms``).

``kill`` stops the node for good and ``restart`` starts it again with the same name and files, so a restarted node reads its term,
vote and log back from disk. A restart takes the time of starting a process, which a scenario for both levels must allow for.
"""
from __future__ import annotations

import json
import os
import random
import re
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout

from p18.core import admin, raft, scenario_ops
from p18.core import node as nodemod
from p18.core.scenario import DYNAMIC_NODES, Scenario
from p18.core.scenario_judge import CheckResult, History, Report, judge

from . import admin_client, flood
from .livecluster import HOST
from .filefaults import damage
from .observe import question_wire, read_answer
from .storage_fs import FsFileStore

SAMPLE_MS = 100
STATUS_TIMEOUT_S = 0.4
QUERY_TIMEOUT_S = 1.0
ADMIN_TIMEOUT_S = 2.0
RETRY_PAUSE_S = 0.25
MAX_TRIES = 12
STABLE_TIMEOUT_S = 90.0


class _LiveRun:
    def __init__(self, scenario: Scenario, cluster) -> None:
        self.sc, self.cluster = scenario, cluster
        self.ids = list(cluster.ids)
        self.t0 = 0.0
        self.t0_wall_ms = 0.0
        self.aliases: dict = {}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=64, thread_name_prefix="p18-requests")  # the requests of the load, which can wait seconds for a leader
        self.fault_pool = ThreadPoolExecutor(max_workers=16, thread_name_prefix="p18-faults")  # apart, so that a slow group never delays a fault
        self.samples: list = []
        self.queries: list = []
        self.writes: dict = {}
        self.probes: list = []
        self.start_errors: list = []
        self.observer_errors: list = []  # failures of the observer itself (``observer_error``), as opposed to what happened to a node
        self.stops: list = []
        self.refused: set = set()  # nodes that started and refused to: their status says why
        self.faults_log: list = []
        self.down: set = set()
        self.paused: set = set()
        self.last_role: dict = {}
        self.leader_hint: str | None = None
        self.last_killed: str | None = None
        self.net = {"blocks": {}, "loss": 0.0, "duplicate": 0.0, "delay": None, "drift": {}}  # what a restarted node must be told again
        self.write_counter = 0
        self.reply_loss: dict = {}  # node -> share of its answers to the administrator that are dropped here, as if lost on the way
        self.reply_rng = random.Random(scenario.seed)
        self.zone = scenario_ops.setup_zone(scenario.load, scenario.setup)

    # --- time and names ----------------------------------------------------------------------

    def rel(self) -> float:
        return (time.monotonic() - self.t0) * 1000.0

    def node(self, ref: str) -> str:
        return self.aliases.get(ref, ref)

    def resolve(self, action: dict):
        """The action with a name that is known only now (``$now_leader``, ``$last_killed``) put in its place, or None if there is nobody for it."""
        ref = action.get("node")
        if ref not in DYNAMIC_NODES:
            return action
        who = self.leader_hint if ref == "$now_leader" else self.last_killed
        return None if who is None else {**action, "node": who}

    def sleep_until(self, when_ms: float) -> bool:
        """Wait until ``when_ms`` after time 0. False if the run was stopped first."""
        while not self.stop.is_set():
            left = when_ms - self.rel()
            if left <= 0:
                return True
            self.stop.wait(min(left, 50) / 1000.0)
        return False

    # --- the run -----------------------------------------------------------------------------

    def start(self) -> str | None:
        c = self.cluster
        if not c.wait_until(lambda: c.leader() is not None and c.all_fresh(), STABLE_TIMEOUT_S):
            return "the group did not become stable within %d s" % STABLE_TIMEOUT_S
        self.t0, self.t0_wall_ms = time.monotonic(), time.time() * 1000.0
        leader = c.leader()
        self.aliases = {"$leader": leader}
        for position, node in enumerate(i for i in self.ids if i != leader):
            self.aliases["$follower" if position == 0 else "$follower%d" % (position + 1)] = node
        threads = [threading.Thread(target=self.sampler, name="p18-sampler", daemon=True), threading.Thread(target=self.scheduler, name="p18-scheduler", daemon=True)]
        load = self.sc.load
        if load and load["writes_per_s"] > 0:
            threads.append(threading.Thread(target=self.writer, daemon=True))
        if load and load["queries_per_s"] > 0:
            threads += [threading.Thread(target=self.asker, args=(node,), daemon=True) for node in self.ids]
        for t in threads:
            t.start()
        self.sleep_until(self.sc.end)
        self.stop.set()
        for t in threads:
            t.join(timeout=5.0)
        self.pool.shutdown(wait=True, cancel_futures=True)
        self.fault_pool.shutdown(wait=True, cancel_futures=True)
        return None

    # --- the observer ------------------------------------------------------------------------

    def observer_error(self, where: str, node: str | None, failure: BaseException, t: float) -> str:
        """Note a failure of the observer itself, not of a node: a defect of this harness, or an answer from a node that it cannot read. It is not a
        node that is down, and writing it as ``down`` would make a bug of the test look like an outage the group went through. The note goes into the
        sample row of the node (``observer_error``), into ``observer_errors`` of the run, and from there into the verdict. Returns its text."""
        text = "%s: %s" % (type(failure).__name__, str(failure)[:200])
        with self.lock:
            self.observer_errors.append({"t": t, "where": where, "node": node, "error": text})
        return text

    def sampler(self) -> None:
        pool = ThreadPoolExecutor(max_workers=max(1, len(self.ids)), thread_name_prefix="p18-status")  # a node that does not answer holds up only its own call
        try:
            while not self.stop.is_set():
                started = self.rel()
                try:
                    self.sample(pool, started)
                except Exception as failure:  # noqa: BLE001 a defect of the observer ends one sample, never the observer: the samples that follow are still the evidence
                    self.observer_error("sampler", None, failure, started)
                self.stop.wait(max(0.0, SAMPLE_MS - (self.rel() - started)) / 1000.0)
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

    def sample(self, pool, started: float) -> None:
        """One row of the samples. ``cluster.status`` returns None for a node that is down or did not answer in time; anything it raises is a failure of
        the observer, and so is a status that this code cannot read."""
        row = {"t": started, "nodes": {}}
        asked, unobserved = {}, {}
        for node in self.ids:
            if node not in self.down:
                try:
                    asked[node] = pool.submit(self.cluster.status, node, STATUS_TIMEOUT_S)
                except Exception as failure:  # the call could not even be made
                    unobserved[node] = self.observer_error("sampler.ask", node, failure, started)
        for node in self.ids:
            status = None
            if node in unobserved:
                row["nodes"][node] = {"regime": "unknown", "role": None, "observer_error": unobserved[node]}
                continue
            if node in asked:
                try:
                    status = asked[node].result(timeout=STATUS_TIMEOUT_S + 1.5)
                except FutureTimeout:
                    status = None  # the node did not answer in time: it is down for this sample
                except Exception as failure:  # the node answered with an error, or the answer could not be fetched: not a node that is down
                    row["nodes"][node] = {"regime": "unknown", "role": None, "observer_error": self.observer_error("sampler.get", node, failure, started)}
                    continue
            if status is None:
                row["nodes"][node] = {"regime": "down", "role": self.last_role.get(node) if node in self.paused else None}
                if node in self.paused:
                    row["nodes"][node]["paused"] = True
                continue
            try:
                row["nodes"][node] = self.node_row(node, status, started)
            except Exception as failure:  # noqa: BLE001 a status this code cannot read
                row["nodes"][node] = {"regime": "unknown", "role": None, "observer_error": self.observer_error("sampler.row", node, failure, started)}
        row["leaders"] = [n for n, v in row["nodes"].items() if v.get("role") == raft.LEADER]
        fresh = [n for n in row["leaders"] if row["nodes"][n]["regime"] == "fresh"]
        self.leader_hint = (fresh or row["leaders"] or [None])[0]
        self.samples.append(row)

    def node_row(self, node: str, status: dict, started: float) -> dict:
        """What the sample says of one node that answered."""
        if status.get("stopped"):  # the node is alive and its loop is not, or it exited saying why: a refused start, or a stop it chose (a failed write)
            if node not in self.refused and not any(e["node"] == node for e in self.stops):
                self.stops.append({"t": started, "node": node, "reason": status["stopped"]})
            return {"regime": status["regime"], "role": None, "stopped": status["stopped"]}
        self.last_role[node] = status["role"]
        return {
            "regime": status["regime"], "role": status["role"], "term": status["term"], "commit": status["commit_index"],
            "applied": status["last_applied"], "last_index": status.get("last_index"), "leader": status["leader"],
            "digests": tuple(tuple(z) for z in status["zones"]), "divergent": bool(status["divergent"]),
        }

    def asker(self, node: str) -> None:
        load = self.sc.load
        interval = 1000.0 / load["queries_per_s"]
        k = 0
        while self.sleep_until((k + 1) * interval):
            k += 1
            if node in self.down:
                continue
            for name, qtype in scenario_ops.questions(load, self.zone, k):
                asked = self.rel()
                try:
                    seen = self.cluster.observe(node, question_wire(name, qtype), QUERY_TIMEOUT_S)
                except Exception:
                    seen = None
                if seen is None:
                    continue  # nobody answered: a node that is down or paused
                record = {"t": asked, "node": node, "name": name, "qtype": qtype, "regime": seen["regime"], "divergent": seen["divergent"], **read_answer(seen["reply"])}
                with self.lock:
                    self.queries.append(record)

    # --- the requests ------------------------------------------------------------------------

    def target(self, action: dict | None = None) -> str:
        if action is not None and action.get("node") is not None:
            return self.node(action["node"])
        return self.leader_hint or self.ids[0]

    def admin(self, node: str, op, op_id: str):
        """One request to one node. Records the reply. None if the node did not answer at all (it is down)."""
        try:
            outcome = self.cluster.admin(node, op, op_id, timeout=ADMIN_TIMEOUT_S)
        except Exception:
            return None
        rate = self.reply_loss.get(node)
        if rate and self.reply_rng.random() < rate:
            return None  # the node did the work and answered, but the answer is lost
        with self.lock:
            self.writes.setdefault(op_id, []).append((self.rel(), node, outcome))
        return outcome

    def register(self, op_id: str) -> None:
        with self.lock:
            self.writes.setdefault(op_id, [])

    def retrying(self, op, op_id: str) -> None:
        """The request of an administrator who does not give up: the same ID, to the leader, again until a final answer."""
        self.register(op_id)
        target = self.target()
        for attempt in range(MAX_TRIES):
            if self.stop.is_set():
                return
            outcome = self.admin(target, op, op_id)
            if outcome is not None and outcome.status in ("accepted", "rejected"):
                return
            target = outcome.leader if outcome is not None and outcome.code == "not_leader" and outcome.leader else (self.leader_hint or self.ids[(attempt + 1) % len(self.ids)])
            self.stop.wait(RETRY_PAUSE_S)

    def writer(self) -> None:
        load = self.sc.load
        interval = 1000.0 / load["writes_per_s"]
        k = 0
        while (k + 1) * interval <= load.get("until_ms", float("inf")) and self.sleep_until((k + 1) * interval):
            k += 1
            op, op_id = scenario_ops.load_request(load, self.zone, k)
            self.pool.submit(self.retrying, op, op_id)

    # --- the faults --------------------------------------------------------------------------

    def scheduler(self) -> None:
        for action in sorted(list(self.sc.setup) + list(self.sc.faults), key=lambda a: a["at"]):
            if not self.sleep_until(action["at"]):
                return
            self.fault_pool.submit(self.execute, action)  # a restart takes seconds and must not hold back the faults after it

    def execute(self, action: dict) -> None:
        command = action["do"]
        resolved = self.resolve(action)
        if resolved is None:  # nobody leads (or was killed) at this moment: the fault does not happen, and the log says so
            with self.lock:
                self.faults_log.append({"t": self.rel(), "do": command, "skipped": "no node for %s" % action["node"], **{k: v for k, v in action.items() if k not in ("at", "do")}})
            return
        action = resolved
        entry = {"t": self.rel(), "do": command, **{k: v for k, v in action.items() if k not in ("at", "do")}}
        with self.lock:
            self.faults_log.append(entry)
        try:
            if command in ("flood", "client_write"):
                getattr(self, "do_" + command)(action, entry)
            else:
                getattr(self, "do_" + command)(action)
        except Exception as failure:  # a fault that could not be applied is a failed scenario, not a crashed runner
            entry["error"] = "%s: %s" % (type(failure).__name__, failure)

    def up(self) -> list:
        return [i for i in self.ids if i not in self.down]

    def do_create_zone(self, action: dict) -> None:
        op, op_id = scenario_ops.create_zone_op(action)
        self.retrying(op, op_id)

    def do_write(self, action: dict) -> None:
        with self.lock:
            self.write_counter += 1
            counter = self.write_counter
        op, op_id = scenario_ops.write_op(action, counter)
        self.register(op_id)
        target = self.target(action)
        futures = [self.pool.submit(self.admin, target, op, op_id) for _ in range(action.get("tries", 1))]
        for f in futures:
            f.result()

    def do_client_write(self, action: dict, entry: dict) -> None:
        """An administrator's write through the failover client (A13), as the command line makes it: the node of the action is the one the
        administrator uses, asked first, and the others come after it. The client follows not_leader, moves on from a node that does not
        answer, and sends the same ID every time. The final answer is the reply of the write; the fault log keeps what each node said."""
        with self.lock:
            self.write_counter += 1
            counter = self.write_counter
        op, op_id = scenario_ops.write_op(action, counter)
        self.register(op_id)
        first = self.node(action["node"])
        key_id, secret = self.cluster._credentials
        order = [first] + [i for i in self.ids if i != first]
        nodes = [admin_client.Node(i, HOST, self.cluster.admin_port(i)) for i in order]
        client = admin_client.FailoverClient(nodes, key_id, secret, timeout=2.0, deadline=action.get("deadline_ms", 20_000) / 1000.0)
        answer, error = client.submit(op_id, admin.operation_to_text(op))
        entry["attempts"] = ["%s: %s" % (node.id, what) for node, what in client.attempts]
        if answer is None:
            entry["error"] = error
            return
        body = answer.body if isinstance(answer.body, dict) else {}
        fields = {k: body[k] for k in ("status", "code", "version", "index", "detail", "leader", "duplicate") if k in body}
        fields.setdefault("status", "unknown")
        fields.setdefault("code", "unknown")
        decided = client.attempts[-1][0].id if client.attempts else first
        with self.lock:
            self.writes.setdefault(op_id, []).append((self.rel(), decided, nodemod.AdminOutcome(**fields)))

    def do_partition(self, action: dict) -> None:
        self.cut([[self.node(n) for n in group] for group in action["groups"]])

    def do_isolate(self, action: dict) -> None:
        victim = self.node(action["node"])
        self.cut([[victim], [i for i in self.ids if i != victim]])

    def cut(self, groups: list) -> None:
        for group in groups:
            for node in group:
                self.net["blocks"][node] = [i for i in self.ids if i not in group]
        for node, peers in list(self.net["blocks"].items()):
            if node not in self.down:
                self.cluster.fault(node, {"do": "block", "peers": peers})

    def do_heal(self, action: dict) -> None:
        self.net["blocks"] = {}
        self.cluster.fault_all({"do": "heal"}, self.up())

    def do_loss(self, action: dict) -> None:
        self.net["loss"] = action["rate"]
        self.cluster.fault_all({"do": "loss", "rate": action["rate"]}, self.up())

    def do_duplicate(self, action: dict) -> None:
        self.net["duplicate"] = action["rate"]
        self.cluster.fault_all({"do": "duplicate", "rate": action["rate"]}, self.up())

    def do_delay(self, action: dict) -> None:
        self.net["delay"] = (action["min"], action["max"])
        self.cluster.fault_all({"do": "delay", "min": action["min"], "max": action["max"]}, self.up())

    def do_reply_loss(self, action: dict) -> None:
        self.reply_loss[self.node(action["node"])] = action["rate"]

    def do_kill(self, action: dict) -> None:
        node = self.node(action["node"])
        self.last_killed = node
        self.down.add(node)
        self.paused.discard(node)
        self.cluster.stop_node(node)

    def do_crash_at(self, action: dict) -> None:
        answer = self.cluster.fault(self.node(action["node"]), {"do": "crash_at", "point": action["point"], "nth": action.get("nth", 1)})
        if not answer.get("ok"):
            raise RuntimeError(answer.get("error"))

    def do_fail_after(self, action: dict) -> None:
        answer = self.cluster.fault(self.node(action["node"]), {"do": "fail_after", "writes": action["writes"]})
        if not answer.get("ok"):
            raise RuntimeError(answer.get("error"))

    def do_slow(self, action: dict) -> None:
        answer = self.cluster.fault(self.node(action["node"]), {"do": "slow", "ms": action["ms"]})
        if not answer.get("ok"):
            raise RuntimeError(answer.get("error"))

    def do_damage_disk(self, action: dict) -> None:
        node = self.node(action["node"])
        running = self.cluster.status(node)
        if running is not None and not running.get("stopped"):
            raise RuntimeError("the files of %s are not damaged while it runs: stop it first" % node)
        damage(FsFileStore(self.cluster.store_dir(node)), action["how"])

    def do_restart(self, action: dict) -> None:
        node = self.node(action["node"])
        if node not in self.down:
            if self.cluster.status(node) is not None:
                return  # it is running
            self.down.add(node)  # it ended by itself (a crash point) and nobody told the driver
        try:
            self.cluster.start_node(node)
            started = self.cluster.status(node)
            if started is not None and started.get("stopped"):  # the node came up and refused to start on its files; its status says why
                found = re.search(r"(damaged_\w+|unknown_format|wrong_node)", started["stopped"])
                with self.lock:
                    self.refused.add(node)
                    self.start_errors.append({"t": self.rel(), "node": node, "code": found.group(1) if found else "refused", "detail": started["stopped"][:200]})
                return
        except Exception as failure:  # the node refused to start on its files: its constructor raised RecoveryError
            text = str(failure)
            found = re.search(r"(damaged_\w+|unknown_format|wrong_node)", text)
            if found is None:
                raise
            with self.lock:
                self.start_errors.append({"t": self.rel(), "node": node, "code": found.group(1), "detail": text.strip().splitlines()[-1][:200]})
            return
        for command in self.replay(node):  # the new process knows no faults: tell it the ones that still hold
            self.cluster.fault(node, command)
        self.down.discard(node)

    def replay(self, node: str) -> list:
        net, commands = self.net, []
        if net["blocks"].get(node):
            commands.append({"do": "block", "peers": net["blocks"][node]})
        if net["loss"]:
            commands.append({"do": "loss", "rate": net["loss"]})
        if net["duplicate"]:
            commands.append({"do": "duplicate", "rate": net["duplicate"]})
        if net["delay"]:
            commands.append({"do": "delay", "min": net["delay"][0], "max": net["delay"][1]})
        if net["drift"].get(node, 1.0) != 1.0:
            commands.append({"do": "drift", "rate": net["drift"][node]})
        return commands

    def do_pause(self, action: dict) -> None:
        node = self.node(action["node"])
        self.paused.add(node)
        self.cluster.fault(node, {"do": "pause"})

    def do_resume(self, action: dict) -> None:
        node = self.node(action["node"])
        self.cluster.fault(node, {"do": "resume"})
        self.paused.discard(node)

    def do_drift(self, action: dict) -> None:
        node = self.node(action["node"])
        self.net["drift"][node] = action["rate"]
        self.cluster.fault(node, {"do": "drift", "rate": action["rate"]})

    def do_flood(self, action: dict, entry: dict) -> None:
        """Aim a load generator in another process at one node for ``duration_ms``, and meanwhile probe the node as an ordinary client would.
        The entry of the fault log gets what was sent and how many requests the node itself refused."""
        node, kind, seconds = self.node(action["node"]), action["kind"], action["duration_ms"] / 1000.0
        before = self.cluster.stats(node)
        if kind == "dns":
            port = self.cluster.dns_port(node)
            query = question_wire(self.zone if not self.sc.load else self.sc.load["names"][0], 1)
            process = flood.start_dns_flood(port, seconds, action["rate"], query)
            probe = lambda k: flood.dns_probe(port, query)
        else:
            port = self.cluster.admin_port(node)
            # A cluster whose endpoint takes signed requests gets a signed flood: an administrator who sends too much. An unsigned one would be
            # refused at the door and, after 20 failures, would get the address it shares with the probes refused for a minute (DS-03 8.6).
            credentials = getattr(self.cluster, "_credentials", None) if getattr(self.cluster, "signed_admin", False) else None
            process = flood.start_admin_flood(port, seconds, action["rate"], self.zone, credentials)
            make_probe = getattr(self.cluster, "admin_probe", None)  # a cluster whose endpoint takes signed requests probes as the administrator it has the keys of
            probe = (lambda k: make_probe(node, "probe-%d-%d" % (int(self.t0_wall_ms), k), self.zone)) if make_probe else (lambda k: flood.admin_probe(port, "probe-%d-%d" % (int(self.t0_wall_ms), k), self.zone))
        k, end = 0, time.monotonic() + seconds + action.get("probe_after_ms", 0) / 1000.0  # the probes go on after the flood to see the node recover
        while time.monotonic() < end and not self.stop.is_set():
            k += 1
            asked = self.rel()
            result = probe(k)
            with self.lock:
                self.probes.append({"t": asked, "node": node, "kind": kind, "result": result})
            self.stop.wait(0.1)
        output = flood.finish(process, 15.0)
        after = self.cluster.stats(node)
        if kind == "dns":
            delta = lambda key: after["dns"].get(key, 0) - before["dns"].get(key, 0)
            entry["sent"] = int(output) if output.isdigit() else 0
            entry["refused_by_node"] = delta("udp_queue_full")
            # What the node read, and what it sent back (an answer or a REFUSED) or failed to send: the rest it left with no answer.
            entry["read_by_node"] = delta("udp_received")
            entry["answered_by_node"] = delta("udp_sent") + delta("send_errors")
        else:
            counts = json.loads(output) if output.startswith("{") else {}
            entry["sent"] = sum(counts.values())
            entry["answers_by_status"] = counts
            # Explicit refusals: its own queue said rate_limited, or the HTTP answer was 429 or 503 (not ready, no leader). A 421 is the node
            # naming another leader: it lost the leadership under the flood, which is counted apart.
            entry["refused_by_node"] = after.get("admin_rate_limited", 0) - before.get("admin_rate_limited", 0) + counts.get("429", 0) + counts.get("503", 0)
            if getattr(self.cluster, "signed_admin", False):  # a request of the flood refused at the door (401) is an explicit refusal too
                entry["refused_by_node"] += counts.get("401", 0)

    def do_corrupt(self, action: dict) -> None:
        answer = self.cluster.fault(self.node(action["node"]), {"do": "corrupt", "zone": action["zone"], "name": action["name"], "value": action["value"]})
        if not answer.get("ok"):
            raise RuntimeError(answer.get("error"))


def _runtime_stats(run: _LiveRun) -> dict:
    """The runtime stats of each node that is up at the end: queues (now and the most that waited), the time of the fsyncs, frames dropped."""
    out = {}
    for node in run.ids:
        if node in run.down:
            continue
        try:
            stats = run.cluster.stats(node)
        except Exception as failure:  # the node is up and did not give its stats: the metrics of the run lack it, and the run says so
            run.observer_error("stats", node, failure, run.rel())
            continue
        keep = ("queues", "disk", "inbox_high_water", "inbox_dropped", "outbound_dropped", "send_errors", "admin_rate_limited", "recovered_entries")
        out[node] = {k: stats[k] for k in keep if k in stats} | ({"dns": {k: v for k, v in stats["dns"].items() if k != "rcodes"}} if "dns" in stats else {})
    return out


def _counters(run: _LiveRun) -> dict:
    """The counters of each node that is up at the end, summed over their labels (the name before the first comma of the key)."""
    out = {}
    for node in run.ids:
        if node in run.down:
            continue
        try:
            stats = run.cluster.stats(node)
        except Exception as failure:  # as in ``_runtime_stats``
            run.observer_error("counters", node, failure, run.rel())
            continue
        totals: dict = {}
        for key, value in stats.get("node", {}).items():
            name = key.split(",", 1)[0]
            totals[name] = totals.get(name, 0) + value
        out[node] = totals
    return out


def _history(run: _LiveRun, counters: dict | None = None) -> History:
    params = run.sc.params
    window = params.get("stale_window_ms", raft.Config().stale_window_ms)
    heartbeat = params.get("heartbeat_ms", raft.Config().heartbeat_ms)
    writes = {op_id: sorted(replies, key=lambda r: r[0]) for op_id, replies in run.writes.items()}
    return History(run.sc.name, run.sc.end, window, run.zone, tuple(run.ids), dict(run.aliases), sorted(run.queries, key=lambda q: q["t"]), run.samples, writes,
            sorted(run.faults_log, key=lambda f: f["t"]), run.sc.expect, start_errors=list(run.start_errors), stops=list(run.stops), counters=counters or {}, hint_every_ms=run.sc.params.get("hint_every_ms", 1000), runtime=_runtime_stats(run), probes=sorted(run.probes, key=lambda p: p["t"]), tolerance_ms=heartbeat + SAMPLE_MS)


def observer_result(run: _LiveRun) -> CheckResult | None:
    """A failed check if the observer failed while it watched the run (``_LiveRun.observer_error``), else None."""
    if not run.observer_errors:
        return None
    first = run.observer_errors[0]
    where = first["where"] + (" (%s)" % first["node"] if first["node"] else "")
    return CheckResult("observer", False, "%d failures of the observer, the first at t=%.0f in %s: %s" % (len(run.observer_errors), first["t"], where, first["error"]))


def run_scenario_live(scenario: Scenario, make_cluster, run_dir: str | None = None) -> Report:
    """Run a scenario on a group of real nodes and judge it. ``make_cluster(scenario, data_dir, run_dir)`` returns the (not yet started) group; the
    runner starts it, drives it and shuts it down, with its files in a directory of its own. With ``run_dir`` the files of the run are written
    there (``run_record``), the events of the nodes among them."""
    report = Report(scenario.name)
    if 3 not in scenario.levels:
        report.results.append(CheckResult("levels", False, "this scenario runs only at level %s" % ", ".join(str(l) for l in scenario.levels)))
        return report
    if run_dir is not None:
        from .run_record import check_new

        check_new(run_dir, any_events=True)  # before the run, which takes minutes: the nodes append to their event files, so an old directory would be mixed with this run
    data_dir = tempfile.mkdtemp(prefix="p18-scenario-")
    if run_dir is not None:
        os.makedirs(run_dir, exist_ok=True)
    cluster = make_cluster(scenario, data_dir, run_dir)
    try:
        cluster.start()
        run = _LiveRun(scenario, cluster)
        problem = run.start()
        if problem:
            report.results.append(CheckResult("start", False, problem))
            return report
        history = report.history = _history(run, _counters(run))
        judge(history, report)
        errors = [f for f in run.faults_log if "error" in f]
        for f in errors:
            report.results.append(CheckResult("fault %s" % f["do"], False, f["error"]))
        failed_observer = observer_result(run)
        if failed_observer is not None:  # the observer failed: what the judge saw is not the whole run, so the run does not pass as if it were
            report.results.append(failed_observer)
        report.stats = {"queries": len(run.queries), "requests": len(run.writes), "samples": len(run.samples), "faults": len(run.faults_log),
                        "observer_errors": run.observer_errors}
        if run_dir is not None:
            from .run_record import write_run

            write_run(run_dir, scenario, history, report, 3, None,
                      {"seed": scenario.seed, "backend": type(cluster).__name__, "clock": "wall ms since the epoch for the t of an event; every other time is ms since the stable start",
                       "t0_wall_ms": run.t0_wall_ms})
        return report
    finally:
        cluster.shutdown()
        shutil.rmtree(data_dir, ignore_errors=True)
