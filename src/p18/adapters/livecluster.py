"""A group of real nodes on this machine, each an operating-system process of ``p18.adapters.server``, driven the way the failure scenarios need
(component T3; docs/testing/test-plan.md sections 5 to 7). The standard library only.

    cluster = ProcessCluster(3, data_dir="/tmp/x", faults=True).start()
    leader = cluster.wait_for_leader()
    cluster.admin(leader, operation, "request-1")          # a signed HTTP request to the administrative endpoint
    cluster.fault(leader, {"do": "pause"})                 # on the control channel of the node (control.py)
    cluster.stop_node(leader)                              # SIGKILL: a crash
    cluster.start_node(leader)                             # a new process on the same files, ports and name
    cluster.shutdown()

What goes through the real interfaces and what does not. Writes go through the administrative endpoint, signed, as an administrator's would; DNS
is asked on the real UDP port (``observe`` asks the node itself, to learn the regime it answered in); the nodes talk to each other over TCP.
Faults and reading the status of a node go through the control channel, which a node has only when started for tests (``--faults``).

The surface is the one ``scenario_live`` needs, and the one ``RayCluster`` has, so a scenario runs on either.

Which executable a node is: ``python -m p18.adapters.server`` by default, or the command in ``node_command`` or in the environment variable
``P18_NODE_COMMAND`` (for example the Go node, ``native/bin/p18-node``). Any executable that keeps the interface of
docs/architecture/node-process.md can be driven: the same flags, the ready line, the exit statuses and the control channel.

A node that cannot start (its files cannot be trusted) or that stops itself (a write to its disk failed) exits with status 1 and says why on standard
error. ``start_node`` raises with that text for the first, and ``status`` returns a ``stopped`` view for the second, as the Ray actor does.
"""
from __future__ import annotations

import json
import os
import pathlib
import shlex
import signal
import socket
import subprocess
import sys
import time

from p18.core import admin, node as nodemod, raft

from . import deploy
from .admin_client import AdminClient, read_credentials
from .control import ControlClient

SRC = str(pathlib.Path(__file__).resolve().parents[2])
HOST = "127.0.0.1"
START_TIMEOUT_S = 20.0
_RAFT_FIELDS = tuple(raft.Config.__dataclass_fields__)
NODE_COMMAND_ENV = "P18_NODE_COMMAND"


def resolve_node_command(command=None) -> list:
    """The command that starts one node, before its flags: ``command`` (a list, or a string split as a shell would), else ``P18_NODE_COMMAND``,
    else the Python node of this repository."""
    if command is None:
        command = os.environ.get(NODE_COMMAND_ENV) or None
    if command is None:
        return [sys.executable, "-m", "p18.adapters.server"]
    parts = shlex.split(command) if isinstance(command, str) else list(command)
    if not parts:
        raise ValueError("the node command is empty")
    return parts


def free_ports(count: int, host: str = HOST) -> list:
    """Ports that are free for both UDP and TCP right now."""
    found, held = [], []
    while len(found) < count:
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            udp.bind((host, 0))
            tcp.bind((host, udp.getsockname()[1]))
        except OSError:
            udp.close()
            tcp.close()
            continue
        if udp.getsockname()[1] in found:
            udp.close()
            tcp.close()
            continue
        found.append(udp.getsockname()[1])
        held += [udp, tcp]
    for s in held:  # held until all are chosen, so the same port is not chosen twice
        s.close()
    return found


class ProcessCluster:
    def __init__(self, size: int = 3, cluster: str = "scn", raft_config: raft.Config | None = None, data_dir: str | None = None, faults: bool = False,
                 fault_seed: int | None = None, events_dir: str | None = None, node_options: dict | None = None, node_command=None, **ignored) -> None:
        if data_dir is None:
            raise ValueError("a cluster of processes keeps its files in a directory: pass data_dir")
        self.cluster, self.data_dir = cluster, data_dir
        self.raft_config = raft_config or raft.Config()
        self.faults, self.fault_seed, self.events_dir = faults, fault_seed, events_dir
        self.node_options = dict(node_options or {})
        self.node_command = resolve_node_command(node_command)
        self._founders: set = set()
        self.ids = ["n%d" % i for i in range(size)]
        ports = free_ports(size * 4)
        self.ports = ports[:size]                                  # DNS, UDP and TCP
        self.admin_ports = ports[size:2 * size]
        self.peer_ports = ports[2 * size:3 * size]
        self.control_ports = ports[3 * size:]
        self.keys_dir = os.path.join(data_dir, "keys")
        self.procs: dict = {}
        self._logs: list = []
        self._clients: dict = {}
        self._ready_mark: dict = {}  # node -> where in its output file the current process began, so an old process's words are not read as the new one's
        self._started = False

    # --- the group ---------------------------------------------------------------------------

    def start(self, timeout: float = 60.0) -> "ProcessCluster":
        os.makedirs(self.data_dir, exist_ok=True)
        deploy.make_keys(self.data_dir)  # keys/cluster.key, keys/admin-keys.json, keys/root.json
        token = os.path.join(self.keys_dir, "control.token")
        if not os.path.exists(token):
            fd = os.open(token, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.write(fd, os.urandom(24).hex().encode("ascii"))
            os.close(fd)
        with open(token, encoding="ascii") as handle:
            self._token = handle.read().strip()
        with open(os.path.join(self.keys_dir, "root.json"), "rb") as handle:
            (key_id, secret), _ = read_credentials(handle.read())
        self._credentials = (key_id, secret)
        self._founders = set(self.ids)  # the first start of the group: every node is a founder (``server --bootstrap``)
        for node in self.ids:
            self._spawn(node)
        end = time.monotonic() + timeout
        for node in self.ids:
            self._await_ready(node, max(1.0, end - time.monotonic()))
        self._started = True
        return self

    def shutdown(self) -> None:
        for node, proc in list(self.procs.items()):
            if proc.poll() is None:
                proc.send_signal(signal.SIGKILL)
        for proc in self.procs.values():
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        for log in self._logs:
            log.close()
        self._logs = []
        self._started = False

    def store_dir(self, node_id: str) -> str:
        """Where the node keeps its term, vote, log and snapshots: what a test damages while the node is down."""
        return os.path.join(self.data_dir, node_id, "store")

    # --- a node ------------------------------------------------------------------------------

    def _command(self, node: str) -> list:
        index = self.ids.index(node)
        a = self.node_command + ["--id", node, "--cluster", self.cluster, "--data", os.path.join(self.data_dir, node),
             "--cluster-key-file", os.path.join(self.keys_dir, "cluster.key"), "--admin-keys", os.path.join(self.keys_dir, "admin-keys.json"),
             "--peer-listen", "%s:%d" % (HOST, self.peer_ports[index]), "--dns", "%s:%d" % (HOST, self.ports[index]),
             "--admin", "%s:%d" % (HOST, self.admin_ports[index]), "--quiet"]
        for other in self.ids:
            if other != node:
                a += ["--peer", "%s=%s:%d" % (other, HOST, self.peer_ports[self.ids.index(other)])]
        default = raft.Config()
        for name in _RAFT_FIELDS:
            value = getattr(self.raft_config, name)
            if value != getattr(default, name):
                a += ["--raft", "%s=%d" % (name, value)]
        for name, value in self.node_options.items():
            if name == "max_write_rate" and value is None:
                value = 0  # no limit, as ``server`` reads it
            a += ["--file-option" if name == "segment_size" else "--node-option", "%s=%d" % (name, value)]
        if node in self._founders:
            a.append("--bootstrap")
        if self.events_dir:
            a += ["--events", os.path.join(self.events_dir, "events-%s.jsonl" % node)]
        if self.faults:
            seed = 0 if self.fault_seed is None else self.fault_seed * 100 + index
            a += ["--faults", "--fault-seed", str(seed), "--control", "%s:%d" % (HOST, self.control_ports[index]),
                  "--control-token-file", os.path.join(self.keys_dir, "control.token")]
        return a

    def _spawn(self, node: str) -> None:
        log = open(os.path.join(self.data_dir, node + ".out"), "ab")
        self._logs.append(log)
        self.procs[node] = subprocess.Popen(self._command(node), stdout=log, stderr=subprocess.STDOUT,
                                            env={"PYTHONPATH": SRC, "PATH": os.environ.get("PATH", "")})

    def _output(self, node: str) -> str:
        try:
            with open(os.path.join(self.data_dir, node + ".out"), "rb") as handle:
                return handle.read().decode("utf-8", "replace")
        except OSError:
            return ""

    def _await_ready(self, node: str, timeout: float) -> None:
        proc, end, mark = self.procs[node], time.monotonic() + timeout, self._ready_mark.get(node, 0)
        while time.monotonic() < end:
            if proc.poll() is not None:
                raise RuntimeError("the node %s did not start (status %s): %s" % (node, proc.returncode, self._output(node)[mark:].strip()[-600:]))
            if '"event": "ready"' in self._output(node)[mark:]:
                return
            time.sleep(0.05)
        raise RuntimeError("the node %s did not say it was ready within %d s: %s" % (node, timeout, self._output(node)[mark:].strip()[-600:]))

    def stop_node(self, node_id: str) -> None:
        """SIGKILL: the node is down until ``start_node``."""
        proc = self.procs.get(node_id)
        if proc is not None and proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
        if proc is not None:
            proc.wait()

    kill = stop_node

    def start_node(self, node_id: str, timeout: float = START_TIMEOUT_S) -> None:
        """A new process on the same files, name and ports. Raises ``RuntimeError`` with what the process said if it does not start (for
        instance because its files cannot be trusted)."""
        old = self.procs.get(node_id)
        if old is not None and old.poll() is None:
            old.send_signal(signal.SIGKILL)
            old.wait()
        self._ready_mark[node_id] = len(self._output(node_id))
        self._founders.discard(node_id)  # this node ran before: with its files it is the same node, and without them it joins (DS-03 6.5)
        self._spawn(node_id)
        self._await_ready(node_id, timeout)

    # --- reading a node ----------------------------------------------------------------------

    def _control(self, node_id: str) -> ControlClient:
        client = self._clients.get(node_id)
        if client is None:
            client = self._clients[node_id] = ControlClient(HOST, self.control_ports[self.ids.index(node_id)], self._token)
        return client

    def dns_port(self, node_id: str) -> int:
        return self.ports[self.ids.index(node_id)]

    def admin_port(self, node_id: str) -> int:
        return self.admin_ports[self.ids.index(node_id)]

    def _stopped_reason(self, node_id: str):
        """The reason a node that exited gave for stopping itself, from its output; None if it was killed or never said."""
        proc = self.procs.get(node_id)
        if proc is None or proc.poll() is None:
            return None
        tail = self._output(node_id)[self._ready_mark.get(node_id, 0):]
        for line in reversed(tail.splitlines()):
            if line.startswith("error: the node stopped: "):
                return line[len("error: the node stopped: "):]
        return None

    def status(self, node_id: str, timeout: float = 5.0):
        """The status view of the node, ``{"stopped": reason, ...}`` for a node that stopped itself, and None for a node that is down or paused. A group
        started for tests reads it on the control channel; any other group asks the signed endpoint, as an administrator does."""
        proc = self.procs.get(node_id)
        if proc is None:
            return None
        if proc.poll() is not None:
            reason = self._stopped_reason(node_id)
            return {"node": node_id, "role": None, "regime": "down", "stopped": reason} if reason else None
        try:
            if not self.faults:  # no control channel: ask as an administrator does, with a signed request
                answer, _ = self.client(node_id, timeout + 1.0).status()
                return answer.body if answer is not None and answer.status == 200 else None
            return self._control(node_id).call("status", timeout + 1.0, wait=timeout)
        except (OSError, RuntimeError, ValueError):
            return None

    def statuses(self) -> dict:
        return {node_id: self.status(node_id) for node_id in self.ids}

    def leader(self):
        leaders = [(s["term"], i) for i, s in self.statuses().items() if s and s.get("role") == "leader"]
        return max(leaders)[1] if leaders else None

    def wait_until(self, condition, timeout: float = 30.0, step: float = 0.1) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if condition():
                return True
            time.sleep(step)
        return condition()

    def wait_for_leader(self, timeout: float = 30.0):
        self.wait_until(lambda: self.leader() is not None, timeout)
        return self.leader()

    def all_fresh(self, ids=None) -> bool:
        statuses = self.statuses()
        return all(statuses[i] and statuses[i].get("regime") == "fresh" for i in (ids or self.ids))

    def stats(self, node_id: str):
        self._need_control()
        return self._control(node_id).call("stats", 6.0)

    def _need_control(self) -> None:
        if not self.faults:
            raise RuntimeError("this group was started without faults, so its nodes have no control channel")

    def observe(self, node_id: str, wire: bytes, timeout: float = 1.0):
        """The reply of the node to a DNS query, as ``{"reply": bytes, "regime": ..., "divergent": ...}``, or None if the node answered nothing."""
        self._need_control()
        seen = self._control(node_id).call("observe", timeout, wire=wire.hex())
        return None if seen is None else {**seen, "reply": bytes.fromhex(seen["reply"])}

    # --- writing and faults ------------------------------------------------------------------

    def client(self, node_id: str, timeout: float = 10.0) -> AdminClient:
        """A signing client of the administrative endpoint of one node, with the credentials of this group."""
        key_id, secret = self._credentials
        return AdminClient(HOST, self.admin_port(node_id), key_id, secret, timeout=timeout)

    def admin(self, node_id: str, op, op_id: str, principal: str = "admin", timeout: float = 10.0) -> nodemod.AdminOutcome:
        """A signed write to the administrative endpoint of one node. Raises ``OSError`` if the node does not answer at all."""
        answer, error = self.client(node_id, timeout).submit(op_id, admin.operation_to_text(op))
        if answer is None:
            raise OSError(error)
        body = answer.body if isinstance(answer.body, dict) else {}
        fields = {k: body[k] for k in ("status", "code", "version", "index", "detail", "leader", "duplicate") if k in body}
        fields.setdefault("status", "unknown")
        fields.setdefault("code", "unknown")
        return nodemod.AdminOutcome(**fields)

    signed_admin = True  # the endpoint takes signed requests only

    def admin_probe(self, node_id: str, op_id: str, zone: str, timeout: float = 2.0) -> str:
        """One signed administrative write, as a client of the node would make it while it is flooded: ``ok`` when the node decided (accepted, rejected
        or named the leader), ``refused`` when it shed the request (429 or 503), ``error`` for another answer, ``timeout`` for none."""
        op = {"kind": "put_rrset", "zone": zone, "name": "probe", "type": "A", "ttl": 60, "rdata": ["192.0.2.10"]}
        answer, _ = self.client(node_id, timeout).submit(op_id, op)
        if answer is None:
            return "timeout"
        if answer.status in (200, 409, 421):
            return "ok"
        return "refused" if answer.status in (429, 503) else "error"

    def fault(self, node_id: str, command: dict, timeout: float = 10.0) -> dict:
        """A fault command to one node; ``{"ok": False, ...}`` if it could not be applied. See ``faults``."""
        try:
            self._need_control()
            return self._control(node_id).call("fault", timeout, command=command)
        except (OSError, RuntimeError, ValueError) as failure:
            return {"ok": False, "error": "%s: %s" % (type(failure).__name__, failure)}

    def fault_all(self, command: dict, nodes=None, timeout: float = 10.0) -> dict:
        return {node_id: self.fault(node_id, command, timeout) for node_id in (nodes or self.ids)}

    def partition(self, groups) -> None:
        for group in groups:
            for node_id in group:
                self.fault(node_id, {"do": "block", "peers": [i for i in self.ids if i not in group]})

    def heal(self) -> None:
        for node_id in self.ids:
            self.fault(node_id, {"do": "heal"})
