"""Starts a group of nodes as Ray actors on this machine and drives them (component A3).

    cluster = RayCluster(3, data_dir="/var/lib/p18").start()
    leader = cluster.wait_for_leader()
    cluster.admin(leader, operation, "request-1")
    # dig @127.0.0.1 -p <cluster.dns_port(i)> ...
    cluster.kill(leader)        # Ray restarts the actor; with data_dir it reads its term, vote and log back
    cluster.shutdown()

With ``admin_keys`` (the path of a key file made by ``p18.adapters.admin_keys``) every node serves the administrative
endpoint and takes signed requests only, from ``p18.adapters.admin_client``. ``admin()`` below does not go through
that endpoint: it is the operator's own call on Ray's channel, which delivery 1 trusts (DS-03 8.7).

Ray needs a short temporary directory (its sockets have a length limit), so ``RAY_TMPDIR`` defaults to ``/tmp/rt``.
It is a test and demonstration launcher for one machine; a deployment over several machines would place the actors
with a scheduling strategy and give each its own disk.
"""
from __future__ import annotations

import os
import pathlib
import signal
import socket
import time

from p18.core import node as nodemod, ops, raft

from .ray_node import NAMESPACE, actor_name, make_actor_class, make_spec


def free_ports(count: int, host: str = "127.0.0.1") -> list:
    """Ports that are free for both UDP and TCP right now."""
    found = []
    while len(found) < count:
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            udp.bind((host, 0))
            tcp.bind((host, udp.getsockname()[1]))
            found.append(udp.getsockname()[1])
        except OSError:
            continue
        finally:
            udp.close()
            tcp.close()
    return found


class RayCluster:
    def __init__(self, size: int = 3, cluster: str = "p18", raft_config: raft.Config | None = None, key: bytes | None = None,
                 dns_host: str = "127.0.0.1", dns_ports=None, num_cpus: int = 8, data_dir: str | None = None,
                 admin: bool = False, admin_keys: str | None = None, faults: bool = False, fault_seed: int | None = None, events_dir: str | None = None, node_options: dict | None = None) -> None:
        import ray

        self.ray = ray
        self.cluster, self.key, self.num_cpus, self.data_dir = cluster, key, num_cpus, data_dir  # data_dir: where nodes keep their files
        self.raft_config = raft_config or raft.Config()
        self.ids = ["n%d" % i for i in range(size)]
        self.dns_host = dns_host
        self.ports = list(dns_ports) if dns_ports else free_ports(size, dns_host)
        self.admin_keys = os.path.abspath(admin_keys) if admin_keys else None  # the actors may run in another directory
        admin = admin or self.admin_keys is not None
        self.admin_ports = free_ports(size, dns_host) if admin else [None] * size  # an HTTP port per node, when asked for
        self.faults, self.fault_seed = faults, fault_seed  # nodes take ``fault`` commands (docs/testing/test-plan.md section 7)
        self.events_dir = events_dir  # nodes write events-<node>.jsonl there
        self.node_options = node_options or {}  # snapshot_every, log_keep, hint_every_ms, segment_size
        self.specs: dict = {}
        self.actor_class = None
        self.actors: dict = {}
        self._started = False

    def start(self, timeout: float = 60.0) -> "RayCluster":
        ray = self.ray
        os.environ.setdefault("RAY_TMPDIR", "/tmp/rt")
        os.makedirs(os.environ["RAY_TMPDIR"], exist_ok=True)
        src = str(pathlib.Path(__file__).resolve().parents[2])
        ray.init(num_cpus=self.num_cpus, include_dashboard=False, namespace=NAMESPACE, ignore_reinit_error=True, logging_level="WARNING",
                 _temp_dir=os.environ["RAY_TMPDIR"], runtime_env={"env_vars": {"PYTHONPATH": src}})
        self.actor_class = make_actor_class(ray)
        for index, (node_id, port) in enumerate(zip(self.ids, self.ports)):
            peers = [i for i in self.ids if i != node_id]
            fault_seed = None if self.fault_seed is None else self.fault_seed * 100 + index
            self.specs[node_id] = make_spec(self.cluster, node_id, peers, self.dns_host, port, self.raft_config, self.key, self.data_dir, self.admin_ports[index], self.admin_keys, self.faults, fault_seed, self.events_dir, self.node_options)
            self.actors[node_id] = self._create(node_id)
        self._started = True  # from here shutdown() stops Ray, also if a node does not come up
        self._wait_for_actors(timeout)
        return self

    PORT_TRIES = 5

    def _wait_for_actors(self, timeout: float) -> None:
        """Wait until every actor answers. The ports were free when they were chosen, but another process may take one before the actor binds it
        (``Address already in use``): that node is given new ports and started again, up to ``PORT_TRIES`` times, before the start fails."""
        end = time.monotonic() + timeout
        pending = list(self.ids)
        for attempt in range(self.PORT_TRIES):
            collided = []
            for node_id in pending:
                try:
                    self.ray.get(self.actors[node_id].ping.remote(), timeout=max(1.0, end - time.monotonic()))
                except Exception as failure:
                    if "Address already in use" not in str(failure) or attempt == self.PORT_TRIES - 1:
                        raise
                    collided.append(node_id)
            if not collided:
                return
            for node_id in collided:
                self._replace_ports(node_id)
                try:
                    self.ray.kill(self.actors[node_id], no_restart=True)
                except Exception:
                    pass
                self.actors[node_id] = self._create_again(node_id)
            pending = collided

    def _replace_ports(self, node_id: str) -> None:
        """New free ports for one node, different from every port of the group."""
        index = self.ids.index(node_id)
        taken = set(self.ports) | {p for p in self.admin_ports if p}
        while True:
            fresh = free_ports(2 if self.admin_ports[index] is not None else 1, self.dns_host)
            if not set(fresh) & taken:
                break
        self.ports[index] = self.specs[node_id]["dns_port"] = fresh[0]
        if self.admin_ports[index] is not None:
            self.admin_ports[index] = self.specs[node_id]["admin_port"] = fresh[1]

    def _create_again(self, node_id: str):
        """A new actor with the name of one that died in its creation: Ray may need a moment to release the name."""
        end = time.monotonic() + 10
        while True:
            try:
                return self._create(node_id)
            except ValueError:  # the name is still taken
                if time.monotonic() > end:
                    raise
                time.sleep(0.2)

    def _create(self, node_id: str):
        options = {"max_restarts": 0} if self.faults else {}  # a node a test crashed, or that refused to start, stays down until ``start_node``
        return self.actor_class.options(name=actor_name(self.cluster, node_id), namespace=NAMESPACE, **options).remote(self.specs[node_id])

    def shutdown(self) -> None:
        if self._started:
            self.ray.shutdown()
            self._started = False

    # --- driving the nodes -------------------------------------------------------------------

    def dns_port(self, node_id: str) -> int:
        return self.ports[self.ids.index(node_id)]

    def admin_port(self, node_id: str):
        return self.admin_ports[self.ids.index(node_id)]

    def status(self, node_id: str, timeout: float = 5.0):
        """The status view of the node, or None if its actor is down, restarting or did not answer in time. Any other failure is raised: it is not a
        node that is down, and the observer of a scenario counts it as its own (``scenario_live._LiveRun.observer_error``)."""
        try:
            return self.ray.get(self.actors[node_id].read.remote("status", None, None, timeout), timeout=timeout + 1.0)
        except (self.ray.exceptions.RayActorError, self.ray.exceptions.GetTimeoutError):
            return None  # the actor is down or restarting, or it did not answer in time

    def observe(self, node_id: str, wire: bytes, timeout: float = 1.0):
        """The reply of the node to a DNS query and the regime it answered in (``None`` if it answered nothing). Raises if the actor is down."""
        return self.ray.get(self.actors[node_id].observe.remote(wire), timeout=timeout)

    def store_dir(self, node_id: str) -> str:
        """Where the node keeps its term, vote, log and snapshots: what a test damages while the node is down."""
        return os.path.join(self.data_dir, node_id)

    def statuses(self) -> dict:
        return {node_id: self.status(node_id) for node_id in self.ids}

    def leader(self):
        leaders = [(s["term"], i) for i, s in self.statuses().items() if s and s["role"] == "leader"]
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
        return all(statuses[i] and statuses[i]["regime"] == "fresh" for i in (ids or self.ids))

    def admin(self, node_id: str, op, op_id: str, principal: str = "admin", timeout: float = 10.0) -> nodemod.AdminOutcome:
        data = self.ray.get(self.actors[node_id].admin.remote(ops.encode(op), op_id, principal, timeout), timeout=timeout + 5)
        fields = {k: data[k] for k in ("status", "code", "version", "index", "detail", "leader", "duplicate") if k in data}
        return nodemod.AdminOutcome(**fields)

    def _sigkill(self, node_id: str) -> bool:
        """End the worker process of a node with SIGKILL, from the driver (the workers are on this machine). ``ray.kill`` is asynchronous: calls sent a
        few milliseconds after it are still served by the old process, so it is not a crash (initial experiment, section 5). False if the process could
        not be found, which is the case of a node that is already down."""
        try:
            pid = self.ray.get(self.actors[node_id].pid.remote(), timeout=2.0)
            os.kill(pid, signal.SIGKILL)
            return True
        except Exception:  # the actor is dead or not answering, or the process is gone already
            return False

    def kill(self, node_id: str) -> None:
        """Crash the actor's process (SIGKILL). Ray starts it again, with an empty memory and the same name and DNS port."""
        if not self._sigkill(node_id):
            self.ray.kill(self.actors[node_id], no_restart=False)

    def stop_node(self, node_id: str) -> None:
        """Crash the actor's process (SIGKILL) and do not start it again: the node is down until ``start_node``. ``ray.kill`` then tells Ray not to
        restart it and frees its name."""
        self._sigkill(node_id)
        self.ray.kill(self.actors[node_id], no_restart=True)

    def start_node(self, node_id: str, timeout: float = 30.0) -> None:
        """Start a node that ``stop_node`` stopped: a new process with the same name, spec and DNS port. With ``data_dir`` it reads its
        term, vote and log back from its files. Returns when the actor answers."""
        end = time.monotonic() + timeout
        self.specs[node_id]["bootstrap"] = False  # this node ran before: with its files it is the same node, and without them it joins
        while True:
            try:
                self.actors[node_id] = self._create(node_id)
                self.ray.get(self.actors[node_id].ping.remote(), timeout=max(1.0, end - time.monotonic()))
                return
            except Exception as failure:  # Ray may still hold the name of an actor that died by itself (a crash point): clear it and try again
                if not isinstance(failure, ValueError) and "already taken" not in str(failure):
                    raise
                try:
                    self.ray.kill(self.actors[node_id], no_restart=True)
                except Exception:
                    pass
                if time.monotonic() > end:
                    raise
                time.sleep(0.2)

    def stats(self, node_id: str):
        return self.ray.get(self.actors[node_id].stats.remote(), timeout=5)

    # --- faults ------------------------------------------------------------------------------

    def fault(self, node_id: str, command: dict, timeout: float = 10.0) -> dict:
        """Send a fault command to one node; ``{"ok": False, ...}`` if it could not be applied. See ``faults``."""
        try:
            return self.ray.get(self.actors[node_id].fault.remote(command), timeout=timeout)
        except Exception as failure:  # the actor is down: the command did not reach it
            return {"ok": False, "error": "%s: %s" % (type(failure).__name__, failure)}

    def fault_all(self, command: dict, nodes=None, timeout: float = 10.0) -> dict:
        """Send one command to several nodes at once. Returns ``{node: answer}``."""
        ids = list(nodes or self.ids)
        refs = {i: self.actors[i].fault.remote(command) for i in ids}
        answers = {}
        for node_id, ref in refs.items():
            try:
                answers[node_id] = self.ray.get(ref, timeout=timeout)
            except Exception as failure:
                answers[node_id] = {"ok": False, "error": "%s: %s" % (type(failure).__name__, failure)}
        return answers

    def partition(self, groups) -> None:
        """Nodes in different groups cannot talk: each node blocks the nodes outside its own group."""
        for group in groups:
            for node_id in group:
                self.fault(node_id, {"do": "block", "peers": [i for i in self.ids if i not in group]})

    def heal(self) -> None:
        for node_id in self.ids:
            self.fault(node_id, {"do": "heal"})
