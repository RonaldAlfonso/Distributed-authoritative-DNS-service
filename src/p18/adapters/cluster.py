"""Starts a group of nodes as Ray actors on this machine and drives them (component A3).

    cluster = RayCluster(3, data_dir="/var/lib/p18").start()
    leader = cluster.wait_for_leader()
    cluster.admin(leader, operation, "request-1")
    # dig @127.0.0.1 -p <cluster.dns_port(i)> ...
    cluster.kill(leader)        # Ray restarts the actor; with data_dir it reads its term, vote and log back
    cluster.shutdown()

Ray needs a short temporary directory (its sockets have a length limit), so ``RAY_TMPDIR`` defaults to ``/tmp/rt``.
It is a test and demonstration launcher for one machine; a deployment over several machines would place the actors
with a scheduling strategy and give each its own disk.
"""
from __future__ import annotations

import os
import pathlib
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
                 admin: bool = False, faults: bool = False) -> None:
        import ray

        self.ray = ray
        self.cluster, self.key, self.num_cpus, self.data_dir = cluster, key, num_cpus, data_dir  # data_dir: where nodes keep their files
        self.raft_config = raft_config or raft.Config()
        self.ids = ["n%d" % i for i in range(size)]
        self.dns_host = dns_host
        self.ports = list(dns_ports) if dns_ports else free_ports(size, dns_host)
        self.admin_ports = free_ports(size, dns_host) if admin else [None] * size  # an HTTP port per node, when asked for
        self.faults = faults  # nodes take ``fault`` commands (docs/testing/test-plan.md section 7)
        self.actors: dict = {}
        self._started = False

    def start(self, timeout: float = 60.0) -> "RayCluster":
        ray = self.ray
        os.environ.setdefault("RAY_TMPDIR", "/tmp/rt")
        os.makedirs(os.environ["RAY_TMPDIR"], exist_ok=True)
        src = str(pathlib.Path(__file__).resolve().parents[2])
        ray.init(num_cpus=self.num_cpus, include_dashboard=False, namespace=NAMESPACE, ignore_reinit_error=True, logging_level="WARNING",
                 _temp_dir=os.environ["RAY_TMPDIR"], runtime_env={"env_vars": {"PYTHONPATH": src}})
        actor_class = make_actor_class(ray)
        for node_id, port in zip(self.ids, self.ports):
            peers = [i for i in self.ids if i != node_id]
            spec = make_spec(self.cluster, node_id, peers, self.dns_host, port, self.raft_config, self.key, self.data_dir, self.admin_ports[self.ids.index(node_id)], self.faults)
            self.actors[node_id] = actor_class.options(name=actor_name(self.cluster, node_id), namespace=NAMESPACE).remote(spec)
        ray.get([a.ping.remote() for a in self.actors.values()], timeout=timeout)
        self._started = True
        return self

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
        try:
            return self.ray.get(self.actors[node_id].read.remote("status"), timeout=timeout)
        except Exception:
            return None  # the actor is down or restarting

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

    def kill(self, node_id: str) -> None:
        """Kill the actor's process. Ray starts it again, with an empty memory and the same name and DNS port."""
        self.ray.kill(self.actors[node_id], no_restart=False)

    def stats(self, node_id: str):
        return self.ray.get(self.actors[node_id].stats.remote(), timeout=5)

    # --- faults ------------------------------------------------------------------------------

    def fault(self, node_id: str, command: dict, timeout: float = 10.0) -> dict:
        """Send a fault command to one node; ``{"ok": False, ...}`` if it could not be applied. See ``faults``."""
        try:
            return self.ray.get(self.actors[node_id].fault.remote(command), timeout=timeout)
        except Exception as failure:  # the actor is down: the command did not reach it
            return {"ok": False, "error": "%s: %s" % (type(failure).__name__, failure)}

    def partition(self, groups) -> None:
        """Nodes in different groups cannot talk: each node blocks the nodes outside its own group."""
        for group in groups:
            for node_id in group:
                self.fault(node_id, {"do": "block", "peers": [i for i in self.ids if i not in group]})

    def heal(self) -> None:
        for node_id in self.ids:
            self.fault(node_id, {"do": "heal"})
