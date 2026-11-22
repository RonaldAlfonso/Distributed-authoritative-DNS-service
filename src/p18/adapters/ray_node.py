"""A node as a Ray actor (component A2; docs/architecture/architecture.md section 4.4).

The actor is a thin shell around ``NodeRuntime``: it builds the runtime from a plain ``spec`` dict, gives it a
transport made of calls to the other actors, and exposes a few methods. All the logic lives in the core.

- **Actors are named**, and a node finds its peers by name the first time it sends to them. A handle to a named
  actor stays valid when Ray restarts that actor, so nobody has to be re-wired after a crash.
- **Frames travel as calls**: ``peer.deliver.remote(frame)``, fire and forget. A frame sent to an actor that is down
  is lost, which is what the protocol assumes of a network. The call returns in well under a millisecond.
- **The actor is threaded** (``max_concurrency``), so that ``deliver`` calls from peers are never queued behind an
  ``admin`` call that is waiting for the very replication those frames carry.
- **A restart is a new process with the same ``spec``** and an empty memory: it gets a new ``boot`` time and binds the
  same DNS port. With ``data_dir`` in the spec the node reads its term, vote and log back from its files (layer L2) and
  catches up from the leader's commit. Without it the disk is in memory and the restart is blank, which is safe for one
  failure at a time in a group of 3 or more but loses the vote.

Everything passes through Ray as bytes and plain dicts, never as dataclasses with slots, so no pickling
surprises: an operation travels as its canonical JSON and an outcome as a dict.

**Administration.** With ``admin_keys`` in the spec the actor reads that key file at start, and its HTTP endpoint takes
signed requests only (DS-03 8.2); a bad file stops the start. The ``admin`` method below is the driver's own path and is
not signed: it travels on Ray's channel, which delivery 1 trusts (DS-03 8.7).
"""
from __future__ import annotations

import dataclasses
import os
import random
import time

from p18.core import node as nodemod, ops, raft
from p18.core.names import parse_name

from .admin_http import load_keys
from .runtime import NodeRuntime
from .storage_fs import FsFileStore
from .storage_mem import MemFileStore

NAMESPACE = "p18"
ACTOR_OPTIONS = {"max_restarts": -1, "max_task_retries": 0, "max_concurrency": 32, "num_cpus": 0.25}


def actor_name(cluster: str, node_id: str) -> str:
    return "%s-%s" % (cluster, node_id)


def make_spec(cluster: str, node_id: str, peers, dns_host: str, dns_port: int, raft_config: raft.Config | None = None, key: bytes | None = None,
              data_dir: str | None = None, admin_port: int | None = None, admin_keys: str | None = None) -> dict:
    """``admin_keys`` is the path of ``admin-keys.json`` on the machine where the actor runs: with it the
    administrative endpoint takes signed requests only."""
    return {
        "cluster": cluster,
        "node_id": node_id,
        "peers": list(peers),
        "dns_host": dns_host,
        "dns_port": dns_port,
        "raft": dataclasses.asdict(raft_config or raft.Config()),
        "key": key.hex() if key else None,
        "data_dir": data_dir,
        "admin_port": admin_port,
        "admin_keys": admin_keys,
    }


class RayTransport:
    """The ``Transport`` port made of calls to the peers' actors."""

    def __init__(self, ray, cluster: str) -> None:
        self._ray, self._cluster = ray, cluster
        self._handles: dict = {}

    def send(self, dst: str, frame: bytes) -> None:
        handle = self._handles.get(dst)
        try:
            if handle is None:
                handle = self._handles[dst] = self._ray.get_actor(actor_name(self._cluster, dst), namespace=NAMESPACE)
            handle.deliver.remote(frame)
        except Exception:  # the peer does not exist yet, or Ray refused: the frame is lost, like on any network
            self._handles.pop(dst, None)


def make_actor_class(ray):
    """The actor class, made once Ray is known (so this module can be imported without it)."""

    @ray.remote(**ACTOR_OPTIONS)
    class NodeActor:
        def __init__(self, spec: dict) -> None:
            peers = tuple(spec["peers"])
            config = nodemod.NodeConfig(
                spec["cluster"], spec["node_id"], peers, boot_ms=int(time.time() * 1000), key=bytes.fromhex(spec["key"]) if spec["key"] else None,
                raft=raft.Config(**spec["raft"]),
            )
            seed = hash((spec["node_id"], time.time_ns()))
            rng = random.Random(seed)
            # With a data directory the node keeps its term, vote and log in files, so a restart reads them back. Without
            # one the disk is in memory and a restart is blank.
            files = FsFileStore(os.path.join(spec["data_dir"], spec["node_id"])) if spec.get("data_dir") else MemFileStore()
            # A bad key file stops the start: the node must not take other permissions than the operator meant.
            keys = None
            if spec.get("admin_keys"):
                keys, error = load_keys(spec["admin_keys"])
                if error is not None:
                    raise ValueError(error)
            admin_host = spec["dns_host"] if spec.get("admin_port") is not None else None
            self._runtime = NodeRuntime.recover(config, files, RayTransport(ray, spec["cluster"]), rand=lambda lo, hi: rng.randint(lo, hi),
                                                dns_host=spec["dns_host"], dns_port=spec["dns_port"],
                                                admin_host=admin_host, admin_port=spec.get("admin_port") or 0,
                                                admin_keys=keys)
            self._runtime.start()

        def deliver(self, frame: bytes) -> None:
            self._runtime.deliver(frame)

        def ping(self) -> str:
            return self._runtime.config.node_id

        def admin(self, op_bytes: bytes, op_id: str, principal: str = "admin", timeout: float = 10.0) -> dict:
            op, error = ops.decode(op_bytes)
            if error is not None:
                return {"status": "refused", "code": "malformed", "detail": error}
            return dataclasses.asdict(self._runtime.admin(op, op_id, principal, timeout))

        def read(self, what: str = "status", zone: str | None = None, op_id: str | None = None):
            name = parse_name(zone)[0] if zone else None
            data = self._runtime.read(what, name, op_id=op_id)
            if what == "zone" and data is not None:
                return {"apex": data.apex.to_text(), "version": data.version, "records": data.record_count}
            return data

        def dns_address(self):
            return self._runtime.dns_address

        def admin_address(self):
            return self._runtime.admin_address

        def stats(self) -> dict:
            return self._runtime.stats()

        def stop(self) -> None:
            self._runtime.stop()

    return NodeActor
