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
import warnings

from p18.core import node as nodemod, ops, raft
from p18.core.names import Name, parse_name

from .admin_http import load_keys
from .errorhook import report
from .faults import Faults
from .filefaults import FaultyFileStore, MeteredFileStore
from .jsonl_sink import JsonlSink
from .noanswer import NoAnswer
from .runtime import NodeRuntime, RecoveryError
from .storage_fs import FsFileStore
from .storage_mem import MemFileStore

NAMESPACE = "p18"
ACTOR_OPTIONS = {"max_restarts": -1, "max_task_retries": 0, "max_concurrency": 32, "num_cpus": 0.25}


def actor_name(cluster: str, node_id: str) -> str:
    return "%s-%s" % (cluster, node_id)


def make_spec(cluster: str, node_id: str, peers, dns_host: str, dns_port: int, raft_config: raft.Config | None = None, key: bytes | None = None,
              data_dir: str | None = None, admin_port: int | None = None, admin_keys: str | None = None, faults: bool = False, fault_seed: int | None = None,
              events_dir: str | None = None, node_options: dict | None = None) -> dict:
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
        "faults": faults,  # opt in to fault injection: the node then takes ``fault`` commands
        "fault_seed": fault_seed,  # fixes which frames its loss and delay faults pick
        "events_dir": events_dir,  # where the node writes events-<node>.jsonl; None: it reports nothing
        "bootstrap": True,  # the node is created with the group. ``RayCluster.start_node`` turns it off for a node that started before
        "node": dict(node_options or {}),  # snapshot_every, log_keep, hint_every_ms (NodeConfig) and segment_size (the files)
    }


HANDLE_REFRESH_S = 1.0


def zone_argument(zone) -> tuple[Name | None, str | None]:
    """The zone that a ``read`` asked about, as ``(name, error)``: ``(None, None)`` when none was asked about, ``(name, None)`` for a good one and
    ``(None, why)`` for a name that does not parse. A bad name used to become ``None``, which the caller reads as 'the zone is not there'; it is an
    error in the question, and now it is answered as one."""
    if not zone:
        return None, None
    if not isinstance(zone, str):
        return None, "zone is a text"
    return parse_name(zone)


class RayTransport:
    """The ``Transport`` port made of calls to the peers' actors.

    A handle is looked up again after a second: an actor that was stopped and started again under the same name (a node a test
    killed and restarted) is a new actor, and the old handle would point at the dead one for ever.

    A frame that could not be sent is lost, as on any network, and the failure is passed to ``on_error(where, failure)``, an attribute that the owner
    sets once the runtime exists (``NodeRuntime.report_error``). A peer that is down fails every frame for as long as it is down, so only the first
    failure of each kind for a peer is reported, until a frame to that peer goes out again.
    """

    def __init__(self, ray, cluster: str, on_error=None) -> None:
        self._ray, self._cluster, self.on_error = ray, cluster, on_error
        self._handles: dict = {}  # dst -> (handle, time it was looked up)
        self._reported: set = set()  # (dst, name of the exception class) already reported and not yet followed by a good send

    def send(self, dst: str, frame: bytes) -> None:
        found = self._handles.get(dst)
        try:
            if found is None or time.monotonic() - found[1] > HANDLE_REFRESH_S:
                found = self._handles[dst] = (self._ray.get_actor(actor_name(self._cluster, dst), namespace=NAMESPACE), time.monotonic())
            found[0].deliver.remote(frame)
            if self._reported:
                self._reported = {key for key in self._reported if key[0] != dst}
        except Exception as failure:  # the peer does not exist yet, or Ray refused: the frame is lost, like on any network
            self._handles.pop(dst, None)
            key = (dst, type(failure).__name__)
            if key not in self._reported:
                self._reported.add(key)
                report(self.on_error, "ray.send", failure)


def _was_reconstructed(ray) -> bool:
    """Whether Ray started this actor again after its process died. Ray 2.60 answers it with a method that reads a property of its own that it marks
    deprecated, and it warns every time: the warning is about Ray's code and not ours, and it would sit in the output of the demonstration as if the node
    had done something wrong. The version of Ray is fixed (``pyproject.toml``); a newer one must be checked for this call (dependency map, section 2)."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return bool(ray.get_runtime_context().was_current_actor_reconstructed)


def make_actor_class(ray):
    """The actor class, made once Ray is known (so this module can be imported without it)."""

    @ray.remote(**ACTOR_OPTIONS)
    class NodeActor:
        def __init__(self, spec: dict) -> None:
            peers = tuple(spec["peers"])
            # Ray starts an actor again after its process died, with the arguments of the first start, so ``bootstrap`` of the spec is true again. The
            # node is not a founder any more: if its files are gone (no ``data_dir``: the disk is memory) it is a node that joins a group that lives.
            founder = bool(spec.get("bootstrap")) and not _was_reconstructed(ray)
            config = nodemod.NodeConfig(
                spec["cluster"], spec["node_id"], peers, boot_ms=int(time.time() * 1000), key=bytes.fromhex(spec["key"]) if spec["key"] else None,
                raft=raft.Config(**spec["raft"]), bootstrap=founder, **{k: v for k, v in spec.get("node", {}).items() if k != "segment_size"},
            )
            seed = hash((spec["node_id"], time.time_ns()))
            rng = random.Random(seed)
            # With a data directory the node keeps its term, vote and log in files, so a restart reads them back. Without
            # one the disk is in memory and a restart is blank.
            files = FsFileStore(os.path.join(spec["data_dir"], spec["node_id"])) if spec.get("data_dir") else MemFileStore()
            faulty = None
            if spec.get("faults"):
                faulty = files = FaultyFileStore(files, on_trap=lambda point: os._exit(137))  # a node that reaches a crash point ends as if killed
            files = MeteredFileStore(files)  # outermost: it times what the node waits for, an injected slow disk included
            # A bad key file stops the start: the node must not take other permissions than the operator meant.
            keys = None
            if spec.get("admin_keys"):
                keys, error = load_keys(spec["admin_keys"])
                if error is not None:
                    raise ValueError(error)
            admin_host = spec["dns_host"] if spec.get("admin_port") is not None else None
            sink = JsonlSink(os.path.join(spec["events_dir"], "events-%s.jsonl" % spec["node_id"])) if spec.get("events_dir") else None
            faults = Faults(lambda: time.monotonic() * 1000.0, seed=spec["fault_seed"] if spec.get("fault_seed") is not None else seed) if spec.get("faults") else None
            if faults is not None and faulty is not None:
                faults.attach_files(faulty)
            self._node_id, self._stopped = spec["node_id"], None
            transport = RayTransport(ray, spec["cluster"])
            try:
                self._runtime = NodeRuntime.recover(config, files, transport, rand=lambda lo, hi: rng.randint(lo, hi), faults=faults, sink=sink, segment_size=spec.get("node", {}).get("segment_size"),
                                                    dns_host=spec["dns_host"], dns_port=spec["dns_port"],
                                                    admin_host=admin_host, admin_port=spec.get("admin_port") or 0, admin_keys=keys)
            except RecoveryError as failure:
                # The files cannot be trusted (DS-03 6.5): the node does not start, binds no port and answers nothing, and its status view says why.
                self._runtime, self._stopped = None, str(failure)
                if sink is not None:
                    sink.log({"event": "refused_to_start", "node": spec["node_id"], "reason": self._stopped})
                return
            transport.on_error = self._runtime.report_error  # a frame that could not be sent goes to the events of the node
            self._runtime.start()

        def deliver(self, frame: bytes) -> None:
            if self._runtime is not None:
                self._runtime.deliver(frame)

        def ping(self) -> str:
            return self._node_id

        def pid(self) -> int:
            """The process id of this worker, so that the driver can end it with SIGKILL (``RayCluster.kill``)."""
            return os.getpid()

        def admin(self, op_bytes: bytes, op_id: str, principal: str = "admin", timeout: float = 10.0) -> dict:
            if self._runtime is None:
                return {"status": "refused", "code": "not_ready", "detail": self._stopped}
            op, error = ops.decode(op_bytes)
            if error is not None:
                return {"status": "refused", "code": "malformed", "detail": error}
            return dataclasses.asdict(self._runtime.admin(op, op_id, principal, timeout))

        def read(self, what: str = "status", zone: str | None = None, op_id: str | None = None, timeout: float = 5.0):
            if self._runtime is None:
                return {"node": self._node_id, "role": None, "regime": "down", "stopped": self._stopped} if what == "status" else None
            name, error = zone_argument(zone)
            if error is not None:
                return {"error": error}
            try:
                data = self._runtime.read(what, name, timeout=timeout, op_id=op_id)
            except NoAnswer as error:
                # ``None`` stays "there is no such thing". The status has always answered None when the node did not answer.
                return None if what == "status" else {"error": "the node did not answer: %s" % error}
            if what == "zone" and data is not None:
                return {"apex": data.apex.to_text(), "version": data.version, "records": data.record_count}
            return data

        def observe(self, query: bytes):
            return self._runtime.observe(query) if self._runtime is not None else None

        def fault(self, command: dict) -> dict:
            if self._runtime is None:
                return {"ok": False, "error": "the node did not start: %s" % self._stopped}
            return self._runtime.fault(command)

        def dns_address(self):
            return self._runtime.dns_address if self._runtime is not None else None

        def admin_address(self):
            return self._runtime.admin_address if self._runtime is not None else None

        def stats(self) -> dict:
            if self._runtime is None:
                return {"node": {}, "stopped": self._stopped}
            return self._runtime.stats()

        def stop(self) -> None:
            if self._runtime is not None:
                self._runtime.stop()

    return NodeActor
