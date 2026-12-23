"""Builds tests/golden/node-traces.jsonl.gz: what the Python node core (core/node.py) did in seeded runs of the node simulator, for the Go
port to repeat.

    PYTHONPATH=src python3 tests/golden/build_node_traces.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_node_traces.py --check  # fail if it is out of date

The runs are those of ``adapters/nodesim.py``: whole nodes that exchange real frames, apply real operations to real zones and keep their
files in a ``MemFileStore``, with partitions, power cuts and restarts, message loss and duplication, retrying administrators, and here
also reads of the status, batches of requests sent to the leader and small snapshot intervals, so that snapshots are taken, compacted and installed. Every
call the simulator makes on a node is written down:

- ``new``: a node is made, at every start: its configuration, what recovery gave it (term, vote, log, applied, base), its state and the
  digest of its files. The Go test recovers the same files itself and must reach the same.
- ``start``, ``event``: the call (a tick, a frame, a request, a batch, a read, a prepared snapshot), the numbers drawn from ``rand`` and
  their bounds, the actions returned (frames as their SHA-256, replies, reads, published views, snapshots to prepare), and after it the
  state of Raft and the digest of every file of the node.
- ``crash``: the power goes off on a node: what it did not flush is lost.

Frames are written as the first 16 hexadecimal digits of their SHA-256: the Go test sends the frames its own nodes built, so a frame that
differs shows up where it was built. The Go test is native/internal/node/traces_test.go.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import pathlib
import sys

from p18.adapters import nodesim
from p18.core import node as nodemod, ops, raft
from p18.core.dnscanon import name_order_key
from p18.core.store import Snapshot, encode_snapshot
from p18.core.zonehash import zone_hash_hex

HERE = pathlib.Path(__file__).resolve().parent
TARGET = HERE / "node-traces.jsonl.gz"
FAST = raft.Config(heartbeat_ms=20, election_min_ms=250, election_max_ms=500, lease_ms=60, stepdown_ms=60, stale_window_ms=3000, max_batch=4)

# (name, arguments of run_chaos). Short runs: the many seeds of the chaos are for the Go simulation itself.
RUNS = [
    ("three nodes", dict(seed=1, n=3, chaos_ms=15000, heal_ms=8000)),
    ("three nodes, snapshots every 15 entries", dict(seed=2, n=3, chaos_ms=15000, heal_ms=8000, snapshot_every=15, log_keep=5, segment_size=600)),
    ("five nodes", dict(seed=3, n=5, chaos_ms=12000, heal_ms=8000)),
    ("fast timers, snapshots, a key for the frames", dict(seed=4, n=3, chaos_ms=15000, heal_ms=8000, config=FAST, snapshot_every=10, log_keep=3,
                                                         key=b"0123456789abcdef0123456789abcdef")),
    ("five nodes, fast timers, snapshots", dict(seed=5, n=5, chaos_ms=12000, heal_ms=8000, config=FAST, snapshot_every=12, log_keep=4, segment_size=400)),
]


def short(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:16]


def files_digest(files) -> str:
    h = hashlib.sha256()
    for path in files.list(""):
        h.update(path.encode() + b"\0" + hashlib.sha256(files.read(path)).digest())
    return h.hexdigest()[:16]


def config_json(cfg: nodemod.NodeConfig) -> dict:
    out = {}
    for name in cfg.__dataclass_fields__:
        value = getattr(cfg, name)
        if name == "raft":
            value = {k: getattr(value, k) for k in value.__dataclass_fields__}
        elif name == "key":
            value = None if value is None else value.hex()
        elif name == "peers":
            value = list(value)
        out[name] = value
    return out


def restored_json(r: raft.Restored) -> dict:
    return {"term": r.term, "vote": r.voted_for, "log": [[e.term, None if e.command is None else e.command.decode()] for e in r.log],
            "applied": r.applied, "base": r.base, "base_term": r.base_term}


def zones_json(zones) -> list:
    return [[apex.to_text(), z.version, zone_hash_hex(z)] for apex, z in sorted(zones.items(), key=lambda item: name_order_key(item[0]))]


def plain(value):
    """A value of a read as JSON: tuples as lists, a zone as its apex, version and hash."""
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if hasattr(value, "apex") and hasattr(value, "version"):
        return [value.apex.to_text(), value.version, zone_hash_hex(value)]
    return value


def request_json(r: nodemod.AdminRequest) -> dict:
    return {"now": r.now_ms, "req": r.req_id, "principal": r.principal, "op_id": r.op_id, "op": ops.encode(r.op).decode(), "wall": r.wall_ms}


def event_json(event) -> dict:
    if isinstance(event, nodemod.Tick):
        return {"e": "tick", "now": event.now_ms, "wall": event.wall_ms}
    if isinstance(event, nodemod.Frame):
        return {"e": "frame", "now": event.now_ms, "frame": short(event.data)}
    if isinstance(event, nodemod.AdminRequest):
        return {"e": "admin", **request_json(event)}
    if isinstance(event, nodemod.AdminBatch):
        return {"e": "batch", "now": event.now_ms, "requests": [request_json(r) for r in event.requests]}
    if isinstance(event, nodemod.AdminRead):
        return {"e": "read", "now": event.now_ms, "req": event.req_id, "principal": event.principal, "what": event.what,
                "zone": None if event.zone is None else event.zone.to_text(), "op_id": event.op_id}
    if isinstance(event, nodemod.SnapshotPrepared):
        return {"e": "prepared", "now": event.now_ms, "index": event.index, "term": event.term,
                "data": None if event.data is None else short(event.data), "error": event.error}
    raise ValueError(event)


def action_json(action) -> list:
    if isinstance(action, nodemod.Send):
        return ["send", action.dst, short(action.frame)]
    if isinstance(action, nodemod.AdminReply):
        o = action.outcome
        return ["reply", action.req_id, o.status, o.code, o.version, o.index, o.detail, o.leader, o.duplicate]
    if isinstance(action, nodemod.ReadReply):
        return ["read", action.req_id, plain(action.data)]
    if isinstance(action, nodemod.Publish):
        v = action.view
        return ["publish", zones_json(v.zones), v.fresh_until, v.last_current, v.stale_window_ms, sorted(z.to_text() for z in v.divergent), v.starting]
    if isinstance(action, nodemod.PrepareSnapshot):
        data, error = encode_snapshot(Snapshot(action.index, action.term, action.capture.body()))
        return ["prepare", action.index, action.term, None if data is None else short(data)]
    if isinstance(action, nodemod.Stop):
        return ["stop"]
    raise ValueError(action)


def raft_json(r: raft.RaftNode) -> list:
    return [r.role, r.term, r.voted_for, r.leader_id, r.commit_index, r.last_applied, r.last_index(), r.base]


class Recorder:
    def __init__(self):
        self.lines, self.sim = [], None

    def write(self, record):
        self.lines.append(json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False))


def traced_class(recorder: Recorder):
    class Traced(nodemod.NodeCore):
        def __init__(self, config, storage, rand, sink=None, restored=None, state=None, last_current_ms=None):
            self._draws = []

            def drawing(lo, hi):
                value = rand(lo, hi)
                self._draws.append([lo, hi, value])
                return value
            node = config.node_id
            recorder.write({"op": "new", "node": node, "config": config_json(config), "restored": restored_json(restored or raft.Restored()),
                            "state": [state.last_applied, short(state.snapshot_body())] if state is not None else None,
                            "last_current_ms": last_current_ms, "files": files_digest(recorder.sim.files[node])})
            super().__init__(config, storage, drawing, sink, restored, state, last_current_ms)

        def _after(self, record, actions):
            record.update(draws=self._draws, actions=[action_json(a) for a in actions], raft=raft_json(self.raft),
                          files=files_digest(recorder.sim.files[self.cfg.node_id]))
            recorder.write(record)
            self._draws = []

        def start(self, now_ms, wall_ms=0.0):
            self._draws = []
            actions = super().start(now_ms, wall_ms)
            self._after({"op": "start", "node": self.cfg.node_id, "now": now_ms, "wall": wall_ms}, actions)
            return actions

        def handle(self, event):
            self._draws = []
            record = {"op": "event", "node": self.cfg.node_id, "event": event_json(event)}
            actions = super().handle(event)
            self._after(record, actions)
            return actions

    return Traced


def build() -> str:
    recorder = Recorder()
    original_core, original_sim, original_crash = nodemod.NodeCore, nodesim.NodeSim, nodesim.NodeSim.crash

    class RecordedSim(original_sim):
        def __init__(self, *args, **kwargs):
            recorder.sim = self  # before the nodes start: they read their files from it
            self.files = {}
            super().__init__(*args, **kwargs)
            self._reads = 0

            def reader():  # reads of the status, the zones and the operations, so that the replies of a read are compared too
                up = [i for i in self.ids if self.is_up(i)]
                if up:
                    target = self.rng.choice(up)
                    what = self.rng.choice(["status", "zones", "zone", "op"])
                    zone = self.rng.choice(sorted(self.nodes[target].state.zones(), key=name_order_key) or [None]) if what == "zone" else None
                    request = nodemod.AdminRead(self.local(target), "r%d" % self._reads, "admin", what, zone, "req-%d" % self.rng.randrange(1, 40))
                    self._reads += 1
                    self._do(target, self._handle(target, request))
                self.at(self.rng.uniform(200, 900), reader)
            self.at(300, reader)
            maker = nodesim._Clients(self, self.rng, ["alpha.test.", "beta.test."])

            def batcher():  # several requests taken together by the leader: one write of the log, one frame to each peer
                leader = self.leader()
                if leader is not None:
                    self._batches = getattr(self, "_batches", 0) + 1
                    requests = [(op, "batch-%d-%d" % (self._batches, k)) for k, op in ((k, maker._op()) for k in range(self.rng.randint(2, 4))) if op is not None]
                    if self.rng.random() < 0.3 and requests:
                        requests.append(requests[0])  # the same ID twice in one batch
                    self.admin_many(leader, requests)
                self.at(self.rng.uniform(500, 1500), batcher)
            self.at(700, batcher)

        def crash(self, node_id):
            if self.nodes[node_id] is not None:
                recorder.write({"op": "crash", "node": node_id})
            original_crash(self, node_id)

    try:
        nodemod.NodeCore = traced_class(recorder)
        nodesim.NodeSim = RecordedSim
        for name, arguments in RUNS:
            shown = {k: (v.hex() if isinstance(v, bytes) else {f: getattr(v, f) for f in v.__dataclass_fields__} if k == "config" else v)
                     for k, v in arguments.items()}
            recorder.write({"op": "run", "name": name, "arguments": shown})
            result = nodesim.run_chaos(**arguments)
            recorder.write({"op": "result", "name": name, "violations": result.violations, "live": result.live, "committed": result.committed})
    finally:
        nodemod.NodeCore, nodesim.NodeSim = original_core, original_sim
    return "\n".join(recorder.lines) + "\n"


def main(argv) -> int:
    text = build()
    if "--check" in argv:
        # The text is compared, not the compressed bytes: zlib of another version compresses the same text to other bytes.
        held = gzip.decompress(TARGET.read_bytes()).decode("utf-8") if TARGET.exists() else ""
        if held != text:
            mine, theirs = held.splitlines(), text.splitlines()
            line = next((i for i, (a, b) in enumerate(zip(mine, theirs)) if a != b), min(len(mine), len(theirs)))
            print("%s is out of date at line %d: run tests/golden/build_node_traces.py" % (TARGET.name, line + 1), file=sys.stderr)
            return 1
        return 0
    TARGET.write_bytes(gzip.compress(text.encode("utf-8"), mtime=0))
    print("%s: %d bytes, %d lines" % (TARGET.name, TARGET.stat().st_size, text.count("\n")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
