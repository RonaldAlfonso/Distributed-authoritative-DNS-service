"""Builds tests/golden/raft-traces.jsonl.gz: what the Python replication core (core/raft.py) did in seeded chaos runs, for the Go port to repeat.

    PYTHONPATH=src python3 tests/golden/build_raft_traces.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_raft_traces.py --check  # fail if it is out of date

The runs are those of the simulator (adapters/simcluster.py, the validation spike of ADR 0001): partitions, crashes and restarts from the
real store, message loss, duplication and delay, clock drift. Every call the simulator makes on a node is written down with everything
that crossed the node's boundary during it:

- ``new``: a node is made (at the start and at every restart), with its peers, its configuration and what it read back from its files;
- ``tick``, ``receive``, ``propose``: the call and its arguments; the numbers drawn from ``rand`` and their bounds; the writes to the
  storage port; the entries applied; the messages returned; and the state after the call (role, term, vote, leader, commit, applied,
  last index, freshness and regime at the time of the call).

An implementation that is fed the same calls and the same random numbers must give the same writes, applies, messages and state, byte for
byte and in order. The Go test is native/internal/raft/trace_test.go.
"""
from __future__ import annotations

import gzip
import json
import pathlib
import sys

from p18.adapters import simcluster
from p18.core import raft
from p18.core.raft import Config

HERE = pathlib.Path(__file__).resolve().parent
TARGET = HERE / "raft-traces.jsonl.gz"

# (name, arguments of run_chaos). Short runs: the file must stay small, and the many seeds of the sweeps are run by the Go tests themselves.
RUNS = [
    ("three nodes", dict(seed=1, n=3, chaos_ms=8000, heal_ms=6000)),
    ("three nodes, another seed", dict(seed=2, n=3, chaos_ms=8000, heal_ms=6000)),
    ("five nodes", dict(seed=3, n=5, chaos_ms=6000, heal_ms=6000)),
    ("clock drift of two percent", dict(seed=4, n=3, chaos_ms=6000, heal_ms=5000, drift=0.02)),
    ("fast timers", dict(seed=5, n=3, chaos_ms=6000, heal_ms=5000,
                         config=Config(heartbeat_ms=20, election_min_ms=250, election_max_ms=500, lease_ms=60, stepdown_ms=60, max_batch=4))),
] + [
    # Fast timers make many elections, conflicting logs and catch-ups in a short run.
    ("fast timers, seed %d, %d nodes" % (seed, n), dict(seed=seed, n=n, chaos_ms=20000, heal_ms=6000, loss_choices=(0.0, 0.2, 0.4),
                                                       config=Config(heartbeat_ms=20, election_min_ms=250, election_max_ms=500, lease_ms=60,
                                                                     stepdown_ms=60, max_batch=4, stale_window_ms=3000)))
    for seed, n in ((6, 3), (7, 3), (8, 5), (9, 5), (10, 3))
]


def entry_json(entry):
    return [entry.term, None if entry.command is None else entry.command.hex()]


def message_json(message):
    kind = type(message).__name__
    out = {"type": kind}
    for name in message.__dataclass_fields__:
        value = getattr(message, name)
        if name == "entries":
            value = [entry_json(e) for e in value]
        elif isinstance(value, bytes):
            value = value.hex()
        out[name] = value
    return out


def config_json(cfg):
    return {name: getattr(cfg, name) for name in cfg.__dataclass_fields__}


class Recorder:
    def __init__(self):
        self.lines = []
        self.count = 0

    def write(self, record):
        self.lines.append(json.dumps(record, sort_keys=True, separators=(",", ":")))


def traced_class(recorder, run):
    class TracedNode(raft.RaftNode):
        def __init__(self, node_id, peers, config, storage, rand, apply, restored=raft.Restored(), snapshots=None, joining=False):
            recorder.count += 1
            self._key = "%s/%s#%d" % (run, node_id, recorder.count)
            self._draws, self._writes, self._applied = [], [], []

            def traced_rand(low, high):
                value = rand(low, high)
                self._draws.append([low, high, value])
                return value

            def traced_apply(index, entry):
                self._applied.append([index, entry_json(entry)])
                apply(index, entry)

            class TracedStorage:
                def save_hard_state(_, term, voted_for):
                    self._writes.append(["hard_state", term, voted_for])
                    storage.save_hard_state(term, voted_for)

                def replace_log_suffix(_, from_index, entries):
                    self._writes.append(["log_suffix", from_index, [entry_json(e) for e in entries]])
                    storage.replace_log_suffix(from_index, entries)

            recorder.write({"node": self._key, "op": "new", "id": node_id, "peers": sorted(peers), "config": config_json(config), "joining": joining,
                            "restored": {"term": restored.term, "voted_for": restored.voted_for, "log": [entry_json(e) for e in restored.log],
                                         "applied": restored.applied, "base": restored.base, "base_term": restored.base_term}})
            super().__init__(node_id, peers, config, TracedStorage(), traced_rand, traced_apply, restored, snapshots, joining)

        def _record(self, op, now, args, out, index=None):
            record = {"node": self._key, "op": op, "now": now, **args, "draws": self._draws, "writes": self._writes, "applied": self._applied,
                      "out": [[dst, message_json(m)] for dst, m in out],
                      "state": {"role": self.role, "term": self.term, "voted_for": self.voted_for, "leader": self.leader_id,
                                "commit": self.commit_index, "applied": self.last_applied, "last_index": self.last_index(),
                                "fresh": self.is_fresh(now), "regime": self.regime(now), "joining": self.joining}}
            if op == "propose":
                record["index"] = index
            recorder.write(record)
            self._draws, self._writes, self._applied = [], [], []

        def tick(self, now):
            out = super().tick(now)
            self._record("tick", now, {}, out)
            return out

        def receive(self, now, src, message):
            out = super().receive(now, src, message)
            self._record("receive", now, {"src": src, "message": message_json(message)}, out)
            return out

        def propose(self, now, command):
            index, out = super().propose(now, command)
            self._record("propose", now, {"command": command.hex()}, out, index)
            return index, out

    return TracedNode


def build() -> str:
    recorder = Recorder()
    original = simcluster.RaftNode
    try:
        for name, arguments in RUNS:
            recorder.write({"op": "run", "name": name, "arguments": {k: (config_json(v) if k == "config" else v) for k, v in arguments.items()}})
            simcluster.RaftNode = traced_class(recorder, name)
            result = simcluster.run_chaos(**arguments)
            recorder.write({"op": "result", "name": name, "violations": result.violations, "committed": result.committed, "live": result.live})
    finally:
        simcluster.RaftNode = original
    return "\n".join(recorder.lines) + "\n"


def main(argv) -> int:
    text = build()
    if "--check" in argv:
        # The text is compared, not the compressed bytes: zlib of another version compresses the same text to other bytes.
        held = gzip.decompress(TARGET.read_bytes()).decode("utf-8") if TARGET.exists() else ""
        if held != text:
            mine, theirs = held.splitlines(), text.splitlines()
            line = next((i for i, (a, b) in enumerate(zip(mine, theirs)) if a != b), min(len(mine), len(theirs)))
            print("%s is out of date at line %d: run tests/golden/build_raft_traces.py" % (TARGET.name, line + 1), file=sys.stderr)
            return 1
        return 0
    data = gzip.compress(text.encode("utf-8"), mtime=0)
    TARGET.write_bytes(data)
    print("%s: %d bytes" % (TARGET.name, len(data)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
