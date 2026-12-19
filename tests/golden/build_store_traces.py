"""Builds tests/golden/store-traces.jsonl.gz: what the Python store (core/store.py) did in seeded runs, for the Go port to repeat.

    PYTHONPATH=src python3 tests/golden/build_store_traces.py          # write the file
    PYTHONPATH=src python3 tests/golden/build_store_traces.py --check  # fail if it is out of date

A run drives one node's files the way Raft and the node do: the term and the vote, suffixes of the log (some of them refused), snapshots
saved and installed, compaction, the hint and meta. Between the calls the disk loses power (``MemFileStore.crash``, with the bytes of a
torn write that survive chosen at random) or a file is damaged, and the node recovers. Every step is written with its arguments and its
result, and the SHA-256 of every file after it, so another implementation must write the same bytes, refuse the same calls and recover the
same state, notes included.

Lines of kind ``decode`` are the formats alone: damaged copies of the files the runs wrote, read as records, entries, snapshots, a hint
and meta.

The Go test is native/internal/store/traces_test.go.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import pathlib
import random
import sys

from p18.adapters.storage_mem import MemFileStore
from p18.core import store as st
from p18.core.raft import Entry
from p18.core.store import Hint, Meta, Snapshot

HERE = pathlib.Path(__file__).resolve().parent
TARGET = HERE / "store-traces.jsonl.gz"


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:16]


def files_of(files: MemFileStore) -> dict:
    return {path: digest(files.read(path)) for path in files.list("")}


def entry_json(entry: Entry):
    return [entry.term, None if entry.command is None else entry.command.decode("utf-8")]


def recovered_json(result, error):
    if error is not None:
        return {"error": [error.code, error.detail]}
    r = result.restored
    snap = result.snapshot
    meta = result.store.meta
    return {"term": r.term, "vote": r.voted_for, "log": [entry_json(e) for e in r.log], "applied": r.applied, "base": r.base,
            "base_term": r.base_term, "snapshot": None if snap is None else [snap.index, snap.term, snap.state.decode("utf-8")],
            "last_current_ms": result.last_current_ms, "notes": list(result.notes), "meta": [meta.node, meta.group, meta.joining, meta.boot_ms]}


def command(rng, number):
    roll = rng.random()
    if roll < 0.15:
        return None  # a no-op entry
    if roll < 0.18:
        return rng.choice([b'{"i":1}', b"not json", b"[1]", b'{ "c": 1 }', b'{"k":"op"}'])  # refused: the store builds i, t and k
    if roll < 0.25:
        return json.dumps({"c": number, "pad": "x" * rng.randint(50, 400)}, sort_keys=True, separators=(",", ":")).encode()
    return json.dumps({"c": number, "z": "café"}, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def state_bytes(rng, number):
    if rng.random() < 0.05:
        return rng.choice([b'{"index":1}', b"[]", b"nope", b'{"term":2}'])
    return json.dumps({"zones": [number], "dedup": []}, sort_keys=True, separators=(",", ":")).encode()


def damage(rng, files: MemFileStore, step: dict) -> None:
    paths = files.list("")
    roll = rng.random()
    if roll < 0.12:
        step["set"] = {"path": rng.choice(["log/00000000000000000001.seg.tmp", "hardstate.tmp", "snapshots/00000000000000000003.snap.tmp"]), "hex": "00ff"}
    elif roll < 0.18:
        step["set"] = {"path": rng.choice(["log/junk", "log/00000000000000000999.seg", "snapshots/x.snap"]), "hex": "7b7d"}
    elif paths:
        path = rng.choice(paths)
        data = bytearray(files.read(path))
        kind = rng.random()
        if kind < 0.25:
            new = None  # the file is lost
        elif kind < 0.5 and data:
            data[rng.randrange(len(data))] ^= 1 << rng.randrange(8)
            new = bytes(data)
        elif kind < 0.75 and data:
            new = bytes(data[:rng.randrange(len(data))])
        else:
            new = bytes(data) + bytes(rng.randrange(256) for _ in range(rng.randint(1, 12)))
        step["set"] = {"path": path, "hex": None if new is None else new.hex()}
    else:
        return
    target = step["set"]
    files.remove(target["path"])
    if target["hex"] is not None:
        files.replace(target["path"], bytes.fromhex(target["hex"]))


class Run:
    def __init__(self, rng, number):
        self.rng, self.number = rng, number
        self.files = MemFileStore()
        self.segment_size = rng.choice([100, 300, 2000])
        self.meta = Meta("n%d" % number, "g1")
        self.store = None
        self.term = 1
        self.steps = []
        self.seen = []  # file contents, for the decode cases

    def record(self, step):
        step["files"] = files_of(self.files)
        self.steps.append(step)
        for path in self.files.list(""):
            self.seen.append((path, self.files.read(path)))

    def recover(self, joining=False, meta=None):
        meta = meta or self.meta
        result, error = st.recover(self.files, meta, segment_size=self.segment_size, joining=joining)
        step = {"do": "recover", "node": meta.node, "group": meta.group, "joining": joining, "result": recovered_json(result, error)}
        self.store = result.store if error is None else None
        if error is None:
            self.term = max(self.term, result.restored.term, 1)
        self.record(step)
        return error is None

    def call(self, step, fn):
        try:
            result = fn()
            if result is not None:
                step["returned"] = result
        except ValueError as failure:
            step["error"] = str(failure)
        self.record(step)

    def step(self):
        rng, s = self.rng, self.store
        roll = rng.random()
        last, base = s.last_index(), s._base
        if roll < 0.12:
            self.term += rng.randint(0, 1)
            vote = rng.choice([None, "n1", "n2", "né"])
            self.call({"do": "hard", "term": self.term, "vote": vote}, lambda: s.save_hard_state(self.term, vote))
        elif roll < 0.55:
            start = rng.randint(max(base + 1, last - 6), last + 1)
            if rng.random() < 0.04:
                start = rng.choice([base, last + 2])  # a gap: refused
            entries = [Entry(self.term, command(rng, rng.randrange(10**6))) for _ in range(rng.randint(0, 6))]
            self.call({"do": "suffix", "from": start, "entries": [entry_json(e) for e in entries]}, lambda: s.replace_log_suffix(start, entries))
        elif roll < 0.65 and last > base:
            index = rng.randint(base + 1, last)
            existing = s.snapshot_indexes()
            if existing and rng.random() < 0.7:
                index = max(index, existing[-1])
            term = self.term if rng.random() < 0.8 else rng.randint(1, self.term)
            if rng.random() < 0.05:
                index, term = rng.choice([(0, 1), (index, 0)])
            state = state_bytes(rng, index)
            self.call({"do": "snapshot", "index": index, "term": term, "state": state.decode("utf-8")},
                      lambda: s.save_snapshot(Snapshot(index, term, state)))
        elif roll < 0.72:
            existing = s.snapshot_indexes()
            if existing:
                keep = rng.randint(1, existing[-1])
                self.call({"do": "compact", "keep_from": keep}, lambda: s.compact(keep))
        elif roll < 0.77:
            index = max(1, last + rng.randint(-3, 8))
            existing = s.snapshot_indexes()
            if existing and index < existing[-1]:
                index = existing[-1]
            state = state_bytes(rng, index)
            self.term += rng.randint(0, 1)
            term = self.term
            self.call({"do": "install", "index": index, "term": term, "state": state.decode("utf-8")},
                      lambda: s.install_snapshot(Snapshot(index, term, state)))
        elif roll < 0.85:
            hint = Hint(rng.randrange(10**13), rng.randint(0, last + (2 if rng.random() < 0.05 else 0)))
            self.call({"do": "hint", "last_current_ms": hint.last_current_ms, "commit": hint.commit}, lambda: s.save_hint(hint))
        elif roll < 0.88:
            joining, boot = rng.random() < 0.3, rng.randrange(10**13)
            self.call({"do": "meta", "joining": joining, "boot": boot}, lambda: s.update_meta(joining=joining, boot_ms=boot))
        elif roll < 0.96:
            kept = {}

            def keep(path, pending):
                kept[path] = rng.randint(0, pending) if rng.random() < 0.5 else 0
                return kept[path]
            self.files.crash(keep)
            self.record({"do": "crash", "keep": kept})
            self.restart()
        else:
            step = {"do": "damage"}
            damage(rng, self.files, step)
            self.record(step)
            self.restart()

    def restart(self):
        if self.rng.random() < 0.05:
            other = self.rng.choice([Meta("other", "g1"), Meta(self.meta.node, "g2")])
            self.recover(meta=other)  # the files of another node, or of the same name in another group: refused
        if not self.recover():
            self.files = MemFileStore()  # the operator starts it again from nothing
            self.record({"do": "wipe"})
            self.recover(joining=self.rng.random() < 0.5)


def decode_cases(rng, seen):
    for path, data in seen:
        if rng.random() < 0.5:
            data = bytearray(data)
            if data and rng.random() < 0.6:
                for _ in range(rng.randint(1, 2)):
                    data[rng.randrange(len(data))] ^= 1 << rng.randrange(8)
            else:
                data = data[:rng.randrange(len(data) + 1)]
            data = bytes(data)
        scan = st.read_records(data)
        out = {"op": "decode", "path": path, "hex": data.hex(),
               "records": [[r.offset, digest(r.payload)] for r in scan.records], "end": scan.end, "tail": scan.tail.value}
        if path.startswith("log/"):
            out["entries"] = [(lambda d, e: [e.code, e.detail] if e else [d[0], entry_json(d[1])])(*st.decode_entry(r.payload)) for r in scan.records]
        elif path.startswith("snapshots/"):
            snap, error = st.decode_snapshot(data)
            out["snapshot"] = [error.code, error.detail] if error else [snap.index, snap.term, snap.state.decode("utf-8")]
        elif path == "meta":
            meta, error = st.decode_meta(data)
            out["meta"] = [error.code, error.detail] if error else [meta.node, meta.group, meta.joining, meta.boot_ms]
        elif path == "hint":
            hint = st.decode_hint(data)
            out["hint"] = None if hint is None else [hint.last_current_ms, hint.commit]
        yield out


def build() -> str:
    rng = random.Random(6)
    lines, seen = [], []
    for number in range(1, 41):
        run = Run(rng, number)
        run.recover(joining=rng.random() < 0.3)
        for _ in range(rng.randint(60, 140)):
            if run.store is None:
                run.restart()
            run.step()
        lines.append({"op": "run", "segment_size": run.segment_size, "steps": run.steps})
        seen.extend(rng.sample(run.seen, min(60, len(run.seen))))
    lines.extend(decode_cases(rng, seen))
    return "".join(json.dumps(line, sort_keys=True, ensure_ascii=False) + "\n" for line in lines)


def main(argv) -> int:
    text = build()
    if "--check" in argv:
        # The text is compared, not the compressed bytes: zlib of another version compresses the same text to other bytes.
        held = gzip.decompress(TARGET.read_bytes()).decode("utf-8") if TARGET.exists() else ""
        if held != text:
            mine, theirs = held.splitlines(), text.splitlines()
            line = next((i for i, (a, b) in enumerate(zip(mine, theirs)) if a != b), min(len(mine), len(theirs)))
            print("%s is out of date at line %d: run tests/golden/build_store_traces.py" % (TARGET.name, line + 1), file=sys.stderr)
            return 1
        return 0
    TARGET.write_bytes(gzip.compress(text.encode("utf-8"), mtime=0))
    print("%s: %d bytes, %d lines" % (TARGET.name, TARGET.stat().st_size, text.count("\n")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
