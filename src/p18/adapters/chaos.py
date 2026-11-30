"""Random fault sequences as scenario files (SC-90; docs/testing/test-plan.md section 7).

``generate(seed)`` writes, from a seed, a scenario that mixes partitions, isolation, crashes with restarts, pauses, message loss,
duplication, delay and clock drift under a steady load, then removes every fault and gives the group time to settle. The checks are
the invariants of every run, that the group is whole again after the faults end, and that some changes were accepted.

The same seed gives the same file. When a seed finds a problem, the file it produced is kept in the repository as a fixed scenario
(``scenario_cli --chaos`` writes it) and then it is an ordinary regression test.
"""
from __future__ import annotations

import random

START_MS = 1500
SETTLE_STEP_MS = 50


def generate(seed: int, nodes: int = 3, chaos_ms: int = 20000, settle_ms: int = 20000, stale_window_ms: int = 5000) -> dict:
    if nodes < 3:  # the partitions need two sides that are not empty, and a group of fewer than three nodes cannot lose one and still have a majority
        raise ValueError("chaos needs at least 3 nodes")
    rng = random.Random(seed)
    names = ["n%d" % i for i in range(nodes)]
    faults: list = []
    down: set = set()
    paused: set = set()
    drifted: set = set()

    def alive(exclude=()):
        return [n for n in names if n not in down and n not in paused and n not in exclude]

    t = START_MS
    while t < chaos_ms:
        options = ["partition"] * 3 + ["isolate"] * 2 + ["heal"] * 2 + ["loss", "delay", "duplicate", "drift"]
        if alive():
            options += ["kill"] * 2 + (["pause"] if not paused else [])
        if down:
            options += ["restart"] * 2
        if paused:
            options += ["resume"] * 2
        what = rng.choice(options)
        if what == "partition":
            shuffled = names[:]
            rng.shuffle(shuffled)
            at = rng.randint(1, nodes - 1)
            faults.append({"at": t, "do": "partition", "groups": [sorted(shuffled[:at]), sorted(shuffled[at:])]})
        elif what == "isolate":
            faults.append({"at": t, "do": "isolate", "node": rng.choice(names)})
        elif what == "heal":
            faults.append({"at": t, "do": "heal"})
        elif what == "loss":
            rate = rng.choice([0.0, 0.05, 0.2, 0.4])
            faults.append({"at": t, "do": "loss", "rate": rate})
        elif what == "duplicate":
            rate = rng.choice([0.0, 0.05, 0.2])
            faults.append({"at": t, "do": "duplicate", "rate": rate})
        elif what == "delay":
            high = rng.choice([30, 100, 150])
            faults.append({"at": t, "do": "delay", "min": 1, "max": high})
        elif what == "drift":
            node = rng.choice(names)
            faults.append({"at": t, "do": "drift", "node": node, "rate": round(rng.uniform(0.8, 1.25), 3)})
            drifted.add(node)
        elif what == "kill":
            victim = rng.choice(alive())
            faults.append({"at": t, "do": "kill", "node": victim})
            down.add(victim)
        elif what == "restart":
            victim = rng.choice(sorted(down))
            faults.append({"at": t, "do": "restart", "node": victim})
            down.discard(victim)
        elif what == "pause":
            victim = rng.choice(alive())
            faults.append({"at": t, "do": "pause", "node": victim})
            paused.add(victim)
        elif what == "resume":
            victim = rng.choice(sorted(paused))
            faults.append({"at": t, "do": "resume", "node": victim})
            paused.discard(victim)
        t += rng.randint(300, 2500)

    # The faults end: everything is put right, one step after another so that the order is the same on every run.
    t = max(t, chaos_ms)
    for node in sorted(paused):
        faults.append({"at": t, "do": "resume", "node": node})
        t += SETTLE_STEP_MS
    for node in sorted(down):
        faults.append({"at": t, "do": "restart", "node": node})
        t += SETTLE_STEP_MS
    faults.append({"at": t, "do": "heal"})
    for command in ({"do": "loss", "rate": 0}, {"do": "duplicate", "rate": 0}, {"do": "delay", "min": 1, "max": 30}):
        t += SETTLE_STEP_MS
        faults.append({"at": t, **command})
    for node in sorted(drifted):
        t += SETTLE_STEP_MS
        faults.append({"at": t, "do": "drift", "node": node, "rate": 1.0})
    quiet = t
    return {
        "name": "SC-90 chaos seed %d on %d nodes" % (seed, nodes),
        "nodes": nodes,
        "seed": seed,
        "params": {"stale_window_ms": stale_window_ms},
        "setup": [{"at": 0, "do": "create_zone", "zone": "example.test."}],
        "load": {"writes_per_s": 3, "queries_per_s": 10, "names": ["www.example.test.", "a.example.test."], "pairs": True},
        "faults": faults,
        "end": quiet + settle_ms,
        "expect": [
            {"check": "invariants"},
            {"check": "converged", "within_ms": settle_ms - 2000, "after": quiet},
            {"check": "accepted_at_least", "count": 5},
        ],
    }
