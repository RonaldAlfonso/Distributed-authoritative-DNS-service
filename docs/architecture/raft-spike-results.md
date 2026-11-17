# Replication spike results

| Field | Value |
|-------|-------|
| Issue | Validation spike of [ADR 0001](../adr/0001-replication-and-failure-model.md), section 8.1 (WP3.0 of the [work plan](../schedule.md)) |
| Date | 2026-11-17 |
| Environment | Python 3.10.12, standard library only, one machine. Simulated time, so results do not depend on machine speed |
| Status | The code is kept. It is the first version of the replication core (component C5) |

Statements tagged **[measured]** were observed in the runs described here. Everything else is a limit or a proposal.

## 1. What was built

| Part | File | Lines |
|------|------|-------|
| Replication core: terms, Pre-Vote, election, log replication, commit, step-down, freshness lease, regimes Fresh, Stale and Expired | [src/p18/core/raft.py](../../src/p18/core/raft.py) | 392 |
| Ports it needs: storage, randomness, state machine callback | [src/p18/ports/raft.py](../../src/p18/ports/raft.py) | 30 |
| Deterministic simulator: clock with drift per node, network with loss, duplication, reordering and partitions, crashes with restart, invariant checkers | [src/p18/adapters/simcluster.py](../../src/p18/adapters/simcluster.py) | 350 |
| Tests: scenarios, seeded sweeps, and checks that the checker fails on broken rules | [tests/test_raft.py](../../tests/test_raft.py) | 135 |

The core respects the portability rule P1: it imports no clock, no random module, no socket and no Ray. The boundary test passes. The same core runs in the simulator and, later, in the Ray adapter.

**How a run works.** One seed gives one run, always the same. For 30 simulated seconds the simulator injects random partitions (including cutting off the current leader), crashes with restarts after 0.3 to 6 s, message loss of 0 to 40% and 5% duplicates, while clients keep proposing commands. Then it heals everything and gives 25 simulated seconds to recover. Every node's clock runs at its own rate (up to 1% or 2% off). Timers are the proposals of DS-02: heartbeat 100 ms, election timeout 1000 to 2000 ms, lease 300 ms, step-down 300 ms.

## 2. Exit criteria of ADR 0001

| Criterion | Result |
|-----------|--------|
| 1. Safety: at most one leader per term, logs that match, no two nodes applying different entries at one index, every committed entry present in later leaders | **Met [measured].** 2000 chaos runs and 40 more in the tests, with no violation. The invariants are checked after every event, and log matching every 100 ms |
| 2. Liveness: after the faults stop, a leader is elected and a write commits | **Met [measured].** In every run a write committed and reached every node (table below). The slowest took 2.8 s, which is about one election timeout |
| 3. Lease: with drift inside the bound, no node answers as fresh from an old version | **Met inside the stated assumptions [measured].** Two checks: a fresh node is never in a term older than one that already committed, and a fresh node has applied everything committed more than 500 ms before |
| 4. Effort fits the time box | The core is 392 lines and the simulator 350 lines. It was written and debugged in one work session. The team's own estimate for its members is left to the schedule |

| Runs | Violations | Recovery after the faults stop, ms (p50 / p99 / max) | All nodes fresh, ms (p50 / p99 / max) |
|------|------------|-----------------------------------------------------|---------------------------------------|
| 3 nodes, drift 1%, delay 1 to 30 ms, 1000 runs | 0 | 595 / 2045 / 2804 | 580 / 2006 / 2199 |
| 5 nodes, drift 1%, 500 runs | 0 | 258 / 1651 / 1977 | 257 / 1651 / 1977 |
| 3 nodes, drift 2%, delay 1 to 60 ms, 300 runs | 0 | 679 / 2072 / 2280 | 668 / 2072 / 2280 |
| 5 nodes, drift 2%, delay 1 to 60 ms, 200 runs | 0 | 384 / 1881 / 2093 | 376 / 1815 / 2093 |

Recovery is measured from the end of the faults until a new command is committed and applied on every node. A run has about 6 elections and 24 to 28 committed entries on average.

## 3. What the spike found

### 3.1 A new leader must have committed in its term before followers are fresh

The first chaos run (3 nodes, seed 1) failed the lease check. A leader had restarted, lost its volatile commit index, and won an election. Until it commits the no-op of its term, its commit index is behind the truth, but it announced that old number in its heartbeats. Followers saw a valid lease and an applied index equal to the announced one, so they considered themselves fresh while an entry had already been committed in an earlier term.

**Fix.** Heartbeats carry a `ready` bit: the leader has committed an entry of its own term. A follower is fresh only if the leader was ready. A leader serves as fresh only after the same condition. After this change all runs passed. This rule is **not in ADR 0001 or DS-02** and should be added (section 6).

### 3.2 The timing rule of DS-02 is sufficient, and it is not very tight

To check that the lease test can fail, the rule was broken on purpose in 40 runs of 5 nodes each:

| Configuration | Runs with a violation |
|---------------|-----------------------|
| Proposal: step-down 300 ms, lease 300 ms | 0 / 40 |
| Lease 500 ms (step-down 300, election minimum 1000) | 0 / 40 |
| Step-down 800 ms | 0 / 40 |
| Step-down 1000 ms | 1 / 40 |
| Lease 1500 ms | 7 / 40 |
| Leader never steps down | 31 / 40 |

For the lease rows the staleness slack of the second check grew with the lease (lease plus 400 ms), so only the first check, the term check, applies to them. The other rows used 500 ms.

Violations appear only when the sum of step-down and lease clearly passes the minimum election timeout, and above all when the leader never steps down. The rule `S + L + μ < E_min` of DS-02 is a safe side of the boundary, not the exact edge. One cause is that the two timers are not always at their worst case together. The spike does not try to find the exact edge, and we should keep the margin.

### 3.3 Pre-Vote is an improvement, not a requirement for safety

The core uses Pre-Vote, so a node that was cut off does not raise the term. As a test, it was switched off in 40 runs of 3 nodes. [measured]

| | With Pre-Vote | Without |
|---|---------------|---------|
| Violations | 0 | 0 |
| Terms per run | 6.4 | 7.0 |
| Slowest recovery | 1739 ms | 2521 ms |

In the scenario of one follower cut off for 5 s, without Pre-Vote it reached term 4 while the group was in term 1. When it returned, the whole group went to term 5 after a new election. With Pre-Vote the group stays in term 1 and the leader is not deposed. The effect is a lower cost of a recovery, not a safety property.

### 3.4 Smaller points

- A follower lease counts from the time a heartbeat is **received**, not sent. A duplicated heartbeat delayed longer than the margin μ would extend a lease beyond the safe point. The simulator delays messages at most 30 or 60 ms, so it does not test this. The assumption "message delay is below μ" is part of the rule and should be written into ADR 0001.
- A node that restarts forgets `last_current` in this version, so it counts as expired until it is fresh. The persisted hint of DS-03 section 6.2 is not implemented yet.

## 4. Limits of this evidence

| Limit | Consequence |
|-------|-------------|
| Storage is in memory and every write is complete and instant. There are no torn writes or slow disks | Crash during a write is not tested. DS-03 section 6.5 covers the on-disk design, and it needs its own tests |
| The network never delivers a message later than 30 or 60 ms | See 3.4. Unbounded delays are outside the tested model |
| No snapshots, no membership change, no real state machine of zones | Catch-up is by log only. DS-03 snapshots are not exercised |
| A process in the simulator is single-threaded and messages are Python objects | There is no serialization, no real concurrency and no Ray. The Ray adapter will add those and needs its own tests |
| Drift is a constant rate per node, from 1% to 2% | A clock that jumps is not tested (N6 of the ADR) |
| 3 and 5 nodes only | Larger groups are out of scope in the ADR |
| The checker looks at the properties listed. It is not a proof | A different bug could pass. More seeds can be run with `P18_SEEDS=500` |

## 5. Decision

The criteria of ADR 0001 section 8.1 are met under the stated assumptions. **Plan B (manual election) is not needed.** The replication core stays as component C5 and the next steps build on it.

## 6. Proposed changes to ADR 0001 and DS-02

1. **ADR section 4.4.** Add Pre-Vote: a node asks whether it would win before it raises its term.
2. **ADR section 4.5 and DS-02 section 4.4.** A node is fresh only if the leader has committed an entry of its own term, which makes its announced commit exact (3.1). A leader serves as fresh only after the same.
3. **ADR section 4.5.** State the assumption that message delay is below μ (3.4).
4. **DS-02 section 3.** Keep S = L = 300 ms and the constraint of section 3. Note that the spike confirms it is on the safe side (3.2).

These are edits to documents that are in review. They are listed here so the team decides before they are made.

## 7. How to reproduce

```
PYTHONPATH=src python3 -m unittest tests.test_raft -v       # about 10 s
P18_SEEDS=500 PYTHONPATH=src python3 -m unittest tests.test_raft
```

A single run, for example one seed with 5 nodes: `run_chaos(7, n=5)` in `p18.adapters.simcluster`. The scenarios of 3.2 and 3.3 change `Config` fields or replace `RaftNode._start_prevote`.
