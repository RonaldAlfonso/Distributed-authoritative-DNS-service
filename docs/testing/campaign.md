# The fault campaign, Phase 3

What failure each scenario injects, what the service was expected to do, and what it did, on the Go node, 2026-12-30. The numbers are in
[results.md](results.md#the-campaign-on-the-go-node-2026-12-30); the scenarios are in [scenarios/](scenarios/) and their checks in its
README. Every record below follows the ten fields of the course: scenario, workload, claim under test, prediction, configuration, fault
trigger, collected evidence, observed result, conclusion, remaining uncertainty.

**Common configuration.** Go node of `main` at `026185c`, run as processes on one machine (macOS 26.6, arm64, 10 cores, 24 GB). W = 5 s,
election timeout 1 to 2 s, heartbeat 100 ms, status sampled every ~103 ms, level 3 (each timing window shrunk by 200 ms at both ends).
Every scenario ran three times; every experiment row says how many runs it has.

## The library of the course and where each fault is tested

| Fault | What it is | Where | Result |
|-------|------------|-------|--------|
| F0 | No fault | SC-00, EXP-1 idle | 3 of 3 |
| F1 | Crash of a node | SC-01, SC-02, SC-14a, SC-14b, EXP-4 | 3 of 3; 100 kills of the leader |
| F2 | Restart of a node | SC-01, SC-07*, SC-08a, SC-08b, EXP-3 | 3 of 3 |
| F3 | Slow node | SC-11a, SC-11b (paused 3 s), SC-13b (slow disk) | 3 of 3 |
| F4 | Lost messages | SC-06 | 3 of 3 |
| F5 | Symmetric partition | SC-05a, SC-05b, SC-05c, EXP-2, EXP-5 | 3 of 3 (SC-05a: see record 2) |
| F6 | Partition with the leader in the majority | SC-05b | 3 of 3 |
| F7 | Partition with the leader in the minority | SC-05a | 3 of 3 after the window fix |
| F8 | Duplicated request | SC-03, F20/F21 test below | 3 of 3 |
| F9 | Duplicated and reordered messages | SC-03b, SC-06 | 3 of 3 |
| F10 | Client fails over to another node | SC-16, failover client | 3 of 3 |
| F11 | Stale reads | SC-05a, SC-05c, EXP-5 | max age 5.24 s, limit 5.5 s |
| F12 | Concurrent writers | SC-04 | 3 of 3 |
| F13, F14 | Two-phase commit | Not applicable: one zone group, no transaction across groups | |
| F15 | Leader change during writes | SC-02, SC-05a, EXP-4 | 3 of 3 |
| F16 | Overload | SC-12a, SC-12b, EXP-6, EXP-7 | 3 of 3 |
| F17 | Client retries | SC-03b, SC-16 | backoff 0.25 s doubling to 2 s |
| F18 | Membership churn | Not applicable: membership is fixed by the configuration (DS-05) | |
| F19 | CRDT merge | Not applicable: one leader orders every write | |
| F20 | Bad or missing credentials | Live test below | every case refused |
| F21 | Replayed request | Live test below | applied once |

Level two of fault tolerance (two of five nodes lost at once): SC-14a, SC-14b and SC-16, 3 of 3 each. Disk faults, which the library does
not list: SC-07a to SC-07h (power loss at each write point), SC-09a to SC-09e (damaged files), SC-13a, SC-15.

## Records

### 1. The leader crashes (SC-02, EXP-4)

- **Workload:** 4 writes and 10 queries a second (SC-02); in EXP-4 a steady writer.
- **Claim:** a crash of the leader leaves the service without a Fresh leader for less than 2.5 s at p99, and loses no accepted write.
- **Prediction:** about one election timeout, 1 to 2 s, plus a heartbeat.
- **Configuration:** 3 and 5 nodes.
- **Fault trigger:** SIGKILL to the leader 2 s after start; in EXP-4, five kills a run, ten runs for each size.
- **Evidence:** status samples, the answers of every node, the linearizability check of the harness.
- **Observed:** 3 nodes p50 1.32 s, p99 1.94 s; 5 nodes p50 1.26 s, p99 1.61 s. Every run elected a leader; no accepted write lost.
- **Conclusion:** holds, with 0.56 s of margin at the worst point.
- **Uncertainty:** processes on one machine, so no network delay; a real network adds its round trip to the election.

### 2. The old leader is in the minority (SC-05a, EXP-2, EXP-5)

- **Workload:** 2 writes and 10 queries a second.
- **Claim:** the leader cut from the majority stops answering as Fresh within 400 ms, answers Stale until W and then SERVFAIL; the
  majority elects a leader and goes on.
- **Prediction:** Stale once the acknowledgement of a majority is older than 300 ms (stepdown_ms), so about 0.3 s after the cut; a
  follower once no majority has answered for 0.8 s; SERVFAIL W after its last contact.
- **Configuration:** 5 nodes, split 2 and 3, healed at 12 s.
- **Fault trigger:** partition at 3 s.
- **Evidence:** status samples, every answer with its regime and EDE.
- **Observed:** 2 of 3 runs first, then 10 of 10. The failed run had no sample in the shrunk window of 3600 to 3700 ms; the samples on both
  sides said what the check asks: Stale from 3288 ms (0.29 s after the cut), a follower from 3804 ms. The window now ends at 4400 ms. Majority side 100% answered; no SERVFAIL before expiry; oldest Stale answer 3.72 s.
- **Conclusion:** the service holds; the check was too narrow for the sampling period.
- **Uncertainty:** the fix widens only the end of the window, so a node that became Fresh again inside 3700 to 4400 ms would now be caught
  later by the checks after it, not by this one.

### 3. Three nodes split two and one (SC-05c, EXP-5)

- **Claim:** a node alone serves Stale for at most W plus 500 ms, then SERVFAIL with EDE 24.
- **Fault trigger:** one follower isolated at 3 s, healed at 12 s.
- **Observed:** oldest Stale answer 5.24 s; limit 5.5 s. 3 of 3.
- **Uncertainty:** the age is measured by the clock of one machine; on two machines a clock drift adds to it (DS-03 bounds W by the lease).

### 4. Lost, duplicated and delayed messages (SC-06)

- **Claim:** from 1 s to 25 s, 20% of messages lost, 5% duplicated and each delayed 1 to 150 ms, under 5 writes and 50 queries a
  second: no invariant breaks, at least 50 writes are accepted, and the nodes agree within 5 s of the end of the fault.
- **Observed:** 3 of 3.
- **Uncertainty:** the delay is the same for every node; a single slow link of 250 to 1000 ms is not injected.

### 5. Power loss at each point of a write (SC-07a to SC-07h)

- **Claim:** a node that loses power at any point of a write starts again without losing an acknowledged entry, or refuses to start and
  says why.
- **Observed:** the six points reachable on processes (07a, 07b, 07e to 07h) 3 of 3. SC-07c and SC-07d need points inside one write and
  run only in the simulator.
- **Uncertainty:** the loss is simulated by the harness at the point the node names; a real drive can reorder its cache.

### 6. Damaged files (SC-09a to SC-09e)

- **Claim:** a cut tail is dropped; any other damage makes the node refuse to start.
- **Observed:** 3 of 3 each.

### 7. Overload (SC-12a, SC-12b, EXP-6, EXP-7)

- **Claim:** a flood of queries to one node, or of writes to the leader, does not stop the others, and the limit refuses what goes over it.
- **Observed:** one node answered 16 000 queries a second, all of them, p99 0.32 ms. Writes: 63 a second with one in flight, 126 with 16,
  every one of 1000 accepted. 3 of 3 for the scenarios.
- **Conclusion:** holds. Writes are bound by the disk: on macOS each Go `Sync` empties the drive cache (3.96 ms), see results.md.
- **Uncertainty:** the limit of 100 a second is never reached with one machine's disk, so EXP-6 does not exercise refusals on Go.

### 8. Two of five nodes lost at once (SC-14a, SC-14b, SC-16)

- **Claim:** with two nodes down, the three left keep a majority and the service goes on, including a write the administrator retries
  through another node.
- **Observed:** 3 of 3 each; the write of SC-16 applied once.

### 9. Bad credentials and replays (F20, F21)

- **Workload:** signed admin requests by hand to a group of 3 Go nodes in Docker.
- **Claim:** a request is applied only if it is signed by a known key, recent, and new; a replay is answered and not applied again.
- **Observed:**

| Request | Answer |
|---------|--------|
| No signature | 401 unauthenticated |
| Wrong signature | 401 unauthenticated |
| Unknown key | 401 unauthenticated |
| Body changed after signing | 401 unauthenticated |
| Signed ten minutes ago | 401 bad_time |
| Valid write | 200 accepted, index 3 |
| Same bytes again | 200, duplicate, index 3 |
| Same bytes to a follower | 421 not_leader |
| Same id, other content | 409 id_reused |

  The zone stayed at version 3. The audit log has a record for each request, the refused ones included, and never the secret;
  `audit_check` reported "1 files, 14 records from seq 1, the chain is whole".
- **Uncertainty:** run once by hand; the same cases are in the Go unit tests.

## What the campaign does not show

- One machine: no network latency, no clock drift between nodes, one disk for every node.
- The delay fault is global; a single slow node is tested by pausing it, not by delaying its links.
- Groups of 3 and 5 only; membership is fixed.
