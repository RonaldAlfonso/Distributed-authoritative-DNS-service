# The architecture report: the service without Ray

Part 2 of the project (due 2027-01-01): *a report explaining the architecture without Ray and each of its components in depth*. It follows the
template of the course's [methodology](https://matcom.github.io/distributed-systems-2026/projects/methodology/), one file per section, and
describes the Go service in [`native/`](../../native), which is the service handed in.

| # | Section of the template | File | Status |
|---|-------------------------|------|--------|
| 1 | Service and guarantees | [1-service.md](1-service.md) | Written |
| 2 | Architecture without Ray: nodes, processes, communication paths, what replaces each responsibility of Ray | [2-architecture.md](2-architecture.md) | Written |
| 3 | Component profile, for every component | [3-components.md](3-components.md) | Written, for every component of the Go service and for the admin client (A13), which stays in Python |
| 4 | End-to-end operation: one `put_rrset` traced from the client to a `dig` on a follower | [4-operation.md](4-operation.md) | Written, from a run of five Go processes ([trace_write.py](trace_write.py)) |
| 5 | Two failures and recovery: every pair of components, and one pair traced through failure and recovery | [5-failures.md](5-failures.md) | Written. The traced pair is the leader and a follower crashing at once (SC-14b), on five Go processes |
| | Decision record: the seventeen questions | [decisions.md](decisions.md) | Written |

## Where the evidence is

The report cites evidence that a reader can run. The main pieces:

- **The Go node is the Python node, translated and checked.** Every package of the core was compared with the Python version on recorded
  inputs: the Raft traces (86 148 calls), the store traces (40 runs with power cuts), the node traces (31 045 events with partitions, crashes and
  snapshots), and the cases of the state machine and the DNS codec (12 473). The files are in `tests/golden/`, and the Go tests that replay them
  are in `native/internal/*/`.
- **The same harness judges both.** `tests/test_go_live.py` drives five Go processes with the live harness of the scenarios: elections, a
  partition of the leader, a pause, a crash and a restart.
- **The same scenarios judge both.** The 36 scenario files run on Go processes through `--node-command`, unchanged: the 34 that run on
  processes pass, two of them after a change to the flood scenarios that applies to both nodes (section 5.3, and the run in
  [results](../testing/results.md)). `tests/test_livecluster.py` runs on Go nodes in
  CI: signed writes, retries, disk faults, restarts.
- **Two failures at once, in containers.** `tests/test_deploy.py`, `GoDockerDeploymentTest`: five Go containers take the demo writes, two
  are killed together (the leader among them), the other three elect a leader, answer DNS and take a new write, and the two come back with
  it.
- **CI** runs all of it on every pull request: the Go module with the race detector, the Python suite, and the containers.

## Related documents

[Behavioral contract](../architecture/behavioral-contract.md) (frozen in Phase 1: what a client can rely on) ·
[Ray dependency map](../architecture/ray-dependency-map.md) (what Ray did, with evidence) ·
[Component map](../architecture/component-map.md) (every component and its Go package) ·
[Node process](../architecture/node-process.md) (the interface of a node) ·
[Operations](../operations.md) (how to run the group) ·
[Phase 2 plan](../phase2-plan.md) ·
[Fault campaign](../testing/campaign.md) (Phase 3: a record for each fault, on the Go node) ·
[Ray and native compared](../testing/comparison.md) (the same experiments on both) ·
[QA of the Go node](../testing/qa.md) (random faults, DNS against the reference, false failures)
