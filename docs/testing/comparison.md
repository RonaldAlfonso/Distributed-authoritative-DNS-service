# Ray and the native service compared

Phase 1 ran the node of the service in Python on Ray. Phase 2 replaced Ray with the Go node `p18-node`, which uses only the standard
library. This page puts the two side by side on the same scenarios and experiments. What Ray did and what replaced it is in the
[Ray dependency map](../architecture/ray-dependency-map.md); the choices are in [decisions.md](../report/secciones/decisions.md).

**The machines differ.** The Ray numbers were measured on 2026-11-30 on a Linux laptop (15 GB, Python 3.10, Ray 2.60); the Go numbers on
2026-12-30 on a Mac (arm64, 10 cores, 24 GB, Go 1.27.5). Both use the same harness, the same scenario files and the same checks. A small
difference is noise; only a factor of two or more says something about the design, and even then the disk and the operating system can
explain it, as with EXP-6 below.

## Correctness and failure behaviour

The two pass the same thing: every scenario file and every experiment row. The contract a client sees (Fresh, Stale and Expired answers,
the EDE codes, the admin API) is the one frozen in Phase 1, so nothing a client relies on changed.

| | Ray, Phase 1 | Go, Phase 2 |
|--|--|--|
| Scenarios | all pass (results.md, 2026-11-30) | 101 of 102 runs, then all; one check widened (campaign.md) |
| A node dies | Ray starts the actor again (`max_restarts=-1`) with empty memory; our store recovers it from its files | nobody, on purpose: the operator or a test starts the process again (the Docker deploy has no restart policy); it recovers from its files the same way |
| Group membership | the fixed `peers` list; Ray's GCS knew the actors, and the service never read it | the fixed list in the configuration |
| Messages between nodes | our frames inside Ray actor calls, fire and forget | length-prefixed frames over TCP, one connection per pair |
| Outside the group | the Ray head (GCS) names, places and restarts every actor; its death was not measured (Ray dependency map) | nothing: any majority of the nodes is enough |

The last row is the difference that matters: with Ray every node depends on a control service that the Raft group does not replicate.

## Latency and recovery

| Experiment | What | Ray | Go |
|--|--|--|--|
| EXP-4 | time without a Fresh leader after the leader dies, 3 nodes, p99 | 1870 ms | 1936 ms |
| EXP-4 | the same, 5 nodes, p99 | not run | 1612 ms |
| EXP-1 | a change visible on every node, idle, p99 | ~110 ms | 113 ms (3 nodes), 118 ms (5) |
| EXP-5 | oldest Stale answer (limit 5500 ms) | 5232 ms | 5239 ms |
| EXP-3 | restart to Fresh | 518 to 825 ms | 238 to 471 ms |
| EXP-7 | DNS answers at 16 000 a second, p99 | 4.36 ms | 0.32 ms |
| EXP-6 | writes a second, 1 / 4 / 16 in flight, limit 100 | 211 / 326 / 100 | 63 / 88 / 126 |

- **EXP-4, EXP-1 and EXP-5 are the same.** They are set by the timeouts of the protocol (election 1 to 2 s, heartbeat 100 ms, W = 5 s in the tests),
  which did not change. That is the expected result: the protocol decides them, not the runtime.
- **EXP-3 and EXP-7 are faster on Go.** A restart reads the files and replays the log in compiled code, and a DNS query is answered
  without the interpreter; Ray also added a call between the server and the actor for each query.
- **EXP-6 is slower on Go, because of the disk.** On macOS Go's `File.Sync` is `F_FULLFSYNC`, measured at 3.96 ms against 0.05 ms for a
  plain `fsync`; each accepted write waits for three of them (the leader, a follower, the audit). The Ray run was on Linux, where both
  languages call `fsync`. Go on macOS pays for stronger durability; this is not a cost of leaving Ray. On Ray, with 16 in flight the limit
  of 100 a second was the bound; on Go here the disk is.

## Startup, size and resources

| | Ray, Phase 1 | Go, Phase 2 |
|--|--|--|
| Start the runtime | `ray start` 5.9 s | none |
| Start 5 nodes | 1.3 to 2.5 s after Ray is up | 0.7 s for every `docker run`, all Fresh in 1.8 to 2.3 s |
| What a node needs | Python, Ray and its 18 wheels (67 MB for Ray alone on macOS arm64) | one static binary: 6.34 MB in the image (the Linux build of the image, 6 337 702 bytes; the macOS build is 6.78 MB) |
| Container image | 211 MB (`p18-node`) | 6.34 MB (`p18-node-go`) |
| Memory of a node | not measured | 6.6 to 11 MiB |
| Third-party dependencies | Ray and what it pulls in | none (`go.mod` has no `require`) |

## Code and operations

| | Ray, Phase 1 | Go, Phase 2 |
|--|--|--|
| Code of the node | Python, 18 507 lines in `src/p18` (8 096 in the core, 805 in the Ray adapters) | Go, 18 114 lines without tests, 16 505 of tests |
| Where Ray is | adapters only; the core never imports it | nowhere: Phase 1 code only |
| Debugging a node | Ray dashboard and actor logs | `/status`, the node's own log, the audit log and `audit_check` |
| Running the group | a Ray cluster, then the actors | one process per node, by hand, systemd or Docker (operations.md) |
| Upgrading | Ray, Python and the service together | one binary |

The Go node is as long as the Python one because it does what Ray did: the transport, the supervision hooks, the configuration and
the start of a node are now code of the service. That code is the price of removing Ray.

## What this comparison does not show

- The two were measured on different machines and operating systems; no row was repeated on one machine for both.
- The memory of a Ray node was not measured.
- Both ran every node on one machine, so neither number includes a real network.
