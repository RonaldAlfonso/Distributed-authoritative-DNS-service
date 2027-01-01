# Phase 2 and Phase 3: work plan

| Field | Value |
|-------|-------|
| Status | **Done**. The plan of Phase 2 as written on 2026-12-15; what happened on the way is in [section 6 of the report](report/secciones/6-evolution.md) |
| Issue | ST-02 (schedule), ST-01 (language) |
| Date | 2026-12-15 |
| Source of the requirements | The course site: [methodology](https://matcom.github.io/distributed-systems-2026/projects/methodology/), [schedule](https://matcom.github.io/distributed-systems-2026/course/schedule/), [P18](https://matcom.github.io/distributed-systems-2026/projects/p18-distributed-dns/). Read on 2026-12-15 |
| Decided | On 2027-01-01 we hand in **the whole service without Ray, in Go**, and the architecture report. Go as in ADR 0002. Work is split in the two lanes of the [component map](architecture/component-map.md) section 4 |
| Lanes | **Lane A** (DNS and administration): Ronald Alfonso Pérez. **Lane B** (distribution): Camilo Humberto Pérez Fleita. Decided on 2026-12-16. On 2026-12-18 lane B took the parts the state machine is made of (C1, the zone model and hash of C2, the operations of C7), because none of them existed in Go yet: see section 4 |
| Still unknown | The dates of the oral defenses (official exam timetable) |

## 1. What is due

| Part | Due | What we hand in | Weight |
|------|-----|-----------------|--------|
| 1. Ray implementation | 2026-12-01 | Done: the Ray prototype and its five artifacts ([phase1](phase1.md)) | 15 % |
| 2. Service without Ray | **2027-01-01, 23:59:59 UTC−4** | The Go service: one process per node, 5 nodes, passing the golden vectors and the scenarios; and the architecture report in the five sections of the methodology's template (section 8) | Part of the 50 % of Phase 2 |
| 3. Final examination | Official exam timetable | Oral defense of the service without Ray; the campaign and the Ray/native comparison | 35 % |

**Phase 2 (50 %)**: architecture and justification 10 %, functional correctness 15 %, distributed correctness 10 %, failure and recovery 10 %, testing and observability 5 %.

**Phase 3 (35 %)**: fault and workload campaign 10 %, correctness and guarantee analysis 5 %, Ray/native comparison 5 %, individual technical defense 10 %, reproducibility, report and disclosure 5 %.

**Rules that shape the work:**

- **Ray is forbidden at run time**, and may not come back through another component that hides a distributed operation. Any library or infrastructure feature that hides a distributed operation our code does not manage is forbidden; a serialization library is allowed. No answer from the instructors means no. We use the Go standard library only.
- **Level-two fault tolerance:** the service keeps client-side functionality and recovers when **any two components fail at once**. That needs a group of **5 nodes** (section 7).
- Every member defends the whole solution individually.

## 2. Why the move to Go is a translation and not a redesign

The Phase 1 architecture was built so that Ray could be taken out (ADR 0002, rules P1 to P10). Checked on the code on 2026-12-15:

| What | Evidence | What it gives the Go port |
|------|----------|---------------------------|
| Ray sits in the adapters only | `ray` is imported only by `adapters/cluster.py`, `experiment_inflight.py` and `run_record.py`. `tests/test_boundaries.py` fails if the core or the ports import `ray`, sockets, threads, `asyncio`, `subprocess`, `time`, `random` or an adapter | The core (C1 to C8) has nothing to remove: it is translated, not taken apart |
| The core is a state machine | `Node.handle(event) -> list[action]`. Events (`Tick(now_ms)`, `Frame`, `AdminRequest`, `AdminBatch`, `AdminRead`, `SnapshotPrepared`) and actions are frozen data. Time and randomness come in as values | A Go `func (n *Node) Handle(ev Event) []Action` with the same events. The same inputs give the same outputs, so the Python behavior is the specification |
| The core uses the standard library only | `dataclasses`, `struct`, `hashlib`, `hmac`, `zlib`, `json`, `ipaddress`, `re`, `base64`, `enum`. No third-party package | Each has a standard Go package: `encoding/binary`, `crypto/sha256`, `crypto/hmac`, `hash/crc32`, `encoding/json`, `net/netip` |
| No threads in the core (P9) | The runtime (`adapters/runtime.py`) owns one loop thread; only it touches the core | One goroutine owns the core; channels replace the queues |
| Bytes cross every boundary (P2, P3) | Frames (`core/msg.py`), operations and canonical JSON (`core/canonical.py`) are specified byte by byte | Go nodes speak the same wire as the Python nodes |
| Golden vectors (P10) | `tests/golden/vectors.json` (31 DNS messages), `frames.json` (11 frames), `auth.json` (3 signed requests), `example.test.zone` | The Go tests read the same files: a byte that differs is a failure |
| Fixed-width integers (P5) | Serials and counters masked with `0xFFFFFFFF`; RFC 1982 serial arithmetic | `uint32` and `uint64` in Go, no hidden overflow |
| Errors are values (P7) | Public functions return a value or an error: `load_zone` gives `(zone, error)`, decoding gives an error value | Go's `(value, error)` without change |
| Ray is already gone, in Python | Delivery 2 (PR #119, in `main` since 2026-12-15) runs the service with no Ray: `server.py` (one process per node), `tcptransport.py`, the control channel, `livecluster.py`, `deploy.py` with Docker. CI runs three real containers | Every component that replaces Ray is designed, built and tested. Go translates it too (section 3) |
| Black-box tests | The scenarios as data; at level 3 the harness drives node processes through their ports and the control channel | The same scenarios judge the Go node, once the harness can start another executable (`--node-command`) |

**What does not carry over one to one**, and must be handled on purpose:

- **Exceptions inside the core.** `state.py` (18 `raise`), `masterfile.py` (34), `store.py` (7) and `node.py` (4) raise inside and turn the failure into a result at their edge (`_Fail` in `state.py`). In Go these become `error` returns; the remaining `ValueError`s are defects or bad configuration and become `panic` or a refused start.
- **Python idioms.** `MappingProxyType`, dicts used as JSON, `dataclass(frozen=True)`. In Go: structs with unexported fields and copies on read, and the canonical JSON written by hand (`encoding/json` does not sort keys of structs or keep our number rules).
- **Threads and futures in the runtime.** `Future`, `queue.Queue`, `threading` become channels, `select` with `default` (drop when full) and `context` deadlines. The rules stay: bounded queues, newest frame dropped, the newest AppendEntries replaces the older one.
- **The harness starts `python -m p18.adapters.server`** (`livecluster.py` line 137). It needs a `--node-command` option so it can start the Go executable with the same flags.

## 3. What Ray did, and what takes its place

Ray did five things for the service ([Ray dependency map](architecture/ray-dependency-map.md) section 6). Each now has a component of ours, already built in Python by delivery 2. The full table is in the [component map](architecture/component-map.md) section 2.7.

| Ray did | Component (new IDs) | Python (delivery 2) | Go |
|---------|---------------------|---------------------|----|
| Started a node as an actor with its `spec` | A7 node process | `server.py` | `cmd/p18-node` |
| Ran the actor's calls on a pool of 32 threads | A8 runtime | `runtime.py` | `internal/runtime` |
| Carried frames (`deliver.remote`), with one token for the whole runtime | A9 peer transport | `tcptransport.py` | `internal/transport`, with the MAC checked before accept and an idle limit |
| Found peers by name; told a node it was a restart | A10 group configuration | `--peer`, `--bootstrap`, the `meta` file | `internal/config` |
| Started, restarted and killed the processes | A11 launcher and supervisor | `livecluster.py`, `deploy.py` | Kept in Python, drives the Go executable |
| Carried the driver's calls (`ray.get`) | A12 control channel (tests only) | `control.py` | `internal/control` |
| Reached the leader for the administrator (`RayCluster.admin`) | A13 admin client with failover | `admin_client.py` (one node; failover is missing) | Kept in Python, failover added |

Failure detection, serialization, durability and fault injection were never Ray's; they stay in C4, C5, C6, C8, A5 and T4.

## 4. Size of the translation

Lines of Python that become Go (without tests):

| Lane | Parts | Python lines |
|------|-------|-------------:|
| A, DNS and administration | C2 (`masterfile`, `zonestate`), C3 (`resolver`), C7 (`admin`, `auth`, `audit`, `httpwire`), A1, A4 | about 3 000 |
| B, distribution | C8 (`msg`), C5 (`raft`, `state`, `dedup`), C6 (`store`), C4 (`node`, `view`), A5, A7 to A10, A12, T4 wrappers, A6. Since Dec 18 also C1 (`names`, `codec`, `dnscanon`), C2 (`zone`, `zonehash`), C7 (`ops`) and `canonical` | about 7 700 |
| Not translated | Scenario judge and metrics (`scenario*.py`), launcher, deploy, admin client, experiments: tools that drive the node from outside | |

About 10 700 lines of Python, maybe 14 000 to 17 000 of Go, in 17 days for two people. That is possible only because nothing is designed during the port: the Python code is the specification, and a question is answered by reading it, not by deciding.

## 5. Plan to 2027-01-01

Each lane writes its tests first from the golden files and from the Python tests of the module it translates.

| Days | Lane A (DNS and administration), Ronald | Lane B (distribution), Camilo | Both |
|------|---------------------------------|-----------------------|------|
| Dec 15–16 | | | **G0.** `native/` Go module, package layout (component map 2.7), ports as interfaces, a Go job in CI, the boundary test for Go, a loader for the golden files. `--node-command` in `livecluster.py` and `deploy.py`. Defaults to 5 nodes |
| Dec 16–18 | C1: names and codec; the 31 DNS vectors pass (taken by lane B on Dec 18, see Dec 18–20) | C8: frames; the 11 frame vectors pass. Canonical JSON, which C8, C6 and C7 use (moved from lane A on Dec 16: the frames need it first). **Done:** PR #122. C5 Raft, ahead of plan: PR #123 | |
| Dec 18–20 | C2: master file, zone states | C5: replicated state and deduplication, with what it is made of: C1 names, codec and canonical forms, C2 zone model and hash, C7 operations. **Done:** PR #124. Then C6: log, snapshots, recovery; A5 on the file system | **Checkpoint Dec 20:** the vectors of C1 and C8 pass; Raft elects and replicates in a Go test |
| Dec 20–22 | C3: resolver. A1: DNS over UDP and TCP with bounded workers; `dig` answers a static zone | C6 and A5, if not finished. C4: the node (`node.py`, `view.py`) | Report: sections 1 and 2 (section 8) |
| Dec 22–25 | C7: signed requests (the 3 auth vectors pass), audit, rate limits, `admin`. A4: the HTTP/1.0 endpoint | C4: the node: regimes, founders, joining nodes, snapshot hand-off | **Checkpoint Dec 24:** three nodes in one Go test process accept a write and serve it by DNS |
| Dec 25–27 | A13: failover in `admin_client.py` | A8 runtime, A9 transport (MAC before accept, idle limit), A7 node process with the same flags as `server.py`, A12 control channel, T4 fault wrappers | Report: section 3, each lane profiles its own components |
| Dec 27–29 | | | **Integration.** Five Go processes form a group; the scenarios at level 3 run against them, the smoke set first and then all 36; `dig` conformance; the Docker image and the CI job on Go containers. **Checkpoint Dec 27:** a 5-node Go group survives a leader crash |
| Dec 29–31 | Fix what the scenarios find | Fix what the scenarios find | Report: sections 4 and 5, checked against the events of a Go run of SC-14b; decision record and the seventeen decisions |
| Jan 1 | | | Freeze, both review, tag `delivery-2`, submit |

**If the plan slips**, cut in this order and write each cut down as a known limit, with the scenario it affects: (1) compaction and snapshot hand-off (a new node catches up from the whole log instead); (2) the file-fault wrapper and the cooperative pause; (3) the write rate limit and the limit on failed requests; (4) the detail of `/v1/metrics`. Nothing is cut from the DNS answer, the replication, the leases or the two-failure scenarios.

**There is no fallback to Python.** The Python service cannot be handed in: the service of Jan 1 is the Go one. If a checkpoint is missed:

- **Dec 20 or Dec 24 missed:** the lane that is ahead takes the next part of the lane that is behind (lane A takes the store, C6 and A5, from lane B), and the first cut of the list above is made at once.
- **Dec 27 missed** (five Go processes do not survive a leader crash): from that day nothing new is written; both members work only on the group, in this order: election and replication between processes, recovery after a crash, then the scenarios. The cuts 1 to 4 are all made, and the report is written from what runs.

## 6. How the Go service is accepted

| Level | Test | Source |
|-------|------|--------|
| Unit | The golden files: DNS messages, frames, signed requests | `tests/golden/` |
| Unit | The Python unit tests of each module, translated with it | `tests/test_*.py` |
| Conformance | `dig` against a Go node | T2 |
| Group | Every scenario that runs at level 3, on 5 Go processes, judged by the Python harness | `scenarios/`, `--node-command` |
| Deploy | A group of Go containers in CI | the job "Three containers", moved to 5 and to the Go image |

## 7. Two failures at once

A node is one process, so the pairs are: two followers, the leader and a follower, and (for the client) the node it was using and another one.

**The group is 5 nodes.** With 5, any two failures leave a majority of 3: writes go on after an election and every surviving node keeps answering Fresh. With 3, two failures stop writes and queries expire after W, which loses client-side functionality.

| Client | Needs | State |
|--------|-------|-------|
| A DNS resolver | Another node to ask | Every node answers every zone. The NS set names the nodes, and a resolver retries another server ([RFC 1035 section 7.2](https://www.rfc-editor.org/rfc/rfc1035#section-7.2)) |
| The administrator | To reach the new leader when its node or the leader fails | A13: `admin_client` takes a list of nodes, follows `not_leader`, moves on after a timeout, keeps the operation ID |

Evidence: SC-14a and SC-14b (two crashes at once, 5 nodes) on the Go processes, and a new scenario where the leader and the administrator's node fail together (F10 and F15).

## 8. The architecture report

Written alongside the code (section 5), from the design the Go service runs.

| Section of the template | Comes from | Missing |
|---|---|---|
| 1. Service and guarantees | Contract sections 1 to 7 | A short version |
| 2. Architecture without Ray | Architecture diagram, Ray dependency map section 6, component map 2.7, `operations.md` | A diagram of the deployed system (containers, processes, ports, peer links) |
| 3. Component profile | Architecture sections 2 to 4, component map, DS-02, DS-03 | One fixed form per component |
| 4. End-to-end operation | Architecture section 5 | A full trace of one `put_rrset` on the Go nodes, to a `dig` on a follower seeing the new serial |
| 5. Two failures and recovery | SC-14a, SC-14b, ADR 0001, section 7 | The pair analysis and one pair traced through failure and recovery |

Next to it: the decision record (requirement, Ray mechanism, native candidates, chosen design, trade-off) and the seventeen decisions below.

| Decision | Our answer | Gap, and where it is closed |
|----------|-----------|-----------------------------|
| Communication | DNS on UDP and TCP; signed HTTP/1.0; framed TCP with a MAC between nodes | MAC before accept and an idle limit: built into A9 in Go |
| Identity | Node IDs in the configuration; operation IDs; key IDs | none |
| Discovery and bootstrap | Static peers; founders with `--bootstrap` | Admin client failover: A13 |
| Membership | Fixed group of 3 to 9 | Justify static membership |
| State ownership | One replicated log; full copy on every node | none |
| Durability | Committed on a majority, each with its log flushed | none |
| Replication | Leader-based log replication with snapshots and catch-up | none |
| Consistency | Linearizable writes; local reads bounded by regime (C8) | The bound depends on heartbeat delay: written as a known limit |
| Retries | Operation IDs, deduplicated by log order | none |
| Failure detection | Heartbeats, election timeouts, leases, S and Q | none |
| Partition policy | Majority writes; minority answers Stale then Expired | none |
| Recovery | From the files; a node with no files joins without voting | none |
| Reconciliation | The leader's log wins; a divergent zone is detected by its hash | Repair not built: known limit, after Jan 1 |
| Scheduling | Not applicable: every node serves every zone | One paragraph |
| Backpressure | Bounded queues, REFUSED, 429, limit on failed requests | none |
| Observability | Events with operation IDs, status, `/v1/metrics` | none |
| Security | Signed and authorized administration, audit chain, MAC between nodes | See Communication |

## 9. After January 1 (Phase 3)

| WP | Content |
|----|---------|
| F3 | Repair of a divergent zone: the node asks the leader for a snapshot (DS-02 T5) |
| F4 | The lease measured from the follower's own send time (the bound of C8 under delay) |
| V1 | Map the minimum campaign (eight scenarios) and P18's questions to the scenario files; write the missing ones |
| V2 | An experiment record per significant experiment, in the course's ten fields |
| V3 | The campaign on the Go nodes, five runs each |
| V4 | The Ray/native comparison on the eleven dimensions, from Phase 1 results and V3 |
| V5 | Defense drill: each member explains every guarantee, injects a fault and predicts it, modifies a small part |

## 10. Risks

| Risk | Mitigation |
|------|------------|
| 17 days are short for about 11 000 lines | No design during the port; checkpoints on Dec 20, 24 and 27; the cut list of section 5 |
| Lane B is on the critical path (Raft, store, node, runtime) | Lane A takes the HTTP wire and A13; lane A helps integration from Dec 27 |
| The report is left to the end | Sections written as each part is finished (section 5), not on Dec 31 |
| Go and Python disagree on a byte | Golden files first; a mismatch is fixed in Go, or the vector is wrong and both change in one commit |
| A dependency hides a distributed operation | Standard library only, checked in CI |
| No Go toolchain yet on the machines | Install it on Dec 15 (Go 1.22 or later); CI runs the same version |

## 11. Inputs still needed

1. The dates of the oral defenses.
2. Whether the submission is a new GitHub issue or the existing one.
