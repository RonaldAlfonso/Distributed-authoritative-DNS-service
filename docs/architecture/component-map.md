# Component map and layered work plan (draft)

| Field | Value |
|-------|-------|
| Status | **Built.** Started as the input of AR-01; kept up to date as the map of every component and its Go package |
| Scope | First delivery (Python with Ray). Second delivery (the service without Ray, in Go) as a delta in section 2.7 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | The other member, on each pull request that changed it |
| Related issues | AR-01, ST-01, ST-02, RQ-01, DS-01, DS-02, DS-03, TS-01 |

This draft lists every component the first delivery needs, which part each belongs to, what each depends on, and the order to build them. It feeds AR-01 (components and state owners) and ST-02 (schedule). It does not replace them.

## 1. Inputs and gaps

Built from: [DNS standards survey](../state-of-the-art/dns-standards.md) (B1 to B25 are its mandatory behaviors), [ADR 0002](../adr/0002-language-and-tooling.md) (portable core plus thin Ray adapter, rules P1 to P10), the module scopes of [CONTRIBUTING](../../CONTRIBUTING.md), the issue plan, and Conferences 1 to 4 of the course.

**Not known when this was written**

- The official P18 bullets. RQ-01 requires one requirement per bullet, so this map may be incomplete until they are in the repo.
- What the professor requires the Ray version to demonstrate, and the dates of both deliveries.
- The owners of each module.

Statements about what Ray does for us are marked **[assumption]**. They come from Conference 2 and must be checked before AR-01 relies on them.

## 2. Component map

Four kinds of part: the **portable core** (no Ray, no sockets, no clock), the **ports** (interfaces the core uses), the **adapters** (implement ports and talk to the outside, where Ray lives in delivery 1) and the **test and evaluation tools**.

```
 dig / clients ──UDP/TCP──► A1 dns-frontend ─────┐
 admin ─────────────────► A4 admin-api ─────────┤
                                                 ▼
                              ┌───────────── A2 ray-node (one Actor per node) ─────────────┐
                              │  PORTABLE CORE                                             │
                              │  C1 dns-codec   C2 zone        C3 resolver                 │
                              │  C4 node-fsm    C5 repl-logic  C6 store-format             │
                              │  C7 admin-core  C8 msg                                     │
                              └──────┬───────────────┬────────────────┬────────────────────┘
                              port: transport   port: storage   port: clock / timers / random
                                     │               │                │
                          node ◄──► node        A5 storage-fs      (system)
      A3 ray-cluster: launches N nodes, placement, supervision      A6 observability
      T1..T6: tests, fault injector, topology launcher, metrics harness
```

### 2.1 Portable core

| ID | Component | Responsibility | State owned | Depends on | Source |
|----|-----------|----------------|-------------|------------|--------|
| C1 | `dns-codec` | Decode and encode DNS messages: header flags, four sections, RR formats for the supported types, name compression (decoder must understand pointers, encoder may skip them), size limits. Bytes to typed message and back. Malformed input returns an error value, never an exception | none | none | SA-02 §2.3, B14, B18, B19 |
| C2 | `zone` | Zone model (RRSets, SOA, delegation cuts, glue), zone loading with validation, versioning. A new version is built whole and switched atomically | Zone contents per version | C1 | SA-02 §2.2, §3.1, B22, B23 |
| C3 | `resolver` | Pure function `(zones, query, node status) -> response`: nearest zone, CNAME chains, wildcards, referrals, NXDOMAIN and NODATA with SOA, AA and TC bits, size limits | none | C1, C2 | B1 to B15, B20, B21 |
| C4 | `node-fsm` | Node status and the table *status x query -> response*, including what a stale or expired zone answers. Function `(state, event) -> (state, actions)`. Owns the decision "may I answer authoritatively" | Node status, timers | C2, C5 | DS-02 |
| C5 | `repl-logic` | Operation log, ordering, application of operations, deduplication by operation ID, catch-up of a node that is behind, role logic (fixed primary or election, decided in DS-01) | Log position, role | C2, C8 | DS-01, DS-03 |
| C6 | `store-format` | Log entry and snapshot formats, checksums, recovery procedure (verify, drop a torn tail, rebuild a version) | none; works through the storage port | C2 | DS-03 |
| C7 | `admin-core` | Administrative operation format, operation IDs, authentication and authorization rules, audit records, replay protection | Audit trail | C5 | DS-03 |
| C8 | `msg` | Inter-node message formats (byte-level specification, rules P2 to P4 of the ADR), framing, versioning | none | none | DS-03, AR-01 |

### 2.2 Ports

| Port | Purpose |
|------|---------|
| Transport | Send and receive bytes to another node with timeouts. Replaceable by a network simulator (AR-01) |
| Storage | Append, read, flush and atomic replace of files |
| Clock, timers, randomness | All time and randomness enter the core as events or values, so tests are deterministic |

### 2.3 Adapters (delivery 1)

| ID | Adapter | Responsibility | Notes |
|----|---------|----------------|-------|
| A1 | `dns-frontend` | UDP and TCP sockets, two-octet length framing over TCP, UDP truncation, bounded queue with a fixed worker pool and explicit rejection when full | Not Ray. Course material: bounded queues and backpressure, never an unbounded queue (Conference 3) |
| A2 | `ray-node` | A Ray Actor wrapping the core for one node. Executes the actions the core returns. The Actor runs its calls on 32 threads (`max_concurrency=32`) and hands them to the single loop thread of the core, so the core needs no locks | **[assumption]** Actor state is lost if it dies, so state comes back from persistence (C6, A5) |
| A3 | `ray-cluster` | Driver that starts N nodes, places them, applies the test topology and restarts failed nodes | **[assumption]** Ray reschedules Tasks on node death but does not restore Actor state |
| A4 | `admin-api` | Network endpoint that receives administrative operations and hands them to C7 | Protocol decided in DS-03 |
| A5 | `storage-fs` | Implements the storage port on the file system | |
| A6 | `observability` | Metrics, logs and a status view per node: role, health, replication lag, zone version | Course material: expose metrics, logs and traces from the start (Conference 2) |

The inter-node transport in delivery 1 is either Ray remote calls carrying our `bytes` messages, or our own sockets. This is open decision D2.

### 2.4 Test and evaluation tools

| ID | Tool | Purpose |
|----|------|---------|
| T1 | Golden vectors | Query bytes to expected response bytes. Language-neutral, shared by both deliveries |
| T2 | `dig` conformance | `dig` as the oracle for the DNS behaviors in B1 to B25 |
| T3 | Scenario runner | Runs failure scenarios written as data: crash during a change, partition, leader crash, long absence, administrator retry, two administrators at once (TS-01) |
| T4 | Fault injector | Loss, delay, duplication, partitions and crashes. See D2 for where it can sit |
| T5 | Topology launcher | Starts 3 to 5 nodes |
| T6 | Metrics harness | Propagation time, availability under failure, recovery time |

### 2.5 Owner of each piece of state

| State | Owner |
|-------|-------|
| Zone contents and versions | C2, persisted through C6 |
| "May this node answer authoritatively" | C4 |
| Operation log and applied position | C5, persisted through C6 |
| Role (primary, follower) | C5 |
| Audit trail | C7 |
| Which nodes exist and where they run | A3 in delivery 1; A10 (the configuration of the group) in delivery 2, see section 2.7 |

### 2.6 The six dimensions of Conference 2 applied

| Dimension | Position in this design | Pending |
|-----------|-------------------------|---------|
| State and data | The zone is the source of truth on each node and is replicated. Nodes serving only queries from a version are interchangeable, nodes that hold the log are not | Who may write (DS-01) |
| Coupling | Queries are answered locally and never wait for other nodes. Replication is asynchronous or quorum-based | Accepted versus visible (DS-02) |
| Topology and scale | Replicate the whole zone on every node, no partitioning | Scale target (RQ-01) |
| Discovery and scheduling | Delivery 1 leans on Ray **[assumption]**, delivery 2 builds it | D1 |
| Partial failures | A node that cannot confirm its data stops answering authoritatively after a bound, as DNS does with EXPIRE (SA-02 §3.1) | Policy (DS-02) |
| Semantics and observability | Operation IDs and deduplication, metrics from the first layer | DS-03 |

### 2.7 Delivery 2: the components that take Ray's place

The [Ray dependency map](ray-dependency-map.md) section 6 lists everything Ray did for the service: it started and restarted the node processes, carried the frames between them, found a peer by name, told a node that it was a restart, and carried the driver's calls. Each of these becomes a component of ours. Nothing else changes: the core (C1 to C8) and the ports stay as they are, and the adapters A1, A4, A5 and A6 are rewritten against the same ports.

```
 dig / clients ──UDP/TCP──► A1 dns-frontend ─────┐
 admin client (A13) ──signed HTTP──► A4 admin-api┤
 harness (T3..T6) ──control (A12)──────────────┐ │
                                               ▼ ▼
                   ┌────────── A7 node process (one per node, one container) ──────────┐
                   │  A8 runtime: one loop owns the core, bounded queues, timers         │
                   │  PORTABLE CORE C1..C8 (unchanged)                                   │
                   └────────┬─────────────────────┬────────────────────┬────────────────┘
                  port: transport           port: storage        clock, randomness
                            │                     │
             A9 peer transport (TCP) ◄──► peers   A5 storage-fs       A6 observability
   A10 group configuration: the peers' addresses, the founders
   A11 launcher and supervisor: starts N processes or containers, stops and kills them
```

| ID | Component | Takes over from Ray | Responsibility | Built in Python (delivery 2) | Go package |
|----|-----------|---------------------|----------------|------------------------------|------------|
| A7 | `node-process` | The actor and its creation: `@ray.remote`, `.options(name).remote(spec)` | One executable per node. Reads its configuration from the command line, recovers from its directory, opens the DNS, administrative, peer and control ports, and stops cleanly on a signal | `adapters/server.py` | `cmd/p18-node` |
| A8 | `runtime` | The thread pool of the actor (`max_concurrency=32`) | One loop owns the core and executes its actions; the inbox, the administrative queue and one outbound queue per peer are bounded; ticks; the published view | `adapters/runtime.py` | `internal/runtime` |
| A9 | `peer-transport` | `peer.deliver.remote(frame)` and Ray's token | Length-prefixed frames on TCP, reconnection after a peer restarts, limits on frame size, connections and reads. Delivery 2 adds: the MAC checked before a frame enters the node, and an idle limit | `adapters/tcptransport.py` | `internal/transport` |
| A10 | `group-config` | `ray.get_actor(name)` in the namespace, and `was_current_actor_reconstructed` | The static list of members and their addresses (`--peer ID=HOST:PORT`); which nodes found the group (`--bootstrap`), so a node that starts again with no files joins and does not vote | Flags of `server.py`, the `meta` file | `internal/config` |
| A11 | `launcher` | `ray.init`, `max_restarts`, `ray.kill`, `ray.shutdown` | Starts the N processes or containers with their configuration, stops, crashes (`SIGKILL`) and starts them again. The restart policy is decided by the deploy, not by the node | `adapters/livecluster.py` (tests), `adapters/deploy.py` (Docker) | Kept in Python: it is a tool and drives any node executable through `--node-command` |
| A12 | `control` | `ray.get` on `status`, `observe`, `stats` and `fault`; `ping` and `pid` | A local channel for the harness only, with a token: status, fault commands, a DNS question with the regime, counters, stop. Not part of the contract | `adapters/control.py` | `internal/control` |
| A13 | `admin-client` | `RayCluster.admin()`, which reached the leader through Ray | The administrator's client. Delivery 2 adds failover: a list of nodes, follow `not_leader` to the named leader, move on when a node does not answer, keep the operation ID so the retry is safe | `adapters/admin_client.py` (`AdminClient` for one node, `FailoverClient` for the group; SC-16) | Kept in Python: it is a client, not a node service |

**Retired:** A2 `ray-node` and A3 `ray-cluster`.

**Not new, because it was never Ray's:** failure detection (heartbeats, election timeouts, leases and regimes are C5 and C4), serialization (C8 and canonical JSON), durability and recovery (C6 and A5), fault injection (the wrapper around the transport port and the faulty store, T4). Ray's own detection of a dead worker was never read by the service.

**The rest of the map in Go:**

| Part | Python | Go package |
|------|--------|------------|
| C1 `dns-codec` | `core/names.py`, `codec.py`, `dnscanon.py` | `internal/dns` |
| C2 `zone` | `core/zone.py`, `masterfile.py`, `zonestate.py`, `zonehash.py` | `internal/zone` |
| C3 `resolver` | `core/resolver.py` | `internal/resolver` |
| C4 `node-fsm` | `core/node.py`, `view.py` | `internal/node` |
| C5 `repl-logic` | `core/raft.py`, `state.py`, `dedup.py` | `internal/raft`, `internal/state` |
| C6 `store-format` | `core/store.py` | `internal/store` |
| C7 `admin-core` | `core/admin.py`, `auth.py`, `audit.py`, `httpwire.py` | `internal/admin` |
| C7 operations | `core/ops.py` | `internal/ops`: its own package, as the state machine (C5) needs it and the admin core needs the state machine |
| Canonical JSON (C6 and C7) | `core/canonical.py` | `internal/canonical`: its own package, as both the store and the admin core use it |
| C8 `msg` | `core/msg.py` | `internal/msg` |
| Ports | `ports/` | `internal/ports` (interfaces) |
| A1 `dns-frontend` | `adapters/dns_frontend.py` | `internal/dnsserver` |
| A4 `admin-api` | `adapters/admin_http.py`, `httpserve.py`, `audit_log.py` | `internal/adminhttp` |
| A5 `storage-fs` | `adapters/storage_fs.py` | `internal/fsstore` |
| A6 `observability` | `adapters/observability.py`, `jsonl_sink.py`, `errorhook.py` | `internal/obs` |
| T4 fault wrappers | `adapters/faults.py`, `filefaults.py` | `internal/faults` |
| T1 golden files | `tests/golden/` | Read by `internal/golden` (tests only) |
| T2, T3, T5, T6 | `dig` conformance, scenarios, launcher, metrics | Unchanged: the Go tests read the same golden files, and the harness drives the Go node as a process |

The Go core keeps the rules of ADR 0002: the packages of the core import no `net`, `os`, `time`, `math/rand` and no package of the adapters (checked by a test), and the module has no dependency outside the standard library.

## 3. What Ray gives us and what stays ours (delivery 1)

Superseded by the [middleware dependency map](ray-dependency-map.md), which checks these rows against the code and the measurements. The table below is the draft it started from; its Ray rows were **[assumption]**.

| Concern | Ray | Ours |
|---------|-----|------|
| Where each node runs, finding nodes | Placement and discovery | The topology to request |
| Restart of dead work | Reschedules Tasks | Restoring an Actor's state from disk |
| Serializing calls to a node | Actor calls are serialized | Ordering of operations across nodes |
| DNS on the wire | Nothing | Everything: C1 to C3, A1 |
| Durable zone state, recovery | Nothing (not a database) | C6, A5 |
| Consistency between copies | Nothing (no distributed ACID) | C4, C5, DS-01 |
| Admin authentication and audit | Nothing | C7, A4 |
| Failure detection quality | Whatever the GCS provides | Our detector if the requirements need one (DS-01) |

## 4. Layered work plan

Layers follow the plan in ST-02 (single-node DNS, simple replication, fault tolerance, observability), with setup, persistence and administration made explicit. **Dates are not set.** Each layer lists what it needs from the documents so work can overlap with the documentation issues.

| Layer | Builds | Needs from documents | Done when |
|-------|--------|----------------------|-----------|
| **L0 Setup** | Repository skeleton for the Python version, tooling, module owners, the throwaway prototype of ST-02 (decode a `dig` query and answer a fixed A record), a check that several nodes can be simulated with Ray on one machine | ST-01 (ADR 0002 accepted) | The prototype answers `dig`; the Ray environment starts N local nodes |
| **L1 Single-node DNS** | C1, C2, C3, A1, T1, T2 | SA-02 (done), RQ-01 (DNS subset) | `dig` gets correct answers for every supported type, including NXDOMAIN, NODATA, CNAME, referral, wildcard, truncation and TCP; golden vectors pass |
| **L2 Persistence and versions** | C6, A5, zone versions in C2 | DS-02, DS-03 | After `kill -9` in the middle of a write, restart recovers a consistent version; checksums detect corruption |
| **L3 Simple replication** | C4, C5 with a fixed primary, C8, A2, A3, the transport adapter, basic administrative operations | DS-01, DS-02, DS-03, AR-01 | A change made on the primary becomes visible on every node; a repeated operation is applied once; a stale node answers as DS-02 defines |
| **L4 Fault tolerance** | Failure detection, leader change if DS-01 chooses it, catch-up of a returning node, partition behavior, T3, T4, T5 | TS-01, DS-01 | The scenarios of TS-01 pass; the system does not violate the semantics under failures |
| **L5 Observability and admin security** | A6, T6, authentication, authorization and audit in C7 and A4 | DS-03, TS-01 | Metrics expose role, replication lag and zone version; the evaluation experiments run and produce numbers |

Two consequences of this order:

- **L1 depends only on SA-02 and RQ-01.** It does not need the replication decisions, so it can start before DS-01 is closed. Starting it early also validates the language and tooling choice.
- **L2 to L4 wait for the design documents.** The documentation issues are therefore the critical path for those layers.

### Second delivery (Go) as a delta

See section 2.7: the components that take Ray's place, and the Go package of every component.

### Suggested split between the two members

Natural cut lines, owners not assigned:

- **Lane A, DNS side:** C1, C2, C3, A1, T1, T2 (layer L1, then the DNS part of L2).
- **Lane B, distribution side:** C4, C5, C6, C8, A2, A3, T3 to T5 (layers L2 to L4).
- **Shared:** C7 and A4, A6, T6, and the document issues.

Before parallel work starts, the two lanes must agree the interface between C3 and C4: what the resolver receives about the node status and what the node-fsm decides about answering.

## 5. Open decisions

| ID | Decision | Affects |
|----|----------|---------|
| D1 | Does replication and consensus have to be ours already in delivery 1, or may Ray carry part of it? Proposed in [architecture](architecture.md) AD1: ours | C5, A3, L3, L4 |
| D2 | Inter-node transport in delivery 1: Ray remote calls or our sockets. If Ray calls, an external UDP/TCP proxy cannot see inter-node traffic, so the fault injector for that traffic must be a wrapper around the transport port. This refines rule P10 of the ADR. Proposed in [architecture](architecture.md) AD5: Ray calls, with the wrapper | T4, A2, rule P10 |
| D3 | Must delivery 1 include persistence and recovery? Proposed in [architecture](architecture.md) AD2: yes | L2 |
| D4 | The DNS subset: record types, EDNS(0), wildcards, delegation (RQ-01) | C1, C3 |
| D5 | The official P18 bullets | Whole map |
| D6 | Dates, and what delivery 1 must demonstrate | L0 to L5 |
| D7 | Owners of modules and documents | Section 4 |
| D8 | Simulating several nodes on one machine puts them in one failure domain (Conference 3). The limit must be written down in the evaluation | T5, evaluation |

## 6. Traceability

| Issue | Uses from this draft |
|-------|----------------------|
| RQ-01 | D4, D5; the map must cover every requirement |
| DS-01 | C5, A3, D1 |
| DS-02 | C4, C3, section 2.6 |
| DS-03 | C6, C7, C8 |
| AR-01 | Sections 2 and 2.5 as the starting point for components, state owners and interfaces |
| TS-01 | T1 to T6, D2, D8 |
| ST-01 | Layer L0 |
| ST-02 | Section 4 as the starting point for the schedule |
