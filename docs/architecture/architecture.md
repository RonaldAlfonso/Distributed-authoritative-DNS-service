# Architecture, interfaces and inter-node protocol

| Field | Value |
|-------|-------|
| Status | Built. The modules, interfaces and protocol below are what the code does (state on 2026-11-30 in section 9) |
| Issue | AR-01 |
| Depends on | [ADR 0001](../adr/0001-replication-and-failure-model.md), [semantics](../design/semantics.md) (DS-02), [data, persistence and security](../design/data-persistence-security.md) (DS-03), [ADR 0002](../adr/0002-language-and-tooling.md), the [replication spike](raft-spike-results.md) |
| Date | 2026-11-17 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Ronald Alfonso Pérez (pull request #105) |

This document fixes the modules, the interfaces between them, the messages between nodes and the way a node runs, so that the team can build and test the parts independently. It starts from the [component map](component-map.md), which lists the components C1 to C8, A1 to A6 and T1 to T6, and it only repeats what has changed or was open there.

## 1. Conventions and decisions

- **Tags.** `[ADR]`, `[DS-02]` and `[DS-03]` are the documents above. `Rn` is a requirement of the [requirements document](../requirements/requirements-and-scope.md). `[measured]` was observed in an experiment described here or in the spike. `[assumption]` is something about Ray that nobody has checked. `[proposal]` is a choice for the team to confirm.
- **Language of the interfaces.** Interfaces are written as typed Python signatures. They contain nothing that Go cannot express: no exceptions for control flow, plain records, `bytes` across every adapter boundary (rules P3, P7, P8 and P9 of ADR 0002).

### 1.1 Decisions of this document

| ID | Decision | Closes |
|----|----------|--------|
| AD1 | **Replication is ours from the first delivery.** The log, elections, leases and recovery are the portable core. Ray hosts the processes, finds them, and carries the messages | D1 of the component map |
| AD2 | **Persistence is in the first delivery.** A Ray actor that dies restarts with empty state [measured: prototype results], so the disk is the only memory of a node | D3 |
| AD3 | **One node is one process with one thread that owns the core.** Every other thread only does input and output, and reads an immutable published view (section 2.2) | Rule P9 |
| AD4 | **Queries do not enter the core's thread.** They are answered from the published view, so a slow disk or an election never blocks DNS (R3.12) | |
| AD5 | **Inter-node transport in the first delivery is Ray actor calls** that carry our own frames, behind the transport port. The fault injector is a wrapper around that port. **The deployed service uses TCP instead** (`adapters/tcptransport.py`, standard library only), behind the same port, in one container per node; Ray is the transport of the test harness at level 3 | D2. Refines P10 |
| AD6 | **Messages are a binary envelope with a canonical JSON body**, with field names that are never reused or repurposed (section 4) | P2, P4 |
| AD7 | **A node publishes `fresh_until` and `last_current`** and every query derives its regime from the clock (section 3.3). This replaces the `is_fresh(now)` method of the spike | |

## 2. Architecture

### 2.1 Modules and dependencies

Dependencies point down. The portable core imports only the standard library and the ports. A test checks that it never imports Ray, sockets, threads, time or random (rule P1).

```
   adapters (runtime, not portable)         ┌───────────────────────────────────────────┐
   ray_node  cluster      dns_frontend      │ A2 ray_node: a Ray actor, hosts one node  │
   admin_http  storage_fs  observability    │ A3 cluster: starts and kills nodes        │
   simcluster (tests)                       │ A1 dns_frontend, A4 admin_http: sockets   │
        │                                   │ A5 storage_fs, A6 observability           │
        ▼ implement ports, call the core    └───────────────────────────────────────────┘
   ports   clock  rand  transport  filestore  raft_storage  sink
        ▲ used by
   core
     node ─────── composes ──────────────► raft (C5)     admin (C7)
       │                                      │             │
       │ publishes View                       ▼             ▼
       ▼                                   store (C6)    msg (C8)
     resolver (C3) ◄── zone (C2) ◄── codec (C1) ◄── names
```

| Module | Component | What it holds | State |
|--------|-----------|---------------|-------|
| `core/names.py`, `core/codec.py` | C1 | Names and DNS messages | Done, 43 tests |
| `core/zone.py` | C2 | Zone value, record sets, validity rules, the apply function of DS-03 section 2.2, zone hash | WP1.2 |
| `core/resolver.py` | C3 | `resolve(view, now, query) -> response` | WP1.3 |
| `core/raft.py` | C5 | Terms, elections, Pre-Vote, log, group commit, snapshots, the leader's two timers (S and Q), the lease, and the joining state of a node with an empty disk | Done |
| `core/store.py` | C6 | Record framing, segments, snapshot format, recovery of DS-03 section 6 | Layer L2. Done (WP2.1): records, log segments, `hardstate`, snapshots, `hint`, `meta` and the recovery of DS-03 6.5. Compaction comes with catch-up (L4) |
| `core/msg.py` | C8 | Frames and message encoding of section 4 | Layer L3 |
| `core/admin.py` | C7 | Administrative requests and answers: JSON to typed operations and outcomes to HTTP answers (DS-03 7.1) | Done (#54) |
| `core/auth.py` | C7 | Signed requests, the key file, identities and grants of DS-03 8.2 to 8.4. The endpoint calls it with the headers and the clock (section 5, step 1) | Layer L5. Done (WP5.1) |
| `core/audit.py` | C7 | The audit record of DS-03 8.5, its hash chain and the check that finds where the chain breaks (section 5, step 5) | Layer L5. Done (WP5.3) |
| `core/canonical.py` | | Canonical JSON of DS-03 section 5.1, shared by C4, C6, C7 and C8 | Done |
| `core/node.py` | C4 | Composes the rest. Owns the node status, the dedup table and the published view | Layer L3 |
| `ports/*.py` | | Interfaces of section 3.1: `raft`, `filestore`, `sink`, `transport` | Done |
| `core/ops.py`, `core/dedup.py` | C7, C4 | The administrative operations as typed, normalized values (DS-03 section 4), and the deduplication table of operation IDs, kept by log order (DS-03 4.3) | Done |
| `core/dnscanon.py`, `core/zonehash.py`, `core/masterfile.py` | C2 | Canonical forms of DNS data (RFC 4034 section 6), the incremental hash of a zone (DS-03 5.2), and the master-file reader and writer, which writes a zone in canonical order | Done |
| `core/view.py` | C3 | The published view of a node and its regime, which the DNS threads read without a lock (section 3.3) | Done |
| `core/scenario.py`, `scenario_ops.py`, `scenario_judge.py`, `scenario_metrics.py` | T3 | The scenario file and its checks, the requests a scenario makes, the invariants INV-1 to INV-8, and the numbers read from the history of a run: the same code for the simulator and for Ray | Done |
| `adapters/simcluster.py` | T3, T4, T5 | Deterministic cluster simulator. Nodes keep their state with the store on `MemFileStore`, and a crash is a power cut | Done (spike) |
| `adapters/storage_mem.py` | | `FileStore` in memory that knows what a crash keeps, for tests and the simulator | Done |
| `adapters/ray_node.py`, `cluster.py` | A2, A3 | The node as a Ray actor and the transport between actors; the launcher and the driver (`RayCluster`). Section 2.4. The Phase 1 prototype and an older harness of level 3; not part of the service, which runs as processes | Done |
| `adapters/tcptransport.py`, `server.py`, `deploy.py`, `Dockerfile`, `control.py`, `livecluster.py`, `scenario_live.py`, `scenario_process.py` | A2, A3, T3 | The deployed service: the `Transport` over TCP with length-prefixed frames, one node as a process (`python -m p18.adapters.server`), and the launcher that starts a group as plain Docker containers on one network. Standard library only; [operations](../operations.md). `control.py` is the channel a node has only when started for tests (`--faults`): faults, status and DNS observation. `livecluster.py` drives a group of such processes, and `scenario_live.py` runs the scenario files on it at level 3 | Done |
| `adapters/dns_frontend.py`, `admin_http.py`, `storage_fs.py`, `observability.py` | A1, A4, A5, A6 | | `dns_frontend.py` done (L1), `storage_fs.py` done (WP2.2), `admin_http.py` done (#54) and takes signed requests with a key file (WP5.2); `observability.py` done (L5): `GET /v1/metrics` and the reader of the event files (section 3.1); the core adds to its status `zone_states` (`core/zonestate.py`, DS-02 4.5), `replication` (the lag of each follower, on the leader), `recovery_ms`, `base` and `last_snapshot`, and the front end counts `aa_answers` |
| `core/httpwire.py` | A4 | The HTTP/1.0 subset of the administrative interface as pure functions: parse a request head and a response head, encode both. Strict: a repeated header, a bare line feed, a `Transfer-Encoding`, a length that is not digits and a head over the limits are refused with the status that says why. No sockets, threads or clocks | Done |
| `adapters/httpserve.py` | A4 | The server on sockets: one accept thread, a fixed pool of workers and a bounded queue. A full queue is answered at once (429 `rate_limited` for the administrative endpoint) and counted, so the load behind it is at most `workers` requests at a time. The head and the body have a deadline of their own. Replaces `http.server`, which made a thread for each request | Done |
| `adapters/httpclient.py` | A4 | One request on a socket, with a deadline and a limit on the answer; `(reply, None)` or `(None, why)` and never an exception. Used by `admin_client.py`, the flood tool and EXP-6. Replaces `http.client` | Done |
| `adapters/admin_client.py`, `admin_keys.py` | A4, A13 | The signing client, which checks every answer signature, and the tool that makes and removes keys (DS-03 8.2, 8.3). Given the nodes of the group (`--node ID=HOST:PORT`, repeated), the client follows `not_leader` to the leader, leaves a node that does not answer for the next, and tries again after `no_leader`, `rate_limited` or Unknown, with the same operation ID, until a deadline (DS-03 7.1) | Done (WP5.2); failover done (A13) |
| `adapters/runtime.py` | A2 | `NodeRuntime`: the loop thread that owns the core, the bounded queues, the clocks, and the batching of administrative requests; it starts and stops the DNS, HTTP and outbound threads | Done |
| `adapters/errorhook.py` | A2 | The hook that the catch-all handlers of every thread call, so that an exception is counted and written to the sink as an `error` event, within a budget | Done |
| `adapters/jsonl_sink.py` | A6 | The `Sink` that writes the events of a node as JSON lines, rotated by size, with a bounded buffer in memory | Done |
| `adapters/localnet.py` | A3 | An in-process network for tests and demos (the transport over TCP is in the row of the deployed service) | Done |
| `adapters/nodesim.py`, `observe.py` | T3 | The deterministic simulator of whole nodes that talk through real frames, and the way a test asks a node a DNS question on the simulator and on Ray alike | Done |
| `adapters/faults.py`, `filefaults.py` | T5 | The faults inside a node (transport, clock, record) and of its disk (`FaultyFileStore`, `damage`, including `wipe_all`) | Done |
| `adapters/scenario_sim.py`, `scenario_ray.py` (Ray, through `scenario_live.py`), `scenario_cli.py`, `run_record.py`, `chaos.py`, `flood.py` | T3 | The scenario runners at level 2 and level 3, the command line, the record a run leaves, the random fault sequences, and the load generators of the overload scenarios | Done |
| `adapters/experiments.py`, `experiments_load.py`, `experiment_inflight.py`, `ray_demo.py`, `standalone.py` | | The experiments of the test plan, the initial experiment of Phase 1, the Phase 1 demo on Ray, and one node of layer L1 from master files | Done |
| `adapters/clients.py` | | Simulated clients of the DNS service, as a command for a group that is already running: N resolvers (a thread and a socket each) that ask one node or several over UDP, and report for each node the answers, RCODEs, timeouts, malformed answers and latency; with `--expect` they check that every node serves the same data. Not one of the generators of the scenarios (`flood.py`) | Done |
| `ui/p18ui/`, `ui/static/`, `ui/server.py` | | The visual console, a tool next to the service and not a part of it (it is outside `src/` and `native/`). It brings up the Go nodes in Docker with `deploy`, runs the commands of docs/operations.md as jobs (writes, `dig`, the clients, and the faults: kill, stop, isolate from the network, freeze), and draws the group from `deployment.json`, `docker ps`, `GET /v1/status` of each node and the event files of each node. The page is in Spanish; its tests are in `ui/tests/` | Done |
| `adapters/audit_log.py`, `audit_check.py` | A4 | The node's audit file, flushed before each answer except the answer to a read, whose record is flushed lazily, and the tool that checks its chain (DS-03 8.5) | Done (WP5.3) |

### 2.2 One node at run time

```
 UDP 53xx ─► [udp reader] ─► bounded queue ─► [dns worker ×N] ─┐
 TCP 53xx ─► [tcp acceptor + per-connection reader] ───────────┤  read-only
                                                               ▼
                                     ┌──────────────────  View (immutable) ◄─────────┐
 HTTP 88xx ─► [admin thread] ─────────────────────────┐                              │ publish
              checks size, signature, time, rights    │ AdminRequest                 │
                                                      ▼                              │
 Ray call deliver(frame) ─► [inbox] ─► bounded queue ─► [NODE LOOP: one thread] ─────┘
 timer ─────────────────────────────► Tick every 10 ms        │  owns the core: raft, zones, dedup,
                                                              │  admin audit, node status
                                       ports used by the loop ▼
                                       transport.send   filestore (fsync before any ack)   sink
```

- **The loop does not wait for its tick to take a request.** The administrative queue is not the one the loop waits on, so a request put in it wakes the loop with a mark in the inbox (`_wake`). Before this a status read cost a whole tick (10 ms) and every write paid about 5 ms of waiting.
- **Nothing ends the loop without a word.** An exception the core does not know stops the node with its reason (`NodeCore.handle`); one that escapes the core is caught at the top of the thread (`NodeRuntime._run`). In both the status view answers with the reason, every future that was waiting for the loop is completed, and the administrative interface answers `not_ready` and not a 404.
- **Heavy work leaves the loop.** A snapshot is captured by the loop (references) and encoded by another thread; the files are written by the loop when the answer comes (`PrepareSnapshot`, `SnapshotPrepared`). The simulator does the encoding at once, so a run is what it was.
- **The loop is the only writer of the core's state.** The core has no threads and no locks (P9). The loop takes one event at a time, calls `core.handle(event)`, and executes the actions it returns.
- **The view is a value.** It holds the zones, `fresh_until`, `last_current` and the list of divergent zones. The loop builds a new one when any of them changes and replaces one reference. Readers take the reference once per query. In Python this is an attribute assignment, in Go an atomic pointer. A reader never sees part of a change (R5.3).
- **Storage is synchronous inside the loop.** An entry is written and flushed before the loop sends any message that depends on it [ADR 4.3]. A slow disk slows replication, never queries.
- **A frame is stamped when it arrives.** `deliver` puts the arrival time on the frame and the loop gives the core the later of that time and the time of the last event it saw. A heartbeat that waited in the inbox, for instance because the process was paused, has expired when it is read and cannot renew a lease. Before this rule a paused follower woke up, took the queued heartbeats and answered Fresh with data from before the pause (found by the random fault scenarios of TS-01 on Ray).
- **What can stop what.** A query waits for nothing but the CPU. An administrative request waits for a majority. A replication message waits for the disk. This is the answer to R3.12.

### 2.3 Owner of each piece of state

| State | Owner | Persisted by |
|-------|-------|--------------|
| Zone values and versions | `zone`, held by `node` | Log and snapshots (C6) |
| Log, term, vote, commit index, role | `raft` | `raft_storage` port, implemented by C6 on `filestore` |
| Dedup table, `clock_hi` | `node` (replicated state machine) | Snapshots, and the log by replay |
| Node regime and `last_current` | `node`, published in the view | The `hint` file (DS-03 6.2) |
| Audit trail | `admin` | `audit.log` |
| Which nodes exist and where they run | A3 in the first delivery [assumption]; our own membership in the second | |

### 2.4 Ray in the first delivery

| Concern | Ray | Ours |
|---------|-----|------|
| Process per node | An actor. It is killed with `kill -9` in tests | Everything inside the actor |
| Finding a peer | Named actors, found with `ray.get_actor` when first needed [assumption] | The list of node names, in the configuration |
| Sending a frame | `peer.deliver.remote(frame)`, which returns at once | Frame format, retries, queue bounds, fault injection |
| Restart | An actor with `max_restarts` restarts as a new process, with its constructor arguments and no state [measured] | Reading the disk and catching up. The constructor receives only the node name, the data directory and the configuration |
| Threads | Actor threads are ordinary Python threads [assumption] | The thread layout of section 2.2 |

The actor class is thin: it starts the loop and the I/O threads in its constructor, and exposes `deliver(frame)`, `fault(command)` for tests and `status()`.

## 3. Interfaces

### 3.1 Ports

All durations are integers in milliseconds unless the name ends in `_us`. Every port call is synchronous and returns a value. A failure that the core must handle is a returned error value, and a failure it cannot handle stops the node (P7).

| Port | Signature | Meaning |
|------|-----------|---------|
| `Clock` | `now_ms() -> int` | Monotonic time of this process. Only differences mean anything. Restarts with the process |
| | `wall_ms() -> int` | Wall-clock time. Used for `last_current` in the `hint` file, for the `at` field of entries, and for signature windows. Never to order changes |
| `Rand` | `randint(low, high) -> int` | Used for election timeouts and key material of tests. A seeded source in the simulator |
| `Transport` | `send(dst: str, frame: bytes) -> None` | Best effort. May drop, delay, duplicate or reorder. Never blocks. Inbound frames arrive as events, not by a call |
| `FileStore` | `read(path) -> bytes or None`, `append(path, data) -> None`, `flush(path) -> None`, `replace(path, data) -> None` (atomic and durable, directory included), `list(prefix) -> [str]`, `remove(path) -> None`, `truncate(path, size) -> None` | Files under the node's data directory. `flush` returns after `fsync` |
| `RaftStorage` | `save_hard_state(term, voted_for)`, `replace_log_suffix(from_index, entries)` | In `ports/raft.py`. Durable when the call returns. C6 implements it on `FileStore`. Raft only writes: the node reads the state back with the recovery of DS-03 6.5 and passes it to the `RaftNode` constructor as `Restored` (term, vote, log, and `applied`, the index up to which its state machine already holds the entries) |
| `Sink` | `log(record)`, `metric(name, value, labels)` | Structured logs and metrics. The core never formats or ships them (R10). `JsonlSink` writes the events (`role`, `divergence`, `divergence_cleared`, `stop`, `recovery`, `snapshot`, `snapshot_installed`, and `op`, one record for each step of an operation: `appended` on the leader, `applied` on every node, `replied` on the node that took the request, all with the client's `op_id` so one change can be followed across the nodes, R10.2) as JSON lines with the clock of the node, one file per node, and counts the metrics; it never blocks and never raises |

### 3.2 Events in and actions out

The core is a function from an event to a list of actions.

```python
class NodeCore:
    def start(self, now_ms, wall_ms) -> list[Action]       # recovery of DS-03 6.5, then Starting
    def handle(self, event: Event) -> list[Action]
    def view(self) -> View                                  # the current published value
```

| Event | Fields | Source |
|-------|--------|--------|
| `Tick` | `now_ms` | Timer of the loop, every 10 ms |
| `Frame` | `now_ms`, `frame: bytes` | The inbox. The sender is inside the frame |
| `AdminRequest` | `now_ms`, `req_id`, `principal`, `op`, `op_id` | The admin thread, after authentication and authorization |
| `AdminBatch` | `now_ms`, `requests` | The loop, for the administrative requests it finds waiting together: one write of the log and one frame to each peer |
| `SnapshotPrepared` | `now_ms`, `index`, `term`, `data` | The thread that encodes a snapshot, which gives it back to the loop to write |
| `AdminRead` | `now_ms`, `req_id`, `principal`, `what` | Status and zone reads that need the loop's state |

| Action | Meaning |
|--------|---------|
| `Send(dst, frame)` | Give the frame to the transport |
| `AdminReply(req_id, outcome)` | Accepted, Rejected, Refused or an answer to a read (DS-03 4.2) |
| `ReadReply(req_id, data)` | The answer to a read of the status, the zones or an operation |
| `Publish(view)` | Replace the view. Executed by the loop right after the event, before the next |
| `PrepareSnapshot(index, term, capture)` | Encode a snapshot off the loop from an immutable capture of the state, and give the result back as `SnapshotPrepared` |
| `Stop(reason)` | A fault the node cannot survive: `damaged_log`, `damaged_hardstate` and similar (DS-03 6.5) |

Log and metric records go straight to the `Sink` port and are not actions, so they never wait for the loop.

### 3.3 The view and the query path

```python
@dataclass(frozen=True)
class View:
    zones: Mapping[Name, Zone]      # immutable zone values
    fresh_until: int                # monotonic ms: the node proves it is current until this time
    last_current: int               # monotonic ms: the last time it was fresh
    stale_window_ms: int            # W
    divergent: frozenset[Name]      # zones that failed the hash check
    starting: bool

def regime(view, now_ms) -> Regime  # FRESH if now < fresh_until
                                    # STALE if now - last_current <= W
                                    # else EXPIRED (STARTING if view.starting)
def resolve(view, now_ms, query: bytes) -> bytes
```

- **Why `fresh_until`.** A follower is fresh while its lease lasts, the leader was ready and it has applied the announced commit. That is a time, not a flag, so a query thread can decide with the clock alone. A leader is fresh until the time at which fewer than a majority would have acknowledged it within S, which is the `(quorum−1)`-th newest acknowledgement time plus S. The leader goes on being the leader for up to Q, and its heartbeats are marked *not ready* from the moment it stops being fresh. When a condition stops holding earlier (the node falls behind, steps down or sees a higher term) the loop publishes a view with `fresh_until` set to now.
- **`last_current`** is the end of the last time the node was fresh, as in DS-02 4.4. The loop raises it on every tick while fresh. A query thread computes the regime from the pair, without a lock.
- **`resolve`** is a pure function of the view, the time and the query. It applies the table of DS-02 section 6, and it works for all five query kinds and the three regimes. It is the same function in the simulator, the golden vectors and the frontend (T1).

### 3.4 The administrative path

1. The admin thread reads the request, enforces the size limit, checks the key, the signature and the time window, applies the rate limit, and checks the grant of the identity for the zone and the kind (DS-03 8.2 to 8.4). It needs only the static key file, so no state of the loop.
2. It builds the normalized operation (DS-03 4.1) and posts `AdminRequest` to the loop. If the loop's queue of pending requests holds 256, it answers `rate_limited` at once.
3. The loop, if it is the leader, looks the ID up in the dedup table and in the uncommitted entries, appends, replicates, and keeps `req_id` in a table of waiting replies. If it is not the leader it answers `not_leader` with the leader's name.
4. When the entry is applied, the loop emits `AdminReply`. If 5 s pass without it, the loop emits Unknown, and the entry stays in the log (DS-02 4.1). 5 s is longer than E_max plus a round trip [proposal].
5. The admin thread writes the audit record and the signed response.

## 4. Inter-node protocol

### 4.1 Frame

```
offset  size  field
0       4     magic  "P18N"
4       1     version = 1
5       1     type (section 4.2)
6       2     flags: bit 0 = a MAC follows the body
8       4     body length, unsigned, big-endian, at most 1 MiB + 64 KiB
12      N     body: canonical JSON object (DS-03 5.1)
12+N    32    MAC, if flag bit 0: HMAC-SHA256 of bytes 0 to 12+N−1 under the cluster key
```

Every body starts with four fields that the receiver reads first.

| Field | Type | Meaning |
|-------|------|---------|
| `cluster` | string | The group ID. A frame of another group is dropped |
| `from` | string | The sender's node name |
| `boot` | integer | The sender's start time, `wall_ms`. A larger value is a newer process |
| `seq` | integer | A counter that starts at 1 in each boot of the sender |

**Receiver rules.** Drop and count a frame whose magic, version, length, MAC or cluster is wrong, or whose type is unknown. Ignore fields it does not know. A frame whose `boot` is older than the latest `boot` seen from that sender is dropped. A heartbeat with a `seq` not above the highest seen from that sender in the same boot is processed but **does not extend the lease**, so a duplicate or reordered old heartbeat cannot lengthen a lease [proposal, to be tested in the simulator].

**Authentication** (R4.5) is optional in the first delivery. With the flag set, all nodes hold one cluster key from the configuration file (the mechanism of DS-03 8.2). While the nodes are Ray actors the channel is Ray's, and the MAC is built into the format so the second delivery can use it on sockets.

**Versioning** (P4). Names of fields are never reused for another meaning and never removed once released. A new field is added with a default that keeps old behavior. A change that cannot do that raises `version`.

### 4.2 Messages

Integers are exact (P5). Times between nodes are integers in microseconds, with the suffix `_us`, because canonical JSON has no floating-point numbers.

| Type | Name | Fields besides the four | Sent when |
|------|------|--------------------------|-----------|
| 1 | `PreVote` | `term`, `candidate`, `last_log_index`, `last_log_term` | The election timeout fires |
| 2 | `PreVoteReply` | `term`, `for_term`, `granted` | On receiving a PreVote, unless a leader was heard within E_min or the node is joining (DS-03 6.5 step 9) |
| 3 | `RequestVote` | `term`, `candidate`, `last_log_index`, `last_log_term` | A majority granted the PreVote |
| 4 | `VoteReply` | `term`, `granted` | On receiving a RequestVote, unless a leader was heard within E_min or the node is joining. The vote is durable before the reply |
| 5 | `AppendEntries` | `term`, `leader`, `prev_index`, `prev_term`, `entries`, `commit`, `ready`, `sent_us`, `digests` | Every H ms to each follower, and at once when entries are appended or a reply shows the follower is behind |
| 6 | `AppendReply` | `term`, `success`, `match_index`, `sent_us`, `hint` | On every AppendEntries. `sent_us` echoes the leader's value so the leader dates the acknowledgement |
| 7 | `InstallSnapshot` | `term`, `leader`, `index`, `snap_term`, `total`, `sha256`, `offset`, `data`, `done` | The follower needs entries the leader no longer holds (DS-03 6.4) |
| 8 | `SnapshotReply` | `term`, `index`, `next_offset`, `ok` | On each chunk |

- `entries` is a list of log entries in the form of DS-03 4.4, so the log file and the wire hold the same record. A message carries at most 64 entries and at most 1 MiB.
- `ready` says that the leader can prove it is current: it has committed an entry of its own term and a majority acknowledged it within S. A follower is fresh only on a heartbeat with `ready` true, so a leader that lost its majority stops extending leases after S, long before it gives up the role at Q.
- `digests` is a list of `{zone, version, hash}` with the zone hash of DS-03 5.2. It is sent in heartbeats, at most 64 zones. A follower checks the zones where it has the same version.
- `data` in `InstallSnapshot` is base64 of at most 256 KiB of the snapshot file. Other binary fields are lowercase hexadecimal.
- A message needs no reply to be correct. All of them are idempotent, and the spike ran with duplicates and reordering [measured: spike results].

### 4.3 Timers, timeouts and retries

There is **no retry at the transport**. Reliability comes from the protocol, which resends state every H ms.

| What | Value [proposal] | Behavior on expiry |
|------|------------------|--------------------|
| Tick | 10 ms | The loop checks all deadlines |
| Heartbeat H | 100 ms | The leader resends `AppendEntries` from `next_index`. This is also the retry of lost entries |
| Election timeout | 1000 to 2000 ms, random | PreVote. The timeout is drawn again each time |
| Lease L, freshness of a leader S, role of a leader Q | 300 ms, 300 ms, 800 ms | After S without a majority the leader is not current and its heartbeats are marked not ready. After Q it steps down. DS-02 section 3 |
| Snapshot chunk | One heartbeat without `SnapshotReply` | The leader sends the same chunk again. After a refusal it waits ten heartbeats, and twice as long after each one, up to 32 times that |
| Admin batch | Up to 32 requests the loop finds waiting | One write of the log and one frame for each peer for all of them (group commit) |
| Admin write | 5 s | Unknown (section 3.4) |
| Backlog catch-up | 64 entries per message | The leader sends the next batch as soon as a reply arrives. It sends from the last index the follower acknowledged and does not track what is in flight, so a message that is still on its way is partly sent again by the next one (at most 64 entries each). Group commit keeps this small: a burst of requests is one message. Tracking what is in flight is the known way to remove it, and it was left out |

**Bounds** (R3.12, Conference 3: no unbounded queue). The inbox of the loop holds 1024 frames and drops the newest when it is full. A per-peer outbound queue holds 64 frames, and a new `AppendEntries` replaces an older one for the same peer. The DNS work queue holds 1024 queries (section 6). Every drop increments a counter in the sink.

### 4.4 Ray as the transport [measured]

Experiment: [ray_transport_experiment.py](experiments/ray-transport/ray_transport_experiment.py). Three actors on one machine exchange 200-byte frames with `peer.deliver.remote(frame)`. Ray 2.60.0, Python 3.10, a loaded machine, four CPUs given to Ray.

| Case | Result |
|------|--------|
| 10 messages per second per pair, 40 s (heartbeat rate), 2406 messages | One-way delay p50 2.5 ms, p99 4.2 ms, max 5.7 ms. The `.remote()` call returned in 0.7 ms (p50) |
| 200 messages per second per pair, 15 s, 18 012 messages | p50 1.1 ms, p99 2.5 ms, max 6.5 ms. No message above 100 ms |
| `kill -9` of one actor while two peers kept sending | The `.remote()` calls kept returning in about 0.4 ms. Ray restarted the actor as a new process (it was unavailable for about 1.1 s in the earlier test of the [prototype results](prototype-results.md)), the peers' handles still worked without re-wiring, and 340 messages reached it. None arrived late: the largest delay was 4 ms |

Consequences:

- The delay between nodes is far below the margin μ = 200 ms of DS-02 on this machine, so the lease assumption holds with a factor of about 30.
- Frames sent to a dead actor are lost, not held until its restart. That is what the protocol assumes of the network.
- A restarted actor must read its own state from disk. The peer handles survive.
- **Not measured:** more than one machine, large messages (snapshots), many actors on few CPUs, and the sender blocking when a receiver is slow. The simulator covers the protocol, and the first Ray scenarios in TS-01 must check these.

## 5. Sequences

`L` is the leader, `F` a follower, `Adm` the administrator's client, `Q` a DNS client. Times follow DS-02 and DS-03.

### 5.1 Successful change

```
Adm ─ POST /v1/ops {op X} ─► admin thread (L)   checks signature, window, grant
                               │ AdminRequest
                               ▼
                             loop (L): dedup lookup: new. Append entry i. Write and fsync
                               │ AppendEntries(i) to each F at once
                               ▼
                      F: write and fsync entry i ─► AppendReply(match i)
                               │
                             loop (L): majority has i ─► commit i, apply: zone version = i
                               │ publish View; AdminReply(Accepted, version i)
Adm ◄─ 200 Accepted ─────────┘ audit record first
                               │ next heartbeat carries commit i
                      F: apply i, publish View ─► visible on F
Q ─ dig www ─► F: resolve(view) ─► the new answer, AA
```

### 5.2 A node returns after a crash

```
node C: process starts (Ray restarts the actor with the same arguments)
  C: recovery (DS-03 6.5): snapshot, log, `hint`. Replay up to the commit hint
  C: View published: STARTING, then STALE if now − last_current ≤ W, else EXPIRED
Q ─ dig ─► C: STALE: answers with AA from the replayed version; EXPIRED: SERVFAIL, EDE 24
L ─ AppendEntries(prev p, ready) ─► C
  C: log check fails ─► AppendReply(success=false, hint=h)
L ─ AppendEntries from h ... ─► C        (or InstallSnapshot if h is no longer in L's log)
  C: appends, fsync, applies up to the announced commit; lease granted since `ready`
  C: View published with fresh_until = now + L ─► FRESH. Visible on C.
```

### 5.3 A duplicate operation

```
Adm ─ X (id k) ─► L: committed and applied. Reply lost.      Adm: timeout, outcome Unknown
Adm ─ GET /v1/ops/k ─► any node: found: Accepted (version i)   [or: not found, then resend]
Adm ─ X (id k) again ─► L: dedup table has k, same principal and digest
                          ─► AdminReply(Accepted, version i, duplicate). The log is not extended
Adm ─ Y (id k) ─► L: same id, other digest ─► Refused id_reused

After a leader change, X reaches the new leader L2 while the first copy is in its log, uncommitted:
  L2 appends a second entry for k. Both commit.
  Apply of the second finds k in the table: no change, outcome of the first (DS-03 4.3).
```

### 5.4 The leader crashes

```
L stops (kill -9). Its last heartbeat reached F1 and F2 at t = −40.
t = 260:  leases of F1 and F2 end. Both publish fresh_until in the past: STALE. Queries keep AA.
t = 1260: F1 election timeout. PreVote to F2: granted (no leader heard for more than E_min)
          F1: term + 1, durable vote for itself. RequestVote ─► F2: durable vote ─► granted
t = 1268: F1 leader: appends no-op, AppendEntries. F2 acknowledges. F1 commits the no-op
          F1 is FRESH (ready and acknowledged by a majority)
t = 1368: first heartbeat marked ready ─► F2 FRESH
Adm ─ POST ─► F2 (before t = 1368): Refused not_leader or no_leader. Resend finds F1
L restarts later: STARTING, recovers, hears F1's heartbeat, steps to follower, catches up (5.2)
```

## 6. DNS frontend and limits

| Rule | Value [proposal] |
|------|------------------|
| UDP | One reader thread per socket. The reader parses only the header, puts the datagram in a work queue of 1024 and a pool of workers answers; the default is **one** worker, because `resolve` is CPU work and in Python the threads contend for the interpreter lock (one worker answered about 20 000 queries per second and four between 7 000 and 13 000, measured). If the queue is full the reader answers REFUSED at once (R3.12). The reply leaves from the address the query was sent to (R3.11) |
| TCP | An acceptor and one thread per connection, at most **16** at once and at most **4** of one address (64 threads made a write 6 to 8 times slower, and 64 idle connections from one address closed TCP DNS for everyone for 10 s, measured). A message is read with its two-octet length (R3.1). A connection that has sent nothing within 2 s is closed (a resolver sends at once), and an idle one after 10 s. Beyond a limit new connections are closed at once and counted (`tcp_rejected`, `tcp_refused_per_address`). An accept or a receive that fails is counted and retried after a wait that doubles up to 1 s, and a query that makes `resolve` raise is answered SERVFAIL |
| Query path | `resolve(view, now, bytes)`, with no lock and no access to the core's thread (AD4) |
| Load | Zone loading and replication run in the node loop and in their own threads, so they cannot block UDP service (R3.12) |
| Ports in tests | Every node gets a free port for DNS (UDP and TCP) and one for administration, chosen with `free_ports` when the cluster is created, so two runs at once do not collide |

## 7. Test topologies and hooks

Three levels, from cheap to realistic. Each higher level re-uses the core unchanged.

| Level | What runs | Used for | Faults |
|-------|-----------|----------|--------|
| 1. Pure | One module with golden vectors (query bytes to response bytes) | Codec, zone, resolver (T1). Conformance with `dig` (T2) on a one-node frontend | None |
| 2. Simulator | 3 or 5 cores in one process with simulated clock, network and storage (`simcluster`) | Protocol safety and liveness, the scenarios of TS-01 as data, thousands of seeds | Loss, delay, duplication, reordering, partition, crash and restart, drift |
| 3. Ray local | 3 nodes by default, 5 for some scenarios, each an actor with its own data directory, driven by A3 | The real adapters, real sockets for DNS and administration, `dig` and the admin client as black-box oracles | Same list, through the hooks below, and `kill -9` |

**Hooks for fault injection** (built in `adapters/faults.py`). The fault injector is **not a UDP/TCP proxy** for the traffic between nodes, because that traffic travels on Ray calls and a proxy cannot see it. It is a set of wrappers inside a node that was started for fault injection, set in the actor with `fault(command)` and in the simulator directly. For the traffic between DNS clients and a node, an external proxy remains possible, as ADR 0002 P10 says. This refines P10.

| Wrapper | Commands as built |
|---------|-------------------|
| `Transport` | `block(peers)` and `heal` per node (a partition is a `block` on every node, each blocking the other side; an isolation is a partition of one), `loss(rate)`, `duplicate(rate)`, `delay(min, max)` (with its own delay line, so frames can arrive out of order) |
| `Clock` | `drift(rate)` without a jump; `pause` and `resume`, which are **cooperative**: the node loop and its DNS and administrative answers stop, frames wait in the inbox, and the Ray worker stays alive (a real `SIGSTOP` of a worker would make Ray think it died) |
| State | `corrupt(zone, name, value)` changes one record without a new version, on the loop thread |
| `FileStore` | `FaultyFileStore` (`adapters/filefaults.py`) wraps the disk of a node: `crash_at(point, nth)` goes off at a named point of what the node writes (before or after the flush of the log, before or after `hardstate`, before or after a snapshot): on the simulator a power cut that drops the memory and the unflushed bytes, on Ray the process ends as if killed. `damage_disk(how)` damages the files of a stopped node (cut record, flipped byte, deleted hardstate, damaged snapshot). `fail_after(n_writes)` makes every write fail after that many: the node stops, its status view says why and its data expires. `slow(ms)` makes every flush and replace take that long more (a slow disk slows replication and never queries; Ray only). `MeteredFileStore` times the fsyncs for the metrics |
| Process | `stop_node` and `start_node` of the cluster launcher: the actor is killed for good and created again with the same name and files |
| Client load | `flood` (DNS over UDP or administrative requests over HTTP, from another process) with probes that ask as an ordinary client would |

A scenario is a data file: a list of timed commands, the client actions, and the expected observations. TS-01 defines its format. The same file must run on levels 2 and 3 (rule P10).

## 8. Coverage of the requirements

| Requirement | Where it is met |
|-------------|-----------------|
| R1, R2, R3 | C1 to C3 and A1 (sections 3.3, 6) |
| R3.12 | The thread layout of 2.2 and the bounds of 4.3 and 6 |
| R4 | A4 and C7 (section 3.4), frame MAC (4.1) |
| R5 | Sections 3.4 and 5.1, and the published view |
| R6, R7 | `regime` and `resolve` over the view (3.3), the status view of DS-03 7.1 |
| R8 | Sequence 5.2, `InstallSnapshot` |
| R9 | Sequence 5.3 |
| R10 | `Sink` port, `digests`, status view |

## 9. What is built and what is next

| Order | Piece | State on 2026-11-30 |
|-------|-------|---------------------|
| 1 | C2 `zone` with the apply function and the zone hash | Built, merged |
| 2 | C3 `resolver` and A1 | Built, merged |
| 3 | `node` around the spike's `raft`: dedup table, view, `fresh_until`, no-op ready rule | Built, merged (`core/node.py`, `core/state.py`) |
| 4 | C8 `msg` and the frame codec, with golden vectors | Built, merged. `InstallSnapshot` and `SnapshotReply` are handled by the log (chunks, resend from where the follower is, verification, install) |
| 5 | C6 `store` and A5 | Built, merged, with recovery. The node takes a snapshot every `snapshot_every` applied entries, writes the hint every tau while fresh, and compacts the log (`Store.compact`, `Raft.compact`) |
| 6 | A2, A3 on Ray and the level-3 topology | Built, merged, with the administrative HTTP endpoint (A4 basics) |
| 7 | T3, T4, T5: scenario runner, fault injector, topology launcher | Built, merged: simulator and Ray, 35 scenario files, random faults, overload |
| 8 | Catch-up by snapshot: snapshot and hint emission, compaction, `InstallSnapshot` | Built: SC-08a and b, SC-09c and e, SC-07g and h, EXP-3 |
| 9 | Node-level `FileStore` wrappers | Built: `crash_at`, `damage_disk` (with `wipe_all`), `fail_after`, `slow`, with SC-07, SC-09, SC-13 and SC-15 |
| 10 | The first audit (PR #104): the loop survives its defects, recovery stops on lost acknowledged entries, incremental zone hash, snapshots encoded off the loop | Built, merged |
| 11 | The second audit (PR #106): joining node, leader timers S and Q, group commit, fsync on the writing descriptor, bounded TCP and HTTP edges, reported exceptions, SC-15 | Built, in review |

## 10. Open questions

| ID | Question | Where |
|----|----------|-------|
| Q23 | Whether a heartbeat delayed by more than μ can occur on the Ray channel. The experiment saw at most 6.5 ms and no late delivery after a kill, on one machine. The rule that a duplicate does not extend the lease (4.1) helps but does not remove the assumption | TS-01 |
| Q24 | Whether Ray actors may hold background threads and sockets as section 2.2 needs, and how `max_concurrency` affects them | Answered: they do, with `max_concurrency=32` (the prototype runs on it) |
| Q25 | The named-actor lookup for peers (2.4) and what happens to calls to a restarting actor beyond the one observation made | Answered by the [initial experiment](initial-experiment.md) and the dependency map, section 5 |
| Q26 | Sizes of the queues and the thread counts of section 6. They are first values | TS-01 |
| Q27 | Whether to keep the 64-entry and 1 MiB limits per message when a node is far behind and the snapshot is large | Layer L2 |

## Sources

Internal: [component map](component-map.md), [ADR 0001](../adr/0001-replication-and-failure-model.md), [ADR 0002](../adr/0002-language-and-tooling.md), [semantics](../design/semantics.md), [data, persistence and security](../design/data-persistence-security.md), [spike results](raft-spike-results.md), [prototype results](prototype-results.md), the [requirements](../requirements/requirements-and-scope.md), Conferences 2 and 3 of the course (bounded queues, observability from the start).
