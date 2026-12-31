# 2. Architecture without Ray

The course asks this section to *diagram the nodes, the processes on each node, and their communication paths*, and, *for each responsibility
Ray handled, to explain which component takes it over and how*. Everything here is the Go service in `native/`, as it runs in Docker.


> **How we got here.** Each replacement of Ray in 2.4 has a failure behind it. Our own frames on TCP showed a bug Ray had hidden, the
> first frame lost after a peer restarts, which made failover p99 3.8 s until it was fixed (episode [14](0-story.md#14-our-own-frames-on-tcp-and-the-bug-ray-had-been-hiding) of [section 0](0-story.md)).
> Our own HTTP server came from a standard one that starved the node's loop with a thread per request ([15](0-story.md#15-our-own-http-server)). Docker lost its restart
> policy, health check and name service after an audit of what it was deciding for us ([16](0-story.md#16-docker-may-run-the-processes-and-decide-nothing)). And the Go node is a translation of the
> Python one, checked against its recorded behaviour, not a new design ([18](0-story.md#18-go-as-a-translation-checked-against-python)).

## 2.1 The deployed system

A group is five containers by default (3, 7 or 9 on request), each with one process: the node. They are started by
`python -m p18.adapters.deploy up` with one plain `docker run` each, on one network of their own, with no Compose file, no orchestrator,
no restart policy and no health check ([operations](../operations.md)). Docker runs the processes and gives them a network, and decides nothing
else: who is a member, who leads, when a node is suspected and what happens then are decided by our code.

```mermaid
flowchart LR
  subgraph host["host machine"]
    dig["dig / resolver"]
    admin["administrator<br/>(admin client)"]
    subgraph net["Docker network p18-net, a /24 of our own, fixed addresses"]
      n1["container p18-n1<br/>process p18-node<br/>172.x.y.10"]
      n2["container p18-n2<br/>172.x.y.11"]
      n3["container p18-n3<br/>172.x.y.12"]
      n4["container p18-n4<br/>172.x.y.13"]
      n5["container p18-n5<br/>172.x.y.14"]
    end
    disk1[("data/n1<br/>store + events")]
    keys[("keys/<br/>cluster.key, admin-keys.json")]
  end
  dig -- "DNS UDP/TCP, host port 5301..5305 → 5353" --> n1 & n2 & n3 & n4 & n5
  admin -- "signed HTTP, host port 8801..8805 → 8800" --> n1
  n1 <-- "frames on TCP 7000, MAC with the cluster key<br/>(every pair of nodes alike)" --> n2 & n3 & n4 & n5
  n1 --- disk1
  keys -. "read-only mount /keys" .- n1
```

| What | Where | Who reaches it |
|------|-------|----------------|
| DNS, UDP and TCP | port 5353 in the container, published on 127.0.0.1:5301 to 5305 | any DNS client |
| Administration, HTTP/1.0 | port 8800, published on 127.0.0.1:8801 to 8805 | the administrator, with a signed request |
| Peers, TCP | port 7000, **not published**: only the other containers of the network | the other nodes, each frame with a MAC |
| Files | `/data` in the container, a directory of the host per node: `store/` (log, hard state, snapshots, hint, meta) and `events.jsonl` | the node alone |
| Keys | `/keys`, read-only: the cluster key and the administrators' keys, each file mode 0600 | the node alone |

A node finds its peers by the address it is given on its command line (`--peer n2=172.x.y.11:7000`). No name is resolved through Docker, and
nothing tells a node who is alive: it finds out from the frames it gets.

## 2.2 Inside one node

A node is one Go process, `p18-node`, built from the standard library only into a static binary; the image holds that binary and nothing else
(about 6 MB). Inside it, one goroutine owns the logic and every other goroutine reaches it through bounded queues.

```
                     ┌─────────────────────────────── p18-node (one process) ───────────────────────────────┐
 peers ──TCP 7000──► │ peer server: 1 acceptor + 1 goroutine per connection (≤ 64)                           │
                     │      │ Deliver(frame): stamped with its arrival time, never blocks                   │
                     │      ▼                                                                                │
                     │  inbox (1024 frames; full → the newest is dropped and counted)                        │
 administrator ────► │  HTTP endpoint ──► admin queue (256; full → 429 at once) ─┐                           │
 (port 8800)         │                                                            ▼                          │
                     │                     ┌──────────── THE LOOP (1 goroutine) ──────────────┐             │
                     │   clock: Tick ────► │ owns the node core: Raft, state machine, store,   │             │
                     │   every 10 ms       │ frames; all waiting frames, ≤ 32 requests         │             │
                     │                     └──┬───────────┬──────────────┬─────────────┬──────┘             │
                     │       Send(peer,frame) │   Publish(view)    AdminReply       PrepareSnapshot           │
                     │                        ▼           ▼              ▼             ▼                     │
                     │  1 queue (64) + 1 goroutine   atomic pointer   the waiting   1 goroutine encodes,      │
                     │  per peer → TCP sender         to the view     HTTP handler  result back to the loop   │
                     │                                    │                                                  │
 DNS clients ──────► │  DNS server: UDP reader + 1 worker per CPU + TCP acceptor (≤150 connections) ─ reads ┘  │
 (port 5353)         │                                                                                       │
                     │  disk: store → fsstore (fsync by the descriptor that wrote) under /data/store         │
                     │  events: JSON lines to /data/events.jsonl and to standard output (docker logs)        │
                     └───────────────────────────────────────────────────────────────────────────────────────┘
```

| Goroutines | Package | What they do |
|------------|---------|--------------|
| 1, the loop | `internal/runtime` | The only one that calls the node core. Each turn it takes every frame that arrived before the turn (normally at most 64; more only after a pause, so that none is handled after the tick), up to 32 requests (writes taken together are one batch: one write of the log, one frame to each peer), and a tick every 10 ms; it carries out the actions the core returns |
| 1 per peer | `internal/runtime` | Sends that peer's frames from a queue of 64; a newer AppendEntries replaces one still waiting. A peer that is down or slow delays only its own queue |
| 1 + 1 per connection | `internal/transport` | Accepts the peers' connections and reads length-prefixed frames into the inbox |
| 1 UDP reader + 1 worker per CPU + 1 TCP acceptor + 1 per connection (≤ 150, 16 per address) | `internal/dnsserver` (lane A) | Reads DNS queries and answers them from the published view, never touching the loop; when the queue of datagrams is full the reader answers REFUSED at once |
| 1 acceptor + 1 per connection until its head arrives (≤ 256) + 8 workers | `internal/adminhttp` (lane A) | A connection gets a worker only once its head has arrived. The worker checks the signature and the grant, waits for the loop's answer to a write or a read (at most 5 s for a read, then 503), and writes the audit record before it answers |
| 1 at a time | `internal/runtime` | Encodes a snapshot off the loop, so a large state never stops the heartbeats |

**The logic is a pure function.** The node core (`internal/node`) has no clock, no sockets, no goroutines and no disk of its own: it takes one
event (a tick, a frame, a batch of requests, a read, a prepared snapshot) and returns actions (send a frame, reply, publish a view, prepare a
snapshot, stop). Everything that touches the world is in the runtime and the adapters. A test (`native/boundary_test.go`) fails if a package of
the core imports `net`, `os`, `time`, `sync` or an adapter, or starts a goroutine. This is what let us compare the Go node with the Python node
event by event (section 3).

**The view is how DNS stays out of the way.** After each event the loop publishes an immutable view: the zones, the time until which the node
can prove it is current, and the zones found divergent. DNS workers read it through an atomic pointer with no lock, and answer by the regime it
gives at the moment of the query.

## 2.3 The communication paths

| From → to | Protocol | Authentication | Bounded by |
|-----------|----------|----------------|------------|
| DNS client → any node | DNS over UDP and TCP (RFC 1035, minimal EDNS) | none (public data) | a queue of 1 024 datagrams, answered REFUSED at once when full; 150 TCP connections, 16 per address (per /64 for IPv6), 2 s for the first byte, 10 s idle or for one message |
| Administrator → leader (any node for reads) | HTTP/1.0 and JSON | HMAC-SHA256 over method, path, time, key ID and body hash, within ±300 s; grants per zone; the answer is signed too | 8 workers and 32 connections queued, 256 connections waiting for their head, 32 per address (beyond any of them, 429 at once); 5 s for the head; a head of 16 KiB, a body of 256 KiB; 256 requests queued for the loop, 100 writes a second; a block of a minute after 20 failures a minute from one address |
| Node → node | Our frames (`P18N` header, canonical JSON body, HMAC-SHA256 MAC) on TCP, each preceded by its length | the cluster key: a frame with a wrong MAC is dropped before it reaches the core | 1 MiB a frame; 64 connections; 64 frames queued per peer; 1024 frames in the inbox |
| Node → its disk | files through the `FileStore` port | the files are the node's; their records carry a CRC-32 and the snapshots a SHA-256 | segments of 8 MiB, the two newest snapshots |
| Test harness → node | the control channel: one JSON line per request on TCP | a token from a private file, compared in constant time | only with `--faults --control`; never in a deployment |

## 2.4 What Ray did, and what does it now

In Phase 1 each node was a Ray actor. The [Ray dependency map](../architecture/ray-dependency-map.md) lists, with evidence, every
responsibility Ray handled for the service. This is who handles each one now.

| Responsibility Ray handled | Phase 1 (Ray) | Now | How |
|----------------------------|---------------|-----|-----|
| **Start a node process** | `.options(name).remote(spec)` started a worker process with its arguments | `p18-node` (A7), started by `deploy.py` with `docker run`, or by the test harness as a process | The node reads its configuration from its command line, recovers from its directory and opens its ports; it writes one `ready` line when it listens and exits 0 on SIGTERM, 1 on files it cannot trust, 2 on a bad argument |
| **Restart a dead node** | `max_restarts=-1`: Ray started the actor again, with the same arguments | Nobody, on purpose: there is no restart policy. The operator or the test starts it (`deploy start`) | A dead node stays dead until someone decides; then it recovers from its files. A restart loop would hide a bug |
| **Tell a restart from a first start** | `was_current_actor_reconstructed` | The node's own files: `meta` says whether it was created as a founder or joined; `--bootstrap` is given only on the first `up` of a group | A node that comes back with no files is joining: it does not vote until a leader has brought it up to date (DS-03 6.5) |
| **Find a peer** | The actor's name in a Ray namespace, `ray.get_actor` | The configuration (A10): `--peer ID=HOST:PORT` with fixed addresses | The group is the configuration; no registry, no gossip. Static membership is enough for a fixed group of 3 to 9, and it leaves nothing to discover wrong |
| **Carry the frames** | `peer.deliver.remote(frame)`: our bytes inside Ray's own protocol (gRPC) | Our TCP transport (A9) | A connection per peer; a 4-byte length before each frame; a connection the peer closed is found before the write and replaced at once; a failed write goes once more on a new connection; 0.5 s to connect and one try per 0.25 s to a peer that is down |
| **Trust the channel** | One Ray token for the whole runtime; frames unsigned | The cluster key | Every frame carries an HMAC-SHA256 with the key of the group, checked before the frame enters the core; the key file must be private |
| **Threads inside a node** | The actor's pool of 32 threads | The runtime (A8) | One loop goroutine owns the core; DNS, HTTP and the peers have their own goroutines and talk to the loop through bounded queues |
| **The driver's calls** (`ray.get` on status, admin, fault, stats) | Ray calls, unsigned | The signed HTTP endpoint (A4) for administration; the control channel (A12) for the test harness only | What a timeout means is the contract's: outcome Unknown, resolved by the operation ID |
| **Serialize what crosses a call** | Ray pickled the call | Our formats (C8, canonical JSON) | Frames and operations are specified byte for byte; the Go node writes the same bytes as the Python node (section 3) |
| **Retry a call** | Turned off (`max_task_retries=0`): at `-1` Ray ran a write twice | Ours: the operation ID and the deduplication table in the replicated state | A retry with the same ID has one effect, after any change of leader (C4) |
| **Fault injection** | A `SIGKILL` of the worker; nothing finer, since frames travelled inside Ray | The fault wrappers (T4) and `docker kill` | Partitions, loss, duplication, delay, clock drift, pauses, crash points of the disk, a failing or slow disk: commands on the control channel of a test node |

**What Ray never did for us, and still is ours:** failure detection (heartbeats, election timeouts, Pre-Vote, leases and regimes), replication
and consistency (the Raft log, majority commit, the state machine), durability and recovery (the store: CRC-32 records, snapshots, a recovery
that checks everything before it repairs anything), DNS, administration and its security, observability. The dependency map shows that the
prototype already did these in its own code; the Go service keeps them as they were.

**What Ray offered and the service never needed:** task scheduling, the object store, placement and autoscaling. A replicated authoritative
service is a fixed group of long-lived replicas with nothing to move, so placement reduces to failure domains (here, one container per node).

## 2.5 The parts, and who built them

| Layer | Components | Go package | Lane |
|-------|------------|------------|------|
| Core (pure, no I/O) | C1 names, codec, canonical forms | `internal/dns` | B |
| | C2 zone model and hash; master files and zone states | `internal/zone` | B; master files A |
| | C3 resolver | `internal/resolver` | A |
| | C4 node | `internal/node` | B |
| | C5 Raft; replicated state and deduplication | `internal/raft`, `internal/state` | B |
| | C6 store formats and recovery | `internal/store` | B |
| | C7 operations; admin core, signatures, audit, HTTP wire | `internal/ops`; `internal/admin` | B; A |
| | C8 frames between nodes; canonical JSON | `internal/msg`, `internal/canonical` | B |
| Adapters | A1 DNS server | `internal/dnsserver` | A |
| | A4 administrative endpoint | `internal/adminhttp` | A |
| | A5 disk; A6 events; A8 runtime; A9 transport | `internal/fsstore`, `internal/obs`, `internal/runtime`, `internal/transport` | B |
| | A7 node process; A10 configuration | `cmd/p18-node`, `internal/config` | B |
| Tests only | A12 control channel; T4 fault wrappers | `internal/control`, `internal/faults` | B |
| Kept in Python | A11 launcher (`deploy.py`, `livecluster.py`), A13 admin client, the scenario harness | `src/p18/adapters` | A13: A |

## 2.6 How we know Ray did not come back

- The Go module has no dependency outside the standard library: `go.mod` has no `require`, and `TestOnlyTheStandardLibrary` fails otherwise.
- The image of the node is `FROM scratch` with one static binary: there is nothing else in it to delegate to.
- The core reaches nothing outside itself (`TestTheCoreReachesNothingOutside`, `TestTheCoreStartsNoGoroutine`).
- The same harness that judged the Python node drives the Go node only through its command line, its ready line and its ports
  (`tests/test_go_live.py`, run by CI): if the Go node relied on anything that the harness does not give it, it would not start.
