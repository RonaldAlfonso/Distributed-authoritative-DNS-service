# 3. Component profiles

The course asks, for every component: its responsibility, placement, inputs and outputs, owned state, dependencies and protocol; how it makes
decisions and why it was designed that way; and how it handles its own failure or the failure of a dependency. Every profile below answers
those in the same order, in one fixed form, and ends with the evidence that it does what it says.

**Two facts hold for every component of the core** (C1 to C8) and are not repeated in each profile. They run inside one node process, on its
loop goroutine (or, for the DNS codec, the resolver and the view, on the DNS goroutines, reading immutable values). And they do no input or
output of their own: no clock, no socket, no file, no goroutine (`native/boundary_test.go`). So **a core component cannot fail on its own the
way a process or a disk fails**: what it can do is meet bad input, which it refuses as a value, or a broken invariant, which stops the node and
says why (the node core turns it into a `Stop` action). Their failure handling is about their inputs.

| Layer | Components |
|-------|------------|
| The core: what the service decides | [C1 DNS data](#c1-dns-data-internaldns) · [C2 zones](#c2-zones-internalzone) · [C3 resolver](#c3-resolver-internalresolver) · [C4 node](#c4-node-internalnode) · [C5 Raft](#c5-raft-internalraft) · [C5 replicated state](#c5-replicated-state-internalstate) · [C6 store](#c6-store-internalstore) · [C7 operations](#c7-operations-internalops) · [C7 admin core](#c7-admin-core-internaladmin) · [C8 frames](#c8-frames-between-nodes-internalmsg-internalcanonical) |
| The adapters: how it touches the world | [A1 DNS server](#a1-dns-server-internaldnsserver) · [A4 admin endpoint](#a4-administrative-endpoint-internaladminhttp) · [A5 disk](#a5-disk-internalfsstore) · [A6 events](#a6-events-and-errors-internalobs) · [A7 node process](#a7-node-process-cmdp18-node-and-a10-configuration-internalconfig) · [A8 runtime](#a8-runtime-internalruntime) · [A9 transport](#a9-transport-between-nodes-internaltransport) |
| For tests only | [A12 control channel](#a12-control-channel-internalcontrol) · [T4 fault wrappers](#t4-fault-wrappers-internalfaults) |

---

## C1 DNS data (`internal/dns`)

| Field | |
|-------|-|
| **Responsibility** | Domain names, the DNS message codec, and the canonical forms of RFC 4034 section 6 that hashes and comparisons use |
| **Placement** | Every node: used by the resolver on the DNS goroutines and by the state machine on the loop |
| **Inputs → outputs** | Wire bytes → a typed message, or an error; a typed message → wire bytes, with name compression; a value → its canonical bytes and the 256-bit digest of a record set |
| **Owned state** | None: every value is immutable |
| **Dependencies** | None outside the standard library |
| **Protocol** | DNS, RFC 1035 sections 4.1 and 4.2, and RFC 2181. Names compare without case and keep the case they were written in |
| **How it decides** | A decoder never panics: any bytes give a message or an error. A compression pointer must point strictly backwards, and a message may follow at most 8 pointers per name it holds plus 64, so no input loops or costs millions of steps. A label is 1 to 63 octets, a name at most 255 |
| **Why** | A DNS server reads bytes from anyone. Bounding every loop by what the message itself declares keeps a crafted packet from becoming a denial of service, and errors as values keep one bad packet from touching the next |
| **Own failure / a dependency's** | Bad input only: refused as an error, which the resolver turns into FORMERR when it can still answer, or silence |
| **Evidence** | 4 061 messages (the 31 golden DNS vectors, random ones and damaged copies) and 3 000 rdata values give the same result in Go as in Python, error texts included (`core-cases.jsonl.gz`); the golden answers re-encode byte for byte; fuzzing of the decoder |

## C2 zones (`internal/zone`)

| Field | |
|-------|-|
| **Responsibility** | The zone as an immutable value and its validity rules; the zone hash; the state of each zone in the status (lane B). Master files (lane A) |
| **Placement** | Every node: built by the state machine on the loop, read by the resolver on the DNS goroutines |
| **Inputs → outputs** | Record sets → a zone or the rule it breaks (`cname_conflict`, `soa_invalid`, `name_outside_zone`, ...); a change → a new zone that shares what it did not touch; a zone → its hash |
| **Owned state** | None of its own: a zone is a value. Each zone keeps the running sum of the digests of its record sets |
| **Dependencies** | C1 |
| **Protocol** | The hash is SHA-256 over `P18-ZH2`, the apex, the number of record sets and the sum modulo 2^256 of their digests, so it depends on content and not on order |
| **How it decides** | A change checks only what it can break: the new set, the record count (at most 10 000), the other data at that owner. Values are deduplicated, the first spelling kept |
| **Why** | Immutable values let the DNS goroutines read a zone with no lock while the loop builds the next one (C3, atomic versions). The additive hash costs two digests per change instead of a pass over the zone, so the leader can send every zone's hash with every heartbeat |
| **Own failure / a dependency's** | A rule that breaks is a value (the reason, with its code), which the state machine turns into a Rejected outcome identical on every node |
| **Evidence** | Zone hashes and every outcome of 40 runs of the state machine equal Python's (`core-cases.jsonl.gz`); the decision tests of `test_zonestate.py`; mutations of the CNAME rule and of the hash were caught |

## C3 resolver (`internal/resolver`)

*Profile written by lane A.* <!-- Ronald: the same fields, from internal/resolver/resolver.go and the 9 814 resolver cases. -->

## C4 node (`internal/node`)

| Field | |
|-------|-|
| **Responsibility** | The node as a function from events to actions: it joins Raft, the state machine, the store and the frames; takes writes; computes the regime and publishes the view; checks zone hashes; takes snapshots and writes the hint |
| **Placement** | Every node, on the loop goroutine only |
| **Inputs → outputs** | Events: a tick, a frame, a batch of administrative requests, a read, a prepared snapshot → actions: send a frame, reply, answer a read, publish a view, prepare a snapshot, stop |
| **Owned state** | The Raft node and the state machine; the requests waiting for their entry (with a deadline); the zones found divergent; the token bucket of the write rate; the time it was last current |
| **Dependencies** | C5, C6 (through the storage port), C7 operations, C8; the clock, randomness and disk only as arguments and ports |
| **Protocol** | Writes are taken only by a leader that has committed an entry of its own term. A write first looks up its ID in the table and in the entries not yet applied, so a retry gets the recorded outcome; new requests of one batch are appended as one write of the log and one frame per peer. The reply waits for the entry to be applied |
| **How it decides** | **Fresh until:** for a follower, the end of its lease, and only while it has applied everything the leader announced; for the leader, the (majority − 1)-th newest acknowledgement plus S. The regime follows from it (Starting, Fresh, Stale, Expired). **Reply Unknown** when the node stops being leader or the entry does not apply within 5 s. **Snapshot** every 1 000 entries, keeping 1 000 before it in the log. **Hint** at most every second while fresh and once when it stops being fresh. **Boot number** always after the last one the files remember and after the last wall time of the previous process |
| **Why** | A pure function can be driven by a simulator and by recorded traces, which is how the Go node was proven equal to the Python one. The regime is computed from what the node itself knows, so no other component has to tell it whether it may answer |
| **Own failure / a dependency's** | A storage error or a broken invariant stops the node with the reason (the runtime keeps answering its status). A leader that loses its majority stops being fresh after S and gives up the role after Q. A frame that is old (an earlier process of the sender, or a repeated heartbeat) is dropped or does not extend the lease |
| **Evidence** | 31 045 events of the Python node simulator (5 runs with partitions, 13 power cuts, retries, batches, reads, snapshots) give the same actions in Go, frame bytes included, and the same files; three Go nodes in one process elect, accept a write that every node serves, and survive the crash of their leader; 14 mutations caught |

## C5 Raft (`internal/raft`)

| Field | |
|-------|-|
| **Responsibility** | Agree on one order of entries among the nodes: elections, log replication, commit, compaction and snapshots sent in chunks, the lease of a follower |
| **Placement** | Every node, inside the node core, on the loop |
| **Inputs → outputs** | A tick, a message from a peer, entries to propose → messages to send, entries committed (given to the state machine in order), writes to the storage port |
| **Owned state** | Persistent: the term, the vote and the log (through the storage port). In memory: the role, the commit index, the indexes of each follower, the lease and the time of the last acknowledgement of each peer |
| **Dependencies** | The storage port (durable when a call returns), a source of random election timeouts, the snapshots of the node |
| **Protocol** | Raft with Pre-Vote: PreVote, RequestVote, AppendEntries (entries or heartbeat, with the commit and whether the leader is ready), InstallSnapshot in chunks of 256 KiB with a SHA-256, and their replies. A new leader appends a no-op and is ready once it commits |
| **How it decides** | An election after 1 to 2 s without a leader, only if a majority would vote (Pre-Vote). A vote is written to disk before it is sent. An entry is committed when a majority holds it and it is of the current term. A follower's lease lasts L from the arrival of a heartbeat of a ready leader; a leader is current while a majority acknowledged it within S, and steps down after Q. A follower that needs a compacted entry gets the snapshot, resent from where it stopped, with a doubling wait after a refusal |
| **Why** | Raft's safety can be tested case by case, and its majority quorum keeps working with any minority down. Pre-Vote keeps a node that was cut off from raising the term when it returns. The timers S + L < E_min make a lease end before another leader can be elected (DS-02 section 3) |
| **Own failure / a dependency's** | A storage call that fails stops the node for good, with the error, before any message that depends on it leaves. Lost, repeated, late and reordered messages are part of the protocol |
| **Evidence** | 86 148 calls on 66 nodes in 10 chaos runs of the Python simulator give the same draws, writes, entries, messages and state in Go; the simulator's checks (election safety, leader completeness, state machine safety, lease, log matching) hold over 20 seeds in CI and 300 run by hand (`P18_SEEDS=300`); the checker finds a disk that lies and a broken lease |

## C5 replicated state (`internal/state`)

| Field | |
|-------|-|
| **Responsibility** | Apply committed entries to the zones, deterministically; keep the deduplication table; encode and decode the whole state as a snapshot |
| **Placement** | Every node, on the loop |
| **Inputs → outputs** | An entry at the next index → an outcome (applied, no_change, a rejection code, or a duplicate's recorded outcome); the state → its snapshot body, canonical JSON identical on every node at one index |
| **Owned state** | The zones (at most 64) and the table of the last 100 000 operation IDs, ordered by log index |
| **Dependencies** | C1, C2, C7 operations, canonical JSON |
| **Protocol** | An entry carries the operation ID, the principal, the time and the normalized operation. The version of a zone is the index of its last change, and the SOA serial is that index modulo 2^32 |
| **How it decides** | Apply uses nothing but the entry and the state. A batch changes the zone once or is rejected whole. An ID seen with the same principal and content returns its first outcome; with other content, `id_reused`. A defect while applying becomes `internal_error`, the same on every node, so one entry cannot stop the group |
| **Why** | Determinism is what makes "every node applies the same entries" mean "every node holds the same zones". Forgetting IDs by log order and not by a clock means every node forgets the same ones |
| **Own failure / a dependency's** | An entry out of order is a defect of the caller and stops the node. A damaged entry or snapshot is refused as a value: a malformed entry is rejected the same on every node; a snapshot is checked in full (form, rules, serials, hash of every zone) before it replaces anything |
| **Evidence** | 40 runs of the state machine (outcome and every zone hash after each entry, snapshot bytes at the end) and 548 snapshots, mostly damaged, equal Python's; the cap of the table, the principal check and the serial modulo 2^32 were mutated and caught |

## C6 store (`internal/store`)

| Field | |
|-------|-|
| **Responsibility** | The node's files: the hard state, the log in segments, snapshots, the hint and `meta`; and recovery at start (DS-03 section 6) |
| **Placement** | Every node, on the loop, writing through the `FileStore` port |
| **Inputs → outputs** | Raft's writes (term and vote; replace the log from an index) → records on disk, durable when the call returns; at start, the files → the restored term, vote and log, the newest good snapshot, the hint, and the repairs made |
| **Owned state** | The files under `<data>/store` |
| **Dependencies** | The `FileStore` port (A5 on a real disk, an in-memory one in tests) |
| **Protocol** | A record is a 4-byte length, a CRC-32 over the length and the payload, and the payload. A snapshot is `P18SNAP1`, a length, the body and its SHA-256. Segments of 8 MiB named by their first index; the two newest snapshots kept |
| **How it decides** | A segment is flushed before the next is written, and segments are removed from the last backwards, so a crash in the middle of a call never leaves a gap. At start **every check comes before any repair**: a torn tail of the last segment is cut, a `.tmp` left by a crash is deleted; damage in the middle, a log that ends before the commit hint, or a snapshot that cannot be rebuilt stops the node |
| **Why** | A node must never vote or answer from files it cannot trust (C11), and an operator needs the files exactly as they were to see what happened |
| **Own failure / a dependency's** | A write that fails is returned to Raft, which stops the node. A crash at any point leaves files that recovery either repairs (a torn tail) or refuses |
| **Evidence** | 40 runs of the Python store with power cuts, damaged files and the files of another node give the same results in Go and **the same bytes in every file** after every step; 2 400 damaged copies read the same way; nothing a call returned is lost in a crash, over 20 seeds of 150 steps |

## C7 operations (`internal/ops`)

| Field | |
|-------|-|
| **Responsibility** | The administrative operations as typed, normalized values: create and delete a zone, put and delete a record set, a batch of up to 100 |
| **Placement** | Every node: the admin endpoint builds them, the state machine applies them |
| **Inputs → outputs** | JSON → an operation or the reason it is malformed (refused before it is appended); an operation → its canonical bytes and their SHA-256 digest |
| **Owned state** | None |
| **Dependencies** | C1, C2, canonical JSON |
| **Protocol** | Values are deduplicated and ordered by their canonical bytes, the SOA serial sent by the client is set to 0, rdata travels as lowercase hexadecimal |
| **How it decides** | Two requests that mean the same thing give the same bytes, so a retry is recognised by its digest. What depends on the state of a zone is left to the state machine, where it is the same on every node |
| **Why** | Normalizing once, at the edge, is what makes the deduplication of C4 and C5 exact |
| **Own failure / a dependency's** | Bad input only, refused with the reason |
| **Evidence** | 3 000 operations, most of them damaged, normalize to the same bytes and digest as Python's or are refused with the same text |

## C7 admin core (`internal/admin`)

*Profile written by lane A.* <!-- Ronald: requests and answers, signatures, the audit chain, the HTTP wire. -->

## C8 frames between nodes (`internal/msg`, `internal/canonical`)

| Field | |
|-------|-|
| **Responsibility** | The protocol between nodes: the eight message types of Raft as frames; canonical JSON |
| **Placement** | Every node: built and read on the loop |
| **Inputs → outputs** | A message → a frame; a frame → the message and who sent it, or why it is dropped (`bad_magic`, `bad_mac`, `wrong_cluster`, `malformed`, ...) |
| **Owned state** | The sender's sequence number; for each peer, the newest boot number and sequence seen |
| **Dependencies** | The state machine, to check that an operation inside an entry can be read |
| **Protocol** | A 12-byte header (`P18N`, version, type, flags, length), a canonical JSON body with the group, the sender, its boot number and a sequence, and an HMAC-SHA256 of everything before it with the cluster key. Canonical JSON: keys sorted by code point, integers only, one exact encoding per value |
| **How it decides** | A frame of another group, with a wrong MAC, or not in canonical form is dropped. A frame from an older process of a peer (a lower boot number) is dropped; a repeated or late heartbeat is processed but does not extend the lease. A sender cannot build a frame the receiver would drop |
| **Why** | One exact encoding makes the MAC and the hashes well defined and lets two implementations be compared byte for byte. The boot number lets a node ignore a peer's previous life after a restart |
| **Own failure / a dependency's** | Bad frames are dropped and counted, never raised; the protocol above tolerates the loss |
| **Evidence** | 40 000 damaged frames get the same verdict and code in Go as in Python; the 11 golden frames round-trip; 5 000 random values re-encode byte for byte; fuzzing |

---

## A1 DNS server (`internal/dnsserver`)

*Profile written by lane A.* <!-- Ronald: UDP reader, workers, queue, TCP limits, IP_PKTINFO, what it does when the view is not fresh. -->

## A4 administrative endpoint (`internal/adminhttp`)

*Profile written by lane A.* <!-- Ronald: signed HTTP/1.0, workers, limits, audit, and the calls to Runtime.Admin and Runtime.Read. -->

## A5 disk (`internal/fsstore`)

| Field | |
|-------|-|
| **Responsibility** | The `FileStore` port on a real directory: read, append, flush, replace, list, remove, truncate |
| **Placement** | Every node, used by the store on the loop (and by the audit file of the admin endpoint) |
| **Inputs → outputs** | The calls of the port → the files, durable when `Flush` or `Replace` return |
| **Owned state** | Up to 8 open descriptors for appending, and which files have had their directories synced |
| **Dependencies** | The operating system and its disk |
| **Protocol** | DS-03 6.3: the descriptor that wrote a file is the one that syncs it; the first flush of a file also syncs its directory and every directory up to the root; `Replace` writes `<path>.tmp`, syncs it, renames it and syncs the directory; `Remove` syncs the directory |
| **How it decides** | When more than 8 files are open, the one used longest ago is synced and then closed, so an error on it is still heard |
| **Why** | On Linux a write-back error is reported once, to a descriptor open at the time: a sync on a new descriptor would say all is well for data that never reached the disk. A rename without a directory sync can be undone by a power cut |
| **Own failure / a dependency's** | Any failure of the disk is returned and never retried (after a failed fsync the content is unknown); the store then stops the node |
| **Evidence** | The contract of the port passes on the disk and in memory; the order of the syncs, the descriptor bound and its eviction, and 6 goroutines writing 24 files are tested, with the race detector; a store written by one process is recovered by the next |

## A6 events and errors (`internal/obs`)

| Field | |
|-------|-|
| **Responsibility** | The events of a node as JSON lines, to `<data>/events.jsonl` and to standard output; the error events of every goroutine that caught a failure |
| **Placement** | Every node; called from every goroutine |
| **Inputs → outputs** | A record (at least `event` and `node`) → one line with its time; a failure and where it was caught → an `error` event |
| **Owned state** | The open file and its size; counts of written and lost events |
| **Dependencies** | The disk |
| **Protocol** | One JSON object a line, keys in order; the scenario judge reads them, and an operation is followed across nodes by its ID |
| **How it decides** | The file is rotated to `.1` before it passes 64 MiB; at most 20 error events a second, the next saying how many were left out |
| **Why** | Events are the evidence of a run, but writing them must never be the reason a node fails or slows to a halt |
| **Own failure / a dependency's** | It never fails: an event that cannot be written is counted and lost |
| **Evidence** | The tests of `test_jsonl_sink.py` and `test_error_hook.py`, ported |

## A7 node process (`cmd/p18-node`) and A10 configuration (`internal/config`)

| Field | |
|-------|-|
| **Responsibility** | One node as one operating-system process: read the command line and the keys, recover, open the ports, run until told to stop |
| **Placement** | One process per node, one per container |
| **Inputs → outputs** | The flags of `server.py` (`--id`, `--peer ID=HOST:PORT`, `--bootstrap`, `--data`, `--cluster-key-file`, ports, timers) → a running node, a `ready` line on standard output, and an exit status |
| **Owned state** | None beyond the components it starts |
| **Dependencies** | Every adapter; the files under `--data` |
| **Protocol** | [node-process.md](../architecture/node-process.md): the ready line `{"admin": ..., "dns": [...], "event": "ready", "node": ..., "peers": ...}`; exit 0 on SIGTERM or SIGINT, 1 when its files cannot be trusted or the node stopped itself, 2 on a bad argument, an unreadable key or a port that cannot be opened |
| **How it decides** | A key file that others can read is refused. Timers that break S + L < E_min or S ≤ Q < E_min are refused. A node that stops itself keeps the process up, so its status still says why |
| **Why** | The same interface as the Python node lets the same harness and the same deploy drive either; the group is the configuration (A10), so nothing has to be discovered |
| **Own failure / a dependency's** | A crash is a crash: the next process on the same `--data` recovers from the files, and is never given `--bootstrap` again |
| **Evidence** | Real processes: the ready line as the harness reads it; statuses 0, 1 and 2; three processes elect a leader and another after the leader is killed; the live harness drives five of them (`tests/test_go_live.py`) |

## A8 runtime (`internal/runtime`)

| Field | |
|-------|-|
| **Responsibility** | Run the node core: give it events, carry out its actions, and keep every queue bounded |
| **Placement** | Every node: one loop goroutine, one sender goroutine per peer, and a goroutine that encodes snapshots when there is one |
| **Inputs → outputs** | Frames from the transport, requests from the admin endpoint, the clock → calls of the core; its actions → frames to the transport, replies to the waiting callers, the view for the DNS server, snapshots written by the loop |
| **Owned state** | The inbox (1 024 frames), the administrative queue (256), a queue of 64 frames per peer, the published view, the callers waiting for an answer |
| **Dependencies** | C4, A9, A5 and the store, A1 |
| **Protocol** | In each turn: up to 64 frames, then up to 32 requests (the writes among them as one batch), then a tick every 10 ms. A frame carries the time it arrived, and the core's clock never goes back |
| **How it decides** | A full inbox drops the newest frame; a full administrative queue answers `rate_limited` at once; a newer AppendEntries replaces one still waiting for the same peer; a read the node cannot take is "no answer", never "not found" |
| **Why** | One owner means the core needs no lock. Bounded queues turn overload into an explicit answer (C12) instead of memory growth. A goroutine per peer keeps a dead peer from holding up the others or the loop |
| **Own failure / a dependency's** | A panic in the loop stops the node with the reason and answers every waiting caller; a transport that panics costs one frame, not its sender; a stop answers every caller at once |
| **Evidence** | Three runtimes on real TCP, disks and DNS sockets: a change accepted by the leader is answered over UDP by every node; the group goes on when its leader stops and the node catches up from its directory; every queue rule tested, with the race detector |

## A9 transport between nodes (`internal/transport`)

| Field | |
|-------|-|
| **Responsibility** | Move frames between nodes over TCP |
| **Placement** | Every node: a sender used by the per-peer goroutines; a server with an acceptor and one goroutine per connection |
| **Inputs → outputs** | `Send(peer, frame)` → bytes on a connection; bytes on a connection → `Deliver(frame)` into the runtime's inbox |
| **Owned state** | One connection per peer and the time of the last failed connect |
| **Dependencies** | The network |
| **Protocol** | A 4-byte big-endian length, then the frame. Nothing is ever sent back on a connection |
| **How it decides** | Before a write, an idle connection that is readable was closed by the peer, so a new one is opened; a write that fails goes once more on a new connection; a peer that is down costs at most 0.5 s to connect and one try every 0.25 s; a length of 0 or above the limit, a message stopped half way for 10 s, and connections above 64 are closed |
| **Why** | Without the first rule, the first frame after a peer restarted went to a dead connection and was lost; that frame is often a vote, and an election waited a whole timeout. `Send` never fails, because a network never promises delivery and Raft resends |
| **Own failure / a dependency's** | Lost and dropped frames are counted; a receiver that panics keeps the connection; an accept that fails is retried after a wait that doubles up to a second |
| **Evidence** | The first frame after a peer restarts arrives, five restarts in a row; 1 600 frames from 8 senders all arrive; each rule was removed in turn and a test failed |

---

## A12 control channel (`internal/control`)

| Field | |
|-------|-|
| **Responsibility** | Let a test harness reach a node it started for failure tests: status, a DNS question with the regime it was answered in, fault commands, counters, stop |
| **Placement** | Only a node started with `--faults --control HOST:PORT --control-token-file F`; never in a deployment |
| **Inputs → outputs** | One JSON request a line → one JSON answer a line |
| **Owned state** | The token |
| **Dependencies** | A8 (it reads and acts through the runtime), T4 |
| **Protocol** | `{"token", "cmd", ...}` → `{"ok": true, "data"}` or `{"ok": false, "error"}`; a request is at most 64 KiB |
| **How it decides** | The token, read from a file others cannot read, is compared in constant time before the command is looked at |
| **Why** | The harness must do to a real process what a scenario asks for (pause it, cut its network, fail its disk) and see what it cannot see from outside, without making that possible on a deployed node |
| **Own failure / a dependency's** | A command that fails is an answer with the error, never a dead channel; a node that does not answer in time is "no answer" |
| **Evidence** | A real process is read, paused, resumed and stopped through it; a wrong token and a readable token file are refused; the live harness drives five Go nodes through it in CI |

## T4 fault wrappers (`internal/faults`)

| Field | |
|-------|-|
| **Responsibility** | Put faults where the node already is: in front of its transport, around its clock and its disk, and in its loop |
| **Placement** | Only a node started with `--faults` |
| **Inputs → outputs** | Commands (`block`, `heal`, `loss`, `duplicate`, `delay`, `drift`, `pause`, `resume`, `corrupt`, `crash_at`, `fail_after`, `slow`, `reset`) → the node behaves accordingly from then on; the state of the faults with every answer |
| **Owned state** | The blocked peers, the rates, the delay, the drift of the clock, the pause, the armed crash point, the timing of every fsync |
| **Dependencies** | The transport, the clock and the `FileStore` of the node |
| **Protocol** | As the Python wrappers, so the scenarios run unchanged |
| **How it decides** | A seeded generator picks the frames that are lost or delayed, so a run can be repeated. A crash point ends the process (status 137) the n-th time the node reaches it, before or after the write it names |
| **Why** | Faults inside the node need no proxy between the nodes and reach places a proxy cannot: the disk and the clock |
| **Own failure / a dependency's** | A bad command is refused with the reason and changes nothing |
| **Evidence** | The tests of `test_faults.py`, `test_filefaults.py` and `test_control.py`; a crash point before the hard state ends a real process with 137 and leaves the vote unwritten |
