# Behavioral contract

| Field | Value |
|-------|-------|
| Status | Delivered with Phase 1 (1 December 2026). Phase 1 artifact 3 of the course ("behavioral/API contract"). Frozen at the exit gate of Phase 1 (section 9), and brought up to date for the Go service of Phase 2 on 2026-12-31 through that change control |
| Scope | What a client of the service can rely on, with no reference to Ray or to any other runtime |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Ronald Alfonso Pérez (pull request #105) |
| Sources | This document gathers and does not replace: [requirements](../requirements/requirements-and-scope.md) (RQ-01), [semantics](../design/semantics.md) (DS-02), [data, persistence and security](../design/data-persistence-security.md) (DS-03), [ADR 0001](../adr/0001-replication-and-failure-model.md). Where they differ, this document is the one that holds, because it is the one that is frozen: a change in the others that alters what is promised goes through its change control (section 9) |

The contract is written in terms of the problem: *answer a DNS query*, *create a zone*, *change a record set*, *ask what happened to an operation*, *ask why a node does not answer*. A client never names an actor, holds a reference to a remote object or depends on how the nodes are started. Section 8 lists the few places where the Phase 1 prototype goes beyond the contract and says that they are not part of it.

## 1. The service in one paragraph

An authoritative DNS service for a set of zones, run by a fixed group of 3, 5, 7 or 9 independent nodes (5 by default). Every node answers queries for every zone from its own copy. An administrator changes zone data through one protected interface; a change is **accepted** once a majority of the nodes holds it durably, and becomes **visible** on each node when that node applies it. A node says, by what it answers and through its status view, whether it can vouch that its data is current.

## 2. Clients and what they can do

| Client | Operation | Interface | Section |
|--------|-----------|-----------|---------|
| Resolver or stub (any DNS client, for example `dig`) | Ask for a record set: A, AAAA, CNAME, MX, NS, TXT, SOA, and ANY | DNS over UDP and TCP, on every node | 3 |
| Administrator | Create a zone, delete a zone, put a record set, delete a record set, apply a batch | HTTP and JSON, signed requests, on the leader | 4 |
| Administrator | Read the outcome of an operation by its ID; read the list of zones and the content and version of one | HTTP and JSON, on any node | 4.4 |
| Operator | Read the state of a node: role, regime, zone versions and zone states with their reasons; read its metrics | HTTP and JSON, on any node, in every state | 5 |

## 3. DNS queries

The node is an authoritative server only. It does not recurse (RA is never set; RD is ignored).

- **Types.** A, AAAA, CNAME, MX, NS, TXT and SOA. A query of type ANY returns every record set of the name, and only the CNAME at a CNAME name. Other types are not stored.
- **Transport.** UDP and TCP on the same port, with the answer on the same transport. Over UDP a response is limited to 512 bytes, or to the size the client announces with EDNS between 512 and 1232. If a whole record set does not fit, the answer has TC set and the client repeats over TCP. A TCP answer is at most 65 535 octets. A node serves at most 150 TCP connections at once and 16 of one address (the addresses of one IPv6 /64 count as one), and closes one that sends nothing in its first 2 s or stays idle for 10 s: a resolver sends its query at once, and the limits keep idle connections from taking the work of the node.
- **Minimal EDNS(0).** One OPT record is answered with one OPT of version 0; a second OPT is FORMERR; a version above 0 is BADVERS; unknown options and the DO bit are ignored.
- **Names.** Compared without regard to case. The answer keeps the case the administrator wrote.
- **Negative answers.** A name that does not exist is NXDOMAIN, and a name with no data of the type asked is NOERROR with no answers. Both carry the SOA of the zone in the authority section, with TTL equal to the lower of the SOA TTL and its MINIMUM.
- **CNAME.** The CNAME and the records it leads to are returned when the target is in a hosted zone. A chain that loops or is too long is SERVFAIL, with extended error 0 ("CNAME loop") when the query carried an OPT record.
- **Additional section.** The addresses of the targets of NS and MX records, when the zone hosts them.
- **Other input.** An opcode other than QUERY is NOTIMP. A class other than IN is REFUSED. A message that cannot be read is FORMERR when a response can still be built. Bytes from outside never stop the node.
- **Overload.** When the node cannot take more, it answers REFUSED at once, without a question section, instead of letting a queue grow.

### 3.1 What a node answers, by its state

The answer depends on the **regime** of the node, which is part of the contract because a client sees it on the wire. The regimes and their transitions are in section 6.

| Regime | Name exists with data (K1) | Name exists, no data of the type (K2) | Name does not exist (K3) | Name outside every hosted zone (K4) |
|--------|---------------------------|----------------------------------------|--------------------------|--------------------------------------|
| Starting | SERVFAIL, AA 0, extended error 14 | same | same | same |
| Fresh | NOERROR, AA 1, the records | NOERROR, AA 1, SOA in authority | NXDOMAIN, AA 1, SOA in authority | REFUSED, AA 0, extended error 20 |
| Stale | as Fresh | as Fresh | as Fresh | as Fresh |
| Expired, or the zone is divergent | SERVFAIL, AA 0, extended error 24 | same | same | REFUSED (as the node's regime) |

Extended errors (RFC 8914) are added only when the query carried an OPT record. A zone that a node has not applied yet looks like K4 on that node: REFUSED, for a bounded time.

## 4. Administration

### 4.1 Operations

Every operation carries an **operation ID** chosen by the client (1 to 64 characters from `A-Z a-z 0-9 - _`; a UUID is the recommendation) and, except `create_zone`, may carry `if_version`, a condition on the version of its zone. `create_zone` has none, since there is no version before the zone exists: it is Rejected (`zone_exists`) when the zone is there, and a `create_zone` that carries `if_version` is Refused as malformed (400).

| Operation | Effect |
|-----------|--------|
| `create_zone` | A zone with its SOA and at least one apex NS record |
| `delete_zone` | The zone and all its records |
| `put_rrset` | Replaces the whole record set of a name and type; creates it if missing |
| `delete_rrset` | Removes a record set |
| `batch` | Up to 100 `put_rrset` and `delete_rrset` on one zone: all of them or none |

A request is checked twice. When the node **parses** it, what is wrong with the request itself is **Refused** (400 `malformed`) and never enters the log: rdata that does not parse for its type, a record set with more than 64 values or more than 16 384 octets of rdata, a TTL out of range, a type that is not supported, a name that is not valid. When the operation is **applied**, a validity rule that breaks is **Rejected** (409), and the same on every node: a CNAME shares its name with no other data; the apex has no CNAME; the apex keeps its SOA and at least one NS; NS records only at the apex; no wildcard owner names; the zone must exist (or not, for `create_zone`); `if_version` must match; limits of the group hold (64 zones, 10 000 records in a zone).

The SOA serial is **derived** from the zone version, which is the log index of the last change. A serial sent by the administrator is ignored. It is the same on every node.

### 4.2 Outcomes

Each request gets exactly one of these.

| Outcome | Meaning | HTTP | What the client may conclude |
|---------|---------|------|------------------------------|
| **Accepted** | Committed on a majority, applied, and the zone changed (`applied`) or already had that content (`no_change`). Returned with the zone version | 200 | The change will not be lost if a minority of the nodes fails |
| **Rejected** | Committed, and a validity rule failed. Returned with the rule and, for a batch, the item | 409 | Nothing changed. Resending the same operation gives the same answer |
| **Refused** | Not appended: malformed (400), too large (413), not authenticated or time outside the window (401), not authorized (403), operation ID reused for another content (409), not the leader (421, with the leader's identity when known), no leader or the node is not ready (503, with `Retry-After`), too many requests (429) | see left | Guaranteed **not applied**. The client may retry, on another node if the leader is elsewhere |
| **Unknown** | The client got no answer before its timeout (504 from the node, or a timeout or a broken connection on the client side) | none | The operation **may or may not** have been applied. The client reads `GET /v1/ops/{id}` or sends the same operation again with the same ID |

A request that the server cannot handle as HTTP is Refused before it is read, with 405, 408, 414, 417, 431, 501 or 505 (wrong method, late or too long head, unsupported expectation or version). A 500 means that the node could not finish the request (an internal failure, or an audit record it could not write); the client treats it as Unknown.

### 4.3 Retries and duplicates

- The same ID with the same content is applied **once**. Any later request returns the recorded outcome, marked as a duplicate, and the zone version does not change.
- The same ID with different content is Refused (`id_reused`).
- The group remembers the last 100 000 operations by log order, with no clock involved. The leader appends at most **100 operations a second** (and 1000 at once after a quiet time); what is over that is Refused, 429 `rate_limited`, which is guaranteed not applied. A signed request is valid for 300 s either side of the clock of the leader, so a copy of it can arrive up to 600 s after the operation was appended, and in that time the leader appends at most 1000 + 100 × 600 = 61 000 operations, fewer than the table keeps. So an ID is never forgotten while a copy of its request is valid (C4, DS-03 8.4). A client that signs the same ID again after more than 100 000 operations (1000 s at the full rate) is applied again: the ID is no longer there.
- Two operations at the same time are ordered by the log. The second may be Rejected by the first one's effect, or by `if_version`.

### 4.4 Reads

`GET /v1/ops/{id}` returns accepted, rejected or not found for an ID, with version and index. `GET /v1/zones` and `GET /v1/zones/{zone}` return the zones, and the content and version of one. Any node answers, from its own state, so an answer may be behind the leader's. The leader's answer is the reference. A node that has stopped (section 7.1) answers these reads with 503 `not_ready` and the reason, because it no longer holds the zones or the table of operations, and a 404 would say that an operation was never accepted. A node that is busy answers the same way: when it cannot answer a read in time (the queue is full or the time is up) it says 503 `the node did not answer` with `Retry-After`, never 404. A 404 on `GET /v1/ops/{id}` means that the node looked and the ID is not in its table.

### 4.5 Who may do what

Every administrative request is signed with a key that belongs to an identity (HMAC-SHA256 over the method, the path and query, the time, the key ID and the hash of the body), within a time window of 300 s, and its answer is signed in return. An identity has grants on zones, each with `read`, `write` or `zone_admin`, independent of each other. The leader checks the grant before it appends, and writes the identity into the entry. A replayed request is bounded by the time window and made harmless by the operation ID (DS-03 section 8.4). Every request leaves an audit record, chained by hash. The record of a write that the node took (accepted, rejected or unknown) is on disk before the answer; the record of a read or of a refusal reaches the disk within a second, and a power cut can lose those records of the last second and no other. A refusal is guaranteed not applied, so losing its record loses no change. The audit file starts a new file past 64 MiB and keeps the last 8: the hash chain continues across files, and the oldest records are removed. A request that is refused before it is read (a head that is malformed, too long or late, a connection turned away) has one too, but at most 20 are written each second and the next record says how many were left out. After 20 failures in a minute from one remote address, that address is refused with 429 for the next minute. A failure is a request that is not authenticated or whose time is outside the window, and also a head that the server cannot read (malformed, too long or late), which costs its sender nothing. A refusal for lack of a grant is not a failure, nor is the 429 itself.

## 5. Status and metrics

`GET /v1/status` and `GET /v1/metrics`, on every node and in every regime, so that an operator can find out why a node answers SERVFAIL. When the node has administrator keys, both need a request signed by an identity with `read` on some zone (section 4.5). Status reports the role, the regime, the applied index, the version of every zone and, per zone, one of four **zone states** with the reason and since when: **Current**, **Stale**, **Unreachable**, **Divergent**. Metrics report the role, the term and the indexes, the lag of each follower (on the leader), the state of each zone, queries by RCODE and the share answered with authority, operations by outcome, recovery time and queue use. The propagation delay, from Accepted to visible on each node, is not a metric of one node, which cannot see the others: it is computed from the event files of the nodes (`python -m p18.adapters.observability`), where every record carries the operation ID. Logs are structured and carry the operation ID, so one change can be followed across nodes.

## 6. Guarantees

Each guarantee is stated so that a test can fail it. The last column gives the invariant or scenario that checks it (test plan sections 5 to 7).

| # | Guarantee | Checked by |
|---|-----------|------------|
| C1 | **Accepted is durable.** A change reported Accepted is not lost when any minority of the nodes fails or restarts | INV-1; SC-02, SC-07 |
| C2 | **One order.** Every node applies the same operations in the same order, and after a partition heals the zone hashes are equal | INV-3; SC-05 |
| C3 | **Atomic versions.** No answer shows part of a change. A batch is seen whole or not at all | INV-4 |
| C4 | **One effect per ID.** Whatever the retries and the leader changes, an operation ID has one effect | INV-2; SC-03, SC-03b |
| C5 | **Defined concurrency.** Two administrators at once get a defined order, and the second may be Rejected with a reason | SC-04 |
| C6 | **Visible within a bound.** With no failures, an accepted change is visible on every Fresh node within about 2 × H plus a network round trip. It may never be visible on a node that is down | EXP-1 |
| C7 | **Honest answers.** Every response matches the table of section 3.1 for the regime the node reports at that moment | INV-5 |
| C8 | **Bounded staleness.** A Fresh node answers with a serial at least as new as the newest committed more than 500 ms earlier. A Stale node answers with one at least as new as the newest committed more than W + 500 ms earlier. Beyond W a node does not answer from its data. The 500 ms hold while the one-way delay of a heartbeat stays below about 480 ms (section 7.1) | INV-6; EXP-5; SC-05 |
| C9 | **One leader per term.** At most one leader in a term, and it holds every entry committed before | INV-7 |
| C10 | **Recovery before authority.** A node that restarts or returns does not answer as Fresh until it holds a valid lease and has applied everything up to the commit index a leader announced. After a restart its serial may go back by no more than the lag of its commit hint (about τ), and never further | INV-8; SC-01, SC-08; EXP-3 |
| C11 | **Detected damage.** A damaged log, snapshot or hard state is detected on start. The node repairs a torn tail, and otherwise does not start rather than answer from untrusted files. It also does not start when its log ends before the commit hint, or when a snapshot it had cannot be rebuilt: acknowledged entries are missing | SC-09; `tests/test_store.py` |
| C12 | **Overload is explicit.** When a queue is full the node answers REFUSED or 429 at once. Nothing grows without bound | EXP-7; requirement R3.12 |
| C13 | **Writes need a majority.** Without a majority no operation is Accepted: it is Refused or Unknown. Queries continue by C7 and C8 | SC-05 |

### 6.1 The parameters the guarantees rest on

All durations are on each node's own monotonic clock and are never compared between nodes. They are group parameters, equal on every node.

| Symbol | Meaning | Value |
|--------|---------|-------|
| H | Heartbeat interval of the leader | 100 ms |
| E | Election timeout, drawn at random | 1000 to 2000 ms |
| L | Freshness lease | 300 ms |
| S | Time without a majority after which a leader is not current and stops granting leases | 300 ms |
| Q | Time without a majority after which a leader gives up the role | 800 ms |
| μ | Margin for message delay and clock drift | 200 ms |
| W | Stale window | 30 s by default (`--raft stale_window_ms=` on the node); the tests and the experiments set it lower (5 s in the SC-05 scenarios and in EXP-1, EXP-3 and EXP-4), and no launcher sets a larger one: a deployment sets it in the Raft configuration of its nodes |
| τ | Longest interval between records of the last time the node was current | 1 s |

They must satisfy S + L + μ < E_min, S ≤ Q < E_min, L ≥ 2 × H and W ≥ 3 × E_max (DS-02 section 3). The node refuses to start when S + L ≥ E_min, when Q < S or when Q ≥ E_min. The margin μ, L ≥ 2 × H and W ≥ 3 × E_max it only reports, as the event `config_advice`, and runs: the tests use values below them (the fast timers of the tests leave less than 200 ms of margin), and a deployment that does not meet them has weaker guarantees, the margin μ being the one that the safety of the leases leans on.

### 6.2 The regimes

| Regime | Condition | Answers |
|--------|-----------|---------|
| Starting | The node has no applied state (it is new, or its disk was lost) and has not been Fresh yet. A node that restarts with its files checks them before it opens its ports and starts Stale or Expired | SERVFAIL |
| Fresh | A valid lease from a ready leader, and everything up to the announced commit applied | From its data, AA 1 |
| Stale | Not Fresh, and last current less than W ago | From its last applied version, AA 1 |
| Expired | Last current more than W ago. A divergent zone is answered the same way in any regime | SERVFAIL for hosted zones, REFUSED for the rest |

## 7. What the contract does not promise

These are deliberate limits, so that a client or a test does not assume them.

- **Reads are not linearizable.** A node answers from its own copy. The bound is C8, not "always the latest".
- **No writes without a majority.** If a majority of the group is down or cut off, administration stops until it returns. Queries continue within C8.
- **A fixed group.** Nodes are not added or removed at run time. The group is the configuration. A node whose disk is lost is started again with the same name and joins: it does not vote until a leader has brought it up to date (DS-03 6.5).
- **No recursion, no DNSSEC, no delegation or glue, no wildcards, no zone transfers (AXFR, IXFR, NOTIFY) and no DNS UPDATE.** A zone transfer query is REFUSED. Zone data changes only through the administrative interface.
- **No protection against a node that lies.** Nodes may stop, restart, be slow, or lose, duplicate, delay and reorder messages, and the network may partition. A node that sends wrong messages on purpose, loss of the durable state of every node, a disk that reports a write it did not make, and clocks that run away beyond the bound are outside the model (ADR 0001 section 5.2).
- **One log for all zones.** A change to one zone waits in line behind the others. A change that spans zones is not an operation.
- **Names of the nodes, ports, and how they are started** are configuration, not part of the contract.

### 7.1 Known limits

Found by the audits of 2026-11-27 and 2026-11-29, and not removed. Each says what is not promised.

- **The bound of C8 depends on the delay of the network.** A follower counts its lease from the time it reads a heartbeat, not from the time the leader sent it. A heartbeat that arrives late therefore extends the lease further than the leader meant. With a one-way delay above about 480 ms (the lease and the margin of DS-02 section 3 add up to the 500 ms of C8) a Fresh node can answer with data older than C8 says. At the delays of one machine or one data centre this does not happen. The design that closes it is to measure the lease from the follower's own send time, echoed by the leader.
- **Elections at a long delay.** With a one-way delay of 20 to 60 ms in a group of three, a simulation shows split votes in 12 % of the elections and a wait of up to 6 s for a leader at the 99th percentile. The group is safe and recovers, later than with the delay of one machine.
- **Starting the whole group from nothing.** A group that was all down for longer than W answers SERVFAIL on every node until a leader is elected and every node has been Fresh once. It is by design (the Starting and Expired regimes), and it is worth knowing before a restart of everything.
- **A node that joins needs a majority up.** A node that lost its disk does not vote until a leader has brought it up to date, so it cannot help elect that leader. If the other nodes cannot form a majority without it, the group has no leader until one of them returns.
- **A zone read of tens of thousands of records still costs time.** The body of a zone is kept encoded and served from a cache, but the first read after a change builds it. It is built on a goroutine of the HTTP server and not in the loop, under a lock of that zone's cache (8 entries).

- **A freeze of the whole process.** A follower's lease runs from the time it reads a heartbeat. If the process is stopped (`SIGSTOP`, a frozen virtual machine) the heartbeats that piled up in the kernel are read after the resume and renew the lease on data that is old: the node can answer as Fresh with it for up to L. The model checks that arrival-time stamping handles a pause of the loop; a freeze of every thread is not covered. The design that closes it is to measure the lease from the follower's own send time, echoed by the leader.
- **The rate of writes is limited to 100 a second.** It is the price of the replay protection of 4.3: the group commit reached 587 writes a second with 16 clients (EXP-6), and at that rate the table of 100 000 IDs covered about 170 s, less than the 600 s during which a copy of a signed request is valid. The limit is the leader's own (`--node-option max_write_rate=` and `write_burst=`; a node refuses to start with values that the table cannot cover). A new leader starts with a full bucket, so a group whose leader changes more than about 39 times in 600 s can append a burst each time and pass the margin. The table could keep more IDs, or the leader could refuse a request signed before the oldest ID it still keeps; neither is built.
- **A divergent zone is not repaired on its own.** The node marks it and answers SERVFAIL for it (C7), and DS-02 T5 says it then asks for a snapshot. It does not yet: an operator restarts the node on a snapshot.
- **A node that stops stays stopped.** On damage or on an internal error the node stops, says why (status, metrics, events) and refuses writes. Starting it again is for the operator or the supervisor.
- **Hostile clients on the administrative interface.** One address cannot take the workers (32 connections waiting for a head, 5 s to send it), but many addresses together can fill the table (256). A slow body holds a worker for up to 10 s. Refusals before the handler are recorded at most 20 a second.
- **Large snapshots on a follower.** A follower decodes the snapshot it installs in its loop: with a very full table of operation IDs that takes seconds, during which it neither answers nor votes.
- **The inter-node channel authenticates each frame, not the connection.** The Go nodes talk over their own TCP transport with a MAC on every frame, computed with the cluster key (`--cluster-key-file`, required unless `--no-cluster-key` is given for a test). A frame is read before its MAC is checked, so a host that can reach port 7000 costs the node the reading of at most 1 MiB + 64 KiB per frame on at most 64 connections, each closed after 30 s idle; a frame with a wrong MAC is dropped before the core.

## 8. Where the implementation goes beyond the contract

In Phase 1 the nodes ran as Ray actors; in Phase 2 each node is the Go process `p18-node`. A few things in the code are not part of the contract, and a client must not depend on them. The Ray rows describe the Phase 1 prototype only.

| In the prototype | Why it is not the contract |
|------------------|----------------------------|
| `RayCluster.admin()` sends an operation to a node through Ray, unsigned | A test shortcut. The contract path is the signed HTTP endpoint (section 4.5) |
| `RayCluster.fault()`, `stats()`, `status()` and `kill()` | Tools for tests and experiments. The contract equivalent of status is section 5 |
| Actor names such as `p18-n0` and the Ray namespace | How the prototype finds its nodes. Discovery is not specified by the contract |
| The inter-node frames and their transport | An internal protocol, version `1`, specified in [architecture](architecture.md) section 4 and free to change |
| `p18-node --faults --control HOST:PORT --control-token-file F`: a control channel with status, faults, observation, counters and stop | Test only, never in a deployment. The contract equivalent of status is section 5 |
| `p18-node --no-cluster-key` | Test only: frames between nodes are not authenticated |

## 9. Change control

This document is **frozen** when the Phase 1 exit gate is answered. After that, a change to a promise in sections 3 to 7 needs a written reason, a change of this file in the same pull request, and an entry in the log below. Clarifications that add no promise do not need one. Phase 2 may change everything in section 8 and nothing above it.

| Date | Change | Reason |
|------|--------|--------|
| 2026-11-27 | First version, gathered from RQ-01, DS-02, DS-03 and ADR 0001 | Phase 1 artifact 3 |
| 2026-11-27 | Retention of operation IDs by log order and no clock (4.3); 16 384 octets of rdata per set (4.1); C11 stops on lost acknowledged entries; section 7.1 | Audit of 2026-11-27: the findings that changed what is promised |
| 2026-11-29 | C8 is conditional on the delay of heartbeats; S and Q (6.1); a node that lost its disk joins and does not vote (section 7); `no_leader` with `Retry-After` while no leader is known; read records of the audit file are flushed within a second; TCP DNS limited to 16 connections and 4 for one address; more known limits in 7.1 | Second audit of 2026-11-29: the findings that changed what is promised |
| 2026-11-30 | `GET /v1/ops/{id}`, `GET /v1/zones/{zone}`: a node that cannot answer in time says 503 with `Retry-After`, not 404 (4.4) | Review of 2026-11-30: a client with an Unknown result could read a 404 as "never accepted" and send the change again under another ID |
| 2026-11-30 | The leader appends at most 100 operations a second (429 `rate_limited` beyond it), and 4.3 says why an ID is not forgotten while a copy of its request is valid; 7.1 lists the limit | Review of 2026-11-30: with 587 writes a second the table covered 170 s, less than the signature window, and the contract said 770 s |
| 2026-11-30 | `if_version` is on every operation except `create_zone` (4.1); the metrics do not report the propagation delay, which is computed from the event files (5); the block after 20 failures counts the heads that cannot be read as well as the failed authentications (4.5); W is 30 s by default and no launcher sets another (6.1) | Review of 2026-11-30: four places where the contract said what the code does not do |
| 2026-11-30 | Section 1: where this document and the design documents differ, this one holds. 4.1 separates what is Refused when the request is parsed (400) from what is Rejected when it is applied (409). 6.1 says which parameter constraints the node enforces and which it only reports. 7.1: the TCP transport is in `main` | Review of 2026-11-30 of the delivered Phase 1: the document said things that the code does not do |
| 2026-11-30 | The node refuses to start when Q < S or Q >= E_min, and 6.1 says which of the constraints it enforces and which it only reports | Review of 2026-11-30: the contract said "must" for all of them and the node only checked S + L < E_min |
| 2026-12-31 | Group of 3, 5, 7 or 9 nodes (1). TCP DNS limited to 150 connections and 16 for one address or IPv6 /64, with 10 s idle (3). The record of a refusal reaches the disk within a second instead of before the answer, and the audit file keeps 8 files of 64 MiB (4.5). Clarifications: TCP answers up to 65 535 octets, extended error 0 on a CNAME loop, REFUSED on zone transfers (3, 7); HTTP errors outside 4.2; status and metrics signed when there are keys (5); parameters named as Go flags (6.1, 7.1); 7.1 describes the Go transport instead of Ray's and drops the Python limits; section 8 lists the Go test tools; 6.2 says that Starting is a node with no applied state and that a divergent zone is a per-zone answer, not a regime | Phase 2: the contract is checked against the Go node (`native/`), which serves it now. The group can grow to 9 because Raft needs no change for it and 9 nodes tolerate four failures. The old TCP limits protected the threads of the Python prototype; a goroutine per connection costs far less, and the limits were raised on 2026-12-30 in Go and in Python. A refusal changed nothing, so its record need not wait for the disk before the answer. The audit file was bounded so that it cannot grow without limit (C12) |
