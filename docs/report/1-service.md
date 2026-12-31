# 1. Service and guarantees

The course asks this section to *identify the clients, the operations they need, and the observable results the system promises*. The full,
frozen statement is the [behavioral contract](../architecture/behavioral-contract.md). This section is its short version. It holds for the
Go service of 2027-01-01 exactly as it held for the Ray prototype: removing Ray changed how the service runs, not what a client can rely on.


> **How we got here.** Three promises below were not first choices. Answering from each node's own copy, as Fresh, then Stale for W, then
> not at all, replaced "answer only while current", which would have silenced DNS at every change of leader (episode [2](0-story.md#2-reads-cannot-wait-for-the-leader-three-regimes) of
> [section 0](0-story.md)). The *unknown* outcome and the operation ID were forced by Ray, which reported a failed call whether or not the
> write had happened, and ran writes twice when it retried ([5](0-story.md#5-a-call-in-flight-when-the-actor-dies-the-outcome-is-unknown)). The ceiling of 100 writes a second exists because a faster group
> could forget an ID before a signed copy of the request expired ([12](0-story.md#12-going-faster-broke-a-security-guarantee)).

## 1.1 The service in one paragraph

An authoritative DNS service for a set of zones, run by a fixed group of 3, 5, 7 or 9 independent nodes (5 by default, so that any two may fail
at once). Every node answers DNS queries for every zone from its own copy. An administrator changes zone data through one signed interface. A
change is **accepted** once a majority of the nodes holds it on disk, and it becomes **visible** on each node when that node applies it. A node
always says, by what it answers and through its status, whether it can vouch that its data is current.

## 1.2 Clients and operations

| Client | Operation | Interface |
|--------|-----------|-----------|
| A resolver or stub (any DNS client, for example `dig`) | Ask for a record set of type A, AAAA, CNAME, MX, NS, TXT or SOA, or ANY | DNS over UDP and TCP, on every node (port 5353 in the container) |
| An administrator | Create or delete a zone; put or delete a record set; apply a batch of up to 100 changes to one zone, all or none | HTTP/1.0 and JSON, every request signed with HMAC-SHA256, sent to the leader (port 8800) |
| An administrator | Read the outcome of an operation by its ID; list the zones; read one zone and its version | The same interface, on any node |
| An operator | Read the role, regime, indexes and the state of each zone of a node; read its metrics | The same interface, on any node, in every regime |

Every write carries an **operation ID** chosen by the client (1 to 64 characters; a UUID is the recommendation), and may carry `if_version`, a
condition on the version of its zone. The version of a zone is the index in the replicated log of the last change to it, and the SOA serial is
derived from it, so it is the same on every node.

## 1.3 What a client observes

**Every write ends in exactly one of four outcomes.** They are what lets a client retry safely.

| Outcome | Meaning | HTTP | What the client may conclude |
|---------|---------|------|------------------------------|
| **Accepted** | Committed on a majority and applied: the zone changed (`applied`) or already had that content (`no_change`). Returned with the zone version | 200 | The change survives the failure of any minority |
| **Rejected** | Committed, and a validity rule failed on every node alike (a CNAME with other data, `if_version` that does not match, the zone missing, and so on) | 409 | Nothing changed; sending it again gives the same answer |
| **Refused** | Never appended: malformed, too large, not signed, not authorized, ID reused for other content, not the leader (with the leader's name), no leader, too many requests | 400, 401, 403, 409, 413, 421, 429, 503 | Guaranteed not applied; the client may retry, on another node if told to |
| **Unknown** | No answer in time | 504 or none | It may or may not have been applied: the client reads `GET /v1/ops/{id}` or sends it again **with the same ID**, which is applied at most once |

**Every DNS answer depends on the regime of the node,** which the client sees on the wire.

| Regime of the node | Condition | Answer for a hosted zone |
|--------------------|-----------|--------------------------|
| Starting | Loading and checking its disk | SERVFAIL (extended error 14) |
| Fresh | Holds a valid lease from a ready leader, and has applied everything that leader announced | From its data, AA set |
| Stale | Not fresh, but fresh less than W ago (30 s) | From the last version it applied, AA set |
| Expired | Not fresh for longer than W, or the zone failed the hash check | SERVFAIL (extended error 24) |

A name outside every hosted zone is REFUSED; a name that does not exist is NXDOMAIN with the SOA; a node that cannot take more answers REFUSED at
once instead of queueing.

## 1.4 The guarantees

Each one is written so that a test can fail it. The contract (section 6) names the invariant or scenario that checks each.

| # | Guarantee |
|---|-----------|
| C1 | **Accepted is durable.** An accepted change is not lost when any minority of the nodes fails or restarts |
| C2 | **One order.** Every node applies the same operations in the same order; after a partition heals, the zone hashes are equal |
| C3 | **Atomic versions.** No answer shows part of a change; a batch is seen whole or not at all |
| C4 | **One effect per ID.** Whatever the retries and the changes of leader, an operation ID has one effect |
| C5 | **Defined concurrency.** Two administrators at once get an order, and the second may be Rejected with a reason |
| C6 | **Visible within a bound.** With no failures, an accepted change is visible on every fresh node within about two heartbeats plus a round trip |
| C7 | **Honest answers.** Every DNS answer matches the table above for the regime the node reports at that moment |
| C8 | **Bounded staleness.** A fresh node answers with a serial at least as new as the newest committed more than 500 ms earlier; a stale one, more than W + 500 ms earlier; beyond W a node does not answer from its data |
| C9 | **One leader per term,** holding every entry committed before |
| C10 | **Recovery before authority.** A node that restarts is not fresh until it holds a lease and has applied up to the commit a leader announced |
| C11 | **Detected damage.** A damaged log, snapshot or hard state is found at start: a torn tail is repaired, anything else stops the node instead of answering from untrusted files |
| C12 | **Overload is explicit.** A full queue answers REFUSED or 429 at once; nothing grows without bound |
| C13 | **Writes need a majority.** Without one, no write is accepted; queries go on by C7 and C8 |

They rest on a few timers, equal on every node and measured on each node's own monotonic clock: a heartbeat every H = 100 ms, an election
timeout drawn from 1 to 2 s, a lease L = 300 ms, a leader that stops granting leases after S = 300 ms and gives up the role after Q = 800 ms
without a majority, and the stale window W = 30 s. The node refuses to start with timers that would break the safety of the leases
(S + L < E_min, S ≤ Q < E_min).

## 1.5 Two failures at once

The rule of the course for both oral defenses is that *the system must maintain client-side functionality and recover when any two components
fail simultaneously*. With the default group of five nodes:

- **Any two nodes down:** three remain, a majority. They elect a leader if the leader was one of the two, writes go on (C13), and every node
  left answers fresh. Each of the two, when it comes back, recovers from its own files and catches up before it answers as fresh (C10).
- **Two processes of one node, or a process and a node:** a node is one operating-system process in one container, so these are the same cases
  as above. Section 5 of this report covers every pair of components, including the processes outside the group (the client, the harness).

This is checked on the Go service with real containers: `tests/test_deploy.py`, `GoDockerDeploymentTest`, kills the leader and a second node at
once and the other three elect a new leader and go on answering DNS (CI, the step "Five Go containers take writes and survive two failures at once").

## 1.6 What is not promised

So that nobody, including a test, assumes it: reads are not linearizable (C8 is the bound); no writes without a majority; the group is fixed (a
node is not added at run time, and one that lost its disk rejoins under the same name without voting until it is brought up to date); no
recursion, DNSSEC, delegation, wildcards, zone transfers or DNS UPDATE; no protection against a node that lies or a disk that confirms a write it
did not make. The known limits are listed in the contract, section 7.1.
