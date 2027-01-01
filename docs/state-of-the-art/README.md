# State of the art: synthesis

| Field | Value |
|-------|-------|
| Status | **Accepted**, kept as written on 2026-11-15. Reviewed and approved by the other member in #20 |
| Issue | SA-06 |
| Depends on | SA-02, SA-03, SA-04, SA-05 |
| Date | 2026-11-15 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Ronald Alfonso Pérez (#20) |

This document turns the four surveys into inputs for the design: a systems by criteria matrix, the patterns that repeat, and one list each of what to adopt, what to discard and what stays open. It adds no new research. It only compares and consolidates what the surveys found.

## 1. How it was built

- **Inputs.** Four surveys written with the [survey template](_template.md):

| Tag | Survey | Issue |
|-----|--------|-------|
| D1 | [DNS standards](dns-standards.md) | SA-02 |
| D2 | [Authoritative servers: BIND and CoreDNS](servers.md) | SA-03 |
| D3 | [Managed DNS services and replicated stores](managed-and-stores.md) | SA-04 |
| D4 | [Consensus, eventual replication and failure detection](replication-and-failures.md) | SA-05 |

- **Tags.** `[D3 E2]` is entry 2 of document 3. `[D1]` is the whole of document 1. Every statement here traces to an entry, and each entry cites its own primary sources. A claim that is not in an entry is marked `[inferred]`.
- **The P18 criteria.** The comparison uses the eight fixed criteria C1 to C8 of the template. The requirements R1 to R10 are those of the [requirements document](../requirements/requirements-and-scope.md).
- **Limits.** This synthesis inherits the limits of the surveys. CoreDNS, Cloudflare and Route 53 were not run, BIND was tested on one machine with shortened timers, and several cells say `not covered` because the sources read did not say. A blank in the matrix is a gap in the sources and not a statement about the system.

## 2. Systems compared

| System | Kind | Entry | How it was studied |
|--------|------|-------|--------------------|
| DNS standards model | Protocol | D1 | RFCs |
| BIND 9.18.50 | Authoritative server | D2 E1 | Manual and a reproducible experiment |
| CoreDNS | Authoritative server | D2 E2 | Documentation |
| Cloudflare Authoritative DNS | Managed service | D3 E1 | Public documentation and one blog post |
| Amazon Route 53 | Managed service | D3 E2 | Public documentation |
| etcd | Replicated store | D3 E3 | Documentation |
| Consul | Replicated store | D3 E4 | Documentation |
| ZooKeeper | Replicated store | D3 E5 | Documentation |
| Raft | Consensus algorithm | D4 E1 | Paper and dissertation |
| Multi-Paxos | Consensus algorithm | D4 E2 | Paper |
| Viewstamped Replication | Consensus algorithm | D4 E3 | Paper |
| Multi-master with LWW and CRDTs | Replication approach | D4 E4 | Papers |
| Anti-entropy with Merkle trees | Mechanism | D4 E5 | Papers |
| Failure detection | Mechanisms | D4 E6 | Papers |

## 3. Comparison matrix

Cells are short forms of the criteria summaries in each entry. `n/c` means the sources read do not cover it. `n/a` means it does not apply.

### 3.1 DNS systems

| System | C1 Who accepts writes | C2 Accepted vs. visible | C3 Consistency | C4 Failure and partition | C5 Recovery | C6 Idempotency | C7 Admin security | C8 Observability |
|--------|----------------------|-------------------------|----------------|--------------------------|-------------|----------------|-------------------|------------------|
| DNS standards [D1] | One primary per zone | No "accepted" defined; effective on load, on a secondary after its atomic load | Eventual, bounded by EXPIRE | Secondaries serve until EXPIRE; no failover | Poll SOA, IXFR or AXFR, atomic load | Refresh with equal serial changes nothing; admin out of scope | AXFR restrictable, TSIG recommended; NOTIFY forgeable | None defined; serial readable |
| BIND [D2 E1] | Primary only | Accepted at the primary; secondaries 0.0 to 0.6 s idle, about 5 s after another change, 17 to 24 s without NOTIFY | Eventual; stale answers with AA, also NXDOMAIN, until EXPIRE | AA until EXPIRE, then SERVFAIL without AA; no failover | Transfer; expiry survives a restart | Identical update is a no-op; concurrent updates get consecutive serials | Access lists; the rest unread | `zonestatus`; logs |
| CoreDNS [D2 E2] | Zone file or external primary | Not defined; serial change reloads | n/c | n/c | AXFR on start; zone not persisted | n/a | Transfer ACL; TSIG unread | Health, readiness, metrics |
| Cloudflare [D3 E1] | One elected data center | "Within seconds"; not defined for DNS | Ordered log, local reads | Not published; sequence gaps detect lost updates | Log replay, week of history, snapshots | Not published for admin; stream protected by sequence and hash | Not published for admin; TSIG on zone transfers | Replication lag heartbeat |
| Route 53 [D3 E2] | Control plane of one region | Explicit: PENDING until all servers, then INSYNC, about 60 s | Not published for queries | Data plane survives a control plane outage; stranded changes | Not published | Transactional batches, UPSERT, change IDs | n/c | Change status; failover notice |

### 3.2 Replicated stores and consensus algorithms

| System | C1 Who accepts writes | C2 Accepted vs. visible | C3 Consistency | C4 Failure and partition | C5 Recovery | C6 Idempotency | C7 Admin security | C8 Observability |
|--------|----------------------|-------------------------|----------------|--------------------------|-------------|----------------|-------------------|------------------|
| etcd [D3 E3] | Raft leader | Completed when committed through consensus | Linearizable by default; serializable reads may be stale | Majority side works; minority leader steps down | Minority recovers after the partition | Outcome unknown on timeout | n/c | Revisions; watch events |
| Consul [D3 E4] | Raft leader | Committed on a quorum and applied; followers lag | Three read modes; DNS reads stale by default | No quorum: writes stop, stale reads continue | n/c | n/c | n/c | Counter of DNS answers more than 5 s stale |
| ZooKeeper [D3 E5] | Leader | Applied by agreement; reads can lag | Sequential, single system image, timeliness bound | Majority works; a cut-off client detects an outage within the bound | Followers sync | Outcome unknown on timeout | ACL per znode | n/c |
| Raft [D4 E1] | Leader | In the leader's log, committed on a majority, visible after the commit index reaches followers | Linearizable through the log or readIndex; stale reads without precautions | Safe; available with a majority | Log catch-up, snapshots | Client serial and a record in the state machine | n/c; non-Byzantine | n/c |
| Multi-Paxos [D4 E2] | Leader as distinguished proposer | Chosen on a majority; learning can lag | Same command sequence; reads not covered | Safe with several leaders; progress needs one | Gap filling with no-ops | n/c | n/a | n/c |
| VR [D4 E3] | Primary of the view | Committed after f PrepareOK | Primary reads with leases; backup reads stale but causal | Crash failures, asynchronous network | Recovery protocol, checkpoints | Client table | Not handled | n/c |

### 3.3 Approaches and mechanisms

| System | C1 | C2 | C3 | C4 | C5 | C6 | C7 | C8 |
|--------|----|----|----|----|----|----|----|----|
| Multi-master with LWW and CRDTs [D4 E4] | Any replica | Local at once; propagation with no stated bound | Eventual convergence | Writable on both sides of a partition | Anti-entropy, hinted handoff | State merges are idempotent | n/c | n/c |
| Anti-entropy with Merkle trees [D4 E5] | n/a | n/a | Moves replicas toward equality | n/a | Fetches only what differs | n/a | n/a | Root hash as a fingerprint |
| Failure detection [D4 E6] | n/a | n/a | Weakly consistent membership in SWIM | Never perfect: false positives against detection time | n/a | n/a | n/c | φ value, membership list |

## 4. What the comparison shows

1. **Ordering and serving are separate paths in every system.** Writes go through one ordering point: an elected data center [D3 E1], a regional control plane [D3 E2], a Raft leader [D3 E3; D3 E4] or the primary of a zone [D2 E1]. Reads come from local copies. Bearing on R4, R5, R6.
2. **For DNS-like reads, the choice is local and possibly stale.** Cloudflare reads from a local database [D3 E1], Route 53's data plane keeps answering [D3 E2], Consul answers DNS from any server by default [D3 E4], ZooKeeper reads locally [D3 E5], etcd offers serializable reads [D3 E3] and BIND secondaries answer from their copy [D2 E1]. Bearing on R3, R6.
3. **Staleness runs from none to a stated bound.** The DNS standards bound it by EXPIRE [D1]. BIND does so too [D2 E1]. ZooKeeper states tens of seconds or an outage signal [D3 E5]. etcd states no bound [D3 E3]. Consul's default is about ten years [D3 E4]. No system gives P18 a definition to copy, so P18 must define its own (R6.2).
4. **"Accepted" and "visible" are explicit in few systems.** Route 53 publishes PENDING and INSYNC [D3 E2]. Raft, etcd and Consul define committed [D4 E1; D3 E3; D3 E4]. The DNS standards leave it open [D1]. Bearing on R5.
5. **A stale node can be authoritatively wrong, including with negative answers.** A cut-off BIND secondary answered NXDOMAIN with AA for a name that existed on the primary [D2 E1]. A resolver may also keep an answer for its TTL, so the time to see a change is the node bound plus the TTL [D3 §3]. Bearing on R6, R7.
6. **After the bound, the observed behavior is to stop answering authoritatively.** BIND answers SERVFAIL without AA and documents it [D2 E1], and the DNS standards ask the server to behave as if it did not hold the zone [D1]. Bearing on R6.1.
7. **A restart must not extend the staleness bound.** BIND kept the expiry time across a restart [D2 E1]. Bearing on R8.1.
8. **Idempotency comes in three kinds.** Operations that are repeatable by nature (a BIND identical update, a Route 53 UPSERT) [D2 E1; D3 E2], explicit client identifiers with a deduplication record (Raft) [D4 E1], and a plain admission that the outcome is unknown after a timeout (etcd, ZooKeeper) [D3 E3; D3 E5]. None of the DNS services or stores documents a client-supplied operation identifier in the pages read [D3 E1; D3 E2; D3 E3; D3 E4; D3 E5]. Bearing on R9.
9. **A replication stream needs integrity checks.** Cloudflare's current system uses sequence numbers and a hash, and its old best-effort protocol silently lost entries and replayed old ones [D3 E1]. Raft's log has a consistency check at each step [D4 E1]. Bearing on R8.2.
10. **Catching up combines a snapshot, a log and a bounded history.** Cloudflare keeps a week on some nodes [D3 E1]. BIND falls back from IXFR to AXFR [D2 E1]. Raft sends a snapshot when the log no longer has the entries [D4 E1]. Bearing on R8.2 and R8.4.
11. **Losing the ordering node is handled by election only in the stores and algorithms.** DNS standards, BIND and CoreDNS have no election [D1; D2 E1; D2 E2]. etcd, Consul, ZooKeeper, Raft and VR do, based on timeouts, and writes wait about one election timeout [D3 E3; D3 E4; D3 E5; D4 E1; D4 E3; D4 E6]. Bearing on R5.2.
12. **The minority side must not look fresh.** etcd's leader on the minority side of a partition steps down [D3 E3]. This closes the question SA-05 left open [D4 §5]. Bearing on R6, R7.
13. **Observability is built from a lag heartbeat, a status view, a readiness signal and a counter of stale answers.** Cloudflare, BIND, CoreDNS and Consul each provide one of them [D3 E1; D2 E1; D2 E2; D3 E4]. Bearing on R7, R10.
14. **Operators can override the zone's own timers.** BIND clamps refresh and retry to minimums of 300 s and 500 s by default, which made a secondary use about 261 s and 794 s instead of 30 s and 60 s [D2 E1]. Whether a P18 node may do this is open.
15. **Security is the thinnest column.** Administrative security (C7) is not covered for most systems, and the DNS standards leave administration out [D1; D3 E1; D3 E2]. P18 designs it itself (R4).

## 5. Consolidated lists

Each item says what it concerns and where it comes from.

### 5.1 Adopt

| ID | Item | Criteria and requirements | From |
|----|------|---------------------------|------|
| A1 | A replicated log with a deterministic state machine and one ordering node (leader). Static group of 3 to 5 nodes in the first version | C1, C2, C3; R5 | D4 E1, E2; D3 E3 to E5 |
| A2 | Persist the term, the vote and the log before replying, and persist the time of the last confirmation | C4, C5; R8.1 | D4 E1; D2 E1 |
| A3 | A term (epoch) in every message, randomized election timeouts, and the leader's heartbeat as the failure detector | C4 | D4 E1, E6 |
| A4 | Local reads on every node that never need consensus, with an explicit freshness rule | C3; R3, R6 | D3 §3; D4 E1; D2 E1 |
| A5 | A staleness bound counted from the last confirmation that survives a restart. After the bound, answer SERVFAIL without AA | C3, C4; R6.1, R6.2, R8.1 | D2 E1; D3 E5; D1 |
| A6 | The ordering node steps down when it loses contact with a majority, and a follower is fresh only through a leader that has a majority | C4; R6, R7 | D3 E3 |
| A7 | Operation IDs with a deduplication record. An identical repeated operation succeeds with no effect. Concurrent operations get a defined order and consecutive versions | C6; R9 | D4 E1; D2 E1; D3 E2 |
| A8 | Give the administrator a change ID and a status of the change, like PENDING and INSYNC. A status per node is our extension | C2, C8; R5.1, R10 | D3 E2 |
| A9 | Switch to a complete zone version atomically by building a copy and swapping it. Apply changes in transactional batches. An invalid change leaves the last good zone in service | C2; R1.5, R5.3 | D1; D2 E1, E2; D3 E2 |
| A10 | A sequence-numbered log with gap detection and an incremental hash. Catch up from a snapshot and the log, keep a bounded history, and fall back to a full copy | C5, C6; R8.2, R8.4 | D3 E1; D4 E1; D2 E1 |
| A11 | The leader adds the nondeterministic inputs (the new serial, timestamps) to the operation before appending it | C2, C6; R9 | D4 §5 |
| A12 | Propagation notices as hints and polling as the fallback | C2, C4 | D2 E1; D1 |
| A13 | Observability: the ordering node writes a heartbeat so each replica computes its lag, a status view with serial, next refresh and expiry, a readiness signal that lists what is not ready, metrics by zone and response code, a counter of answers beyond a staleness threshold, and the zone version as a logical clock | C8; R7.1, R10 | D3 E1, E3, E4; D2 E1, E2 |
| A14 | Keep the path that accepts changes apart from the path that answers queries, so queries continue when administration is down | C4; R4, R6 | D3 E2 |
| A15 | One change at a time per zone, with a clear error when another is in progress | C1, C6 | D3 E2 [inferred] |
| A16 | Test with a deterministic simulated cluster and fault injection (drops, delays, partitions, restarts, `kill -9`) | TS-01 | D4 §4; D2 E1 |

### 5.2 Discard

| ID | Item | Why | From |
|----|------|-----|------|
| X1 | A single primary with no replacement | The loss of the node that accepts writes must be survivable (R5.2) | D1; D2 E1 |
| X2 | Multi-master with LWW or CRDTs as the main model | It cannot protect invariants such as CNAME exclusivity without coordination, and LWW depends on clocks | D4 E4 |
| X3 | Best-effort replication based only on timestamps | Cloudflare replaced it after it lost entries silently and replayed old ones | D3 E1 |
| X4 | A control plane in one region with an asynchronous copy | It produces stranded changes. R5.2 asks that an accepted change survives a minority failure | D3 E2 |
| X5 | An effectively unbounded staleness default | It conflicts with R6.2 | D3 E4 |
| X6 | Serving a stale negative answer with no indication of staleness | The node must at least expose its staleness (R7.1, R10.1) | D2 E1 |
| X7 | Notification throttling that delays visibility | `notify-delay` made a change that followed another wait about 5 s | D2 E1 |
| X8 | A secondary that does not persist its zone, and AXFR-only transfers | The CoreDNS documentation calls the first a violation of the RFC | D2 E2 |
| X9 | Applying changes in place to a live zone | A copy and swap keeps queries off partial versions | D2 E1 |
| X10 | Raw multi-Paxos as the implementation base, VR's recovery without disk, dynamic membership and joint consensus in the first version, SWIM and the φ detector at first, and lease-based reads as the default | Gaps in the published description, failure independence, effort, group size, and clock assumptions | D4 §5 |

### 5.3 Open questions

| ID | Question | Where it is decided |
|----|----------|---------------------|
| Q1 | What does a node answer when it is outside its staleness bound: SERVFAIL, REFUSED or stale data? BIND and the standards point to SERVFAIL without AA | DS-02 |
| Q2 | How does a follower stay bounded-stale when it can reach only a deposed leader? A6 is the candidate rule | DS-01, DS-02 |
| Q3 | How much change history to keep for incremental catch-up | DS-03 |
| Q4 | What stores the time of the last confirmation, and with which clock? Local time is not proof of global order (Conference 3) | DS-02, DS-03 |
| Q5 | May a node override the timers of the zone, as BIND allows? | DS-02 |
| Q6 | Is a minimal Raft affordable in the time available? A time-boxed spike measures it, and the plan B is a fixed primary with manual failover | DS-01 |
| Q7 | What behavior CoreDNS has under a long partition is not documented | SA-03 follow-up |
| Q8 | How will administrative security work (authentication, authorization, replay protection, audit)? The surveys give little to copy | DS-03 |
| Q9 | What scale target applies? The catalog gives none | RQ-01, team |
| Q10 | What protocol does the administrative interface use? | DS-03 |
| Q11 | The internals of Cloudflare and Route 53 beyond public documents are unknown | Not resolvable from public sources |

## 6. Inputs for the next issues

These are candidates for the design issues to confirm or reject. They are not decisions.

| Issue | Candidate input |
|-------|-----------------|
| DS-01 | Adopt A1 to A3 and A6: a leader-based replicated log of the Raft family on a static group of 3 to 5 nodes, justified by the failure of the alternatives (X1, X2) and by the effort estimate of SA-05. Plan B: a fixed primary with manual failover. Time-box a spike first (Q6) |
| DS-02 | Candidate definitions, to be tested against the scenarios of RQ-01. **Accepted**: the change is durable on a majority of nodes and the administrator has its ID. **Visible on a node**: the node has applied it as part of a complete zone version and is within its staleness bound. **Ready to answer authoritatively**: the node has applied everything committed up to a point confirmed by the ordering node within the bound, and its state is on disk. Decide Q1, Q2, Q4 and Q5, and write the table of node status by query |
| DS-03 | A5 and A7 to A11: operation format with IDs, log and snapshot formats, persisted confirmation time, history to keep (Q3), authentication and audit (Q8) |
| AR-01 | A14 and A13: separate the accept path from the query path, and expose the status and readiness views |
| TS-01 | The BIND numbers as baselines for comparison: propagation 0.0 to 0.6 s idle and about 5 s after another change, expiry exactly at the SOA value, recovery about 2 s after healing. Scenarios of A16 |

## 7. Cross-review checklist

The issue requires a cross-review between the team members. This document was written by one person. The reviewer checks:

- [ ] Every cell of the matrix agrees with the criteria summary of its entry in D1 to D4.
- [ ] Every item in sections 4 and 5 traces to the entry it names.
- [ ] No adopt or discard item contradicts another, and no open question has already been answered in a survey.
- [ ] The candidate definitions in section 6 are understandable and testable.
- [ ] The open questions each have a place where they will be decided.
- [ ] The limits stated in section 1 are accurate: nothing here claims more than the surveys show.
