# Semantics

| Field | Value |
|-------|-------|
| Status | **Accepted** and built, in the Python and the Go node |
| Issue | DS-02 |
| Depends on | DS-01 ([ADR 0001](../adr/0001-replication-and-failure-model.md), accepted) |
| Date | 2026-11-15 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | The other member, on each pull request that changed it |

This document defines the words the rest of the design and the tests use: what an accepted change is, when it is visible, when a node is ready to answer with authority, what stale, divergent and unreachable mean, what a duplicate operation is, and what every node answers in every state. The definitions are written so that each one can be checked by a test. Each has an event trace in section 8.

## 1. Sources and conventions

- **Tags.** `[ADR]` is ADR 0001. `Rn` is a requirement of the [requirements document](../requirements/requirements-and-scope.md). `[D2 E1: measured X3]` is scenario X3 in entry 1 of the [servers survey](../state-of-the-art/servers.md), and the other `Dn En` tags follow the [synthesis](../state-of-the-art/README.md). `[S1 §4.25]` is section 4.25 of source 1 in the list at the end. `[inferred]` marks our own reasoning, and `[proposal]` marks a parameter value that is an initial proposal to be tuned by tests.
- **Dependence on the ADR.** The group, the leader, the log and the freshness lease come from the ADR, which is still proposed. Its validation spike met its criteria, so plan B is not needed. If plan B were adopted, these definitions would stay valid: it keeps the same log, the same leases and the same regimes, and only the election changes.
- **What is decided here.** The ADR left these open: the behavior in the stale and expired regimes (Q1), the lease timing constraint (Q2), the clock used for the last confirmation (Q4) and whether a node may override timers (Q5). This document proposes a decision for each. They are proposed in section 7.

## 2. Terms

| Term | Meaning |
|------|---------|
| Group | The fixed set of 3 to 5 nodes that replicate the zones [ADR 4.1] |
| Leader, term, log | As in the ADR. One log holds the administrative operations of all zones [ADR 4.2] |
| Operation | One administrative request, with an operation ID chosen by the administrator's client. A request may carry several record changes as one operation (a batch) |
| Entry | The log record of an operation, with its index and term |
| Committed | The entry is durable on a majority of the nodes in the leader's term [ADR 4.3]. A committed entry is never lost and every node will apply it |
| Applied | A node has executed the entry in log order and changed its zone state |
| Zone version | The log index of the last entry that changed the zone. It is the same on every node for the same zone state and increases with each effective change. DS-03 proposes this form and derives the SOA serial from it |
| Hosted zone | A zone the node knows from its applied state or its disk |

## 3. Time and parameters

All durations are measured on the node's own **monotonic clock** while the process runs. They are never compared between nodes and never used to order changes [ADR 4.5]. The values are initial proposals for the first delivery, where each node is a Ray actor. They must satisfy the constraints below and are to be tuned in TS-01.

| Symbol | Meaning | Initial value [proposal] |
|--------|---------|--------------------------|
| H | Heartbeat interval of the leader | 100 ms |
| E_min, E_max | Range of the randomized election timeout | 1000 ms to 2000 ms |
| L | Freshness lease of a node | 300 ms |
| S | Time without majority acknowledgement after which a leader stops counting as current and stops granting leases | 300 ms |
| Q | Time without majority acknowledgement after which a leader gives up the role | 800 ms (four fifths of E_min when not set) |
| μ | Margin for message delay and clock drift | 200 ms |
| W | Stale window: how long after it last proved current a node keeps answering from its data | 30 s by default (`raft.Config.stale_window_ms`); the tests and the experiments set it lower, and no launcher sets a larger one: a deployment sets it in the Raft configuration of its nodes |
| τ | Longest interval between persisting the time a node was last current | 1 s |

Constraints:

1. **S + L + μ < E_min.** A follower that can reach only a deposed leader stops answering as current before another leader can commit a newer change [ADR 4.5]. With the values above, 300 + 300 + 200 = 800 ms < 1000 ms.
2. **L ≥ 2 × H.** A lease must survive the loss of one heartbeat, or nodes would flap between states.
3. **W ≥ 3 × E_max.** A normal leader election must not by itself expire any node.
4. **Message delay below μ.** A follower counts its lease from the time it receives a heartbeat. A heartbeat delayed by more than μ could extend a lease past the safe point [ADR 4.5].
5. **S ≤ Q < E_min.** S is the time that matters for safety: after S the leader is not current, and its heartbeats say so, so no lease it granted outlives S + L (constraint 1). Q is about liveness only. Giving up the role costs an election and one to two seconds without a leader, and a pause of the leader's loop of a few hundred ms (a large zone read, a snapshot, the disk) is a reason to be not current for a moment and not a reason to lose the role. Q is therefore longer than S and shorter than E_min, so that the old leader has stopped claiming the role by the time the others may elect another. A configuration that breaks it does not start: the node refuses it, as it refuses one that breaks constraint 1.

The spike ran these values with drift up to 2% and delays up to 60 ms and found no stale answer from a fresh node. Breaking constraint 1 on purpose produced failures only when the sum clearly passed E_min, so the constraint is on the safe side and not tight. Keep the margin [measured: [spike results](../architecture/raft-spike-results.md)].

## 4. Definitions

### 4.1 Outcomes of an operation

The administrator gets exactly one of these answers to a request.

| Outcome | Meaning | Effect |
|---------|---------|--------|
| **Accepted** (version, index) | The entry is committed and applying it changed the zone, or left it as it was (see no-op below) | The change will not be lost |
| **Rejected** (reason) | The entry is committed and applying it failed a deterministic check, for example CNAME with other data (R1.5) | Nothing changed. Every node reaches the same decision |
| **Refused** (reason) | The request was not appended: not the leader (with the leader's identity when known), no leader, malformed, unauthorized, or the node is not ready | Guaranteed not applied. The administrator may retry anywhere |
| **Unknown** | The request was appended or sent and no answer came before the write timeout | May or may not have been applied. The administrator retries with the same operation ID and gets Accepted, Rejected or Refused |

**Accepted.** An operation is **accepted** at the moment its entry is committed and its deterministic outcome at apply time is that it changed the zone or required no change. The leader replies after it has applied the entry [ADR 4.3; D4 E1; D3 E2]. Accepted means the change survives the failure of any minority of nodes (R5.2).

**No-op.** An operation whose result equals the current zone is accepted and does not advance the zone version. BIND does the same for an identical update [D2 E1: measured X6].

**Rejected, not Refused.** A conflict found at apply time is a committed outcome, so the administrator sees Rejected and not Unknown. Two concurrent operations are ordered by the log and the second may be Rejected [ADR 4.2].

### 4.2 Duplicate operation

An operation is a **duplicate** when its operation ID equals that of an earlier request. The dedup record is part of the replicated state, so every leader sees it.

| Earlier request | New request | Answer |
|-----------------|-------------|--------|
| Committed | Same ID, same content | The recorded outcome, marked as duplicate. The log is not extended and the zone version does not change |
| Committed | Same ID, different content | Refused (ID reused) |
| Appended but not yet committed | Same ID | Unknown, retry later, or the outcome once committed |
| Not appended anywhere | Same ID | Treated as a new operation |

How long IDs are remembered is DS-03's: the last 100 000 operations, by log order and with no clock. That must cover the operations the group can apply while an ID is still in use, which is the replay window of a signed request and the longest an administrator's client keeps retrying [inferred: D4 E1].

### 4.3 Visible

A change with zone version V of zone Z is **visible on node N** when N has applied it as part of a complete zone version of at least V and the state of N allows it to answer for Z with authority (section 5.1: fresh or stale).

- A node that is expired for Z does not make the change visible, even if it has applied it.
- Visibility is per node. A change is visible **on the group** when it is visible on every node that is not down or cut off. It may never be visible on a node that is down.
- **Propagation bound P.** With no failures, a change accepted at time t is visible on every fresh node by t + P, where P is about 2 × H plus a network round trip [proposal]. TS-01 measures it. BIND needed 0.0 to 0.6 s when idle [D2 E1: measured X1].
- A node never shows part of a change. A zone version is installed as a whole (R5.3).
- **A new zone** is not known by a node that has not applied it. Queries for its names get REFUSED there (section 6). This is an expected, bounded inconsistency window.

### 4.4 Node regimes

The regime applies to the whole node, because there is one log. It is the ADR's three regimes plus the start-up phase. The node keeps a time `last_current`: the last moment it was fresh.

| Regime | Condition | Meaning |
|--------|-----------|---------|
| **Starting** | The process is loading and verifying its disk state | Not ready |
| **Fresh** | The node holds a valid lease, the leader that gave it was ready, and the node has applied every entry up to the commit index announced by that leader | The node proves it is current. Visibility is within P of acceptance |
| **Stale** | It is not fresh and the time since `last_current` is at most W | The node cannot prove it is current. It answers from the last version it has applied |
| **Expired** | The time since `last_current` is greater than W | The node must not answer from its data |

- **Lease.** A node holds a lease for L after it receives a valid message from the leader of the current term whose log check it accepts [ADR 4.5]. A leader holds its own lease while a majority has acknowledged it within S. When it cannot, it is not Fresh, and its heartbeats are marked *not ready*, so that the lease it granted before is the last one (constraint 1). If that lasts for Q it steps down.
- **Ready leader.** A new leader does not know the true commit index until the no-op entry of its term commits. Until then its heartbeats are marked *not ready*, a node that receives them is not fresh, and the leader itself is not fresh. The same mark is used when a leader that was ready no longer has a majority acknowledgement within S. Without this rule the spike found followers that were fresh while an entry from an earlier term had been committed [measured: [spike results](../architecture/raft-spike-results.md)].
- **Catching up.** A node with a valid lease but behind the announced commit index is not fresh: it is stale, with reason catching up, until it has applied the commit index.
- **`last_current`.** It is the end of the last lease during which the node was fresh. While the node is fresh it is persisted at least every τ and when the node stops being fresh [ADR 4.3].
- **Restart.** After a restart the node is Starting while it loads. Then its regime follows from the persisted `last_current`: the age is the current wall-clock time minus that value, never negative. If the age is at most W the node is Stale, otherwise Expired. It becomes Fresh only after it hears a leader and catches up. This is what BIND did: the expiry time survived a restart and a restart did not extend staleness [D2 E1: measured X7]. Because the persisted value is at most τ older than the truth, a restart can only overestimate the age, which errs on the side of not answering.
- **Wall clock.** The persisted value must use the wall clock, because the monotonic clock restarts with the process. A wall-clock step while the node is down is not assumed (N6 of the ADR). If the wall clock is unusable, for example earlier than the persisted time by more than a margin, the node treats itself as Expired [inferred].

### 4.5 Zone states, as reported

For each node and zone, the status view reports one of four states, a reason, and the time the state began (R7.1). These are the catalog's stale, divergent and unreachable zone states.

| Zone state | Condition | Reasons |
|------------|-----------|---------|
| **Current** | The node is Fresh and the zone is not divergent | None. The lag in entries and in time is reported |
| **Stale** | The node is Stale | No leader known; leader unreachable; leader without a majority; catching up; restarted |
| **Unreachable** | The node is Expired | Same reasons as Stale, for a time longer than W |
| **Divergent** | The content of the zone on the node differs from that of the group at the same version | Content mismatch |

**As built** (`core/zonestate.py`). A node that is Starting reports Stale with the reason "restarted": it has nothing it can vouch for yet. The reason is chosen in this order by what the node knows: it is the leader and has no majority ("leader without a majority"); it knows no leader ("no leader known"); it knows a commit it has not applied ("catching up"); it has not been Fresh since it started ("restarted"); else ("leader unreachable"). The state began when the lease ended (Stale), W after that (Unreachable), when the current run of being Fresh began (Current), or when the hash check failed (Divergent). The lag of a Current zone is `commit_index − last_applied` and the time the proof lasts is `lease_left_ms`.

**Divergent.** The leader sends, with its messages, the zone version and a hash of the zone content at a committed index. A node that computes a different hash for the same version marks the zone divergent. This is a safety net: the replication is designed so it does not happen, and the check finds bugs and damaged disks [D3 E1: incremental hash; D4 E5: root hash as a fingerprint]. A divergent zone is answered as expired (section 6). The node asks for a snapshot, installs it as a whole, and returns to Current if the hashes then agree. **Not built in Phase 1:** the node marks the zone and answers SERVFAIL for it, and an operator restarts the node on a snapshot (behavioral contract 7.1).

A log with entries the leader does not have is **not** divergent. That is the normal result of a leader change. Uncommitted entries are removed and never applied [D4 E1].

**Unreachable** means the node has been unable to prove it is current for more than W, and therefore cannot serve the zone. It is the state the node reaches when cut off from a majority for long.

### 4.6 Ready to answer authoritatively

- A node is **ready to answer with authority for zone Z** when its regime is Fresh or Stale, Z is loaded and Z is not divergent. It then sets AA on its answers for Z.
- A node is **ready with current data for Z** when it is Fresh and Z is not divergent.
- A node that is Starting or Expired, or whose zone is divergent, is **not ready** and answers as in section 6 (R8.3).
- A node that has restarted or been away is ready again with current data only after it has applied every entry up to the commit index announced by a leader of the current term while holding a lease. An absence longer than W makes it Expired until then.

## 5. Node state machine

### 5.1 Regime transitions

| From | To | Trigger |
|------|----|---------|
| (process start) | Starting | The node loads its disk state |
| Starting | Stale | Loading ends and the age since `last_current` is at most W |
| Starting | Expired | Loading ends and the age is greater than W, or the wall clock is unusable |
| Stale | Fresh | The node holds a valid lease and has applied the announced commit index |
| Expired | Fresh | Same as above. The node may first install a snapshot |
| Fresh | Stale | The lease ends, or the node falls behind the announced commit index |
| Stale | Expired | The time since `last_current` exceeds W |
| Any | Starting | The process restarts |

Roles (follower, candidate, leader) are independent of the regime. A leader is Fresh while it keeps its lease. When it is not, it stays the leader (Stale) until Q, and then becomes a Stale follower.

### 5.2 Administrative requests by node state

| Node state | Administrative write | Administrative read (status, zone content) |
|------------|----------------------|--------------------------------------------|
| Leader with a majority | Processed: Accepted, Rejected, or duplicate | Answered, with the regime and versions |
| Leader that has lost its majority, before stepping down (up to Q) | Appended but cannot commit. After the write timeout: Unknown | Answered |
| Follower | Refused (not the leader), with the leader's identity when known | Answered |
| No leader known: no heartbeat for E_min, an election in progress, or a node that is joining and has heard none | Refused (no leader), with `Retry-After` | Answered |
| Expired or Starting | Refused (not ready) | Answered (starting: after the interface is up) |

The status view is available in every state, including when the DNS answers are SERVFAIL, because it is how the administrator learns why (R7, R10.3).

## 6. State by query: what each node answers

Query kinds:

| Kind | Meaning |
|------|---------|
| K1 | The name exists in a hosted zone and has data of the type asked |
| K2 | The name exists and has no data of that type (NODATA) |
| K3 | The name does not exist under a hosted zone (NXDOMAIN) |
| K4 | The name is outside every hosted zone |
| K5 | The message is malformed, the opcode is not QUERY, or the class is not IN |

| State | K1 | K2 | K3 | K4 | K5 |
|-------|----|----|----|----|----|
| **Starting** | SERVFAIL, AA 0, EDE 14 | SERVFAIL, AA 0, EDE 14 | SERVFAIL, AA 0, EDE 14 | SERVFAIL, AA 0, EDE 14 | As the K5 rule below |
| **Fresh** (zone Current) | NOERROR, AA 1, answer | NOERROR, AA 1, no answer, SOA in authority | NXDOMAIN, AA 1, SOA in authority | REFUSED, AA 0, EDE 20 | As the K5 rule |
| **Stale** (zone Stale) | As Fresh | As Fresh | As Fresh | As Fresh | As the K5 rule |
| **Expired** (zone Unreachable) | SERVFAIL, AA 0, EDE 24 | SERVFAIL, AA 0, EDE 24 | SERVFAIL, AA 0, EDE 24 | REFUSED, AA 0, EDE 20 | As the K5 rule |
| **Divergent** (that zone only) | SERVFAIL, AA 0, EDE 24 | SERVFAIL, AA 0, EDE 24 | SERVFAIL, AA 0, EDE 24 | As the node's regime | As the K5 rule |

The K5 rule, in every state: FORMERR for a message that cannot be parsed when a response can still be built (R3.10), NOTIMP for an opcode other than QUERY (R3.9), and REFUSED for a class other than IN [inferred], all with AA 0 [S2 §4.1.1].

Notes:

- **EDE is an EDNS option (code 15) added only when the query carried an OPT record.** It may be in any response, including NOERROR [S1 §2; S3 §6.1.1]. Servers drop EDE options before other data when a response must be truncated [S1 §3].
- **EDE 14 (Not Ready)** is for a server that was not fully functional when the query arrived [S1 §4.15]. **EDE 24 (Invalid Data)** is for an authoritative server that cannot answer with data for a zone it is configured to support, for example because its most recent zone is too old or has expired [S1 §4.25]. **EDE 20 (Not Authoritative)** is for REFUSED from an authoritative server for a name it does not serve [S1 §4.21].
- **The stale regime has no standard EDE code.** Codes 3 (Stale Answer) and 19 (Stale NXDOMAIN Answer) are defined for a resolver that answers with previously cached data [S1 §4.4; S1 §4.20], so they do not describe an authoritative node. The stale state is therefore explained through the status view and the metrics, not on the wire. The RFC does not forbid other uses [S1 §3]. Using code 0 (Other) with a short text such as "zone data not confirmed current" is an option the team may add. It is not required.
- **AA stays 1 in the Stale regime.** The node is still the authority for the zone and its data is the last one it knew. BIND does the same [D2 E1: measured X3]. Clearing AA would make the answer a non-authoritative one, which resolvers rank below authoritative data [S4 §5.4.1], and it would turn every leader change into a degraded answer for resolvers [inferred].
- **Negative answers go stale too.** A stale node can answer NXDOMAIN with AA for a name that already exists on the leader. BIND did exactly this [D2 E1: measured X3]. The bound is the stale window, and the resolver's TTL adds to the time a client may see old data [D3 §3].
- **A zone the node has not yet applied** looks like K4: REFUSED with EDE 20. This is the bounded window of section 4.3.
- **The set of hosted zones is known after a restart** from disk, so an Expired node answers K4 with REFUSED and the others with SERVFAIL. A node that has never loaded any state answers SERVFAIL to everything.

## 7. Proposed decisions on the ADR's open questions

| Question | Proposal | Reason |
|----------|----------|--------|
| Q1. Behavior in the stale and expired regimes | Stale: answer as Fresh. Expired and divergent: SERVFAIL, AA 0, EDE 24. Starting: SERVFAIL with EDE 14. The stale window W is a group parameter | Reads keep working through a leader change, as in BIND and ZooKeeper's bounded model [D2 E1: measured X4; D3 E5]. After the bound the node prefers a defined error to old data (R6.2) |
| Q2. Lease timing | The constraints of section 3, with S and L counted on each node's own monotonic clock | The reasoning of ADR 4.5. To be tested with injected drift |
| Q4. Clock for the last confirmation | Monotonic clock while running. Wall clock persisted at most every τ, read back after a restart as an upper bound of the age | A monotonic clock restarts with the process (Conference 3). Persisting a value no later than the truth can only overestimate the age |
| Q5. Node overrides of the timers | None. L, S, W and τ are group parameters, the same on every node. The SOA REFRESH, RETRY and EXPIRE values are data that clients see and do not drive P18's replication | BIND lets a secondary clamp the SOA timers, which made its secondary ignore the SOA values [D2 E1: measured X0] |

## 8. Event traces

Times are in milliseconds, relative to the first event of each trace, with the parameters of section 3. The group has three nodes: A is the leader of term 3, B and C are followers.

### T1. Accepted and visible

Definitions: accepted, visible, no-op.

1. t=0: the administrator sends operation X: add `www A 10.0.0.9` to `example.test`.
2. t=1: A appends it as entry 41, term 3, and writes it to its disk at t=2.
3. t=3: A sends it to B and C. C is down. B writes it at t=6 and acknowledges.
4. t=8: A has the entry on a majority, {A, B}. It commits entry 41, applies it, and the zone `example.test` goes to version 41.
5. t=9: A replies **Accepted** (X, version 41, index 41). **Visible on A** from t=9.
6. t=12: B learns the commit and applies it. **Visible on B** from t=12.
7. C is down, so the change is not visible on C. The group has a majority, so it is accepted.
8. If X is sent again with identical content after t=9, the zone does not change and the version stays 41 (see T6).

### T2. A node returns and becomes ready

Definitions: ready, visible on a restarted node, regimes after a restart.

1. C was fresh until t=−4900, when it stopped (`last_current` persisted, at most τ older). C restarts at t=0.
2. t=0 to 300: C is **Starting**. All its queries get SERVFAIL with EDE 14.
3. t=300: loading ends. The age is about 5.2 s, below W (30 s). C is **Stale** (reason: restarted) and answers `www.example.test` from version 37, the last it applied, with AA 1. The change of T1 is not visible on C.
4. t=320: C receives A's heartbeat, which announces commit index 41. C accepts it and gets a lease.
5. t=330: C applies entry 41 and has applied the announced commit index. C is **Fresh**. **Visible on C** from t=330.

Variation. If C had been down for 90 s, then at t=300 the age is above W. C is **Expired** (reason: restarted) and answers K1 to K3 with SERVFAIL and EDE 24. At t=320 it receives the heartbeat, installs a snapshot of version 41, applies commit index 41 and becomes Fresh at about t=500.

### T3. Stale zone: the leader crashes

Definitions: stale, reasons.

1. t=0: A crashes. Its last heartbeat reached B and C at t=−40.
2. t=260: the leases of B and C end. Both become **Stale** (reason: no leader). Their answers still carry AA 1. The status view says so.
3. t=1260: B's election timeout, drawn at 1300 ms from its last contact, fires. B asks C whether it would vote for it (Pre-Vote). C says yes at t=1262, because it has not heard a leader for more than E_min. B then starts term 4 and C votes at t=1266.
4. t=1268: B has a majority and is the leader. It appends a no-op entry and sends it. C acknowledges at t=1272.
5. t=1274: B commits the no-op. B is **Fresh**, because it is ready and a majority has acknowledged it. Its heartbeat at t=1368 is the first marked *ready*.
6. t=1370: C receives that heartbeat, which announces commit index 41, already applied. C is **Fresh**.
7. B and C answered stale for about 1.1 s. Administrative writes sent to them in that time were Refused (no leader) or Unknown. A leader could send a heartbeat as soon as it commits the no-op and shorten the stale time of the followers by about one heartbeat. The spike did not do this.

### T4. Unreachable zone: a node is cut off

Definitions: stale, unreachable (expired), recovery.

1. t=0: C is cut off from A and B. Its last heartbeat was at t=−30.
2. t=270: C's lease ends. C is **Stale** (reason: leader unreachable). `last_current` is t=270. A and B continue.
3. During the stale window, C answers from version 41 with AA 1. Meanwhile A and B accept a change to version 44, which is not visible on C.
4. t=30270: the time since `last_current` is W. C becomes **Expired**, the zone is **Unreachable**. C answers K1 to K3 with SERVFAIL and EDE 24, and K4 with REFUSED and EDE 20.
5. t=45000: the partition heals. C receives A's heartbeat, installs the entries or a snapshot of version 44, and becomes Fresh at about t=45200.

BIND showed the same shape: authoritative answers up to the SOA EXPIRE, then SERVFAIL without AA, then recovery within about 2 s of healing [D2 E1: measured X4].

### T5. Divergent zone

Definition: divergent.

1. A sends its messages with the pair (version 44, hash h) for `example.test`.
2. C computes the hash of its copy of version 44 and gets h′ ≠ h.
3. C marks `example.test` **Divergent** (reason: content mismatch) from this moment. It answers K1 to K3 for that zone with SERVFAIL and EDE 24. Other zones on C keep following C's regime.
4. C asks A for a snapshot, installs it as a whole, and recomputes. The hash now equals h and the zone returns to **Current**. *(Not built in Phase 1: steps 1 to 3 are, and step 4 is done by an operator who restarts C on a snapshot. Behavioral contract 7.1.)*

### T6. Duplicate operation

Definition: duplicate, Unknown.

1. t=0: the administrator sends operation X. A commits it at t=8 and replies Accepted at t=9. The reply is lost.
2. t=2000: the client times out. It saw **Unknown**.
3. t=2500: the client sends X again with the same content. A finds X in the replicated dedup record and replies **Accepted** (version 41, index 41), marked as a duplicate. The log is not extended and the version stays 41.
4. Variation: if the second request has the same ID and different content (`10.0.0.10`), A replies **Refused** (ID reused). Nothing changes.

### T7. Concurrent operations

Definitions: ordered operations, Rejected.

1. Administrator 1 sends operation Y: add `www CNAME web.example.test`. Administrator 2 sends operation Z: add `www A 10.0.0.9`. Both reach A within 1 ms.
2. A appends Y as entry 50 and Z as entry 51.
3. Both commit. Every node applies entry 50: the zone goes to version 50. Entry 51 would put an A record beside a CNAME, so the check fails the same way on every node.
4. Administrator 1 gets **Accepted** (version 50). Administrator 2 gets **Rejected** (CNAME conflict). Neither saw Unknown, and no node applied Z.

## 9. Coverage of the requirements

| Requirement | Where |
|-------------|-------|
| R5 accepted and visible | Sections 4.1, 4.3; traces T1, T2 |
| R5.1 states of a change exposed | Outcomes of 4.1, and the status view of 5.2 |
| R5.3 whole versions only | Section 4.3 |
| R6 query behavior when nodes fail | Sections 4.4, 6; traces T3, T4 |
| R6.1 table of node status by query | Section 6 |
| R6.2 bounded answering | The stale window W of 4.4 |
| R7 detect and explain | Zone states and reasons of 4.5; status view 5.2; traces T3 to T5 |
| R8 recovery and readiness | Sections 4.4, 4.6; trace T2 |
| R9 repeated and concurrent operations | Sections 4.1, 4.2; traces T6, T7 |
| R10.3 status view | Section 5.2 |

## 10. Open questions

| ID | Question | Issue |
|----|----------|-------|
| Q3 | History kept for catch-up, how long operation IDs are remembered, and the snapshot policy | DS-03 |
| Q8 | Authentication, authorization, replay protection and audit of the administrative interface | DS-03 |
| Q12 | The form of the zone version and its relation to the SOA serial | DS-03 |
| Q13 | The group size and parameters for evaluation. Whether the initial values of section 3 satisfy the constraints under the Ray runtime, where latency and pauses are larger | AR-01, TS-01 |
| Q14 | The content and frequency of the hash used to detect divergence: per zone, per version, or a Merkle tree for large zones | DS-03 |
| Q15 | Whether to add an EDE code 0 text in the stale regime, and whether the status view should also be reachable over DNS (for example a CH-class query) | AR-01 |
| Q16 | What a node does when the clock check of 4.4 fails in a way the node cannot detect, such as a wall-clock step while it is down | Team; N6 of the ADR |

## Sources

All accessed 2026-11-15.

- [S1] W. Kumari, E. Hunt, R. Arends, W. Hardaker, D. Lawrence, "Extended DNS Errors", RFC 8914, 2020. Sections 2, 3, 4.4, 4.15, 4.20, 4.21, 4.25. https://www.rfc-editor.org/rfc/rfc8914.txt
- [S2] P. Mockapetris, "Domain Names - Implementation and Specification", RFC 1035, 1987. Section 4.1.1 (RCODEs). https://www.rfc-editor.org/rfc/rfc1035.txt
- [S3] J. Damas, M. Graff, P. Vixie, "Extension Mechanisms for DNS (EDNS(0))", RFC 6891, 2013. Section 6.1.1. https://www.rfc-editor.org/rfc/rfc6891.txt
- [S4] R. Elz, R. Bush, "Clarifications to the DNS Specification", RFC 2181, 1997. Section 5.4.1 (ranking data). https://www.rfc-editor.org/rfc/rfc2181.txt
- Internal: [ADR 0001](../adr/0001-replication-and-failure-model.md), the [synthesis](../state-of-the-art/README.md) and the surveys it cites, and the [requirements](../requirements/requirements-and-scope.md).
