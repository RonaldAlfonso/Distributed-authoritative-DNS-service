# ADR 0001: Replication model and failure model

| Field | Value |
|-------|-------|
| Status | **Accepted** and built. The validation spike met its criteria (section 8.1); plan B was not needed |
| Date | 2026-11-15 |
| Issue | DS-01 |
| Depends on | SA-06 ([synthesis](../state-of-the-art/README.md)) |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | The other member, on each pull request that changed it |

References in this document use the tags of the synthesis: `[D2 E1]` is entry 1 of the [servers survey](../state-of-the-art/servers.md), `[D3 E3]` is entry 3 of the [stores survey](../state-of-the-art/managed-and-stores.md), `[D4 E1]` is entry 1 of the [consensus study](../state-of-the-art/replication-and-failures.md), `[D1]` is the [DNS standards survey](../state-of-the-art/dns-standards.md), and `Rn` is a requirement of the [requirements document](../requirements/requirements-and-scope.md). `[inferred]` marks our own reasoning.

## 1. Context

P18 asks for an authoritative DNS service on several independent nodes. The catalog does not impose any replication, coordination, election, storage, placement or synchronization algorithm, and asks that the design define when a change is accepted and visible, what queries do when nodes fail, how a node recovers, and how repeated operations behave (G3, R5 to R9).

Facts that shape the decision:

- **The workload is read-heavy and writes are rare.** Zones are small and administrative changes are infrequent [inferred: RQ-01 scale assumption].
- **Zone data has invariants.** For example, a name with a CNAME has no other data (R1.5), and the SOA serial only grows [D1].
- **Every system studied separates the path that orders writes from the path that answers reads**, and answers reads from local copies [D3 §3; SA-06 pattern 1 and 2].
- **The DNS standards define one primary per zone and no election.** They leave open what a stale node answers [D1; SA-06 pattern 11].
- **Ray gives placement and restarts, not replication.** A Ray actor that dies and restarts comes back with empty state [measured: [prototype results](../architecture/prototype-results.md)]. Ray is not a database and gives no distributed ACID [component map section 3, from Conference 2].
- **The team builds everything except what Ray provides** (first delivery) and everything in the second delivery ([work plan](../schedule.md), [ADR 0002](0002-language-and-tooling.md)).

## 2. Decision drivers

| ID | Driver | Source |
|----|--------|--------|
| V1 | An accepted change survives the failure of a minority of nodes | R5.2 |
| V2 | Queries keep being answered through node failures, with a defined, bounded staleness | R6, R6.2 |
| V3 | A restarted or cut-off node knows when it may answer authoritatively | R8, R8.3 |
| V4 | Repeated and concurrent administrative operations have defined outcomes | R9 |
| V5 | The failure scenarios can be reproduced and evaluated | G2, TS-01 |
| V6 | Two people can build and test it, twice (Python with Ray, then Go) | [work plan](../schedule.md), ADR 0002 |
| V7 | The choice is justified against alternatives | G3 |

## 3. Options considered

| Option | Summary | V1 | V2 | Effort | Verdict |
|--------|---------|----|----|--------|---------|
| A. Primary with asynchronous copies and manual failover | The classic DNS model [D1; D2 E1] | No. An accepted change can be lost at promotion [D3 E2: stranded changes; D4 §3] | Yes | M [D4 §3, estimate] | Rejected |
| B. Primary with an automatic election that has no majority rule | Highest live id leads | Not safe: a partition can produce two leaders [D4 §3] | Yes | M [D4 §3] | Rejected |
| C. Leader-based replicated log with majority commit (Raft family) | One leader orders the writes in a log replicated to a majority | Yes | Yes, with the read rule of section 4.5 | L core, plus a simulator [D4 §3, estimate] | **Chosen** |
| D. VR-style deterministic view changes | Round-robin primary, view change with f+1 messages | Yes | Yes | L, about as complex as C [D4 §3] | Rejected as the base |
| E. Multi-master with LWW or CRDTs | Any node accepts writes and the copies converge later | Not applicable | Yes | Not estimated | Rejected |
| F. Use an existing replicated store (etcd, Consul, ZooKeeper) as the replication layer | Delegate the consensus | Yes | Yes | Not estimated | Rejected |
| G. Let Ray hold the replicated state | Ray actors or object store as the store | No | No | Not estimated | Rejected |

Reasons for the rejections:

- **A** keeps the single point of failure of the write path (X1 of the synthesis), and makes the accepted change depend on a copy that may not exist (R5.2) [D4 §3; D3 E2].
- **B** is unsafe without a majority rule [D4 §3; D4 E1: a majority vote ensures at most one leader per term].
- **D** is an equivalent alternative. Raft is chosen as the base because its published description is the most complete: election, replication, snapshots, client interaction and a safety argument [D4 E1, E3; SA-06 §1]. Multi-Paxos alone is rejected for the gaps in its published description [D4 E2].
- **E** cannot protect invariants such as CNAME exclusivity without coordination, and LWW needs clocks [D4 E4; SA-06 X2].
- **F** is excluded by the project rule that everything but Ray is built by the team, and by G3, which asks us to design and justify the algorithm [schedule working rules; requirements section 2]. It would also move the problem to a component we would have to operate.
- **G** fails because a restarted actor loses its state [measured: prototype results] and Ray offers no consensus [component map section 3, from Conference 2].

## 4. Decision

Choose option **C**: a replicated log with a single leader and majority commit, on a static group of nodes. The parts of the decision:

### 4.1 Group and roles

- **Static group of 3 to 5 nodes**, odd sizes. Three is the default for tests. A group of N tolerates ⌊(N−1)/2⌋ simultaneous crashes [D4 E1; D3 E3]. Membership changes are out of scope for both deliveries.
- Each node is a **follower**, a **candidate** or the **leader**, as in the Raft family. There is at most one leader per term [D4 E1].
- Every node serves queries. Only the leader accepts administrative writes. A follower answers an administrative request with a redirect to the leader or a clear error.

### 4.2 What is replicated

- **One log for the whole group.** The entries are administrative operations: create or delete a zone, add, replace or delete record sets, batches of these. Queries never go through the log. One log is simpler than one per zone, and zones are few and changes rare [inferred].
- **Operations are deterministic commands.** The leader adds the inputs that are not deterministic, such as the new SOA serial and timestamps, before appending, so every node applies the same operation to reach the same state [D4 §5; SA-06 A11].
- **Each operation carries an ID chosen by the administrator's client.** A repeated ID is applied once and returns the same outcome. The same ID with different content is rejected (R9.1, R9.2) [D4 E1; D2 E1: measured X6].
- **Validity is checked when the operation is applied**, by the same deterministic function on every node. An operation that would break an invariant (R1.5), for example a CNAME beside other data, fails identically everywhere. Two concurrent operations are ordered by the log, and the second may fail this check [inferred].
- One change at a time per zone is enforced by that order. A change spanning several records is one operation, applied as a whole (R5.3) [D3 E2: transactional batches].

### 4.3 Commit and persistence

- An entry is **committed** when it is durable on a majority of the nodes, counting only entries of the leader's current term. A new leader appends a no-op entry at the start of its term [D4 E1; SA-06 A1].
- Each node writes its **term, its vote and its log to disk before replying** to any message, and persists the time of its last confirmation by a leader (section 4.5) [D4 E1; D2 E1: measured X7; SA-06 A2].
- A node that is far behind, or returns after a long absence, catches up from a **snapshot** and then from the log. The history kept is bounded, with a full copy as fallback [D4 E1; D3 E1; SA-06 A10]. A snapshot is a complete zone version, so installing it is an atomic switch (R5.3).
- Messages may be lost, duplicated, delayed or reordered. The protocol messages are idempotent and retried [D4 E1].

### 4.4 Election and failure detection

- **Leader heartbeats and randomized election timeouts.** A follower that hears nothing from a leader for its election timeout starts an election. The timeouts are randomized to avoid repeated split votes [D4 E1, E6; SA-06 A3].
- **A candidate wins with a majority and a log at least as up to date as the voters'.** Every message carries the term, and stale terms are rejected [D4 E1].
- **A node ignores a vote request while it has heard from a leader within the minimum election timeout**, so a partitioned or removed node cannot depose a healthy leader [D4 E1; D4 §4].
- **A node asks before it raises its term (Pre-Vote).** Before a follower starts an election it asks the others whether they would vote for it, without changing any term. It starts the election only if a majority says yes. A node that was cut off then does not raise the term, and when it returns it does not depose a healthy leader [D4 §4]. The spike showed this is not needed for safety. It lowered the number of terms and the slowest recovery [measured: [spike results](../architecture/raft-spike-results.md)].
- **A leader that cannot reach a majority within a timeout steps down** (SA-06 A6), as etcd does [D3 E3]. There are two timeouts, because they answer two different questions. After S (300 ms) without a majority acknowledgement the leader is **not current**: it is not Fresh and its heartbeats are marked not ready, so followers stop being Fresh too. That is the one that protects the answers, it is cheap and it passes by itself. After Q (800 ms, below the minimum election timeout) it **gives up the role**, which costs an election. A single timer for both, as in the first spike, made a pause of the leader's loop of 300 ms into an election and one to two seconds without a leader [measured in the audit of November 2026].
- **A node that is created empty in a group that already exists is joining**: it follows and acknowledges, but it gives no vote and does not stand for election until a leader has brought it up to date. It may have voted and acknowledged entries before its disk was lost, and a majority that counted it could elect a leader that lacks an entry the group committed (a case found in the audit: the simulator reports a violation of leader completeness in five seeds out of five). What the files say decides it, not the configuration (DS-03 6.5). This is not a membership change (N7): the group and its members are the same.
- No separate failure detector is used at first [D4 §5].

### 4.5 Reads

- **Every node answers queries from its latest applied, complete zone version, without consulting any other node** (R3, A4 of the synthesis).
- **A node answers with authority only while it holds a freshness lease**: it has heard from a leader of the current term within a lease time, and that leader has committed an entry of its own term (see the next point). The time after which a leader stops counting as current without a majority (S), plus the lease time, must be below the minimum election timeout, with a margin for message delay and clock drift. Then a lease expires before another leader can have been elected and committed a newer change. A follower that can reach only a deposed leader stops answering with authority within the lease [inferred: D4 E1, D4 E6 (leases); D3 E3 (step-down)]. This closes SA-06 question Q2 as a candidate rule.
- **A leader is ready only after it commits an entry of its own term.** A new leader does not know the true commit index until the no-op entry of its term commits, so before that its heartbeats announce a number that may be behind. Heartbeats therefore carry a `ready` flag. A follower is fresh only if the leader was ready, and a leader serves as fresh only after it is ready. Without this rule the spike found followers that were fresh while an entry from an earlier term had been committed [measured: [spike results](../architecture/raft-spike-results.md)].
- **The lease needs bounded clock drift between nodes' own clocks, and message delay below the margin.** It does not need synchronized clocks and it is never used to order changes. A follower counts its lease from the time it receives a heartbeat, so a heartbeat delayed for longer than the margin could extend the lease past the safe point. If the drift bound or the delay bound is violated, reads may be stale. Writes stay safe, because their safety does not depend on time [D4 E1 (C3: lease reads need bounded drift; safety does not depend on timing); D4 E6 (leases)].
- **Freshness against availability is a knob that DS-02 must set.** If a node answered only while its lease is valid, every leader failover would stop reads for about an election time, because leases expire before a new leader exists. To keep answering, DS-02 may add a **stale window** after the lease, as BIND does until EXPIRE [D2 E1; D1]. In the window the node answers with authority from older data and marks the zone stale (R7.1). Beyond a final bound it answers SERVFAIL without AA (SA-06 A5, Q1).

The three regimes of a node, for a zone:

| Regime | Condition | What the node does | Decided in |
|--------|-----------|--------------------|------------|
| Fresh | Lease valid and the leader ready | Answers with authority from a version no older than the latest commit, under the drift bound | This ADR |
| Stale | Lease expired, inside the stale window | Candidate behavior: answers with authority and reports the zone as stale | DS-02 |
| Expired | Beyond the stale window, or not caught up after a restart | Answers SERVFAIL without AA | DS-02 |

### 4.6 Effect on the guarantees

In the terms of the CAP choice: **writes are linearizable and need a majority.** Without a majority they are rejected and nothing accepted is lost. **Reads are local.** They are strongly fresh while the lease holds, and available but explicitly stale inside the stale window. Past it, the node prefers a defined error to old data.

## 5. Failure model

### 5.1 Assumed failures

| ID | Failure | Treatment |
|----|---------|-----------|
| F1 | A node crashes by stopping, at any point, including `kill -9` and power loss. It may restart with its durable state | Recovery from disk and catch-up (R8) [D4 E1] |
| F2 | The network loses, duplicates, delays and reorders messages | Idempotent, retried messages. Terms reject stale ones [D4 E1] |
| F3 | The network partitions, so that nodes split into groups that cannot talk. A client may reach any group | The group with a majority continues. The others reject writes and degrade reads by section 4.5 |
| F4 | A node is slow rather than dead: a long pause, a slow disk. It looks dead from outside | Treated as a failure by timeouts. A slow disk counts against leader liveness [D3 E3; Conference 3] |
| F5 | A minority of nodes, fewer than N/2, is down or cut off at the same time | Writes continue with a majority |
| F6 | Message corruption | Detected by checksums on the messages and on the log. A damaged message is treated as lost [inferred] |
| F7 | Clocks drift at a bounded rate | Affects only the freshness lease, never the order of changes (section 4.5) |
| F8 | An administrator client crashes, retries or sends the same operation twice, and two administrators work at once | Operation IDs and the order of the log (section 4.2) |

### 5.2 Failures that are not assumed

| ID | Failure | Consequence |
|----|---------|-------------|
| N1 | Byzantine behavior: a node that sends wrong or malicious messages. The group does not tolerate a compromised node | Messages between nodes are authenticated (R4.5), and the administrative interface is protected (R4), but an authenticated malicious node is outside the model [D4 E1: non-Byzantine model] |
| N2 | Loss of a majority of nodes at the same time | Writes stop until a majority returns. A permanent loss needs manual recovery from a snapshot, which is out of scope [D3 E3: majority failure] |
| N3 | Loss of the durable state of all nodes | Data is lost. Backups are an operational task |
| N4 | Silent corruption of the disk that checksums cannot see | Not tolerated beyond detection |
| N5 | A fsync that reports success without making data durable | Safety of committed changes then depends on the disk |
| N6 | Clock steps or drift beyond the assumed bound | Reads may be stale. Writes remain safe (F7) |
| N7 | Changes of the group membership | Out of scope in both deliveries |
| N8 | Overload and denial of service | Bounded queues and refusals protect the node (R3.12), but this is not part of the consensus model |

## 6. Expected behavior in the failure scenarios

These are the expected outcomes under this decision, for the eight scenarios of the requirements. TS-01 turns them into tests.

| Scenario | Expected outcome |
|----------|------------------|
| A node crashes and restarts | If a majority is up, the group continues. The node recovers its state from disk, catches up, and answers with authority again only when it is ready (R8.3). No committed change is lost |
| The leader crashes | A new leader is elected after about an election timeout. Writes wait meanwhile and return an error or time out. Reads follow the three regimes. No committed change is lost, and a change that was only in the old leader's log may be discarded |
| The administrator retries after a timeout | The same operation ID is applied once and returns the same outcome |
| Two administrators change the same zone at once | The log orders them. Both apply unless the second breaks an invariant, in which case it fails the same way on every node |
| A partition into a majority and a minority | The majority side continues and elects a leader if needed. The minority side rejects writes, its reads degrade through the regimes, and after healing it catches up |
| Messages are lost, duplicated or delayed | Retries and idempotent messages hide it. Latency grows. No change is applied twice or out of order |
| A node crashes in the middle of a change | The change is either committed on a majority and survives, or it is not and the client retries with the same ID. No node ever serves part of a change (R5.3) |
| A node returns after a long absence | It catches up from a snapshot and the log. If the absence exceeded the stale window it is not ready until it has caught up |

## 7. Consequences

**Positive**

- A change that the administrator was told is accepted survives any minority of failures (V1).
- Queries are served locally through failures, with defined and observable freshness (V2, V3).
- The same algorithm and state machine port to Go. The portable core holds the log, the term logic and the zone state machine, and only the runtime changes ([component map](../architecture/component-map.md): C4, C5, C6, C8).
- The failure scenarios are reproducible in a deterministic simulator (V5).

**Negative and risks**

- **Implementation risk.** A correct Raft-family implementation is hard to get right: commit rules after leader changes, stale reads, and rare events during elections are the usual bugs [D4 §4].
- **Timing assumptions for reads.** The freshness lease depends on bounded drift and on message delay below the margin. A violation shows up as stale reads and not as lost changes (F7, N6).
- **Reads can stop during failovers** unless DS-02 chooses a stale window. That is the main trade-off it must settle (section 4.5).
- **Write availability needs a majority.** With one node of three alive, administration is impossible (N2).
- **In the first delivery** the nodes are Ray actors. An actor that dies loses its memory (measured), so the log, the term and the vote must be on disk and restored by the runtime. The transport between nodes carries our own messages as bytes, and the fault injector wraps the transport port (decision D2 of the component map).

## 8. Plan B and validation

### 8.1 Validation spike

Before the team commits, build the replication core in the portable core and run it in a deterministic simulator with message loss, duplication, reordering, partitions, crashes with restarts, and clock drift. Proposed exit criteria:

1. **Safety.** In a large number of seeded runs, the checked invariants hold: at most one leader per term, logs that match, no two nodes applying different entries at one index, and every committed entry present in later leaders [D4 E1: the five properties of the paper].
2. **Liveness.** After the faults stop, a leader is elected and a write commits within a small number of election timeouts, in every run.
3. **Lease.** In runs with drift inside the assumed bound, no node answers with authority from a version older than the latest commit.
4. **Effort.** It fits in the time box, proposed as one work package of size L of the work plan. The date is for the team to set.

**Result (2026-11-17).** The criteria were met. In 2000 seeded runs with 3 and 5 nodes and drift of 1% and 2%, no invariant failed, and a write committed on every node after the faults stopped within 2.8 s at most. The spike found the missing `ready` rule of section 4.5, and it showed that the timing rule is on the safe side and not tight. Plan B is not needed. Evidence, limits and how to repeat the runs are in the [spike results](../architecture/raft-spike-results.md).

### 8.2 Plan B

If the spike fails, or the date set for DS-01 passes without these criteria met, the fallback is **the same replicated log with the election made manual**: a fixed leader, majority commit, persisted term, and an operator command that starts a new term on a chosen node after it has contacted a majority and adopted the most up-to-date log [inferred: D4 §3 option B, strengthened with majority commit]. It keeps V1 and shares the log replication code, and drops the randomized timers, the automatic vote and the step-down timing. It gives up automatic recovery from a leader crash, which the scenario of the leader crash will then show as a documented limitation. The reads keep the same regimes, with leases based on the operator-confirmed leader.

Option A, the classic DNS primary with asynchronous copies, is not used as plan B because it loses V1.

## 9. Relation to the requirements

| Requirement | How this decision supports it |
|-------------|-------------------------------|
| R5 accepted and visible | Accepted when committed on a majority and the administrator has the ID. Visible on a node once applied as a complete version and the node's regime allows answering. The exact definitions are DS-02's |
| R5.2 | Majority commit |
| R5.3 | Complete zone versions installed atomically, also by snapshot |
| R6 and R6.2 | The three regimes of section 4.5 |
| R7 | The regime of a node and zone is the state to report. The detail is DS-02's |
| R8 | Disk recovery, catch-up, readiness defined by the regimes |
| R9 | Operation IDs, order by the log, deterministic validity check |
| R10 | The leader's heartbeat gives each node its lag. The metrics are AR-01's and DS-03's |

## 10. Open questions for the next issues

| ID | Question | Issue |
|----|----------|-------|
| Q1 | Default behavior in the stale and expired regimes, and the length of the stale window | DS-02 |
| Q2 refined | The exact timing constraint between lease, step-down timer and election timeout, with margins for delay and drift. The derivation here is a sketch. The spike found it safe and not tight, with the settings of DS-02 (section 8.1) | DS-02 |
| Q3 | History kept for catch-up and the snapshot policy | DS-03 |
| Q4 | Where the time of the last confirmation is persisted and with which clock. A monotonic clock restarts with the process, so a node may have to be treated as not ready until it hears from a leader after a restart | DS-02, DS-03 |
| Q5 | Whether a node may override the timers of the zone | DS-02 |
| Q8 | Authentication and authorization of the administrative interface and of messages between nodes | DS-03 |
| Q12 | Whether the SOA serial is the index of the last log entry that changed the zone, or another function of it | DS-03 |
| Q13 | The group size for evaluation and the default timers | AR-01, TS-01 |
