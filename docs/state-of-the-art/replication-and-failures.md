# Consensus, eventual replication and failure detection

| Field | Value |
|-------|-------|
| Type | protocols and algorithms |
| Version surveyed | Papers and RFCs listed in [Sources](#sources), read from the original documents on 2026-11-15 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Pending (pull request review) |
| Issue | SA-05 |

## Scope and conventions

The study follows the [survey template](_template.md). It has six entries:

| Entry | Subject |
|-------|---------|
| E1 | Raft |
| E2 | Multi-Paxos |
| E3 | Viewstamped Replication (VR) |
| E4 | Multi-master replication with last-writer-wins and CRDTs, with Dynamo and invariant confluence |
| E5 | Anti-entropy with Merkle trees |
| E6 | Failure detection: heartbeats, the φ accrual detector and SWIM |

- E5 and E6 are mechanisms, not complete systems. For them the sections *Flow of a change* and *Behavior under failure* are marked `Not applicable` with the reason, as the template allows.
- A tag such as `[S1 §5.2]` is source 1, section 5.2. Course slides are cited by conference. `[inferred: ...]` marks our own reasoning from the cited facts.
- All sources are primary: papers, a dissertation and RFCs. Nothing here comes from a blog or a summary.
- The Raft dissertation [S2] was read selectively: chapters 6 and 8, section 9.6 and section 11.6. The rest was not read.

## 1. Summary of the study

- P18 has a workload where reads dominate, writes are rare, and the data has invariants. One example is that a name with a CNAME record has no other data [S16 §10.1]. A **leader-based replicated log** is the natural fit [inferred: S1 §2, S16 §10.1].
- **Raft** is the most complete published description of such a system. It specifies election, replication, snapshots, client interaction and membership changes [S1 §5 to §8]. For Multi-Paxos the authors of Raft state that there is no widely agreed algorithm and that real implementations differ from the published sketches [S1 §3].
- **Multi-master with LWW or CRDTs** keeps both sides of a partition writable, but it cannot guarantee invariants of the CNAME kind without coordination [inferred: S10 §5, Claim 3; S16 §10.1].
- **Failure detection cannot be perfect.** No fully asynchronous consensus protocol tolerates even one process crash [S5 §1], and a reliable election needs randomness or timeouts [S3 §2.4]. Raft builds randomized timeouts into the protocol [S1 §5.2], so a separate detector is optional for 3 to 5 nodes [inferred: S6 §1, S1 §5.6].
- The main risks are **not the core algorithm**. They are reads that return stale data [S2 §6.4] and rare events during leader changes that are hard to test [S2 §8.3].
- **Effort.** The Raft core is compact: the original implementation is about 2000 lines of C++ without tests [S1 §9]. A "simple" automatic election is cheaper only if it gives up safety (section 3).

## 2. Entries

### E1. Raft

| Field | Value |
|-------|-------|
| Type | consensus algorithm |
| Version surveyed | Extended version, published 2014-05-20 [S1]; dissertation 2014 [S2] |

**Summary.** Raft manages a replicated log. It separates leader election, log replication and safety, and uses a strong leader [S1 Abstract; S1 §5]. It is equivalent to multi-Paxos in result and efficiency [S1 Abstract].

**Architecture.**

- A server is a leader, a follower or a candidate. Normally there is one leader and the rest are passive followers. Five servers is typical and tolerates two failures [S1 §5.1].
- Time is divided into terms. Terms act as a logical clock and let servers detect stale leaders. A request with a stale term is rejected [S1 §5.1].
- State that must be on stable storage before responding to any RPC: `currentTerm`, `votedFor` and the log. Volatile state: `commitIndex`, `lastApplied`, and on leaders `nextIndex` and `matchIndex` [S1 Figure 2].
- Two RPCs: RequestVote and AppendEntries, which also serves as the heartbeat. A third, InstallSnapshot, handles snapshots [S1 §5.1, §7].
- Section 5 of the paper assumes a fixed configuration. Membership changes are a separate mechanism based on joint consensus [S1 §6].

**Replication.**

- The leader appends the command to its log and sends AppendEntries to all followers in parallel. It retries indefinitely [S1 §5.3].
- AppendEntries carries the index and term of the preceding entry. A follower that does not have it rejects the request. This consistency check keeps logs identical up to each acknowledged point [S1 §5.3].
- The leader forces follower logs to match its own. It decrements `nextIndex` until the logs agree, then overwrites conflicting entries [S1 §5.3].
- An entry is committed when it is on a majority and belongs to the leader's current term. Older entries are committed indirectly. A leader never commits an old-term entry by counting replicas [S1 §5.4.2, Figure 8].
- A candidate can win only with a log at least as up to date as a majority's. This guarantees that every new leader has all committed entries [S1 §5.4.1].

**Flow of a change.**

1. The client sends the command to the leader. A follower redirects the client to the leader [S1 §5.1, §8].
2. The leader appends it to its log. **Accepted** here means only that the leader has it [S1 §5.3].
3. The leader replicates it with AppendEntries and waits for a majority [S1 §5.3].
4. The leader marks it committed, applies it to its state machine and answers the client [S1 §5.3, Figure 2].
5. **Visible on a follower.** Followers learn the commit index in later AppendEntries, including heartbeats, and apply entries in log order [S1 §5.3].

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash | RPCs to it fail and are retried indefinitely. When it restarts they complete. Raft RPCs are idempotent [S1 §5.5] | The cluster works while a majority is up [S1 §2] |
| Leader crash | Followers time out and elect a new leader. The cluster is unavailable for roughly one election timeout [S1 §5.2, §5.6]. In the authors' tests, with 5 ms of timeout randomness the median downtime was 287 ms. With 50 ms it was at most 513 ms in 1000 trials. With no randomness it exceeded 10 s [S1 §9.3] | A short window without a leader; requests time out and clients retry [S1 §8] |
| Crash in the middle of a change | The entry may or may not survive, depending on which servers received it. An old-term entry on a majority can still be overwritten (Figure 8) [S1 §5.4.2] | A client whose request timed out may retry, so the command can run twice unless it carries a unique serial number [S1 §8] |
| Network partition | The side without a majority cannot elect a leader or commit [S1 §5.2, §5.3]. A deposed leader that answers reads alone can return stale data [S1 §8; S2 §6.4] | Minority side: writes do not complete. Reads depend on the read rule chosen (C3) |
| Lost, duplicated or delayed messages | Safe under delay, partition, loss, duplication and reordering [S1 §2]. RPCs are retried [S1 §5.1] | None beyond latency |
| Node returning after a long absence | The leader walks `nextIndex` back until logs match, or sends InstallSnapshot if it has discarded the entries needed [S1 §5.3, §7]. A server that was removed or partitioned can disrupt the cluster with higher terms [S1 §6]. Pre-Vote prevents this for a rejoining server [S2 §9.6] | Caught up before it counts toward majorities |
| Retry of an administrative operation | Not applicable to Raft itself. The state machine keeps the latest serial number and response per client and does not re-execute a repeated command [S1 §8]. The dissertation adds client sessions registered with the cluster [S2 §6.3] | Same response as the first execution |
| Two concurrent administrative changes | Both reach the leader, which decides their position in the log without consulting others [S1 §5] | Both applied, in the leader's order |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | The elected leader only; followers redirect clients [S1 §5.1] |
| C2 | Accepted vs. visible | Accepted when in the leader's log, committed on a majority, visible on followers after the commit index reaches them [S1 §5.3, Figure 2] |
| C3 | Consistency | Linearizable if reads use the log, or the leader confirms leadership with a heartbeat round (readIndex). Stale reads are possible without precautions. Lease reads need bounded clock drift [S1 §8; S2 §6.4, §6.4.1] |
| C4 | Failure and partition behavior | Safe under non-Byzantine failures; available while a majority works [S1 §2] |
| C5 | Node recovery | Log catch-up by the consistency check, snapshots for nodes far behind [S1 §5.3, §7] |
| C6 | Idempotency | Unique client serial numbers and a per-client record in the state machine [S1 §8; S2 §6.3] |
| C7 | Admin security | Not specified. The model assumes non-Byzantine servers [S1 §2] |
| C8 | Observability | Not specified. Term, role, commit index and last applied are the natural status fields [inferred: S1 Figure 2] |

### E2. Multi-Paxos

| Field | Value |
|-------|-------|
| Type | consensus algorithm |
| Version surveyed | "Paxos Made Simple", 2001-11-01 [S3] |

**Summary.** Single-decree Paxos chooses one value with proposers, acceptors and learners and majority quorums. A state machine is built by running a separate instance of it for each command in a sequence [S3 §2, §3].

**Architecture.**

- An acceptor must remember the highest-numbered proposal it accepted and the highest prepare it answered, even after a restart [S3 §2.2]. It records its response in stable storage before sending it [S3 §2.5].
- Proposers draw proposal numbers from disjoint sets and remember in stable storage the highest number they used [S3 §2.5].
- A distinguished proposer, the leader, is needed for progress. Two proposers can block each other forever [S3 §2.4].

**Replication.** A new leader runs phase 1 for all open instances with one short message. In normal operation each command costs only phase 2. Gaps in the sequence are filled with no-op commands [S3 §3].

**Flow of a change.**

1. A client sends the command to the leader, which proposes it as the value of the next free instance [S3 §3].
2. **Accepted** per acceptor on a phase 2 accept. **Chosen** when a majority accepted the same proposal [S3 §2.2].
3. A learner finds out through the acceptors or a distinguished learner. Because of message loss a value can be chosen with no learner knowing [S3 §2.3].

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash | Acceptors may fail by stopping and restart [S3 §2.1] | Not described in the paper |
| Leader crash | A new leader learns the chosen commands, runs phase 1 for the open instances and fills gaps [S3 §3] | Not described in the paper |
| Several servers believe they lead | Safety holds, but they can prevent any value from being chosen [S3 §3] | Possible loss of progress |
| Network partition, lost, duplicated or delayed messages | Messages can be lost, duplicated and delayed but not corrupted [S3 §2.1]. Without a majority no value is chosen [inferred: S3 §2.2] | Not described in the paper |
| Crash in the middle of a change, node returning, retry, concurrent changes | Not applicable to the paper: client interaction, snapshots and recovery of a lagging node are not covered. The paper has only sections 1 to 3 [S3 contents] | None |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | The leader as distinguished proposer. Any proposer may propose, but progress needs one [S3 §2.4, §3] |
| C2 | Accepted vs. visible | Chosen on a majority of acceptors. Learning can be delayed or never happen without a new proposal [S3 §2.2, §2.3] |
| C3 | Consistency | All servers execute the same command sequence [S3 §3]. Read rules are not covered |
| C4 | Failure and partition behavior | Safe when messages are lost or duplicated, and when several leaders exist; progress needs a single leader [S3 §2.4, §3] |
| C5 | Node recovery | A new leader fills gaps with no-ops [S3 §3]. Snapshots are not covered |
| C6 | Idempotency | Not covered |
| C7 | Admin security | Not applicable: non-Byzantine model [S3 §2.1] |
| C8 | Observability | Not covered |

**Note.** The Raft authors argue that Paxos is hard to understand, has no agreed multi-Paxos algorithm, and that practical systems end up with architectures that differ from it [S1 §3]. This is the authors' own comparison.

### E3. Viewstamped Replication (VR)

| Field | Value |
|-------|-------|
| Type | consensus and replication protocol |
| Version surveyed | "Viewstamped Replication Revisited", MIT-CSAIL-TR-2012-021, 2012 [S4] |

**Summary.** A group of 2f+1 replicas tolerates f crash failures. A primary orders requests and backups follow [S4 §2.2, §3]. Three sub-protocols work together: normal operation, view change and recovery [S4 §3].

**Architecture.**

- Replica state: configuration, replica number, view number, status, op-number, log, commit-number and a client table [S4 Figure 2].
- The primary is computed from the view number and the configuration, round-robin. Nothing is elected by vote or random timer [S4 §4].
- The client table holds each client's last request number and result, and prevents running a request twice [S4 §4, §4.1].
- The protocol does not require writing to disk. A recovering replica gets its state from the others. This relies on replicas failing independently: if all fail at once, state is lost if the disk is not up to date [S4 §4.1, §4.3].

**Replication.** The primary sends Prepare to the backups and waits for f PrepareOK responses. Then the operation is committed, executed and answered. Backups learn the commit number in the next Prepare, or in a Commit message when the primary is idle [S4 §4.1].

**Flow of a change.**

1. The client sends the request to the primary. A repeated request is answered from the client table [S4 §4.1].
2. The primary assigns an op-number, adds the request to its log and sends Prepare [S4 §4.1].
3. After f PrepareOK from backups the operation is **committed** (accepted by f+1 replicas) and the primary executes it and replies [S4 §4.1].
4. Backups execute it when they learn the commit. **Visible on a backup** after that [S4 §4.1].

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Backup crash | The primary continues while it gets f PrepareOK [S4 §4.1] | No visible effect |
| Primary crash | Backups time out and run a view change: StartViewChange, DoViewChange to the new primary, which needs f+1 of them, and StartView. The new log is the one with the largest view number, then the largest op-number [S4 §4.2] | Requests wait for the view change and are retried with all replicas [S4 §4.1] |
| Crash in the middle of a change | Every committed operation survives, because it is in the logs of at least f+1 replicas. Operations that had not committed may or may not survive [S4 §4.2] | A request may be lost and retried |
| Network partition | A partitioned old primary may serve reads from stale data unless it holds leases from f replicas [S4 §6.3.1] | Stale reads unless leases are used |
| Lost, duplicated or delayed messages | Messages carry the view number. Late ones are dropped; a replica that is behind does state transfer [S4 §4.1] | None beyond latency |
| Node returning after a long absence | It runs the recovery protocol with a nonce and needs f+1 responses including the primary [S4 §4.3]. State transfer uses checkpoints and a Merkle tree over pages, so only differing pages are fetched [S4 §5.2] | Not serving until recovered |
| Retry of an administrative operation | Client table and request numbers [S4 §4.1] | Same response |
| Two concurrent administrative changes | Ordered by the primary's op-numbers [S4 §3] | Both applied in that order |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | The primary of the current view [S4 §3] |
| C2 | Accepted vs. visible | Committed after f PrepareOK; backups see it after they learn the commit number [S4 §4.1] |
| C3 | Consistency | Reads at the primary with leases give external consistency. Reads at backups are stale but causal, using a last-request-number the client sends [S4 §6.3.1, §6.3.2] |
| C4 | Failure and partition behavior | Crash failures only, asynchronous network [S4 §2.1] |
| C5 | Node recovery | Recovery protocol, checkpoints, state transfer [S4 §4.3, §5] |
| C6 | Idempotency | Client table and request numbers [S4 §4.1] |
| C7 | Admin security | Not handled. Spoofing is a concern only with an attacker, answered with cryptographic secure channels [S4 §2.1] |
| C8 | Observability | Not specified |

### E4. Multi-master replication with LWW and CRDTs

| Field | Value |
|-------|-------|
| Type | replication approach (CRDT report, Dynamo, invariant confluence) |
| Version surveyed | CRDT research report RR-7506, 2011 [S9]; Dynamo, SOSP 2007 [S8]; "Coordination Avoidance in Database Systems", PVLDB 2014 [S10] |

**Summary.** Any replica accepts writes and the copies converge later. A CRDT is a replicated data type designed so that concurrent updates merge without conflicts. State-based types merge with a join semilattice. Operation-based types need commuting operations [S9 §2.3, §2.3.1]. A last-writer-wins register orders assignments by a unique, totally ordered timestamp, and the merge keeps the value with the maximal timestamp [S9 §3.2.1].

**Architecture.**

- Dynamo aims to be an "always writeable" store. When conflicts occur, the store can apply a simple policy such as "last write wins", or leave the merge to the application [S8 §2.3].
- Dynamo captures causality with vector clocks, which are lists of (node, counter) pairs, so it can tell concurrent versions from ordered ones [S8 §4.4].
- Membership in Dynamo is propagated by gossip and is eventually consistent [S8 §4.8.1].

**Replication.**

- State-based CRDT merge is commutative, idempotent and associative, so messages may be lost, reordered or duplicated as long as new state eventually reaches every replica [S9 §2.3.1].
- Dynamo uses a sloppy quorum and hinted handoff, so reads and writes continue when nodes are down. A replica written to a stand-in node is handed back when the node recovers [S8 §4.6].
- Dynamo repairs permanent divergence with anti-entropy (E5) [S8 §4.7].

**Flow of a change.**

1. The client writes to any replica. **Accepted** immediately on that replica [S8 §2.3].
2. The change propagates by state exchange, operation delivery or gossip.
3. **Visible** on another replica when it receives and merges it. No bound is given in the sources read [inferred: S9 §2.3, which only requires that it happens eventually].

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash | Others keep accepting writes. Dynamo stores hinted replicas elsewhere [S8 §4.6] | No interruption |
| Leader or primary crash | Not applicable: there is no leader [S8 §2.3] | None |
| Crash in the middle of a change | Not specified in the sources read | |
| Network partition | Both sides keep accepting writes and merge when the partition heals [S8 §4.6; S9 §2.3.1] | Different values on each side. After the merge, with LWW only the update with the highest timestamp takes effect, so a concurrent update is lost [S9 §3.2.1] |
| Lost, duplicated or delayed messages | Tolerated by state-based merges [S9 §2.3.1] | None |
| Node returning after a long absence | Anti-entropy [S8 §4.7] | Converges after sync |
| Retry of an administrative operation | State-based merges are idempotent [S9 §2.3.1] | Same state |
| Two concurrent administrative changes | A conflict. LWW keeps one by timestamp. Dynamo can return all causally unrelated versions for the application to merge [S9 §3.2.1; S8 §4.5] | One change silently lost with LWW |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | Any replica [S8 §2.3] |
| C2 | Accepted vs. visible | Accepted locally at once; visible after propagation with no stated bound [S8 §2.3; inferred: S9 §2.3] |
| C3 | Consistency | Eventual convergence [S9 §2.3] |
| C4 | Failure and partition behavior | Stays writable on both sides of a partition [S8 §4.6] |
| C5 | Node recovery | Anti-entropy and hinted handoff [S8 §4.6, §4.7] |
| C6 | Idempotency | State-based merges are idempotent [S9 §2.3.1] |
| C7 | Admin security | Not covered in the sources read |
| C8 | Observability | Not covered in the sources read |

**Why it fits P18 poorly as the main model** [inferred].

- *Invariants.* Coordination-free execution can compromise application correctness. Invariant confluence is the necessary and sufficient condition for safe coordination-free execution [S10 §1, §3]. Inserting specific unique values is not invariant confluent (Claim 3). Reads and deletions are, and assigning "some unique value" from per-replica namespaces is (Claim 4) [S10 §5]. A DNS name that may hold either a CNAME or other data, but not both [S16 §10.1], is the same kind of exclusivity constraint. Two replicas could accept a CNAME and an A record for the same name and the merge would be invalid.
- *Ordering of the SOA serial.* The serial is a single increasing sequence per zone [S15 §3.3.13]. Independent replicas would need a way to assign it without collisions.
- *Clocks.* LWW needs timestamps consistent with causality [S9 §3.2.1]. Conference 3 warns that local time is not proof of global order [S12].

### E5. Anti-entropy with Merkle trees

| Field | Value |
|-------|-------|
| Type | mechanism |
| Version surveyed | Dynamo [S8 §4.7]; VR state transfer [S4 §5.2] |

**Summary.** A Merkle tree is a hash tree whose leaves are hashes of individual values and whose parents hash their children. Two replicas compare roots. If they match, nothing needs synchronizing. If not, they descend into the children until they find the keys that differ [S8 §4.7].

**Architecture.** Dynamo keeps a Merkle tree per key range. The disadvantage is that trees must be recalculated when key ranges change as nodes join or leave [S8 §4.7]. In VR the application keeps a Merkle tree over the pages of its snapshot, and a recovering node fetches only the pages that differ [S4 §5.2].

**Replication.** Pull-based: nodes exchange roots periodically and fetch the differences [S8 §4.7].

**Flow of a change.** Not applicable: anti-entropy does not accept changes. It repairs divergence after the fact.

**Behavior under failure.** Not applicable as a system. It is the repair mechanism for permanent failures, used when hinted handoff is not enough [S8 §4.7].

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | Not applicable: it does not accept writes |
| C2 | Accepted vs. visible | Not applicable |
| C3 | Consistency | Moves replicas toward equality; no consistency model of its own |
| C4 | Failure and partition behavior | Not applicable; it runs after a partition heals |
| C5 | Node recovery | Finds and fetches only differing data [S8 §4.7; S4 §5.2] |
| C6 | Idempotency | Not applicable |
| C7 | Admin security | Not applicable |
| C8 | Observability | A root hash is a compact fingerprint of a replica's state [inferred: S8 §4.7] |

### E6. Failure detection

| Field | Value |
|-------|-------|
| Type | mechanisms |
| Version surveyed | FLP 1985 [S5]; φ accrual detector, 2004 [S7]; SWIM, Cornell [S6]; Raft heartbeats [S1 §5.2, §5.6] |

**Summary.** A crashed process cannot be told from a very slow one in an asynchronous system [S7 §II.A]. Conference 1 states the same for a node that is down, slow or partitioned [S11]. FLP proves that no completely asynchronous consensus protocol tolerates even one unannounced process death [S5 §1]. An election of a proposer must therefore use randomness or time, such as timeouts. Safety holds whatever the outcome of the election [S3 §2.4]. Failure detectors that may make mistakes are enough to solve consensus [S7 §II.A].

**Architecture and comparison.**

| Mechanism | What it gives | Cost and limits | Source |
|-----------|---------------|-----------------|--------|
| Heartbeat with fixed timeout | A node is suspected when no heartbeat arrives within a timeout | A short timeout detects crashes fast but suspects live nodes wrongly. A long one makes fewer mistakes but detects slowly | [S7 §II.C] |
| Raft leader heartbeat and randomized election timeout | The leader's AppendEntries double as heartbeats. A follower that hears nothing for the election timeout starts an election. Random timeouts avoid repeated split votes | Needs broadcastTime ≪ electionTimeout ≪ MTBF. The authors suggest an election timeout such as 150 to 300 ms | [S1 §5.2, §5.6, §9.3] |
| φ accrual detector | Outputs a suspicion level on a continuous scale from a sliding window of heartbeat arrival times. Each application picks its own thresholds | More machinery than a fixed timeout | [S7 §I] |
| SWIM | Separates failure detection from dissemination. Members probe random peers, with indirect probes through k other members. A suspicion stage reduces false positives. Message load per member is constant | Designed for large groups: the paper reports that membership protocols had been hard to scale beyond a few dozen processes. Gives weakly consistent membership | [S6 abstract, §1, §3, §4.2] |
| Lease | A time-limited right, such as to serve reads or to lead | Safe only with bounded clock drift. If the bound is violated, arbitrarily stale data can be returned | [S2 §6.4.1] |

SWIM states that a failure detector over an asynchronous network cannot be both accurate and strongly complete. Most protocols keep completeness and work to keep false positives low [S6 §2].

**Replication, Flow of a change, Behavior under failure.** Not applicable: these are detection mechanisms, not replication systems. Their effect on P18 is in section 4.

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | Not applicable |
| C2 | Accepted vs. visible | Not applicable |
| C3 | Consistency | Not applicable. SWIM offers weakly consistent membership [S6 abstract] |
| C4 | Failure and partition behavior | Detection is never perfect; the choice is between false positives and detection time [S7 §II.C; S6 §2] |
| C5 | Node recovery | Not applicable |
| C6 | Idempotency | Not applicable |
| C7 | Admin security | Not covered in the sources read |
| C8 | Observability | The φ value and the SWIM membership list are exposed to the application [S7 §I; S6 §1] |

## 3. Effort estimate: minimal Raft versus a primary with simple election

The sources give a data point and a structure. The sizes are **our own estimate** in the units of the [work plan](../schedule.md) (S under a day, M one to three days, L more than three days, for one person) and must be replaced by a measurement.

**Minimal Raft for 3 to 5 static nodes** needs these mechanisms [S1 Figure 2]:

- persistent `currentTerm`, `votedFor` and the log, written before responding;
- RequestVote and AppendEntries with the receiver rules of Figure 2;
- three server states with a randomized election timer and a heartbeat;
- a log with the consistency check and conflict truncation;
- the commit rule limited to current-term entries, an apply loop, and a no-op entry at the start of a term;
- unique operation IDs with a deduplication record [S1 §8].

Add-ons that can wait: snapshots and InstallSnapshot [S1 §7], Pre-Vote [S2 §9.6], a read rule for followers [S2 §6.4] and membership changes [S1 §6].

**Data points.** The original implementation is about 2000 lines of C++, not counting tests, comments and blank lines. The TLA+ specification of the core is about 400 lines [S1 §9, §9.2]. The authors recommend testing with a whole cluster simulated in one process, invariant checks across the virtual servers, and fault injection: dropped and delayed messages, disabled links, random partitions and restarts [S2 §8.3]. The hard part is the rare events during leader changes [S2 §8.3].

| Option | Mechanisms | Main risk | Size [inferred] |
|--------|-----------|-----------|-----------------|
| A. Minimal Raft | The list above | Subtle bugs at leader changes; needs a simulator and long fault-injection runs [S2 §8.3] | Core L; simulator and fault tests M |
| A+. Add-ons | Snapshots; follower read rule; Pre-Vote | Snapshot handling and stale reads [S1 §7; S2 §6.4] | M, S, S |
| B. Fixed primary, asynchronous replication, manual promotion | Version-ordered log shipping, catch-up, promotion with an epoch to fence the old primary | An operator must make sure the old primary is down. Acknowledged writes can be lost at promotion if replication is asynchronous [inferred: S1 §5.3, §5.4] | M. Does not cover the leader-crash scenario of TS-01 automatically |
| C. Primary with a simple automatic election (for example the highest id that answers) | Heartbeats and an id rule | **Unsafe.** Without a majority rule a partition can produce two leaders. Raft's majority vote guarantees at most one leader per term [S1 §5.2]. Conference 3 shows two replicas each setting `soy_lider = true` [S12 block 7] | M, but rejected |
| D. VR-style deterministic view changes | Round-robin primary, three-message view change, log selection by view number | About as complex as Raft's election plus log reconciliation [inferred: S4 §4.2; S1 §5.4.1] | L |

**Recommendation.** Option A, started with a **time-boxed spike**: the Raft core inside the portable core of the component map, run in a deterministic simulator with message loss, delay and partitions. The spike measures the real effort before DS-01 commits to it. If it does not fit, option B is the plan B already in the work plan. Option C should not be chosen.

## 4. Typical implementation bugs

This is a list from the guidance of the Raft authors, not an empirical bug study (see the open questions).

| Pitfall | Why it matters | Source |
|---------|----------------|--------|
| Counting replicas to commit an entry from an earlier term | The entry can still be overwritten by a future leader (Figure 8) | [S1 §5.4.2] |
| Answering before persisting `currentTerm`, `votedFor` and the log | State must be on stable storage before responding to RPCs. The repository's CONTRIBUTING gives the same example, "persist vote before replying to candidates" | [S1 Figure 2] |
| Stale reads from a deposed leader or a lagging follower | Problems were found in two third-party implementations | [S2 §6.4] |
| A command executed twice after a client retry | Needs unique serial numbers and a deduplication record | [S1 §8; S2 §6.3] |
| No randomization in election timeouts | Split votes kept elections above 10 seconds in the authors' tests | [S1 §9.3] |
| A removed or partitioned server that keeps raising its term | It can depose a healthy leader repeatedly. Ignoring RequestVote while a leader is heard, and Pre-Vote, address it | [S1 §6; S2 §9.6] |
| Mishandling a snapshot that describes only a prefix of the log | Entries after the snapshot must be kept | [S1 §7, Figure 13] |
| Testing only the common path | Rare events during leader changes and partial partitions hide the bugs. Lower election timeouts, snapshot often, restart randomly, drop and delay messages | [S2 §8.3; S12 block 9: testing only graceful shutdown tests the most favorable case] |

## 5. What this teaches us for P18

**Adopt**

- **A replicated log and a deterministic state machine** (C1, C2, C3) [S1 §2; S3 §3].
- **State on stable storage before replying**: term, vote and log (C4, C5) [S1 Figure 2; S3 §2.5].
- **A term (epoch) in every message**, rejecting stale ones (C4) [S1 §5.1].
- **Randomized election timeouts, with the heartbeat as the failure detector** (C4) [S1 §5.2, §5.6]. A separate detector is not needed at first [inferred: S6 §1].
- **Count replicas only for current-term entries, and append a no-op at the start of a term** (C2, C3) [S1 §5.4.2, §8].
- **Operation IDs with a deduplication record in the state machine** (C6) [S1 §8; S2 §6.3; S13: effectively-once comes from at-least-once plus idempotence and deduplication].
- **The leader adds the nondeterministic inputs to the operation before appending it**, such as the new SOA serial and timestamps, so every node applies the same operation (C2, C6) [S2 §11.6].
- **Snapshots for catch-up** (C5) [S1 §7]. A snapshot made with copy-on-write [S1 §7] is the same idea as the atomic switch of zone versions [S15 §6.1.2].
- **A freshness rule for local reads**: readIndex, a lease, or a client-supplied last index for monotonic reads (C3) [S2 §6.4, §6.4.1; S4 §6.3.2].
- **Static membership of 3 to 5 nodes in the first version** (C1) [inferred: S1 §5 assumes a fixed configuration; §6 adds changes].
- **Test with a deterministic simulated cluster** with invariant checks and fault injection, and keep all state transitions in one module (C4) [S2 §8.3]. This matches the pure state machine and the ports of the component map.

**Discard**

- **Multi-master LWW or CRDT as the main model** (C1, C3): it cannot protect invariants such as CNAME exclusivity without coordination, and LWW depends on clocks [inferred: S10 §5; S9 §3.2.1; S12].
- **Raw multi-Paxos as the implementation base**: the published description has gaps [S1 §3].
- **VR's recovery without disk** (C5): it needs failure independence, and several nodes on one machine are one failure domain [S4 §4.3; S12 block 8.5]. P18 persists its state.
- **Dynamic membership and joint consensus in the first version** [S1 §6].
- **SWIM and the φ detector at the start**: they target large groups or variable networks, and the first version has 3 to 5 nodes [inferred: S6 §1; S7 §I].
- **Lease-based reads as the default**: they depend on bounded clock drift and can return arbitrarily stale data when it fails [S2 §6.4.1].

**Open question**

- **How local reads stay bounded-stale when a follower can only reach a deposed leader** (C3, C4, DS-02). A follower that receives heartbeats from an old leader in a minority partition could look fresh while the majority side has committed newer changes [inferred: S1 §5.3, §8]. Whether Raft leaders step down when they lose contact with a majority is not stated in the sections read. The etcd documentation does state that the leader on the minority side of a partition steps down (see entry E3 of the [managed services and stores study](managed-and-stores.md)); the Raft sources themselves still do not say so. Options: confirm leadership with a heartbeat round per batch of queries [S2 §6.4], use leases with a clock bound [S2 §6.4.1], or make leaders step down without a majority. DS-02 must define "ready to answer authoritatively" accordingly. This is also the open question left by the DNS standards survey about expired zones. In DNS, the EXPIRE value of the SOA bounds how long a secondary may keep serving a zone it cannot refresh [S14 §4.3.5].

## 6. Open questions of the study

- **The bug list is not empirical.** No study of real implementation bugs was read, and the Jepsen reports cited by the dissertation [S2 §6.4, §8.3] were not read.
- **Other designs were not surveyed:** ZooKeeper's Zab, Chubby, and Multi-Paxos optimizations. The dissertation compares them in chapter 11 [S2 §11], which was only read in section 11.6.
- **Leader step-down on losing the majority** (see section 5) needs a check in the parts of the dissertation not read.
- **The effort estimates in section 3 are ours.** The spike will replace them.
- **The original failure detector paper by Chandra and Toueg** was not read. The ◇P class comes from the φ paper's summary [S7 §II.A].
- **What read guarantee a DNS needs** is the conclusion of SA-04, not of this study.

## Sources

All accessed 2026-11-15. Each source is cited as `[S<n> §<section>]`. All are primary except the course slides, which are the course's own material.

- [S1] D. Ongaro, J. Ousterhout, "In Search of an Understandable Consensus Algorithm (Extended Version)", Stanford University, published 2014-05-20. Sections used: Abstract, 2, 3, 5, 5.1 to 5.6, 6, 7, 8, 9, 9.2, 9.3, Figures 2, 3, 8 and 13. https://raft.github.io/raft.pdf
- [S2] D. Ongaro, "Consensus: Bridging Theory and Practice", PhD dissertation, Stanford University, 2014. Sections used: 6.3, 6.4, 6.4.1, 8.3, 9.6, 11.6; chapter 11 only as a pointer. https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf
- [S3] L. Lamport, "Paxos Made Simple", 2001-11-01. Sections used: 2.1 to 2.5, 3. https://lamport.azurewebsites.net/pubs/paxos-simple.pdf
- [S4] B. Liskov, J. Cowling, "Viewstamped Replication Revisited", MIT-CSAIL-TR-2012-021, 2012. Sections used: 2.1, 2.2, 3, 4, 4.1 to 4.3, 5.2, 6.3.1, 6.3.2, Figure 2. Read from the copy at https://www.cs.princeton.edu/courses/archive/fall19/cos418/papers/vr-revisited.pdf. The official repository is https://dspace.mit.edu/handle/1721.1/71763
- [S5] M. J. Fischer, N. A. Lynch, M. S. Paterson, "Impossibility of Distributed Consensus with One Faulty Process", Journal of the ACM 32(2), 1985. Section used: 1 (Introduction) and Abstract. https://groups.csail.mit.edu/tds/papers/Lynch/jacm85.pdf
- [S6] A. Das, I. Gupta, A. Motivala, "SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol", Cornell University. Sections used: Abstract, 1, 2, 3, 4.2. https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf
- [S7] N. Hayashibara, X. Défago, R. Yared, T. Katayama, "The φ Accrual Failure Detector", JAIST research report IS-RR-2004-010, 2004-05-10. Sections used: I, II.A, II.C. https://dspace.jaist.ac.jp/dspace/bitstream/10119/4784/1/IS-RR-2004-010.pdf
- [S8] G. DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store", SOSP 2007. Sections used: 2.3, 4.4, 4.5, 4.6, 4.7, 4.8.1. https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf
- [S9] M. Shapiro, N. Preguiça, C. Baquero, M. Zawirski, "A comprehensive study of Convergent and Commutative Replicated Data Types", INRIA research report RR-7506, 2011. Sections used: 2.3, 2.3.1, 3.2.1. Read from https://www.csa.iisc.ac.in/~raghavan/CleanedPods2021/crdt-shapiro-2011-techreport.pdf. The official archive is https://hal.inria.fr/inria-00555588
- [S10] P. Bailis, A. Fekete, M. J. Franklin, A. Ghodsi, J. M. Hellerstein, I. Stoica, "Coordination Avoidance in Database Systems", PVLDB 8(3), 2014. Sections used: 1, 3, 5 (Uniqueness, Claims 3 and 4). https://www.vldb.org/pvldb/vol8/p185-bailis.pdf
- [S11] Course slides, Conferencia 1 (Sistemas Distribuidos 2026): coordination, replication, fault tolerance and CAP.
- [S12] Course slides, Conferencia 3, "El Nodo y sus Fronteras". Block 7 (the frontier between local and distributed: two leaders), block 8.5 (failure domains and replica design), block 9 (termination as a protocol).
- [S13] Course slides, Conferencia 4, "Comunicación en Sistemas Distribuidos": idempotence and exactly-once as a software construction.
- [S14] P. Mockapetris, "Domain Names - Concepts and Facilities", RFC 1034, 1987. Section 4.3.5. https://www.rfc-editor.org/rfc/rfc1034.txt
- [S15] P. Mockapetris, "Domain Names - Implementation and Specification", RFC 1035, 1987. Sections 3.3.13, 6.1.2. https://www.rfc-editor.org/rfc/rfc1035.txt
- [S16] R. Elz, R. Bush, "Clarifications to the DNS Specification", RFC 2181, 1997. Section 10.1. https://www.rfc-editor.org/rfc/rfc2181.txt
