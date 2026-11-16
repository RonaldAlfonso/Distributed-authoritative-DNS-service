# Managed DNS services and replicated stores

| Field | Value |
|-------|-------|
| Type | managed DNS services and replicated stores |
| Version surveyed | Documentation pages and one blog post, read on 2026-11-15 (see [Sources](#sources)) |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Pending (pull request review) |
| Issue | SA-04 |

## Scope and conventions

The study follows the [survey template](_template.md). It has five entries:

| Entry | System | Why it is here |
|-------|--------|----------------|
| E1 | Cloudflare Authoritative DNS | Named in the P18 catalog as the architectural reference |
| E2 | Amazon Route 53 | The second managed service asked for by the plan, with public change-propagation semantics |
| E3 | etcd | A Raft store with explicit linearizable and serializable reads |
| E4 | Consul | A Raft store whose own DNS interface is documented |
| E5 | ZooKeeper | A replicated store with a documented client-visible consistency model |

- **Published and inferred are kept apart.** `[S3 §x]` marks something the source states. `[inferred: ...]` marks our reasoning from published facts. For the two managed services, each entry also lists what the sources read do **not** say.
- Managed services are described from public information only. Nothing here comes from inside knowledge, and no service was tested.
- The sources are living documentation. They were read on 2026-11-15 and may change. The Cloudflare blog post is dated 2020-03-30 and describes the system as of then.
- Sections of the template that a source does not address say `Not covered in the pages read`. That does not mean the system lacks the feature.
- The related [consensus study (SA-05)](replication-and-failures.md) covers the algorithms. This study covers products that use them.

## 1. Summary of the study

- **Every system here separates a path that accepts changes from a path that answers reads.** Writes go through one ordering point: an elected data center (Cloudflare) [S2], a control plane in one region (Route 53) [S6], or a Raft leader (etcd, Consul) [S7; S12]. Reads are served from local copies [S2; S6; S9; S10; S13].
- **For DNS, the production choice is local, possibly stale reads.** Consul's DNS interface uses stale reads by default so that any server can answer, even without a leader [S10]. Cloudflare reads from a local database at each machine [S2]. Route 53's data plane keeps answering while its control plane is impaired [S6].
- **A bound on staleness is rarely enforced.** ZooKeeper states a time bound of tens of seconds, or the client detects an outage [S14]. Consul can bound staleness, but its default is about ten years and the documentation warns that a bound can turn overload into an outage [S10; S11]. etcd's serializable reads state no bound [S7].
- **Route 53 gives the clearest published model of "accepted" and "visible"** for DNS changes: a change ID, a status of PENDING until all authoritative servers have it and INSYNC afterwards [S4; S5].
- **Cloudflare publishes the design most similar to our recommendation:** one elected data center orders writes into a sequence-numbered log, replicas fan out from it, lost updates are detected by sequence gaps, and replicas resynchronize from the log or a snapshot [S2].
- **A leader on the minority side of a partition steps down in etcd** [S8]. This answers part of the open question of SA-05.

## 2. Entries

### E1. Cloudflare Authoritative DNS

| Field | Value |
|-------|-------|
| Type | managed authoritative DNS service |
| Version surveyed | Documentation pages updated between April and August 2026 [S1; S3]; Quicksilver blog post of 2020-03-30 [S2] |

**What the sources publish, infer and leave out**

| Published | Inferred | Not published in the pages read |
|-----------|----------|---------------------------------|
| Cloudflare DNS is an authoritative DNS service [S1]. Configuration changes, including DNS changes, reach 200 cities in 90 countries within seconds [S2]. A replicated key-value store, Quicksilver, distributes them with a sequence-numbered log [S2]. Zone transfers with AXFR, IXFR, NOTIFY and TSIG are supported for multi-provider setups [S3] | The DNS records are part of what Quicksilver distributes, because the post names a "DNS database" and DNS reads [S2]. "Accepted" is the write at the ordering data center and "visible" is the application on each machine [inferred: S2] | How the DNS server answers a query. What it answers when a data center is cut off. How duplicated administrative operations are handled. Any guarantee for DNS answers beyond "within seconds" |

**Summary.** Cloudflare presents its DNS as a fast, resilient and easy-to-manage authoritative service [S1]. The only internals found in public sources are about the system that distributes configuration to every machine, Quicksilver [S2].

**Architecture** (all from [S2] unless noted).

- Every machine serving traffic has its own copy of the configuration, in an embedded LMDB database [S2].
- Before Quicksilver, the system was built on Kyoto Tycoon. Central web services wrote to root nodes, which distributed values to management nodes in every data center, and each server eventually got its own copy [S2].
- In the old system, a read from the store was on the critical path of every DNS or HTTP request, so a store outage became a service outage [S2].
- Separate store instances are used for different kinds of data. A DNS records instance was kept apart from Page Rules [S2].

**Replication** (from [S2]).

- Replication is a fan-out: nodes query main nodes, which query top-mains for the latest updates.
- The protocol carries a **monotonically increasing sequence number**, so a lost update is detected when a message is not exactly one higher than the last one seen. The authors note that this is simply a log.
- The system does not need global writes. One data center is elected to aggregate writes and keep the counter monotonic.
- A unique ID per database prevents a replica of one kind of data from receiving another's changes, and a random process ID prevents a node from replicating from itself.
- Updates in a 500 ms window are batched into one disk write. The transaction log is stored inside the same database as the data, so the log entry and the update commit together. An incremental hash in the log protects against lost or misordered messages. A checksum per key-value pair checks reads.
- New machines start from a snapshot and then follow the log. Secondary main nodes keep a longer history so a machine can be offline for a full week and still resynchronize.

**Flow of a change.**

1. A customer changes a DNS record. Central services accept it [S2].
2. The elected data center puts it in the sequence-numbered log [S2].
3. The change fans out to main nodes in each data center, and each machine fetches it [S2].
4. **Accepted** at step 2 and **visible** on a machine when it has applied the log entry [inferred: S2]. The post states the total as "within seconds" [S2].

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash or absence | On return it resumes from the log. After up to a week offline it can still resynchronize from secondary mains [S2] | Not covered in the pages read |
| Failure of the ordering data center | Not published. The old system could not survive the failure of its top root node without "some amount of configuration propagation delay" [S2] | Not published |
| Crash in the middle of a change | The log entry and the update commit in one transaction [S2] | Not covered |
| Network partition | Not published. A replica that missed updates detects the gap through the sequence number [S2] | Not published |
| Lost, duplicated or delayed messages | A gap in sequence numbers reveals a lost update. The incremental hash reveals misordering [S2] | Not covered |
| Node returning after a long absence | If it is behind more than a main node's history, it needs a larger changeset from a node with longer history, or a snapshot [S2] | Not covered |
| Retry of an administrative operation | Not published | Not published |
| Two concurrent administrative changes | One ordering data center gives a total order [inferred: S2] | Not published |

**Lessons from the old system** (published, [S2]). The Kyoto Tycoon replication was based only on timestamps. If an entry was missed without notice the timestamp kept advancing, and logs removed by garbage collection left a replica silently inconsistent. After an unexpected stop it could replay days of old log, and "values written days ago could be made visible again". This is a published account of why best-effort replication was replaced.

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | One elected data center aggregates writes [S2] |
| C2 | Accepted vs. visible | Not published for DNS. Changes reach all machines "within seconds" [S2] |
| C3 | Consistency | Replicas follow an ordered log and reads are local [inferred: S2] |
| C4 | Failure and partition behavior | Not published. Lost updates are detected by sequence gaps [S2] |
| C5 | Node recovery | Log replay, longer history on secondary mains, snapshots [S2] |
| C6 | Idempotency | Not published for administration. The replication stream is protected by sequence numbers and a hash [S2] |
| C7 | Admin security | Not published for the administrative API. Zone transfers use TSIG, one per peer [S3] |
| C8 | Observability | Replication lag measured with a heartbeat written at the top of the tree [S2] |

### E2. Amazon Route 53

| Field | Value |
|-------|-------|
| Type | managed authoritative DNS service |
| Version surveyed | API reference and developer guide pages as of 2026-11-15 [S4; S5; S6] |

**What the sources publish, infer and leave out**

| Published | Inferred | Not published in the pages read |
|-----------|----------|---------------------------------|
| Change batches are transactional, all or none [S4]. A change has a status of PENDING until it has propagated to all Route 53 DNS servers for the hosted zone, then INSYNC. This generally takes under 60 seconds [S4; S5]. In a regional impairment, queries keep working while changes may be stranded [S6] | During PENDING some servers have the change and others do not [inferred: S5]. ChangeResourceRecordSets has no client-supplied idempotency token [inferred: none appears in the request description read] | How the authoritative servers store and replicate data. What a server does with stale data. The "Resilience in Route 53" page, which the recovery page refers to, was not read |

**Summary.** Route 53 accepts changes through an API and propagates them to its authoritative servers. It publishes the status of each change [S4; S5].

**Architecture.**

- A **control plane** accepts changes. A **data plane** answers queries. The documentation says query resolution continues normally during a regional impairment of the control plane [S6].
- Changes to public hosted zones are accepted in the US East (N. Virginia) Region. With the accelerated recovery feature enabled, they are copied to US West (Oregon) [S6].
- If Route 53 cannot process a request before the next one for the same hosted zone arrives, it rejects the later requests with HTTP 400 `PriorRequestNotComplete` and recommends retrying after waits of increasing length [S4 Errors]. So it handles one change request per hosted zone at a time [inferred: S4 Errors].

**Replication.** A change is propagated to all authoritative servers managing the hosted zone [S4]. The mechanism is not published.

**Flow of a change.**

1. The client sends a change batch. Route 53 validates it and applies all of it or none of it [S4].
2. It returns a change ID and the status PENDING, the initial status of every batch [S4; S5].
3. **Accepted** when the control plane takes the change. With accelerated recovery, accepted in one region and then copied to another [S6].
4. **Visible everywhere** when GetChange returns INSYNC, which means the change reached all Route 53 DNS servers for the zone [S5]. For accelerated recovery, INSYNC also means it was copied to the second region [S6].

**Operations** (from [S4]). CREATE makes a record set. DELETE needs the same values the record set was created with. UPSERT creates the record set if it does not exist and updates it if it does. Deleting the same record set twice in one batch returns `InvalidChangeBatch`. Record sets can also be protected against changes.

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash | Not published | Not published |
| Control plane region fails | Without accelerated recovery, the pages read do not describe a path for changes. With it, Route 53 fails over within 60 minutes and routes control requests to the second region [S6]. Only some API methods work during failover; creating or deleting hosted zones does not [S6] | Queries continue normally [S6]. Changes wait for failover |
| Crash in the middle of a change | A change accepted in the failed region but not yet copied is a "stranded change". GetChange can show PENDING, and after failover returns `NoSuchChange`. The client should resubmit [S6] | The administrator must notice and resubmit |
| Network partition | Not published | Not published |
| Lost, duplicated or delayed messages | Not published | Not published |
| Node returning after a long absence | Not published | Not published |
| Retry of an administrative operation | UPSERT creates the record set or updates it, so repeating it leaves the same record set [inferred: S4]. Deleting the same record set twice in one batch is an error [S4]. After a timeout the client can poll GetChange with the change ID [S5] | Not covered in more detail |
| Two concurrent administrative changes | A request that arrives while another for the same zone is in progress can be rejected with `PriorRequestNotComplete` [S4] | The second administrator is told to retry |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | The control plane of one region, with an optional copy in a second [S6] |
| C2 | Accepted vs. visible | Explicit: PENDING until all authoritative servers have it, then INSYNC, generally under 60 seconds [S4; S5] |
| C3 | Consistency | Not published for queries. Different servers can differ while PENDING [inferred: S5] |
| C4 | Failure and partition behavior | The data plane keeps answering during a control plane regional impairment [S6] |
| C5 | Node recovery | Not published |
| C6 | Idempotency | Transactional batches, UPSERT, change IDs. No idempotency token read [S4; S5] |
| C7 | Admin security | Not covered in the pages read |
| C8 | Observability | GetChange returns the status and submission time of a change. A message on the AWS Health Dashboard marks the end of a failover [S5; S6] |

### E3. etcd

| Field | Value |
|-------|-------|
| Type | replicated key-value store based on Raft |
| Version surveyed | etcd documentation v3.5 [S7; S8; S9] |

**Summary.** etcd is a consistent and durable key-value store with strict serializability for its key-value operations [S7]. Its leader-based consensus is Raft [S9].

**Architecture.**

- A cluster elects one leader. Requests that need consensus sent to a follower are forwarded to the leader [S9].
- Quorum is (n/2)+1. An odd number of members is recommended. Five members tolerate two failures and no more than seven are advised [S9].
- Every modifying operation gets one increasing **revision**, which can be used as a logical clock for the store [S7].
- Disk latency counts toward leader liveness: a leader that takes too long to fsync a log update is "effectively unavailable" and can lose leadership [S9].

**Replication.** The leader replicates through consensus. An operation is "completed" when committed through consensus and permanently stored [S7].

**Flow of a change.**

1. The client sends the write. A follower forwards it to the leader [S9].
2. The leader gets it committed through consensus. **Accepted and visible** to linearizable reads when completed [S7].
3. A client that times out or loses its connection cannot know the outcome. etcd may abort operations during a leader election and does not send abort responses [S7].
4. Watchers receive events ordered by revision, with all events of one operation together [S7].

**Behavior under failure** (from [S8] unless noted).

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica (follower) crash | With fewer than half of the followers failed, the cluster keeps working | Clients lose connections to failed members and should reconnect to others |
| Leader crash | A new leader is elected after about an election timeout. No writes are processed during the election. Writes sent to the old leader but not committed may be lost. No committed write is lost | Some writes time out after a leader change |
| Crash in the middle of a change | As above: uncommitted entries can be rewritten by the new leader | The client cannot tell whether the write happened [S7] |
| Network partition | The majority side keeps working and the minority side is unavailable. **The leader on the minority side steps down.** There is no split brain because members are changed only with majority approval | Minority side unavailable. After the partition clears, the minority recovers its state |
| Majority failure | No writes. The cluster recovers when a majority is available again | Writes unavailable |
| Lost, duplicated or delayed messages | Not covered in the pages read | Not covered |
| Node returning after a long absence | The minority side automatically recognizes the leader and recovers its state [S8]. The FAQ mentions a snapshot command for backups [S9] | Not covered in more detail |
| Retry or concurrent changes | No deduplication facility appears in the pages read [inferred]. Transactions are atomic [S7] | Not covered |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | The Raft leader; followers forward [S9] |
| C2 | Accepted vs. visible | Completed when committed through consensus [S7] |
| C3 | Consistency | Linearizable by default. Serializable reads "may access stale data with respect to quorum" and are cheaper [S7]. A serialized read can be served by any member [S9] |
| C4 | Failure and partition behavior | Majority side available, minority unavailable, minority leader steps down [S8] |
| C5 | Node recovery | The minority recovers its state after a partition [S8] |
| C6 | Idempotency | Operation outcome is uncertain on timeout [S7] |
| C7 | Admin security | Not covered in the pages read |
| C8 | Observability | Revisions act as a logical clock [S7]. Watch events usually arrive within about 10 ms in a healthy cluster, with no limit in an unhealthy one [S7] |

### E4. Consul

| Field | Value |
|-------|-------|
| Type | service discovery and configuration store based on Raft |
| Version surveyed | Consul documentation pages as of 2026-11-15, version not stated on the pages [S10; S11; S12] |

**Summary.** Consul replicates its state across servers with a consensus protocol. One server is elected leader. It has a documented DNS interface, which makes it the closest published example of DNS reads from a Raft store [S10; S12].

**Architecture.**

- Raft: log entries are the unit of work. A quorum is a majority of the peer set. Three or five servers are recommended for production [S12].
- The leader accepts new log entries, writes them durably and replicates them. An entry is committed when it is durable on a quorum, and writes block until it is committed and applied [S12].
- Followers can have a stale view because a change takes time to propagate [S10].

**Read modes** (from [S10]).

| Mode | Behavior | Cost |
|------|----------|------|
| stale | Any server answers, leader or not. **Consul DNS queries use it by default.** Results are generally consistent to within 50 ms of the leader, with no upper limit. A cluster without quorum can still answer | Fast and scalable, more likely stale |
| default | The leader answers. There is a small window after a leader change in which the old leader may answer with stale values | Fast reads |
| consistent | The leader verifies with a quorum that it is still the leader | An extra round trip |

**Bounding staleness for DNS** (from [S10; S11]).

- `dns_config.allow_stale` is on by default. `dns_config.max_stale` defaults to a near-indefinite threshold of ten years, "to allow DNS queries to continue to be served in the event of a long outage with no leader" [S11].
- When an agent is behind the leader by more than `max_stale`, the request is forwarded to the leader and handled in default mode [S10].
- The documentation cautions that configuring `max_stale` "may result in a prolonged outage" if servers are overloaded, because it turns cheap stale reads into more expensive reads. It advises using it only when unavailability is preferable to results that are too stale [S10].
- A telemetry counter, `consul.dns.stale_queries`, counts DNS queries answered with data more than 5 seconds stale [S11].

**Flow of a change.** A client writes through a server. The leader appends, replicates and, once a quorum has it durably, commits and applies it [S12]. **Accepted** after commit and apply. **Visible on a follower** when it applies the entry [S10; S12].

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash | Raft tolerates failures while a quorum is available. Three servers tolerate one failure and five tolerate two [S12] | Not covered in more detail |
| Leader crash | A new leader is elected when a candidate gets a quorum of votes [S12]. During the election the old leader may answer default reads with stale values [S10] | Brief window of possible stale default reads |
| Crash in the middle of a change | Not covered in the pages read | Not covered |
| Network partition, no quorum | No new log entries can be committed and the cluster is unavailable for writes. Manual intervention is typically needed to re-establish a leader [S12]. Stale reads can still be answered [S10] | DNS keeps answering from stale data; writes fail |
| Lost, duplicated or delayed messages | Not covered in the pages read | Not covered |
| Node returning after a long absence | Not covered in the pages read | Not covered |
| Retry or concurrent changes | Writes all follow consistent mode [S10]. No deduplication facility in the pages read | Not covered |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | The elected Raft leader [S12] |
| C2 | Accepted vs. visible | Committed when durable on a quorum and applied. Followers lag [S10; S12] |
| C3 | Consistency | Three read modes. DNS reads are stale by default [S10] |
| C4 | Failure and partition behavior | Without quorum, writes stop and stale reads continue [S10; S12] |
| C5 | Node recovery | Not covered in the pages read |
| C6 | Idempotency | Not covered in the pages read |
| C7 | Admin security | Not covered in the pages read |
| C8 | Observability | A counter for DNS answers more than 5 seconds stale [S11] |

### E5. ZooKeeper

| Field | Value |
|-------|-------|
| Type | replicated coordination service |
| Version surveyed | ZooKeeper "current" documentation [S13; S14] |

**Summary.** ZooKeeper is replicated over an ensemble of servers. As long as a majority is available, the service is available [S13]. It has the most carefully stated client-visible consistency model of the four stores [S14].

**Architecture.**

- Each server keeps an in-memory image of the state with transaction logs and snapshots in persistent storage. Writes are logged to disk before they are applied [S13].
- A client connects to one server. **Read requests are served from that server's local replica.** Write requests go through an agreement protocol, forwarded to a single leader [S13].
- A custom atomic messaging protocol ensures the local replicas never diverge [S13].
- It works best on read-dominant workloads, at ratios of around 10:1 [S13].

**Guarantees** (from [S14]).

| Guarantee | Statement |
|-----------|-----------|
| Sequential consistency | Updates from a client are applied in the order sent |
| Atomicity | Updates succeed or fail, with no partial results |
| Single system image | A client sees the same view whichever server it connects to, and never an older view even after failing over with the same session |
| Reliability | An applied update persists until overwritten. On a communication error or timeout the client does not know whether the update was applied |
| Timeliness | The client's view is up to date within a time bound, on the order of tens of seconds. Either changes are seen within the bound or the client detects a service outage |

ZooKeeper does **not** guarantee simultaneously consistent views for two clients. One client can read the old value after another has already updated it [S14].

**Flow of a change.** The write goes to the leader, which turns it into a transaction describing the new state. Followers agree on it and each applies it [S13]. **Visible** on a server when it applies the transaction. A reading client may see older data until then [S14].

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash | The service stays available while a majority remains [S13] | Not covered in more detail |
| Leader crash | The messaging layer replaces leaders and syncs followers with leaders [S13] | Not covered in more detail |
| Crash in the middle of a change | Updates seen by a client are never rolled back when recovering from server failures [S14] | An update with no successful return code has an unknown outcome [S14] |
| Network partition | A partitioned client searches for another server and reconnects, or its session expires [S14] | Timeliness: changes within the bound, or the client detects an outage [S14] |
| Lost, duplicated or delayed messages | Not covered in the pages read | Not covered |
| Node returning after a long absence | Followers are synced with the leader [S13] | Not covered |
| Retry or concurrent changes | Updates from one client are ordered. Atomic updates [S14] | Not covered |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | The leader; followers forward [S13] |
| C2 | Accepted vs. visible | Applied by agreement. A client's reads can lag [S13; S14] |
| C3 | Consistency | Sequential consistency, single system image, timeliness. No simultaneous cross-client views [S14] |
| C4 | Failure and partition behavior | Available with a majority. A cut-off client detects an outage within the bound [S13; S14] |
| C5 | Node recovery | Followers sync with the leader [S13] |
| C6 | Idempotency | Outcome unknown on timeout [S14] |
| C7 | Admin security | Each znode has an ACL [S13] |
| C8 | Observability | Not covered in the pages read |

## 3. What read guarantees an authoritative DNS needs

These conclusions are our reasoning from the published facts above.

1. **A query must not need consensus.** Every system studied answers read-heavy traffic from local replicas: Cloudflare from a local database [S2], Route 53 from a data plane that survives control plane failures [S6], Consul DNS from any server [S10], ZooKeeper from the local replica [S13] and etcd with serializable reads [S9]. Consensus on every query would make the DNS depend on a quorum [inferred: S10, S12].
2. **Staleness must be defined and has to be bounded in our design.** ZooKeeper states a bound with an outage signal [S14]. Consul exposes a bound but defaults to about ten years and warns against using it [S10; S11]. etcd states none [S7]. R6.2 and R7 of the [requirements](../requirements/requirements-and-scope.md) ask for exactly this, so the bound and the outage rule are our decision (DS-02). The Consul warning matters: a bound can convert overload into unavailability [S10].
3. **The visible bound is longer than the node bound.** A resolver may keep a record for its TTL after the server changed [S16 §4.1.3], and a negative answer for the SOA-derived negative TTL [S15 §3, §5]. A client can see an old value for roughly the node staleness bound plus the TTL [inferred: S15; S16].
4. **Monotonic reads across servers cannot be promised to a DNS client.** ZooKeeper's single system image relies on a session [S14]. A DNS resolver has no session and may pick any name server [inferred: DNS is a stateless query protocol]. What a node can promise is that its own answers never go back to an older zone version, and that they never mix versions, which also matches R5.3.
5. **Writes need one ordering point and an acknowledgment that says what it means.** Route 53 returns a change ID and a status [S4; S5], etcd defines "completed" as committed through consensus [S7], and Consul blocks writes until committed and applied [S12]. All of them admit that a client can be unsure after a timeout [S7; S14], which is why R9 asks for operation IDs.
6. **A node cut off from a majority should stop answering after a bound.** The sources show a spectrum from "answer forever" (Consul default) to "answer within a bound or signal an outage" (ZooKeeper). R6.2 and R8.3 point to the second, and it is DS-02's decision.
7. **The ordering point must not be stuck on the minority side.** etcd's leader on the minority side steps down [S8]. For P18, a follower that only reaches a deposed leader must not look fresh. This closes the question left open in SA-05 [inferred: S8].

## 4. What this teaches us for P18

**Adopt**

- **A sequence-numbered log with gap detection, an incremental hash, snapshots and a longer history on some nodes** for catch-up (C5, C6) [S2].
- **A heartbeat written by the ordering node, with each replica computing the lag** as the way to measure propagation and lag for R10 (C8) [S2].
- **A change ID returned at acceptance and a status query, with states equivalent to PENDING and INSYNC** per change and per node (C2, C8) [S4; S5].
- **Transactional change batches**, so a zone is never partly changed (C2, C6) [S4].
- **Separate the path that accepts changes from the path that answers queries**, so queries continue when administration is unavailable (C4) [S6].
- **A counter of answers served with data older than a threshold**, as Consul does (C8) [S11].
- **One change at a time per zone**, with a clear error for a request that arrives during another (C1, C6) [inferred: S4].
- **A published definition of "stale" with a time bound and an outage signal**, in the style of ZooKeeper's timeliness (C3, C4) [S14].
- **A revision number as a logical clock of the store**, which in P18 is the zone version (C2, C8) [S7].

**Discard**

- **Best-effort replication based only on timestamps** (C5): Cloudflare reports that it silently lost entries and replayed old ones [S2].
- **A control plane in one region with an asynchronous copy** (C2, C4): it produces "stranded changes" that the client has to resubmit [S6]. P18 wants an accepted change to survive a minority failure (R5.2).
- **An effectively unbounded staleness default** (C3): it conflicts with R6.2 [S11].

**Open question**

- **The default policy when a node is outside its staleness bound** (C4, DS-02): answer from stale data, answer with an error, or refuse. The sources show both extremes and none of them tested a guarantee equivalent to R8.3.
- **How many changes to keep for incremental catch-up** (C5): Cloudflare keeps about a week on some nodes [S2]. The right value for zones of a few thousand records is for DS-03 to decide.

## 5. Open questions of the study

- **Cloudflare and Route 53 are described from public information only.** The data plane internals, the behavior under partitions and the handling of repeated operations are not published in what was read. The "Resilience in Route 53" page, referenced by the recovery page, was not read. Cloudflare's later Quicksilver v2 series was not read.
- **No system was tested.** The statements about etcd and Consul come from their documentation and not from experiments.
- **Security (C7) is thinly covered.** Only the TSIG use in Cloudflare's zone transfers and ZooKeeper's ACLs appear. etcd and Consul authentication were not read.
- **The Consul documentation pages carry no version.** They describe the current documentation on the access date.
- **Google Cloud DNS** and other managed services were not surveyed. The P18 catalog names only Cloudflare.

## Sources

All accessed 2026-11-15. Each is cited as `[S<n> §<section or heading>]` or `[S<n>]` when the page is short. All are the vendors' own documentation or blog, except the RFCs.

- [S1] Cloudflare, "Cloudflare DNS", developers documentation, page last updated 2026-08-14. https://developers.cloudflare.com/dns/
- [S2] Cloudflare, "Introducing Quicksilver: Configuration Distribution at Internet Scale", Cloudflare Blog, published 2020-03-30. Headings used: introduction, "The Best Effort Replication Protocol", "Transaction Logs". https://blog.cloudflare.com/introducing-quicksilver-configuration-distribution-at-internet-scale/
- [S3] Cloudflare, "DNS Zone transfers" (page updated 2026-07-24) and "Cloudflare as Primary" (updated 2026-04-16), developers documentation. https://developers.cloudflare.com/dns/zone-setups/zone-transfers/ and https://developers.cloudflare.com/dns/zone-setups/zone-transfers/cloudflare-as-primary/
- [S4] Amazon Web Services, "ChangeResourceRecordSets", Amazon Route 53 API Reference. Headings used: "Change Batches and Transactional Changes", "Create, Delete, and Upsert", "Change Propagation to Route 53 DNS Servers", "Errors". https://docs.aws.amazon.com/Route53/latest/APIReference/API_ChangeResourceRecordSets.html
- [S5] Amazon Web Services, "GetChange", Amazon Route 53 API Reference. https://docs.aws.amazon.com/Route53/latest/APIReference/API_GetChange.html
- [S6] Amazon Web Services, "Enabling accelerated recovery for managing public DNS records", Amazon Route 53 Developer Guide. https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/accelerated-recovery.html
- [S7] etcd, "etcd API guarantees", documentation v3.5. https://etcd.io/docs/v3.5/learning/api_guarantees/
- [S8] etcd, "Failure modes", documentation v3.5. https://etcd.io/docs/v3.5/op-guide/failures/
- [S9] etcd, "FAQ", documentation v3.5. https://etcd.io/docs/v3.5/faq/
- [S10] HashiCorp, "Consistency Modes", Consul documentation (API). https://developer.hashicorp.com/consul/api-docs/features/consistency
- [S11] HashiCorp, "Scale Consul DNS" (section "Stale reads"), Consul documentation. https://developer.hashicorp.com/consul/docs/discover/dns/scale
- [S12] HashiCorp, "Consensus protocol", Consul documentation. https://developer.hashicorp.com/consul/docs/concept/consensus
- [S13] Apache ZooKeeper, "ZooKeeper: A Distributed Coordination Service for Distributed Applications" (overview). https://zookeeper.apache.org/doc/current/zookeeperOver.html
- [S14] Apache ZooKeeper, "ZooKeeper Programmer's Guide", section "Consistency Guarantees". https://zookeeper.apache.org/doc/current/zookeeperProgrammers.html
- [S15] M. Andrews, "Negative Caching of DNS Queries (DNS NCACHE)", RFC 2308, 1998. Sections 3 and 5. https://www.rfc-editor.org/rfc/rfc2308.txt
- [S16] P. Mockapetris, "Domain Names - Implementation and Specification", RFC 1035, 1987. Section 4.1.3 (TTL). https://www.rfc-editor.org/rfc/rfc1035.txt
