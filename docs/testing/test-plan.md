# Test and evaluation plan

| Field | Value |
|-------|-------|
| Status | **Accepted** and in use: every scenario and experiment here runs, and the runs are in [results](results.md) |
| Issue | TS-01 |
| Depends on | [semantics](../design/semantics.md) (DS-02), [ADR 0001](../adr/0001-replication-and-failure-model.md), [data, persistence and security](../design/data-persistence-security.md), [architecture](../architecture/architecture.md) |
| Date | 2026-11-17 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | The other member, on each pull request that changed it |

This plan decides how the system will be shown to meet what it claims. It lists the claims, the tests that check each one, the failure scenarios with their expected results, the design of the fault injector, and the experiments that produce the numbers the catalog asks for (propagation, availability, failures and recovery).

## 1. Conventions

- **Tags.** `Rn` is a requirement of the [requirements document](../requirements/requirements-and-scope.md). `Bn` is a behavior of the [DNS standards survey](../state-of-the-art/dns-standards.md). `[DS-02 x]`, `[DS-03 x]`, `[ADR x]` and `[AR x]` point to sections of those documents. `[measured]` was observed in an earlier experiment. `[proposal]` is a value or a choice for the team to confirm.
- **Pass thresholds are proposals.** Every number that decides pass or fail comes from the parameters of DS-02 and from the spike. It is to be adjusted after the first measured runs, and the change is recorded in this file.
- **IDs.** `DNS-nn` conformance cases, `SC-nn` failure scenarios, `SEC-nn` security cases, `INV-n` invariants, `EXP-n` experiments.

## 2. Principles

1. **Black box first** (ADR 0002, rule P10). A test talks to a node only through DNS (`dig` and byte-level golden vectors), the administrative interface and the status view. It does not call functions of the core. The same test must run against the Python version and the Go version.
2. **One scenario, three levels** [AR 7]. The same scenario file runs on the simulator (level 2) and on real nodes (level 3): the processes of the service, `python -m p18.adapters.server`, on this machine, with the standard library only. Ray actors are an older level-3 harness (`--backend ray`) and are not part of the service. Level 1 holds the pure tests.
3. **Every failure has a seed or a script.** A run is described by a scenario file and a seed. The simulator gives the same result every time. At level 3, the script and the log of every injected fault are saved, and a failure is repeated by running the file again.
4. **Safety is checked on every run.** The invariants of section 6 are evaluated over the recorded history of each run, not only at the end.
5. **Measure and report, do not promise.** The catalog gives no performance target. Experiments report percentiles and the conditions, and the thresholds of section 8 are acceptance limits for our own design.

## 3. What is claimed and how it is checked

| Req | Claim | Test group | Levels | Oracle |
|-----|-------|------------|--------|--------|
| R1 | Zones can be created, changed and deleted. Invalid ones are rejected | DNS-40 to 44, SC-04 | 1, 3 | Administrative interface plus `dig` on every node |
| R2 | The six record types and SOA are served with the right data and TTL | DNS-01 to 07 | 1, 3 | `dig` and golden vectors |
| R3 | Standards-compliant authoritative answers from several nodes | DNS-01 to 39, EXP-7 | 1, 3 | `dig`, golden vectors, and BIND as a differential oracle (section 4.3) |
| R4 | The administrative interface is protected | SEC-01 to 09 | 1, 3 | Crafted HTTP requests and the audit file |
| R5 | Accepted and visible are defined and observable | SC-01 to 08, INV-1 to 4, EXP-1 | 2, 3 | History of operations and of SOA serials per node |
| R6 | Behavior when nodes fail matches the table of DS-02 section 6 | SC-01, 02, 05, 08, 11, INV-5 | 2, 3 | `dig` answers compared with the table |
| R7 | Stale, divergent and unreachable states are detected and explained | SC-05, 08, 10, INV-6 | 2, 3 | Status view and logs |
| R8 | A node recovers and says when it is ready | SC-01, 07, 08, 09, EXP-3 | 2, 3 | Status view, `dig`, recovery time |
| R9 | Repeated and concurrent operations are defined | SC-03, 04, INV-2 | 1, 2, 3 | Administrative interface and final state |
| R10 | Metrics and logs allow the study of propagation, availability, failures and recovery | EXP-1 to 6 | 2, 3 | The experiments compute everything from the logs and metrics only |

## 4. DNS conformance

### 4.1 Cases

All cases use one zone `example.test.` with the SOA, two NS records, and the records named in the case. The expected result is the same on every node that is Fresh. Delegation, wildcards and class other than IN are out of scope [RQ-01 section 5], so B9, B10 and the positive part of B21 have no case.

| ID | Behavior | Query | Expected |
|----|----------|-------|----------|
| DNS-01 | B1, B4, B5, R2 | A of a name with two A records | NOERROR, AA, both records in the answer, the stored TTL |
| DNS-02 to 06 | R2 | AAAA, MX, NS, TXT, SOA of names that have them | NOERROR, AA, the stored data. MX preference and target, TXT strings and SOA fields exact |
| DNS-07 | B11 | CNAME query on a CNAME name | The CNAME only |
| DNS-08 | B11 | A query on a name with a CNAME to an A name in the zone | CNAME and the A records, in that order |
| DNS-09 | B11 | A chain of 3 CNAMEs | All records of the chain in the answer |
| DNS-10 | B11 [proposal] | Two CNAMEs that point to each other | SERVFAIL after at most 16 steps. The server does not hang |
| DNS-11 | B7, B8 | A query on a name that has only TXT | NOERROR, empty answer, SOA in authority with TTL = min(SOA TTL, MINIMUM) |
| DNS-12 | B6, B8 | A query on a name that does not exist | NXDOMAIN, AA, SOA in authority |
| DNS-13 | B18, R3.6 | A query with the name in mixed case | The same answer as for the lower-case name. The case of the stored data is kept. The case of the owner name in the answer is compared with BIND (4.3) |
| DNS-14 | B3, R3.3 | A query for `other.test.` | REFUSED, no AA |
| DNS-15 | B2 | A query with RD set | RA clear, RD ignored, no recursion |
| DNS-16 | B1 | ANY on a name with several types | All record sets of the name [Should: R3.13] |
| DNS-17 | B13 | A record set added with a different TTL in one request | The administrative interface rejects it as one TTL per set (R1.5) |
| DNS-20 | R3.9 | Opcode UPDATE and NOTIFY | NOTIMP |
| DNS-21 | R3.10 | A 5-byte datagram. A header with a QDCOUNT that is too large. A pointer that loops | FORMERR where a reply can be built, and no crash or stall |
| DNS-22 | R3.3 | CH class query | REFUSED |
| DNS-23 | R3.8 | `dig` default query (flags `rd ad`, OPT) | A normal answer. The AD flag is not an error |
| DNS-24 | R3.7 | Query with OPT version 0, and one with version 1, and one with two OPT records | The first gets an OPT in the answer. The second gets BADVERS. The third gets FORMERR |
| DNS-25 | R3.7 | Requested payload of 100 bytes | Treated as 512 |
| DNS-30 | B14, B15 | A TXT set of about 900 bytes over UDP without EDNS | TC set, and the same query over TCP returns the whole set |
| DNS-31 | B15 | A query whose answer fits but whose additional data does not | TC clear |
| DNS-32 | B16 | The same query over TCP, then two queries on one connection | Same answers, two-octet length framing |
| DNS-33 | B16, B25, R3.12 | A TCP client that sends a length and then stops, while `dig` queries run over UDP | The UDP answers keep arriving within 50 ms |
| DNS-34 | B17, R3.11 | A query sent to a node with two addresses | The reply comes from the address that received it, to the source port |
| DNS-35 | R3.12 | A flood that fills the work queue | The extra queries get REFUSED. The queries sent in the same time from another client are still answered, and the administrative interface still works |
| DNS-40 | B22, R1.5 | Create a zone without SOA. A CNAME beside an A record. NS below the apex. A wildcard name | Each is rejected with the code of DS-03 2.2. The previous zone is unchanged |
| DNS-41 | B23, R5.3 | A zone toggled between two states in which a pair of records is always consistent (the A and the TXT carry the same counter), while 8 clients query both names | No client ever sees a pair with different counters |
| DNS-42 | B12 | A name that has a CNAME and then an A is added | Rejected (`cname_conflict`) |
| DNS-43 | R1.3 | Delete the zone | Every node answers REFUSED for its names once the change is visible |
| DNS-44 | R1.1 | Create a second zone while the first is served | Both answer, and queries for the first are not delayed |

### 4.2 Oracles

- **Golden vectors** (T1). Each case with a fixed answer is also a pair of files: the query bytes and the exact response bytes, with the id and the case-sensitive parts marked. They are shared between Python and Go and run at level 1 against the frontend with no replication.
- **`dig`** (T2). The harness runs `dig +norecurse +noall +comments +question +answer +authority +additional` and parses status, flags, sections and the OPT record. It does not parse the text of the human output beyond that. `dig` 9.18 is the version measured in RQ-01.
- **A byte-level client** written with the standard library, for the cases `dig` cannot send: malformed datagrams, two OPT records, opcodes, half-open TCP, floods.

### 4.3 Differential test against BIND [proposal]

The BIND experiment of SA-03 ([bind_experiment.py](../state-of-the-art/experiments/bind-three-nodes/bind_experiment.py)) already runs BIND 9.18 in Docker. For the cases DNS-01 to 13 and 30 to 32, the same zone is loaded in BIND and in a node, and the two answers are compared field by field (RCODE, flags, sections as sets, TTLs, TC). A difference is a bug in one of them and is reviewed by hand. The cases where we chose our own behavior (REFUSED for names outside the zones, DNS-10) are expected to differ and are listed as known differences. This is optional if Docker is not available.

## 5. Failure scenarios

### 5.1 Scenario file

A scenario is a JSON file. A runner executes it on the simulator or on Ray. JSON is chosen because the standard library reads it in both languages. A scenario names, in `fault_ids`, the scenarios of the course's library (F0 to F21) that it exercises, so that results are comparable with other projects; the table is in `docs/testing/scenarios/README.md`.

```json
{
  "name": "SC-05a minority partition with the old leader inside",
  "nodes": 5,
  "params": {"stale_window_ms": 5000},
  "seed": 7,
  "setup": [{"at": 0, "do": "create_zone", "zone": "example.test."}],
  "load": {"writes_per_s": 2, "queries_per_s": 20, "names": ["www.example.test."]},
  "faults": [
    {"at": 3000, "do": "partition", "groups": [["n0","n1"], ["n2","n3","n4"]]},
    {"at": 12000, "do": "heal"}
  ],
  "end": 30000,
  "expect": [
    {"check": "invariants"},
    {"check": "regime", "node": "n0", "between": [3300, 3900], "not": "fresh"},
    {"check": "leader_elected", "among": ["n2","n3","n4"], "within_ms": 3000},
    {"check": "answers", "node": "n1", "from": 3900, "to": 8000, "rcode": "NOERROR", "aa": true, "regime": "stale"},
    {"check": "answers", "node": "n1", "from": 8500, "to": 12000, "rcode": "SERVFAIL", "ede": 24},
    {"check": "converged", "within_ms": 4000, "after": "heal"}
  ]
}
```

The fields are fixed in `docs/testing/scenarios/README.md`. Times are milliseconds from the start, in simulated time at level 2 and in real time at level 3. At level 3 each timing check has a tolerance of one heartbeat (100 ms) plus the observation period [proposal].

### 5.2 Scenarios

Expected results follow DS-02 sections 4 to 6 and the expected outcomes of ADR 0001 section 6. "Fresh", "Stale" and "Expired" are the regimes of DS-02 4.4. Times come from the parameters of DS-02 section 3, with W lowered to 5 s in the scenarios so they stay short.

| ID | Scenario | Faults | Expected | Req |
|----|----------|--------|----------|-----|
| SC-01 | A follower crashes and restarts | `kill` one follower, restart it 2 s later, load keeps running | Group continues. The node is Starting, then Stale, then Fresh after catching up. Its answers during Stale carry AA and an older serial. After Fresh, serials equal on all nodes. No accepted change lost | R3, R6, R8 |
| SC-02 | The leader crashes | `kill` the leader | Followers become Stale within L (300 ms) and keep answering with AA. A new leader is Fresh within E_max + 2H [proposal: 2.5 s]. Writes sent meanwhile are Refused or Unknown. Accepted changes survive. A change only in the old leader's log may vanish and was never Accepted | R5, R6, R8 |
| SC-03 | The administrator retries after a timeout | Drop the reply of an accepted operation (the client gets Unknown), then send it again, and also after a leader change | Second answer is Accepted, marked duplicate, same version. The log has one entry for the ID. The same ID with different content is Refused | R9 |
| SC-04 | Two administrators change the same zone | Two clients send at the same time: a CNAME and an A at one name. Then two writes with `if_version` equal | One is Accepted and the other Rejected (`cname_conflict` or `version_mismatch`), the same on every node | R5, R9.3 |
| SC-05 | Partition, majority and minority | (a) Old leader in the minority of a 5-node group. (b) Leader in the majority. (c) 3 nodes split 2 and 1 | Majority side elects (a) and continues. The minority leader is not current after S (300 ms) and steps down after Q (800 ms) plus a tick. Minority nodes are Stale, then Expired after W with SERVFAIL and EDE 24, and Refuse writes. After healing, they catch up, uncommitted entries of the old leader are discarded, and the term does not rise because of Pre-Vote | R5, R6, R7 |
| SC-06 | Messages lost, duplicated, delayed | Loss 20%, duplicates 5%, delay up to 150 ms, for 60 s under load | No change applied twice or out of order. Final state equal on all nodes. Propagation p99 grows but stays below the threshold of 8.2 for that load | R5, R7, R9 |
| SC-07 | A node crashes in the middle of a change | `crash_at` each point in turn: `before_log_flush`, `after_log_flush`, `before_hardstate`, `after_hardstate`, `before_snapshot`, `after_snapshot` (the file writes, on the simulator and on Ray), and `after_commit` and `after_apply` (the simulator only: they are not file writes) | After recovery, the change is either in every node's state or in none, never partly (DNS-41 pairs). A client that retries with the same ID gets one effect. No `damaged_*` stop, except that a torn final record is truncated | R5, R8 |
| SC-08 | A node returns after a long absence | Down for longer than W, in two variants: with the log still held by the leader, and with a snapshot interval small enough that the log was compacted | On restart the node is Expired and answers SERVFAIL with EDE 24. It catches up by log or by `InstallSnapshot`, then becomes Fresh. Recovery time is recorded | R7, R8 |
| SC-09 | Damaged disk | (a) Cut the last record of the log. (b) Flip a byte in the middle of the log. (c) Damage the newest snapshot. (d) Delete `hardstate` | (a) truncated, normal recovery. (b) node stops with `damaged_log` and the status view says so. (c) older snapshot used. (d) stops with `damaged_hardstate`. No node ever answers from damaged data | R7, R8 |
| SC-10 | A divergent zone | Change one stored record on one node without a new version | Within one heartbeat of the digest the node marks the zone Divergent and answers SERVFAIL with EDE 24 for it only, other zones unaffected. The status view gives the reason. After a snapshot is installed it is Current again | R7 |
| SC-11 | Process pause | `SIGSTOP` a follower for 3 s, then `SIGCONT`. Then the same on the leader. (c) A follower paused for 12 s, so that it wakes to more frames than one turn of its loop takes | A paused follower resumes not Fresh until it hears a leader. A paused leader resumes, finds it has no majority acknowledgements, steps down and does not serve as Fresh. No answer claims Fresh with data older than the slack of INV-6 | R6 |
| SC-13 | A failing and a slow disk | (a) After 5 more writes, every write of a follower fails (`fail_after`). (b) Every flush of a follower takes 250 ms longer (`slow`) | (a) The node stops, says why in its status view, and its data goes Stale and then Expired (SERVFAIL, EDE 24). The others go on. (b) Replication of that node slows and queries are not affected: a slow disk slows replication, never queries [AR 2.2] | R3.12, R7 |
| SC-12 | Overload of one node | Flood one node with queries (DNS-35) and with administrative requests, signed as an administrator who sends too much | That node answers or refuses explicitly every query it reads, and keeps its bounded queues; the administrative flood is refused with 429. Replication and the other nodes are not affected. It recovers when the flood ends. That a full DNS queue is answered REFUSED is checked where the flood is certain to exceed the node (`tests/test_conformance.py`, DNS-35, and the tests of the DNS server) | R3.12 |
| SC-00 | Baseline (F0) | A healthy group of three with writes and queries and no fault | The invariants hold, every node answers with AA in the Fresh regime, a change is visible on every node (p99 at most 500 ms) and the nodes converge |
| SC-15 | A node with an empty disk | In a group of three, cut one node off, let the other two acknowledge changes, kill both, give one of them an empty disk and start it, then start the other | The node with the new disk joins: it gives no vote. The node that was cut off lacks the changes and cannot lead without it, so nobody is elected until the node that holds the changes returns. No Accepted change is lost, and the group converges | R1, R8 |
| SC-14 | Two failures at once | (a) Two followers of a group of five crash at once. (b) The leader and a follower of a group of five crash at once | The service goes on: the three that remain answer with AA, writes are accepted (after an election in (b), within 3.5 s), the leader of (a) stays Fresh, and when the two nodes are started again the group converges. With three of five down there is no majority and the scenario fails (tested) |
| SC-16 | The leader and the administrator's node fail at once | In a group of five, kill the leader and the node the administrator uses together; 50 ms later the administrator sends a write with the failover client (A13), first to its own node | The client finds its node down and the others naming the dead leader, waits, and the write is accepted once by the new leader, with the same ID throughout; the other checks are those of SC-14b | R3, R8 |

All scenarios run at level 2 and at level 3, with three exceptions: the points `after_commit` and `after_apply` of SC-07 exist only in the simulator, and SC-12, SC-13b and SC-16 (a flood, a slow disk, the administrator's failover) need real sockets and time and run only at level 3, on processes (on Ray in Phase 1). SC-11 on a Ray actor is a cooperative pause: the loop and the answers of the node stop and frames wait in its inbox, because a real `SIGSTOP` of a worker would make Ray think it died (this settles [AR Q24]). SC-07 on Ray ends the process at the point, as `kill -9`, and the bytes it had written stay in the page cache: it tests a node that dies there, and the simulator is where the unflushed bytes are lost. The files are in `docs/testing/scenarios/`, with the README that fixes their fields.

### 5.3 Security cases

These need the administrative interface of DS-03 section 8.

| ID | Case | Expected |
|----|------|----------|
| SEC-01 | No signature headers | 401, an audit record with outcome `refused` |
| SEC-02 | A wrong signature, a wrong key ID | 401, same |
| SEC-03 | The body changed after signing | 401 |
| SEC-04 | A time 10 minutes off | 401 `bad_time` |
| SEC-05 | The same signed request sent twice inside the window | Second answer is the recorded outcome of the first, marked duplicate. One log entry |
| SEC-06 | A valid identity writing to a zone it has no grant for | 403, audit record |
| SEC-07 | An identity with `read` only, trying a write | 403 |
| SEC-08 | A body over 256 KiB | 413, nothing parsed |
| SEC-09 | 30 bad requests in a minute from one address | After 20, `rate_limited`. A good request from another address still works |
| SEC-10 | Break the hash chain of `audit.log` by editing one record | The check tool reports the first broken record |

SEC-01 to 09 are black-box tests on one node. SEC-10 is a check of the file. They run at level 3 against a single node, and at level 1 against the administrative module alone.

## 6. Invariants

Checked by the runner over the recorded history of every run, at both levels.

| ID | Invariant | Source |
|----|-----------|--------|
| INV-1 | An Accepted operation is never lost: its effect is in the final state of every node, unless a later Accepted operation replaced it | R5.2, ADR 4.3 |
| INV-2 | An operation ID has one effect, whatever the retries | R9.1 |
| INV-3 | All nodes apply the same operations in the same order. After healing, zone hashes are equal | ADR 4.2 |
| INV-4 | No answer shows part of a change | R5.3 |
| INV-5 | Every response matches the table of DS-02 section 6 for the regime the node reported at that moment | R6.1 |
| INV-6 | A node that is Fresh answers with a serial at least as new as the newest serial committed more than 500 ms earlier. A node that is Stale answers with one at least as new as that committed more than W + 500 ms earlier | DS-02 4.3, 4.4 |
| INV-7 | At most one leader per term, and every leader holds every entry committed in earlier terms | ADR 8.1 |
| INV-8 | The serial of a zone on one node never decreases while the node runs. After a restart it may go back, by no more than the lag of its commit hint: it may not return anything older than what was committed more than τ plus a slack before the last answer it gave | DS-03 3, 6.3 |

At level 2 the invariants INV-1 to 8 are evaluated on the simulator's own state, as in the spike. At level 3 they are evaluated only from observations: the history of client operations with timestamps, the SOA serial and flags of every DNS answer, the status views sampled every 100 ms, and the event logs of the nodes. The serial of the SOA is the zone version modulo 2³², so a client can read the version of any node with a normal DNS query [DS-03 3].

## 7. Fault injector

The injector is a driver that executes the `faults` of a scenario, plus wrappers inside each node. It is **not** a proxy for the traffic between nodes [AR 7].

| Part | Design |
|------|--------|
| Scenario clock | Simulated at level 2. At level 3 the driver uses its monotonic clock and sleeps until each `at` time |
| Commands | `partition`, `isolate`, `heal`, `loss`, `delay`, `duplicate` (transport wrapper; a partition is a `block` on every node). `slow`, `fail_after`, `crash_at` (file store wrapper). `drift`, `pause`, `resume` (clock wrapper). `kill`, `restart` (process control by A3; `stop` and `cont` are the cooperative `pause` and `resume`). `corrupt` (one record of a running node, without a new version) and `damage_disk` (file edits on a stopped node's directory). `reply_loss` (the answer to the administrator is lost). `flood` (a client load) |
| Delivery to a node | At level 3 the wrappers are set by `fault(command)` calls to the actor. They are applied at the next tick of the loop, so a command has an effect within 10 ms |
| Determinism | Level 2: the seed fixes the whole run. Level 3: the random choices of the wrappers (which message is dropped) use a seed written in the scenario, but thread timing is not fixed, so only the order of faults is reproducible |
| Record | Every executed command is written to `faults.jsonl` with its real time and the node |
| Isolation | Each run uses its own data directories under `runs/<id>/`. Nothing is shared between runs |
| Safety of the harness | `kill -9` is applied only to processes of the run, found by the actor handles of A3 |

Random fault sequences (the chaos run of the spike) are a scenario family `SC-90`: a generator writes the faults from a seed into a scenario file. A failing seed becomes a fixed scenario in the repository.

## 8. Metrics and experiments

### 8.1 Metrics

The nodes write structured events (`events.jsonl`) and counters through the sink port [AR 3.1]. The harness uses these names. They are the metrics of R10.1.

| Metric | Source |
|--------|--------|
| Time from Accepted to visible, per node | Client history (the time of the Accepted reply, then the first SOA serial at or above the version on each node, polled every 20 ms) |
| Replication lag in entries, per node | Status view: `commit_index − applied_index`; on the leader `replication` gives the lag of each follower (`GET /v1/metrics`) |
| Zone version per node, role, term, regime, `last_current` | Status view |
| State of each zone, with reason and when it began (R7.1) | Status view `zone_states` (DS-02 4.5) |
| Share of answers with AA, by regime | Counters by RCODE, AA and regime; the node's own total is `queries.aa_share` of `GET /v1/metrics` |
| Propagation of one change, per node | The `op` events: from `appended` on the leader to `applied` on each node, by `op_id` (`python -m p18.adapters.observability`) |
| Time from a fault to a state change | The fault log against the status samples |
| Recovery time | From `restart` to the first status sample that says Fresh |
| Frames dropped, queue sizes, `fsync` time | Counters |

### 8.2 Experiments

Every experiment is repeated, reports p50, p95, p99 and max, and states group size, machine and load. A run on a loaded laptop says so.

| ID | Question | Method | Runs | Pass threshold [proposal] |
|----|----------|--------|------|---------------------------|
| EXP-1 | How long from Accepted to visible? | Write one record every 500 ms for 120 s on 3 and on 5 nodes, idle and with a burst of 20 writes. Poll the serial on every node | Level 2: 100 seeds. Level 3: 5 runs | Idle p99 ≤ 500 ms. Burst p99 ≤ 2 s. For comparison, BIND 9.18 needed 0.0 to 0.6 s idle and 4.4 to 4.9 s for a second change within 5 s [measured: SA-03 X1] |
| EXP-2 | How available are answers during failures? | Under a constant query load of 100 queries per second to every node, run SC-02, SC-05 and SC-08. Count by answer class: authoritative (NOERROR or NXDOMAIN with AA), stale (the same, regime Stale), SERVFAIL, REFUSED, no answer | Level 3: 5 runs each | In SC-02 and SC-05 on the majority side, 0 queries without an answer. Authoritative plus stale answers ≥ 99% of the time before W. SERVFAIL only after W |
| EXP-3 | How long does recovery take? | Restart a node after a pause of 2 s, 10 s and longer than W, with a log of 100, 1000 and 10 000 entries and with a snapshot. Measure restart to Fresh | Level 3: 5 runs each | Log of up to 1000 entries: p99 ≤ 4 s (Ray brings the process back 0.4 to 0.9 s after the kill [measured: initial experiment], plus recovery; the 1.1 to 2.0 s that a caller waits for the error are not the restart). Snapshot path: reported, no threshold until measured |
| EXP-4 | How long is there no leader? | Kill the leader 30 times, measure kill to new leader Fresh | Level 2: 1000 seeds. Level 3: 30 | p99 ≤ 2.5 s. The spike gave a worst recovery of 2.8 s after a full heal, which includes writes [measured: spike results] |
| EXP-5 | How old can a stale answer be? | During SC-05, record the age of the serial of each Stale answer (time since that version was committed) | Level 3: 5 runs | Age ≤ W + 500 ms for every answer with AA. Reported as a distribution |
| EXP-6 | What does administration cost? | A client sends 1 000 writes with 1, 4 and 16 in flight, to a leader that limits writes to 100 a second (the default) and to one with no limit (`--write-rate 0`). Report accepted writes per second, the writes the limit refused (429 `rate_limited`) and the latency | Level 3: 3 runs | Reported, no threshold. Written changes are rare, so this is a sanity check. A write that fails for any other reason fails the row |
| EXP-7 | What does one node serve? | A load generator (standard library, several processes) sends A queries over UDP to one node for 30 s at increasing rates | Level 3: 3 runs | Reported: the rate at which p99 passes 10 ms or the first REFUSED appears. Zero malformed answers |

### 8.3 Reporting

Each experiment writes a `result.json` and a short section in `docs/testing/results.md` with the table, the conditions and the commit. Charts are optional. Results are never replaced: a rerun adds a row with its date.

## 9. Environment and reproducibility

| Item | Rule |
|------|------|
| Tools | Python 3.10 standard library, `dig` 9.18 (BIND tools), Docker for the deployment test and section 4.3. Ray only for the older level-3 harness |
| Ray | The temporary directory must be short (`RAY_TMPDIR=/tmp/rt`) [measured: prototype results] |
| Run directory | `runs/<id>/` holds `scenario.json`, `faults.jsonl`, `events-<node>.jsonl`, `history.jsonl`, `metrics.json`, `verdict.json`. It is ignored by git. The verdict file lists each invariant and each `expect` with pass or fail and the evidence |
| Always on | Levels 1 and 2 run with the normal test command. The simulator sweep uses `P18_SEEDS` as in the spike |
| On demand | Level 3 runs on the machine of a member, with `--repeat 5` for acceptance |
| Flaky policy | Level 1 and 2 must never be flaky. At level 3 a scenario passes only if it passes in 5 of 5 runs. A failure in 1 of 5 is investigated before the threshold is changed |
| Versions | Every result records the commit, the Python and Ray versions, and the machine load |

## 10. Limits of the evaluation

- **One machine is one failure domain.** All nodes share CPU, memory, disk and power [AR D8, Conference 3]. Partitions and crashes are simulated by software. Results show the protocol and the code, not the behavior of real network failures.
- **Ray's own failures** (the node that hosts its control service) are not injected [prototype results].
- **Timing at level 3** depends on a loaded laptop. Thresholds have a tolerance, and the numbers are reported with the conditions.
- **The BIND comparison** is on behaviors and timings of one version in a container, not a performance contest.
- **No test proves absence of bugs.** The simulator sweeps and the invariants raise confidence within the models they cover. The spike ran 2000 seeds without a violation [measured: spike results].

## 11. Order of work

| Order | Piece | Needs |
|-------|-------|-------|
| 1 | The scenario runner on the simulator, the history recorder and INV-1 to 4, 7 | Done, with INV-1 to 8 |
| 2 | Golden vectors and the byte-level client | Done |
| 3 | The `dig` harness and DNS-01 to 35 | Done |
| 4 | The Ray driver, the wrappers and level-3 scenarios | Done: 35 scenario files, the random faults of SC-90, the run directory |
| 5 | The experiments | EXP-1 to EXP-7 are done and their numbers are in `docs/testing/results.md` |
| 6 | SEC cases | Open: the signed requests are merged; the black-box cases against a running node are not (layer L5) |

Level 2 can start as soon as the `node` exists, and it does not wait for the frontend.

## 12. Open questions

| ID | Question | Who |
|----|----------|-----|
| Q28 | The thresholds of section 8.2 are proposals. They are to be set from the first measured runs | Team |
| Q29 | Whether the differential test against BIND (4.3) is worth the setup. It needs Docker on both members' machines | Team |
| Q30 | ~~How a scenario observes `stale` in an answer.~~ Settled: the node answers a test query through `observe` and says which regime it was in, so the regime of an answer is exact; the wire still has no mark for Stale [DS-02 section 6] | AR-01, this plan |
| Q31 | Whether the status view and the metrics are reachable also over a DNS CH-class query, which would let `dig` read them. It is optional [DS-02 Q15] | Team |
| Q32 | The format of the metrics endpoint or file | Answered: `GET /v1/metrics` returns one JSON document (`p18.adapters.observability`, DS-03 section 7.1) |
| Q33 | A scale target for EXP-7 and EXP-6. The catalog gives none | Team |

## Sources

Internal: the [requirements](../requirements/requirements-and-scope.md), the [DNS standards survey](../state-of-the-art/dns-standards.md), the [BIND experiment](../state-of-the-art/experiments/bind-three-nodes/README.md), [ADR 0001](../adr/0001-replication-and-failure-model.md), [semantics](../design/semantics.md), [data, persistence and security](../design/data-persistence-security.md), the [architecture](../architecture/architecture.md), the [replication spike results](../architecture/raft-spike-results.md) and the [prototype results](../architecture/prototype-results.md). Conferences 3 and 4 of the course (failure injection, observability).
