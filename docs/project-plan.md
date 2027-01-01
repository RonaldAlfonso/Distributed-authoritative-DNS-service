# P18 · Distributed Authoritative DNS Service: pre-implementation plan

14 issues in 4 milestones. Every issue ends in a document under `docs/`. An issue is done when its deliverable is in the repo and another team member has reviewed it through a pull request.

State on 2026-11-30: the twelve issues of M0, M1 and M2 are closed and their tasks are done. In M3, ST-01 and ST-02 were still open then. Both are now closed: [ADR 0002](adr/0002-language-and-tooling.md) chose Go for the second delivery, and the schedule is [schedule.md](schedule.md) for Phase 1 and the [plan of Phase 2](phase2-plan.md) after it.

---

# M0 · State of the art

## [SA-01] Comparison criteria and survey template
**Labels:** `state-of-the-art`, `blocking`, `priority:high` · **Depends on:** none

**Goal.** Make sure every system is analyzed with the same questions.

**Tasks**
- [x] Create the survey template: summary, architecture, replication, flow of a change, behavior under failure, sources.
- [x] Fix the comparison criteria: who accepts writes, accepted vs. visible, consistency, failure and partition behavior, node recovery, idempotency, admin security, observability.
- [x] Source rule: every factual claim links to a source.

**Deliverable:** `docs/state-of-the-art/_template.md`

## [SA-02] DNS standards
**Labels:** `state-of-the-art`, `requirements` · **Depends on:** SA-01

**Goal.** Know what an authoritative server must do.

**Tasks**
- [x] Summarize RFC 1034/1035 (zones, messages, name compression), 2181 and 2308 (negative responses).
- [x] Summarize how DNS itself replicates zones: SOA serial (RFC 1982), NOTIFY (1996), IXFR (1995), AXFR (5936).
- [x] List mandatory server behaviors (AA bit, RCODEs, truncation, CNAME) with the RFC section for each.

**Deliverable:** `docs/state-of-the-art/dns-standards.md`

## [SA-03] Survey: authoritative servers (BIND, Knot/NSD, PowerDNS, CoreDNS)
**Labels:** `state-of-the-art`, `priority:high` · **Depends on:** SA-01

**Goal.** See how existing servers handle replication and recovery.

**Tasks**
- [x] One survey entry per system using the template (BIND in more detail: SOA, NOTIFY, IXFR, expire).
- [x] One reproducible experiment with BIND (1 primary + 2 secondaries, inject a failure).
- [x] A "what this teaches us for P18" section in each entry.

**Deliverable:** `docs/state-of-the-art/servers.md`

## [SA-04] Survey: managed DNS and replicated stores
**Labels:** `state-of-the-art` · **Depends on:** SA-01

**Goal.** See how it is done at scale and what guarantees replicated stores give.

**Tasks**
- [x] Cloudflare and one more service (Route 53 or Google Cloud DNS), using public information only; separate "published" from "inferred".
- [x] etcd, Consul and ZooKeeper: consensus, local vs. linearizable reads, behavior without quorum.
- [x] Conclusion: what read guarantees an authoritative DNS needs.

**Deliverable:** `docs/state-of-the-art/managed-and-stores.md`

## [SA-05] Study: consensus, eventual replication and failure detection
**Labels:** `state-of-the-art`, `decision`, `blocking`, `priority:high` · **Depends on:** SA-01

**Goal.** Decide realistically how much to build by hand.

**Tasks**
- [x] Paxos, Raft and VR: state to persist, election, log replication, snapshots, typical implementation bugs.
- [x] Alternatives: multi-master, LWW/CRDT, anti-entropy with Merkle trees, heartbeats and failure detectors.
- [x] Estimate the effort of a minimal Raft versus a primary with simple leader election.

**Deliverable:** `docs/state-of-the-art/replication-and-failures.md`

## [SA-06] Synthesis: comparison matrix and lessons
**Labels:** `state-of-the-art`, `blocking` · **Depends on:** SA-02, SA-03, SA-04, SA-05

**Goal.** Turn the research into inputs for the design.

**Tasks**
- [x] Systems × criteria matrix.
- [x] Lists: "adopt", "discard" and "open questions".
- [x] Cross-review between team members.

**Deliverable:** `docs/state-of-the-art/README.md`

---

# M1 · Requirements and design

## [RQ-01] Requirements and DNS scope
**Labels:** `requirements`, `blocking`, `priority:high` · **Depends on:** SA-02

**Goal.** Turn the project catalog into verifiable requirements and bound the DNS subset to implement.

**Tasks**
- [x] Table R1…Rn: one row per bullet of P18, with priority, owning module and associated test.
- [x] Decide the DNS subset: record types, UDP/TCP, truncation, wildcards, delegation, EDNS0, and what is out of scope.

**Deliverable:** `docs/requirements/requirements-and-scope.md`

## [DS-01] Replication model and failure model
**Labels:** `design`, `decision`, `blocking`, `priority:high` · **Depends on:** SA-06

**Goal.** The central architectural decision, justified.

**Tasks**
- [x] ADR with options, chosen decision, discarded alternatives and a plan B.
- [x] State the assumed failures (crashes, partitions, lost or duplicated messages) and the non-assumed ones (Byzantine).

**Deliverable:** `docs/adr/0001-replication-and-failure-model.md`

## [DS-02] Semantics document
**Labels:** `design`, `blocking`, `priority:high` · **Depends on:** DS-01

**Goal.** The core deliverable: definitions precise enough to become tests.

**Tasks**
- [x] Define accepted change, visible change and node ready to answer authoritatively.
- [x] Define stale, divergent and unreachable zone, and duplicate operation.
- [x] Node state machine and a state × query → response table (AA, RCODE), including the stale-data policy.
- [x] One event-trace example for each definition.

**Deliverable:** `docs/design/semantics.md`

## [DS-03] Data model, persistence and admin security
**Labels:** `design`, `decision` · **Depends on:** DS-02

**Goal.** Close the remaining technical details before architecture.

**Tasks**
- [x] Zone structure, version and its relation to the SOA serial, operation format and log entry format.
- [x] What is stored on disk, checksums, snapshots and the recovery procedure.
- [x] Authentication and authorization of the admin API, auditing and replay protection.

**Deliverable:** `docs/design/data-persistence-security.md`

---

# M2 · Architecture and testing

## [AR-01] Architecture, interfaces and inter-node protocol
**Labels:** `architecture`, `blocking` · **Depends on:** DS-03

**Goal.** Modules that can be built and tested independently.

**Tasks**
- [x] Component diagram and the owner of each piece of state.
- [x] Interfaces between modules, with an abstract transport that can be replaced by a network simulator.
- [x] Inter-node messages, framing, timeouts and retries.
- [x] Sequences: successful change, node join or recovery, duplicate change, leader crash.
- [x] Test topology (3-5 nodes).

**Deliverable:** `docs/architecture/architecture.md`

## [TS-01] Test and evaluation plan
**Labels:** `testing`, `priority:high` · **Depends on:** DS-02

**Goal.** Decide how the system will be shown to meet what it claims.

**Tasks**
- [x] Failure scenarios with expected outcome: crash during a change, partition, leader crash, node returning after a long time, admin retry, two admins at once.
- [x] Reproducible fault injector design (loss, delay, partitions, crashes).
- [x] Metrics and experiments: propagation, availability under failure, recovery time.
- [x] DNS conformance cases using `dig` as the oracle.

**Deliverable:** `docs/testing/test-plan.md`

---

# M3 · Setup and schedule

## [ST-01] Language, repository and team split
**Labels:** `setup`, `decision`, `blocking` · **Depends on:** none

**Goal.** Get the working ground ready.

**Tasks**
- [ ] Choose a language after checking its standard library covers UDP/TCP sockets, concurrency and byte handling; fix the allowed dependencies.
- [ ] Repo: README, formatter and linter, basic CI, protected `main`, issue and PR templates.
- [ ] Owner and reviewer for each module and document.

**Deliverable:** `docs/adr/0002-language-and-tooling.md`

## [ST-02] Throwaway prototype and schedule
**Labels:** `setup`, `priority:high` · **Depends on:** ST-01, DS-01

**Goal.** Validate the environment and plan with margin.

**Tasks**
- [ ] 1-2 day prototype: decode a `dig` query and answer a fixed A record. The code is discarded.
- [ ] Layered schedule (single-node DNS, simple replication, fault tolerance, observability) with a definition of done, margins and a plan B with a deadline.

**Deliverable:** `docs/schedule.md`
