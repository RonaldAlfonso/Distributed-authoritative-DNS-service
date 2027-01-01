# Work plan

| Field | Value |
|-------|-------|
| Status | **Done**, kept as written. The plan of Phase 1 (2026-11-15) and its progress on 2026-11-30. The first delivery was handed in on 2026-12-01; the second, due on 2027-01-01, followed the [plan of Phase 2](phase2-plan.md) |
| Issue | ST-02 (schedule part) |
| Scope | First delivery (Python with Ray) in detail, later layers and the second delivery in outline |
| Inputs | [ADR 0002](adr/0002-language-and-tooling.md) (proposed), [component map](architecture/component-map.md) (draft), [DNS standards survey](state-of-the-art/dns-standards.md) |
| State on | 2026-11-30 (the triage in section 2 is the one of 2026-11-15, and says so) |

## 1. How the work is organized

Two tracks run in parallel.

- **Documents track.** The issues SA-03 to SA-06, RQ-01, DS-01 to DS-03, AR-01 and TS-01. They decide replication, semantics and testing.
- **Code track.** Work packages (WP) that build the component map layer by layer. Each WP is one pull request.

The code track does not wait for the whole documents track. Layer L1 (single-node DNS) needs only the DNS standards survey and the DNS subset of RQ-01. Layers L2 to L4 need the design documents.

**Sizes** are rough effort for one person and will be revised once the first WPs are done: **S** under a day, **M** one to three days, **L** more than three days.

## 2. Issue triage

The state column is the one of 2026-11-15, when the plan was written. Since then the issues SA-01 to SA-06, RQ-01, DS-01 to DS-03, AR-01 and TS-01 are closed with their documents merged. ST-01 (the language of the second delivery) and ST-02 (this plan and the Phase 1 deliverables, see [phase1](phase1.md)) are open.

| Issue | State | Next action | Blocker |
|-------|-------|-------------|---------|
| SA-01 Survey template | Done, merged (PR #15) | none | none |
| SA-02 DNS standards | Written, not yet a PR | Open the pull request | none |
| ST-01 Language and tooling | ADR 0002 drafted (proposed). Tooling, owners, CI and templates missing | Close the questions in the ADR; WP0.1 covers the project skeleton | Professor's rules on Go and Ray |
| SA-05 Consensus, eventual replication, failure detection | Not started | **Start first.** It feeds DS-01, the central decision | none |
| SA-03 Authoritative servers | Not started | Start. The BIND experiment needs containers; a `docker` binary exists on the development machine | none |
| SA-04 Managed DNS and replicated stores | Not started | Start. Public information only | none |
| SA-06 Synthesis | Not started | After SA-02 to SA-05 | SA-03 to SA-05 |
| RQ-01 Requirements and scope | Not started | Draft the DNS subset now from SA-02; the requirements table needs the P18 bullets | P18 bullets |
| DS-01 Replication and failure model | Not started | After SA-06 | SA-06 |
| DS-02 Semantics | Not started | After DS-01 | DS-01 |
| DS-03 Data model, persistence, admin security | Not started | After DS-02 | DS-02 |
| AR-01 Architecture | Component map is the starting draft | After DS-03 | DS-03 |
| TS-01 Test plan | Not started | Draft the scenarios early; finish after DS-02 | DS-02 |
| ST-02 Prototype and schedule | This document and WP0.2 | Dates and owners | Dates |

**Critical path of the documents track:** SA-05, SA-06 (with SA-03 and SA-04), DS-01, DS-02, DS-03, AR-01. Everything in layers L2 to L4 waits behind it, so the research issues should start now.

## 3. Code work packages

Branch names follow CONTRIBUTING. Commit scopes are the module names (`dns`, `store`, `replication`, `admin`, `net`, `metrics`).

### Layer L0: setup

| WP | Content | Size | Depends on |
|----|---------|------|------------|
| WP0.1 | Python project skeleton, package layout (`core`, `ports`, `adapters`), test runner on the standard library, and a test that fails if the core imports Ray, sockets, threads, time or randomness (rule P1 of the ADR) | S | none |
| WP0.2 | Ray spike: start N local nodes as Actors, kill one, and measure what is lost and what is restarted. Turns the **[assumption]** marks of the component map into measurements | S | Ray installed |

### Layer L1: single-node DNS

| WP | Component | Content | Size | Depends on |
|----|-----------|---------|------|------------|
| WP1.1 | C1 `dns-codec` | Message decode and encode, name compression, errors as values, round-trip and malformed-input tests | M | WP0.1 |
| WP1.2 | C2 `zone` | Zone model, master-file loader with the validity checks of RFC 1035 §5.2, atomic zone switch | M | WP1.1 |
| WP1.3 | C3 `resolver` | Behaviors B1 to B21 of the standards survey | L | WP1.2 |
| WP1.4 | A1 `dns-frontend` | UDP and TCP server, bounded queue, truncation | M | WP1.3 |
| WP1.5 | T1, T2 | Golden vectors and `dig` conformance cases | M | WP1.4 |

L1 is done when `dig` gets correct answers for every supported type and the golden vectors pass. The supported types are assumed to be A, AAAA, NS, CNAME, SOA, MX, TXT and PTR until RQ-01 sets the subset.

### Layers L2 to L5: outline

Each of these becomes detailed WPs when its design documents are closed.

| Layer | Components | Needs |
|-------|------------|-------|
| L2 Persistence and versions | C6, A5 | DS-02, DS-03 |
| L3 Simple replication | C4, C5, C8, A2, A3, admin basics | DS-01 to DS-03, AR-01 |
| L4 Fault tolerance | T3, T4, T5, failure detection, catch-up | TS-01, DS-01 |
| L5 Observability and admin security | A6, T6, C7, A4 | DS-03, TS-01 |

### Second delivery (Go)

Starts when the first delivery is accepted. The core (C1 to C8) is translated and must pass the same golden vectors and scenarios. The Ray adapters are replaced by our own runtime. See the component map for the part-by-part delta. Due on 2027-01-01: the whole service without Ray, in Go, and the architecture report. The plan, the oral defense and the rule of two failures at once are in [phase2-plan](phase2-plan.md).

### Progress on 2026-11-30

| Layer | State |
|-------|-------|
| WP0.1, WP0.2 | Done. Package layout, boundary test, and the results of the prototype ([prototype-results](architecture/prototype-results.md)) |
| L1 Single-node DNS (WP1.1 to WP1.5) | Done and merged: codec, zone model, resolver, UDP and TCP front end, golden vectors, `dig` conformance and the comparison with BIND |
| L2 Persistence and versions | Done and merged: `FileStore` and its two implementations, record framing, canonical JSON, `Store` with the log, snapshots, hint and `meta`, `recover` (DS-03 6.5), crash and damaged-disk tests of the store. **Built:** the node writes snapshots and hints, the log is compacted, and a node behind the log of its leader installs a snapshot |
| L3 Simple replication | Done and merged: replicated state machine, message codec, node core and node simulator, runtime, Ray actors and cluster launcher, administrative HTTP endpoint |
| L4 Fault tolerance | Built and merged: the scenario files (35) and the runner on the simulator and on Ray, the fault injector inside a node (network, clock, pause, a crash at a point of a write, a damaged, failing or slow disk, a flood), the evidence of a run, random faults (SC-90), catch-up by snapshot (the node writes snapshots and the hint, the log is compacted, `InstallSnapshot`), and the experiments EXP-1 to EXP-7 ([results](testing/results.md)). Every scenario that runs on Ray passed 5 of 5 runs on 2026-11-21, and passed again on 2026-11-30 after the two rounds of hardening (PR #104 and #106), with SC-15 added. Open: the election timeouts give a split-vote tail on the simulator (see the notes of the results; no parameter changed) |
| Phase 1 deliverables | Done: the working Ray prototype, the [architecture diagram](architecture/architecture-diagram.md), the [behavioral contract](architecture/behavioral-contract.md), the [middleware dependency map](architecture/ray-dependency-map.md), the [initial experiment](architecture/initial-experiment.md) and `ai_use.yml`. They are listed in [phase1](phase1.md) |
| L5 Observability and admin security | Done. Admin security: signed and authorized requests at the endpoint, a signing client and a key tool, the audit log with its chain check, and the limit on failed requests (DS-03 8.2 to 8.6); SEC-01 to SEC-10 pass against a running node. Observability: operation IDs in the events, the state of each zone with reason and start (DS-02 4.5), `GET /v1/metrics`, and `python -m p18.adapters.observability` for the propagation delay and the life of an operation from the event files |
| Service without Ray | Done. One node as an operating-system process over TCP (`adapters/server.py`), a group as plain Docker containers (`adapters/deploy.py`, `Dockerfile`), the control channel for failure tests, the scenarios at level 3 on these processes, and CI, with the standard library only; [operations guide](operations.md). Built on the branch `delivery-2` from 25 to 27 November and brought into `main` on 2026-12-14 |

## 4. Working rules

- One pull request per work package, with `Closes #N` once an issue exists for it, and at least one review before merge.
- Commit format: `<type>(<scope>): <subject>` in English, imperative, lowercase.
- The first delivery is the complete working system of P18, built on what Ray provides. Nothing else is prebuilt: besides Ray, only the Python standard library is used, and everything else is written by the team.
- The core uses only the Python standard library. Ray appears only under `adapters/`.
- Tests use the standard library `unittest`. A WP is done when its tests pass, its documents are updated and it is reviewed.
- Some work packages have an issue (WP2.1 to WP2.3 and most of WP5); the other pull requests refer to the issue of the document that they implement.

## 5. Plan B

Each rule needs a date once the delivery dates are known.

| If | Then |
|----|------|
| DS-01 is not closed by the date set for it | Build L3 with a fixed primary and manual failover, and move leader election to the second delivery |
| The Ray spike (WP0.2) shows that multi-node simulation is unstable on the team's machines | Report it to the professor and agree an alternative environment before building the Ray adapter |
| The professor allows Go in the first delivery | Switch to option B of the ADR: Go core and front end, with Python and Ray only launching and supervising processes |

## 6. Risks

| Risk | Mitigation |
|------|------------|
| Ray hides the hard distributed problems, so delivery 1 teaches little about them | The semantics and test documents are written against the problems, not against what Ray provides |
| The Python core drifts into Python-only habits and the translation to Go becomes a rewrite | The portability rules P1 to P10 of the ADR, checked by tests and by review |
| Documents and code drift apart | Each WP names the document it implements, and the golden vectors come from the standards survey |
| Requirements arrive late | The DNS subset is explicit and isolated in the codec and resolver, so changing it is local |

## 7. Inputs still needed

1. Dates of both deliveries and what the first one must demonstrate.
2. ~~The official P18 bullets, for RQ-01.~~ Obtained from the course catalog on 2026-11-15 (`catalogo_proyectos_sistemas_distribuidos_2026_ES.pdf`, page 18). It lists ten functional bullets and the comparison references: Cloudflare Authoritative DNS, BIND, CoreDNS and RFC 1034 and 1035. It does not impose any replication, coordination, election, storage, placement or synchronization algorithm. It gives no dates and no grading rules.
3. The professor's answer on Go with Ray and on third-party libraries.
4. Owners of each module and document.
5. Whether security of the administrative interface is optional. The P18 catalog lists "a protected administrative interface" inside the scope, so it is treated as required. In the Conference 1 audio the professor says that security is usually left out of distributed-systems projects and is typically one of the optional requirements. The transcript is noisy and this conflicts with the catalog. Confirm with the professor. Until then, layer L5 security stays in scope.

**Evidence from the audio (Conference 1, part 13, noisy transcript).** The professor says Ray is a temporary tool, used in the first practices and in the first phase of the project to prototype and reach an MVP. For the final design the team must build the mechanisms by hand, and the professor wants to see how the team takes design decisions. This supports the two-delivery structure of ADR 0002 and means the design documents are graded work, not only the code.
