# Requirements and DNS scope

| Field | Value |
|-------|-------|
| Status | **Accepted**: the requirements both deliveries were built and tested against |
| Issue | RQ-01 |
| Depends on | SA-02 ([DNS standards survey](../state-of-the-art/dns-standards.md)) |
| Date | 2026-11-15 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | The other member, on each pull request that changed it |

This document turns the P18 entry of the course catalog into verifiable requirements and fixes the DNS subset the service implements. The catalog gives no dates and no grading rules, so nothing here is prioritized by a deadline.

## 1. Sources and conventions

- The requirements come from the P18 entry of `catalogo_proyectos_sistemas_distribuidos_2026_ES.pdf`, page 18 [S1]. The wording here is our English translation of the catalog.
- A tag such as `[S4 §6.1]` is source 4, section 6.1. `[measured: ...]` is something we observed. `[inferred: ...]` is our reasoning from cited facts. Sources are listed at the end.
- **IDs.** `R1` to `R10` are the ten functional bullets of P18, in the order of the catalog. `G1` to `G4` are general conditions from the catalog's description and objective. Sub-requirements such as `R3.2` are our own refinements, written so that each one can be tested.
- **Priority.** *Must* is stated by the catalog or needed for standard-compliant answers. *Should* is needed to evaluate or operate the service, or is good practice. *Could* is optional.
- Both deliveries (Python with Ray, then Go) implement the same requirements. The differences between them are architectural and are in the [component map](../architecture/component-map.md).

## 2. General conditions from the catalog

| ID | Condition | Source |
|----|-----------|--------|
| G1 | Several independent nodes store and serve zone information | [S1] |
| G2 | The DNS behavior and the failure scenarios are specified and can be evaluated | [S1] |
| G3 | No replication, coordination, election, storage, placement or synchronization algorithm is imposed. Our choices must be justified in the design documents | [S1] |
| G4 | CDN functions are out of scope | [S1] |

## 3. The ten requirements of P18

| ID | Requirement | Priority | Components | Layer | Defined in | Acceptance test |
|----|-------------|----------|------------|-------|------------|-----------------|
| R1 | Create and manage authoritative DNS zones | Must | C2, C7, A4 | L1, L5 | DS-03 | Through the administrative interface, create a zone, change its records and delete it. Every node answers accordingly once the change is visible. Invalid zones are rejected (R1.5) |
| R2 | Manage the common record types A, AAAA, CNAME, MX, NS and TXT | Must | C1, C2, C3 | L1 | RQ-01, DS-03 | For each type, `dig` returns the stored data with the right type, TTL and AA flag. Golden vectors check the wire form |
| R3 | Answer standards-compliant authoritative DNS queries from several independent nodes | Must | C1, C3, A1 | L1, L3 | RQ-01 | The same query sent to every node in sync returns the same answer. The standards-conformance cases B1 to B25 of the DNS survey pass with `dig` |
| R4 | Offer a protected administrative interface to modify zone data | Must | C7, A4 | L5 | DS-03 | A request without valid credentials is rejected. A replayed request is rejected. Every request leaves an audit record |
| R5 | Define when an administrative change is accepted and when it becomes visible | Must | C4, C5 | L3 | DS-02 | For a change, the accepted and visible moments are recorded per node. The recorded behavior matches the definitions, also under the failure scenarios of section 6 |
| R6 | Define the query behavior when some nodes are unavailable or cannot communicate | Must | C3, C4 | L3, L4 | DS-02 | Under node crash and partition, the response (RCODE, AA flag) of each node matches the table *node status x query* of DS-02 |
| R7 | Detect and explain stale, divergent or unreachable zone states | Must | C4, A6 | L4, L5 | DS-02 | Cut a node off, create a divergence and isolate a zone. The status view reports each state with its reason and since when, and the logs agree |
| R8 | Recover a failed or disconnected node and determine when it is ready to answer authoritatively | Must | C4, C5, C6 | L2, L4 | DS-02, DS-03 | `kill -9` a node and restart it. It does not answer authoritatively until ready, then serves the latest committed version. The recovery time is measured |
| R9 | Define the semantics of duplicated or repeated administrative operations | Must | C5, C7 | L3 | DS-03 | Sending the same operation twice applies it once and returns the same result. The same ID with different content is rejected |
| R10 | Expose logs and metrics sufficient to study propagation, availability, failures and recovery | Must | A6, T6 | L5 | DS-02, TS-01 | From one run, the metrics and logs are enough to compute propagation delay, availability during a failure window, replication lag and recovery time |

R4 is listed as *Must* because the catalog places "a protected administrative interface" inside the scope. A remark in the Conference 1 audio suggests security is often an optional requirement. The transcript is noisy and the remark conflicts with the catalog, so it needs to be confirmed with the professor (section 8).

## 4. Refinements

Each row is a testable piece of one requirement. The origin says where it comes from: the catalog, a standard, or our own decision.

### R1 and R2: zones and records

| ID | Requirement | Priority | Origin |
|----|-------------|----------|--------|
| R1.1 | Create a zone with its SOA record and apex NS records | Must | Every zone has them [S4 §6.1] |
| R1.2 | Add, replace and delete record sets in a zone | Must | R1 |
| R1.3 | Delete a zone | Should | R1 |
| R1.4 | Read the content and version of a zone through the administrative interface | Should | Ours: needed for R7, R10 and tests |
| R1.5 | Reject changes that make a zone invalid: no SOA, a CNAME together with other data at the same name, records of one set with different TTLs, NS records below the apex, wildcard names | Must | A CNAME excludes other data [S4 §10.1]. One TTL per record set [S4 §5.2]. A zone needs exactly one SOA [S3 §5.2]. The NS and wildcard rules follow the scope decisions of section 5 |
| R1.6 | Host several independent zones on the same nodes | Should | R1 says "zones" |
| R2.1 | Support A, AAAA, CNAME, MX, NS, TXT and SOA | Must | R2; SOA is mandatory in every zone [S4 §6.1] |
| R2.2 | TTL per record set, and the SOA MINIMUM field as the TTL of negative answers | Must | [S5 §3, §4] |

### R3: answering queries

| ID | Requirement | Priority | Origin |
|----|-------------|----------|--------|
| R3.1 | Serve both UDP and TCP, answering on the same transport and the same connection as the query | Must | Authoritative servers must support TCP [S7 §5] |
| R3.2 | Over UDP, truncate and set TC only when a whole record set required in the answer does not fit | Must | [S3 §4.2.1]; [S4 §9] |
| R3.3 | Set AA for names in a hosted zone and answer REFUSED for names outside every hosted zone | Must | AA [S3 §4.1.1]; a server must not answer authoritatively for names of another zone [S4 §6.1]; REFUSED is our choice (policy refusal [S3 §4.1.1]) |
| R3.4 | Answer a name that does not exist with NXDOMAIN, and a name without data of the type with NOERROR and no answers. Both carry the SOA of the zone in the authority section | Must | [S5 §2, §3] |
| R3.5 | When a name has a CNAME and the query is not for CNAME, return the CNAME and continue at its target inside the zone, with protection against chains that loop | Must | [S2 §3.6.2] |
| R3.6 | Compare names without regard to case and preserve the original case | Must | [S3 §2.3.3] |
| R3.7 | Minimal EDNS(0): accept one OPT record, answer with an OPT record of version 0, ignore options the server does not understand and the DO flag. Treat a requested payload size below 512 as 512. Answer FORMERR if a query has more than one OPT. Answer BADVERS for a version the server does not implement. No OPT in the query means no OPT in the answer | Must | [S6 §6.1.1, §6.1.3, §6.2.3, §7]; the unknown-option rule is in §6.1.2. A default `dig` query carries an OPT record [measured: dig 9.18 sends `udp: 1232` and a COOKIE option] |
| R3.8 | Accept queries with the AD or CD flags set. Do not answer FORMERR because of non-zero bits of the old Z field | Must | RFC 1035 says Z must be zero [S3 §4.1.1], but a default `dig` query sets the AD flag [measured: `flags: rd ad`] |
| R3.9 | Answer any opcode other than QUERY with NOTIMP. Do not recurse: RA is clear and RD is ignored | Must | NOTIMP [S3 §4.1.1; S8 §3.12]; recursion is optional [S2 §4.3.1] |
| R3.10 | Answer FORMERR to a message that cannot be parsed when a response can still be built. Never fail or stall because of malformed input | Must | RCODE 1 [S3 §4.1.1] |
| R3.11 | UDP replies leave from the address the query was sent to and go to the source port of the query | Must | [S4 §4.1, §4.2] |
| R3.12 | Do not block UDP service while serving TCP, while loading a zone, or while replicating. Use bounded queues and refuse explicitly when full | Must | [S3 §6.1.1]; Conference 3 |
| R3.13 | A query of type ANY returns all record sets of the name. At a CNAME name it returns only the CNAME | Should | [S2 §3.6.2] |

### R4: protected administrative interface

| ID | Requirement | Priority | Origin |
|----|-------------|----------|--------|
| R4.1 | Authenticate every administrative request and reject the rest | Must | R4 |
| R4.2 | Allow an operation only to identities authorized for the zone | Should | R4; the mechanism is for DS-03 |
| R4.3 | Protect requests against replay and against modification in transit | Must | R4, R9 |
| R4.4 | Write an audit record for every request: who, what, when and the result | Must | DS-03 |
| R4.5 | Authenticate messages between nodes | Should | A forged notification can make a node query its source needlessly [S8 §5]; ours for the inter-node protocol |

### R5 and R6: acceptance, visibility and behavior under failure

| ID | Requirement | Priority | Origin |
|----|-------------|----------|--------|
| R5.1 | Define the states of a change (at least accepted and visible) and expose them to the administrator | Must | R5 |
| R5.2 | A change reported as accepted is not lost when a minority of nodes fails. The exact guarantee is fixed in DS-01 and DS-02 | Should | Ours, pending DS-01 |
| R5.3 | A node serves a change only as a complete zone version, never part of one | Must | Atomic switch of zone data [S3 §6.1.2] |
| R6.1 | A table gives the response (RCODE, AA) for every combination of node status and query type | Must | R6 |
| R6.2 | A node that cannot confirm its data within a bounded time stops answering authoritatively | Should | The EXPIRE rule of DNS [S2 §4.3.5; S3 §6.3] |

### R7 to R10: detection, recovery, duplicates and observability

| ID | Requirement | Priority | Origin |
|----|-------------|----------|--------|
| R7.1 | Keep, per zone and node, a state of current, stale, divergent or unreachable, with the reason and the time it began | Must | R7 |
| R7.2 | Define the detection rules and thresholds for each state | Must | R7 |
| R8.1 | After a restart, recover the last durable state from disk | Must | R8; a name server should save its zone data across crashes [S3 §6.1.2] |
| R8.2 | Catch up with the changes committed while the node was down or cut off | Must | R8 |
| R8.3 | Define the readiness criterion. Until it holds, the node answers as the table of R6.1 says | Must | R8 |
| R8.4 | A node absent for a long time recovers from a full copy when the incremental history is gone | Should | Ours |
| R9.1 | Give every administrative operation an ID. A repeated ID is applied once and returns the same outcome | Must | R9 |
| R9.2 | The same ID with different content is rejected | Must | R9 |
| R9.3 | Two concurrent operations have a defined order and outcome | Must | Scenario "two administrators at once" of TS-01 |
| R10.1 | Metrics: propagation delay from accepted to visible per node, replication lag, zone version per node, node role, share of queries answered authoritatively, recovery time, and query counts by RCODE. A node sees only itself, so the propagation delay is computed from the event files of the nodes (`python -m p18.adapters.observability`) and not served by `GET /v1/metrics` (behavioral contract 5) | Must | R10 |
| R10.2 | Structured logs that carry the operation ID, so one change can be followed across nodes | Must | R10; Conference 2 asks for correlation identifiers and observability from the start |
| R10.3 | A status view per node with role, health, zone versions and the states of R7.1 | Should | R7, R10 |

## 5. DNS scope

Each decision says what is in, what is out and why. "Later" means out of the delivery unless the team decides to add it.

| Feature | Decision | Reason |
|---------|----------|--------|
| Record types A, AAAA, CNAME, MX, NS, TXT, SOA | **In** | R2; SOA is mandatory [S4 §6.1] |
| Other record types, including PTR | Out. The codec reads and writes them as opaque or typed data, but the administrative interface refuses to store them | Not in the catalog |
| Opcode QUERY | **In** | R3 |
| Other opcodes (NOTIFY, UPDATE, IQUERY, STATUS) | Out: answered with NOTIMP | [S3 §4.1.1; S8 §3.12]. Zone changes go through the administrative interface of R4, not DNS UPDATE |
| UDP and TCP | **In** | [S7 §5] |
| Truncation and TC | **In** | [S3 §4.2.1; S4 §9] |
| EDNS(0) | **In, minimal** (R3.7) | A common client sends OPT by default [measured]. Answering FORMERR is the standard behavior of a server that does not implement EDNS [S6 §7], but clients then have to fall back to queries without OPT [S6 §6.2.2]. No extension options are implemented |
| Larger UDP payloads through EDNS | Could | Only the 512-octet limit is required. A larger limit avoids TCP but needs care about fragmentation [S7 §4] |
| Recursion and caching | Out | An authoritative server only. RA is clear [S2 §4.3.1] |
| Queries of class other than IN | Out: answered with REFUSED | Simplest defined behavior. Answers to a class wildcard are not authoritative unless they cover all classes [S3 §6.2] |
| Delegation, referrals and glue | Out, **Later** | Not in the catalog. Zones do not contain delegations (R1.5) |
| Wildcard owner names | Out, **Later** | Not in the catalog. RFC 4592 updates the wildcard text of RFC 1034 and was not read here. Read it before implementing wildcards |
| AXFR, IXFR, NOTIFY as external interfaces | Out | A DNS implementation is not required to support them if it keeps its servers coherent in another way [S9 §1.2]. Replication uses our own protocol |
| DNSSEC | Out | Not in the catalog |
| CDN functions | Out | G4 |
| Dynamic membership of the node group | Out | Static group of 3 to 5 nodes [inferred: SA-05] |

## 6. Failure scenarios that must be evaluable

The catalog requires the failure scenarios to be specifiable and evaluable (G2). These are the scenarios derived from the requirements. TS-01 defines the expected result of each one.

| Scenario | Requirements it exercises |
|----------|---------------------------|
| A node crashes and restarts | R3, R6, R8 |
| The node that coordinates writes crashes | R5, R6, R8 |
| The administrator retries after a timeout | R9 |
| Two administrators change the same zone at once | R5, R9.3 |
| The network is partitioned into a majority and a minority | R5, R6, R7 |
| Messages between nodes are lost, duplicated or delayed | R5, R7, R9 |
| A node crashes in the middle of a change | R5, R8 |
| A node returns after a long absence | R7, R8 |

## 7. Traceability

| Issue | Takes from this document |
|-------|--------------------------|
| DS-01 | G3, R5.2, R6.2 |
| DS-02 | R5, R6, R7, R8.3 |
| DS-03 | R1, R4, R8.1, R9 |
| AR-01 | The component and layer columns of section 3 |
| TS-01 | The acceptance tests of section 3 and the scenarios of section 6 |
| SA-03, SA-04 | The comparison references of the catalog: BIND and CoreDNS (SA-03), Cloudflare Authoritative DNS (SA-04) |

## 8. Open questions

- **Dates and grading rules** are not in the catalog.
- **Is admin security optional?** See section 3. If it is, R4 and its layer L5 security work move to *Should*.
- **Scale target.** The catalog gives none. The design assumes 3 to 5 nodes and zones of at most a few thousand records, and the metrics of R10.1 measure the real behavior instead of promising a number. The team should confirm or set a target.
- **Form of the administrative interface.** The catalog does not say whether it is a command line, a network API or both. DS-03 decides.
- **Behavior for a query outside every hosted zone** is REFUSED by our choice (R3.3). Other servers differ, and the choice is easy to change.
- **Class other than IN** and **ANY** handling follow the simplest defined behavior and have not been compared with BIND or CoreDNS yet. SA-03 will.

## Sources

- [S1] Universidad de La Habana, Facultad de Matemática y Computación, "Sistemas Distribuidos 2026: Catálogo de proyectos", entry P18 "Servicio DNS autoritativo distribuido", page 18. File `catalogo_proyectos_sistemas_distribuidos_2026_ES.pdf`. Read 2026-11-15.
- [S2] P. Mockapetris, "Domain Names - Concepts and Facilities", RFC 1034, 1987. Sections 3.6.2, 4.3.1, 4.3.5. https://www.rfc-editor.org/rfc/rfc1034.txt
- [S3] P. Mockapetris, "Domain Names - Implementation and Specification", RFC 1035, 1987. Sections 2.3.3, 4.1.1, 4.2.1, 5.2, 6.1.1, 6.1.2, 6.2, 6.3. https://www.rfc-editor.org/rfc/rfc1035.txt
- [S4] R. Elz, R. Bush, "Clarifications to the DNS Specification", RFC 2181, 1997. Sections 4.1, 4.2, 5.2, 6.1, 9, 10.1. https://www.rfc-editor.org/rfc/rfc2181.txt
- [S5] M. Andrews, "Negative Caching of DNS Queries (DNS NCACHE)", RFC 2308, 1998. Sections 2, 3, 4. https://www.rfc-editor.org/rfc/rfc2308.txt
- [S6] J. Damas, M. Graff, P. Vixie, "Extension Mechanisms for DNS (EDNS(0))", RFC 6891, 2013. Sections 6.1.1, 6.1.2, 6.1.3, 6.2.2, 6.2.3, 7. https://www.rfc-editor.org/rfc/rfc6891.txt
- [S7] J. Dickinson et al., "DNS Transport over TCP - Implementation Requirements", RFC 7766, 2016. Sections 4, 5. https://www.rfc-editor.org/rfc/rfc7766.txt
- [S8] P. Vixie, "A Mechanism for Prompt Notification of Zone Changes (DNS NOTIFY)", RFC 1996, 1996. Sections 3.12, 5. https://www.rfc-editor.org/rfc/rfc1996.txt
- [S9] E. Lewis, A. Hoenes (Ed.), "DNS Zone Transfer Protocol (AXFR)", RFC 5936, 2010. Section 1.2. https://www.rfc-editor.org/rfc/rfc5936.txt
- Measurement: `dig @127.0.0.1 -p 9 example.com A +qr +time=1 +tries=1` with DiG 9.18.39 prints the query it sends: header flags `rd ad`, one additional record, and an OPT pseudosection with `udp: 1232` and a COOKIE option. Run on 2026-11-15.
