# DNS standards

| Field | Value |
|-------|-------|
| Type | protocol or algorithm |
| Version surveyed | RFC 1034 and 1035 (1987), 1982, 1995 and 1996 (1996), 2181 (1997), 2308 (1998), 5936 (2010), as published by the RFC Editor on 2026-11-03 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Pending (pull request review) |

Tags follow the [survey template](_template.md). Because every source here is an RFC, a tag also carries the section: `[S1 §4.3.5]` is RFC 1034, section 4.3.5. RFC 1034 and 1035 predate RFC 2119, so their "must" and "should" are lowercase; the tables below copy the wording of each RFC so the strength of a requirement is not changed by paraphrase [S8 §3.2].

## 1. Summary

The DNS standards define two things P18 needs: what an authoritative name server must answer (messages, zones, negative responses) and how several servers keep copies of one zone in agreement (SOA serial, NOTIFY, IXFR, AXFR).

- The base documents, RFC 1034 and 1035, are from 1987 and have been amended many times: the RFC Editor lists 19 RFCs that update RFC 1034 and 29 that update RFC 1035 [S9]. This survey covers the eight RFCs named in SA-02; the later ones that matter are listed in section 2.5 and left for RQ-01 to scope.
- DNS replication is a primary/secondary model: changes are made at one primary, and secondaries copy the zone by transfer, triggered by polling the SOA serial or by a NOTIFY message [S1 §4.3.5; S6 §1.2]. Staleness is bounded by the SOA EXPIRE timer, after which a secondary must stop treating its copy as authoritative [S1 §4.3.5; S2 §3.3.13].
- The standards do not force this model on an implementation: AXFR, IXFR and NOTIFY are the only IETF-specified in-band mechanisms, but a DNS implementation is not required to support them, only to have some means of keeping its servers coherent [S8 §1.2].

For P18 this gives three inputs: the DNS subset to implement (RQ-01), a reference model of replication to adopt or depart from (DS-01), and precise vocabulary for the semantics document (DS-02).

## 2. Architecture

### 2.1 Components and roles

- DNS has three components: the domain name space with its resource records, name servers, and resolvers [S1 §2.4]. P18 builds only the name server, in its authoritative role.
- A name server is an authority for the parts of the name space for which it has complete information. That information is organized into zones, which can be distributed automatically to the name servers that give redundant service for the zone [S1 §2.4].
- From a name server's point of view the system is a set of zones. The server holds local copies of some of them, must periodically refresh them from master copies in local files or foreign name servers, and must process queries concurrently [S1 §2.4].
- All name servers must implement non-recursive queries; recursive service is optional and a server should never recurse unless the query asks for it with the RD bit [S1 §4.3.1]. A server sets or clears the RA bit in every response to say whether it offers recursion [S1 §4.3.1]. An authoritative-only server therefore answers with RA clear [inferred: S1 §4.3.1].

### 2.2 Zones and where state lives

- The database is partitioned by class and by cuts between adjacent nodes of the name space. Each connected region is a zone, and the zone is authoritative for all names in it [S1 §4.2].
- A zone has four parts: authoritative data for its nodes, the data of its top node, data describing delegated subzones, and glue (addresses of name servers below a cut). All of it is expressed as RRs, so a zone is completely described by a set of RRs [S1 §4.2.1].
- The NS records at the origin and an SOA record are the mandatory records in every zone [S3 §6.1].
- The SOA record carries MNAME, RNAME, SERIAL, REFRESH, RETRY, EXPIRE and MINIMUM [S2 §3.3.13]. MNAME is the name of the primary server of the zone [S3 §7.3].
- When a zone is loaded from a master file, the load should be suppressed if the file has errors, and the checks include: all RRs in one class, exactly one SOA at the top, glue present where needed, and no stray data outside the authoritative nodes [S2 §5.2].
- A suggested structure is a catalog of zones, one data structure per zone and a cache. A refreshed zone replaces the old one by swapping a pointer, because queries must not use old and new data at the same time [S2 §6.1.2].
- State a name server should save across crashes: the catalog, including the refresh state of each zone, and the zone data [S2 §6.1.2].

| State | Held by | Source |
|-------|---------|--------|
| Zone contents (RRs) | The primary holds the master copy; each secondary holds a copy obtained by zone transfer | [S1 §4.3.5] |
| Zone version (SOA serial) | Advanced by the primary on every change; copied unchanged by zone transfers | [S1 §4.3.5; S2 §3.3.13] |
| Refresh state (timers, last check) | Each secondary, per zone; saved across crashes | [S2 §6.1.2] |

### 2.3 Messages

- All communication uses one message format: a header and four sections (question, answer, authority, additional) [S2 §4.1].
- The header holds ID, QR, OPCODE, AA, TC, RD, RA, Z, RCODE and the four section counts. The ID, the OPCODE and the RD bit are copied from the query into the response, and Z must be zero [S2 §4.1.1].
- A question is QNAME, QTYPE and QCLASS [S2 §4.1.2]. A resource record is NAME, TYPE, CLASS, TTL, RDLENGTH and RDATA [S2 §4.1.3].
- Limits: labels of 63 octets or less, names of 255 octets or less, UDP messages of 512 octets or less [S2 §2.3.4]. TTL is an unsigned number from 0 to 2^31 - 1 [S3 §8]. Any binary string is allowed as a label, and a server must not refuse to serve a zone because of its labels [S3 §11].
- Name comparison is case-insensitive, and the original case is preserved when possible [S2 §2.3.3].
- Name compression: a name in a message is a sequence of labels ending in a zero octet, a pointer, or a sequence of labels ending in a pointer [S2 §4.1.4]. A pointer is two octets: two marker bits set to 1 followed by an offset from the first octet of the message (the ID field). The bit patterns 10 and 01 are reserved [S2 §4.1.4]. A pointer refers to a prior occurrence of the name [S2 §4.1.4], so a decoder can reject a pointer that does not go backwards [inferred: S2 §4.1.4]. A program may avoid generating pointers, but all programs are required to understand them in arriving messages [S2 §4.1.4]. Inside RDATA, the length of the compressed name is what counts toward RDLENGTH [S2 §4.1.4].
- Transport: UDP and TCP on port 53. Datagrams are preferred for queries; zone refresh must use a virtual circuit [S2 §4.2]. Over TCP, each message is prefixed with a two-octet length [S2 §4.2.2].

### 2.4 Negative responses

- NXDOMAIN is the name for the Name Error RCODE. NODATA is a pseudo-RCODE meaning the name exists but has no records of the requested type, and it must be inferred from the content of the response [S4 §1; S4 §2.2].
- A NODATA response is RCODE NOERROR with an empty answer section and either an SOA in the authority section or no NS records there [S4 §2.2].
- For an NXDOMAIN reached through a CNAME, the answer section carries the CNAME and the RCODE refers to the name the CNAME points to [S4 §2.1].
- An authoritative server MUST put the SOA of the zone in the authority section when it reports NXDOMAIN or NODATA, so the answer can be cached; the TTL of that SOA is the lower of its own TTL and the SOA MINIMUM field [S4 §3; S4 §5]. The SOA goes in the authority section, not the additional section as RFC 1034 said [S3 §7.1].
- It is recommended that authoritative servers send only the form with an SOA and no NS records in the authority section, because some resolvers mistake the other forms for referrals [S4 §2.1.1; S4 §2.2.1].
- SOA MINIMUM now means the TTL of negative responses. The older meaning, a minimum TTL for all RRs of the zone, is deprecated [S4 §4]. RFC 1035 still describes the older rule, where every RR sent from the zone gets a TTL of at least MINIMUM [S2 §3.3.13; S2 §6.2], so a server written from RFC 1035 alone would be wrong here.

### 2.5 Later RFCs that amend the base documents

Titles, status and relations come from the RFC Editor index. Their contents were **not** read for this survey [S9].

| RFC | Title | Relation |
|-----|-------|----------|
| 7766 | DNS Transport over TCP - Implementation Requirements | Updates RFC 1035; obsoletes RFC 5966 |
| 6891 | Extension Mechanisms for DNS (EDNS(0)) | Internet Standard |
| 4592 | The Role of Wildcards in the Domain Name System | Updates RFC 1034 and 2672 |
| 4343 | Domain Name System (DNS) Case Insensitivity Clarification | Updates RFC 1034, 1035 and 2181 |
| 6604 | xNAME RCODE and Status Bits Clarification | Updates RFC 1035, 2308 and 2672 |
| 8020 | NXDOMAIN: There Really Is Nothing Underneath | Updates RFC 1034 and 2308 |
| 8482 | Providing Minimal-Sized Responses to DNS Queries That Have QTYPE=ANY | Updates RFC 1034 and 1035 |
| 8767 | Serving Stale Data to Improve DNS Resiliency | Updates RFC 1034, 1035 and 2181 |
| 2136 | Dynamic Updates in the Domain Name System (DNS UPDATE) | Updates RFC 1035 |
| 8945 | Secret Key Transaction Authentication for DNS (TSIG) | Internet Standard; obsoletes RFC 2845 |
| 9103 | DNS Zone Transfer over TLS | Updates RFC 1995, 5936 and 7766 |

### 2.6 Mandatory server behaviors

"Wording" copies the strength used by the RFC. Rows marked with a section of RFC 1034 or 1035 may be amended by the RFCs in 2.5.

| ID | Behavior | Wording | Source |
|----|----------|---------|--------|
| B1 | Answer non-recursive queries from local data; recursion is optional | "must implement" (non-recursive); recursion optional | [S1 §4.3.1] |
| B2 | Do not recurse unless RD is set; set or clear RA in every response | "should never"; RA "set or cleared ... in all responses" | [S1 §4.3.1] |
| B3 | Find the zone that is the nearest ancestor of QNAME, then match it label by label | Algorithm | [S1 §4.3.2] |
| B4 | AA bit: set when the responder is an authority for the name in the question. With aliases it refers to the name matching the query name, the first owner name in the answer section | Definition of the bit | [S2 §4.1.1] |
| B5 | Name found: copy all RRs matching QTYPE into the answer section | Algorithm | [S1 §4.3.2] |
| B6 | Name not found and no wildcard: return an authoritative Name Error (RCODE 3). RCODE 3 is meaningful only in responses from an authoritative server | "set an authoritative name error"; "Meaningful only for responses from an authoritative name server" | [S1 §4.3.2; S2 §4.1.1] |
| B7 | Name found but no RRs of the type: RCODE 0 with an empty answer | Definition | [S4 §2.2] |
| B8 | NXDOMAIN and NODATA carry the zone SOA in the authority section, with TTL = min(SOA TTL, MINIMUM) | "MUST include" | [S4 §3; S4 §5; S3 §7.1] |
| B9 | Delegation: put the NS RRs of the subzone in the authority section and the addresses you have (glue included) in the additional section | Algorithm | [S1 §4.3.2] |
| B10 | Wildcards: `*.<domain>` applies to descendants, never to `<domain>` itself, not across a delegation, and not when the name or a name between the wildcard and the query name exists. The synthesized RR takes QNAME as owner | Rule | [S1 §4.3.3; S1 §4.3.2] |
| B11 | CNAME at the node and QTYPE is not CNAME: put the CNAME in the answer and restart the query at its target. QTYPE CNAME is not restarted. CNAME chains are followed and loops are signalled as an error | Algorithm; "should be followed", "signalled as an error" | [S1 §3.6.2; S1 §4.3.2] |
| B12 | For any name exactly one holds: one CNAME (and nothing else, except DNSSEC records), or one or more non-CNAME records, or the name exists with no records, or it does not exist | "exactly one of the following is true" | [S3 §10.1; S1 §3.6.2] |
| B13 | A query returns the whole RRSet; all RRs of an RRSet have the same TTL; exact duplicate RRs are suppressed; an RRSet appears once per reply | "must be marked as truncated" if it does not fit; "must be the same"; "should suppress" | [S3 §5; S3 §5.1; S3 §5.2; S3 §5.5] |
| B14 | UDP messages are limited to 512 octets; a longer one is truncated and TC is set. Truncation starts at the end of the message | "restricted to 512 bytes"; "should start at the end" | [S2 §4.2.1; S2 §6.2] |
| B15 | Set TC only when an RRSet required in the reply could not fit whole. If only additional-section data does not fit, omit that whole RRSet and leave TC clear | "should be set ... only when"; "should not be set merely because" | [S3 §9] |
| B16 | Serve TCP too: two-octet length prefix, several connections, never block UDP service while waiting for TCP data | "should support multiple connections"; "simply not acceptable" to block UDP | [S2 §4.2.2; S2 §6.1.1] |
| B17 | UDP replies leave from the address the query was sent to and go to the source port of the query | "must" | [S3 §4.1; S3 §4.2] |
| B18 | Compare names without regard to case, preserve the original case, enforce 63/255 octet limits, accept any binary label | Rules | [S2 §2.3.3; S2 §2.3.4; S3 §11] |
| B19 | Understand compression pointers in every received message | "required to understand" | [S2 §4.1.4] |
| B20 | Do not give authoritative answers for names that belong to another zone, which includes the NS records at a cut, unless the server also serves that zone | "should not" | [S3 §6.1] |
| B21 | A reply to QCLASS `*` (or any class matching several) is not authoritative unless the server can guarantee it covers all classes | "should never be authoritative unless" | [S2 §6.2] |
| B22 | Load a zone only if it is valid: suppress the load on errors, require one SOA, glue where needed, one class | "should be suppressed" | [S2 §5.2] |
| B23 | Replace a zone atomically: queries must not use old and new data at the same time | "very important" | [S2 §6.1.2] |
| B24 | A zone that cannot be loaded or refreshed within its expiration is answered as if the server were not supposed to possess it | "should answer queries as if it were not supposed to possess the zone" | [S2 §6.3] |
| B25 | Keep serving UDP queries during TCP transfers and zone reloads | "should not substantially delay requests" | [S2 §6.1.1] |

RCODEs defined by RFC 1035 [S2 §4.1.1]:

| RCODE | Name | Meaning in the RFC |
|-------|------|--------------------|
| 0 | No error | No error condition |
| 1 | Format error | The server was unable to interpret the query |
| 2 | Server failure | The server was unable to process the query due to a problem with the name server |
| 3 | Name Error (NXDOMAIN) | The domain name in the query does not exist; meaningful only from an authoritative server |
| 4 | Not Implemented | The server does not support the requested kind of query |
| 5 | Refused | The server refuses the operation for policy reasons |

## 3. Replication

**Model.** One server is the master or primary of a zone and changes are coordinated there; the other servers are secondaries that check for changes periodically and fetch new copies when the zone changed [S1 §4.3.5]. RFC 1996 gives the roles precise names: a *master* is any server that is the source of zone transfers for some slaves, the *primary master* is the one at the root of the transfer dependency graph, and there is by definition only one primary master per zone [S6 §2.1]. All other servers must transfer from the primary master or from a slave that is also a master, and the dependency graph must have no loops [S6 §2.2]. Secondaries may also transfer from other secondaries, which helps when the primary is unreachable [S1 §4.3.5].

**What is replicated.** The whole zone as a set of RRs, versioned by the SOA serial [S1 §4.2.1; S1 §4.3.5]. AXFR defines a zone transfer as letting the client reconstruct "the zone as it exists at the primary server for the given zone serial number", meaning the content being served, not its storage format [S8 §3].

### 3.1 SOA serial

- The serial is a 32-bit unsigned number that wraps. Zone transfers preserve it and it is compared with serial number arithmetic [S2 §3.3.13; S5 §7].
- Any change to the zone advances the serial. It may be a simple increment or be derived from the write time of the master file [S1 §4.3.5].
- Comparison (RFC 1982): s1 is less than s2 if they differ and either i1 < i2 with i2 - i1 < 2^31, or i1 > i2 with i1 - i2 > 2^31 [S5 §3.2]. Pairs whose distance is exactly 2^31 are neither greater nor less than each other, the result is undefined and users must avoid letting such pairs coexist [S5 §3.2].
- The largest defined increment is 2^31 - 1. The serial must not advance by more than that, in one or several steps, within the SOA EXPIRE period, or a secondary can end up with an out-of-date copy whose serial looks greater than the primary's [S5 §7].
- Zero is not special in the arithmetic, but many implementations treat it specially, so it should be used with caution [S5 §7].

### 3.2 NOTIFY (RFC 1996)

- Purpose: with long REFRESH intervals, an update leaves "long intervals of incoherence among authority servers". NOTIFY lets the master inform the slaves, replacing polling delay with an interrupt [S6 §1.1; S6 §1.2].
- It is a best-effort protocol that uses the DNS message format with opcode NOTIFY (4). Over UDP the master retransmits until it receives a NOTIFY response with matching ID, QNAME, source address and port, or a retry limit is hit. Suggested defaults are a 60 second interval and at most 5 retransmissions [S6 §3.1; S6 §3.6; S6 §4.5].
- The notify set is, by default, all servers named in the NS RRset except the one in SOA MNAME [S6 §2.1].
- A NOTIFY never carries the update itself. Its answer section is only a hint and is never used to update the slave's data or to decide that a transfer is needed [S6 §3.7; S6 §3.8].
- On a valid NOTIFY the slave answers with a NOTIFY response (same ID, QR set) and behaves as if its REFRESH timer had expired: it queries the notifying master for the SOA and starts a transfer (AXFR or IXFR) only if the serial advanced [S6 §3.11; S6 §4.7]. It queries the master that sent the NOTIFY, not all of them, because the other masters may not have updated yet [S6 §3.11].
- A slave ignores a NOTIFY from a host that is not a known master of the zone [S6 §3.10]. It defers further NOTIFYs for the same name, class and type until the first transaction ends [S6 §4.4].
- A master or slave sends NOTIFY only after it has updated its own copy (or determined no update is needed) [S6 §4.2]. The master may delay the NOTIFY by a random time, never longer than REFRESH, to avoid many simultaneous transfers [S6 §4.3].
- A server that does not implement the opcode answers NOTIMP, which ends the transaction for that slave [S6 §3.12].

### 3.3 IXFR (RFC 1995)

- The client sends its current SOA serial. The server replies with only the differences needed to bring it to the current version, or with the whole zone if it chooses or cannot do the incremental one [S7 §2; S7 §3].
- Response format: the current SOA first and last. Each difference sequence is one update (one serial change), with the old SOA followed by the deleted RRs, then the new SOA followed by the added RRs. A modified RR is a deletion plus an addition. Sequences are ordered oldest first [S7 §4].
- An IXFR client replaces its copy only after all differences have been processed successfully [S7 §4].
- If the client's serial is equal to or newer than the server's, the reply is a single SOA with the server's current version [S7 §2].
- The server keeps a bounded history. It may purge old versions at any time, and versions older than the SOA expire period may be purged [S7 §5]. If it receives an unknown version it should not fail but do a full zone transfer [S7 §6]. Condensing several versions into one is allowed, and two servers that condense differently can force a full transfer [S7 §6].
- A new zone version should be saved to stable storage before it is used to answer IXFR or AXFR queries. Otherwise a crash can leave secondaries with data that the primary no longer has, which "can cause persistent database inconsistencies" [S7 §2].
- Transport can be UDP or TCP. A UDP reply that does not fit is a single SOA that tells the client to retry over TCP [S7 §2].

### 3.4 AXFR (RFC 5936)

- Over TCP only. Sessions over UDP are not defined [S8 §4; S8 §4.2]. A TCP connection is not dedicated to one transfer: the server must handle several AXFR sessions and other queries on one connection [S8 §4; S8 §4.1.2].
- A response is a series of messages that begins and ends with the zone SOA and carries every other RR of the zone in between, in any order and grouping. The zone is treated as an unordered set of RRs, each should be sent once and clients must ignore duplicates [S8 §2.2].
- An error is reported with a single message carrying the error RCODE, which terminates the session [S8 §2.2]. If the TCP connection closes at any point, the client considers the session terminated and must not retry endlessly or with growing frequency [S8 §2.3].
- If the zone changes during a transfer, the master should keep sending the old version and must never send part of one version and part of another; if it cannot complete, it should reset the connection [S2 §6.3].
- Zone integrity: the client must ensure only a successfully transferred copy is used. The model is two-stage: save the data, then after completion and sanity checks load it in one atomic operation and mark it valid for the next restart. On any error the data is deleted and the previous version continues to be served [S8 §6]. A rejected version's serial should be remembered, and the same version may be retried later [S8 §6].
- Access control: an implementation should be able to restrict AXFR to specific clients, should not default to "open to all", and is recommended to support TSIG or SIG(0) [S8 §5; S8 §6].

### 3.5 Mechanism summary

| Mechanism | Trigger | Transport | What moves | Source |
|-----------|---------|-----------|------------|--------|
| SOA poll | REFRESH timer, then RETRY on failure | Query for the SOA RR | The serial only | [S1 §4.3.5] |
| NOTIFY | Primary or master updated its copy | UDP by default, TCP if needed | A hint that the SOA changed | [S6 §3.4; S6 §3.11] |
| IXFR | Poll or NOTIFY found a higher serial | UDP or TCP | Differences, or the whole zone | [S7 §2; S7 §4] |
| AXFR | Poll or NOTIFY found a higher serial | TCP | The whole zone | [S1 §4.3.5; S8 §4] |

## 4. Flow of a change

Standard DNS replication, from the administrator's edit at the primary to the new data being served by a secondary.

1. The administrator edits the master file at the primary and signals the primary to load the new zone [S1 §4.3.5].
2. The primary validates the file. On errors the load should be suppressed [S2 §5.2], so the old zone stays in service [inferred: S2 §5.2].
3. The primary advances the SOA serial. This is done for every change [S1 §4.3.5].
4. The primary saves the new version to stable storage before using it to answer IXFR or AXFR queries [S7 §2].
5. **ACCEPTED, VISIBLE on the primary.** The primary swaps in the new zone atomically and answers queries from it [S2 §6.1.2]. The surveyed RFCs define no acknowledgement to the administrator and no moment at which a change is "accepted", so this step is our reading of where a change becomes effective [inferred: S1 §4.3.5, S2 §6.1.2].
6. The primary sends NOTIFY (opcode 4, QTYPE SOA, AA set) to the notify set, possibly after a random delay no longer than REFRESH. It retransmits until it gets a NOTIFY response [S6 §4.5; S6 §4.3; S6 §3.6].
7. The secondary answers the NOTIFY, queries the notifying master for the SOA, and compares serials [S6 §4.7; S6 §3.11]. If the NOTIFY is lost, the secondary notices at its next REFRESH poll [S1 §4.3.5].
8. If the serial is higher, the secondary requests IXFR (sending its own serial) or AXFR over TCP [S6 §3.11; S7 §2; S8 §4].
9. The secondary stores the received data, validates it and loads it atomically. On error it deletes the data and keeps serving the previous version [S8 §6]. An IXFR client replaces its copy only after all differences were applied [S7 §4].
10. **VISIBLE on the secondary.** From the atomic load onward, this secondary answers with the new version [S8 §6]. If it is also a master, it now sends its own NOTIFY, never before [S6 §4.2].

The gap between steps 5 and 10 is the window in which the primary and a secondary serve different versions. It is short when NOTIFY works and as long as REFRESH when it does not [S6 §1.1; S1 §4.3.5].

## 5. Behavior under failure

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash | A server should save its zone data and refresh state across crashes [S2 §6.1.2]. Instead of keeping notification state across reboots, a server may run an SOA NOTIFY transaction for each of its zones when it starts [S6 §4.1]. | The crashed server does not answer. Clients should try other servers before repeating a query to the same address [S2 §4.2.1]. |
| Leader or primary crash | The standards define no election: there is one primary master per zone [S6 §2.1]. Secondaries keep serving their last copy, retry the SOA check every RETRY seconds, and after EXPIRE without a successful check must discard the copy [S1 §4.3.5]. No change can be coordinated while the primary is down [inferred: S1 §4.3.5, S6 §2.1]. | Normal answers until the secondaries expire, then the zone is answered as if the server did not have it [S2 §6.3]. |
| Crash in the middle of a change | On a secondary, only a completely transferred and checked copy may be used, so a crash mid-transfer leaves the previous version [S8 §6]. On the primary, the new version is saved before it is distributed, so secondaries never hold data the primary lost [S7 §2]. A transfer in progress never mixes two versions; if it cannot finish, the master resets the connection [S2 §6.3]. | The previous consistent version, or the new one. Never a mix. |
| Network partition | A secondary cut off from the primary behaves as in a primary crash: it keeps serving until EXPIRE and then stops [S1 §4.3.5; S2 §6.3]. Changes made on the primary side are not seen on the other side until the partition heals [inferred: S1 §4.3.5]. Only the primary coordinates changes, so two sides cannot both accept writes [inferred: S6 §2.1]. | Different serials depending on which server answers, up to EXPIRE. After EXPIRE, the cut-off side stops answering authoritatively. |
| Lost, duplicated or delayed messages | NOTIFY is best-effort with retransmission; a lost one is covered by the REFRESH poll [S6 §3.1; S6 §3.6; S1 §4.3.5]. Duplicate NOTIFYs are deferred while one is in progress [S6 §4.4]. A UDP query needs a retransmission strategy and replies can be reordered [S2 §4.2.1]. AXFR clients ignore duplicate RRs [S8 §2.2]. | Queries may time out and be retried. Propagation is slower when NOTIFY is lost. |
| Node returning after a long absence | If it was away longer than EXPIRE it had to discard the zone [S1 §4.3.5]. On return it polls the SOA, then transfers. The server may have purged old versions and will then do a full transfer [S7 §5; S7 §6]. If the serial advanced by more than 2^31 - 1 within EXPIRE, the returning copy can look newer than the primary [S5 §7]. | The node answers again after it loads a valid copy. Until then it answers as if it did not have the zone [S2 §6.3]. |
| Retry of an administrative operation | Not specified by the surveyed RFCs. Changes enter by editing the master file and signalling the primary to load it [S1 §4.3.5]. Dynamic updates are the subject of RFC 2136, which was not surveyed [S9]. | Not applicable to the surveyed RFCs. |
| Two concurrent administrative changes | Not specified. Changes are coordinated at the primary and every change advances the serial, so versions form a sequence [S1 §4.3.5]. How concurrent edits are serialized is not defined [inferred: S1 §4.3.5]. | Not applicable to the surveyed RFCs. |

## 6. Criteria summary

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | One primary master per zone; secondaries only copy [S6 §2.1; S1 §4.3.5]. Replication by other means is allowed [S8 §1.2]. |
| C2 | Accepted vs. visible | No "accepted" notion is defined [inferred: S1 §4.3.5, S2 §6.1.2]. A change is effective on the primary once loaded with a new serial, and on a secondary after its atomic load, within REFRESH or sooner with NOTIFY [S1 §4.3.5; S8 §6; S6 §1.1]. |
| C3 | Consistency | Eventual, with a bounded staleness of EXPIRE [inferred: S1 §4.3.5, S6 §1.1]. Serial order can be ambiguous for some pairs [S5 §3.2]. |
| C4 | Failure and partition behavior | Secondaries keep serving the last copy until EXPIRE, then stop; no primary failover is defined [S1 §4.3.5; S2 §6.3; inferred: S6 §2.1]. |
| C5 | Node recovery | Poll the SOA, then IXFR or AXFR; load atomically; keep the previous version on failure; full transfer if history is missing [S1 §4.3.5; S8 §6; S7 §6]. |
| C6 | Idempotency | A refresh with an unchanged serial changes nothing [inferred: S1 §4.3.5]; duplicate NOTIFYs are deferred and duplicate AXFR RRs ignored [S6 §4.4; S8 §2.2]. Administrative operations are out of scope. |
| C7 | Admin security | Administration is not covered [inferred: S1 §4.3.5]. AXFR access should be restrictable and not open by default, and TSIG is recommended; NOTIFY can be forged and cause spurious SOA queries [S8 §5; S8 §6; S6 §5]. |
| C8 | Observability | No metrics or status endpoints are defined in the surveyed RFCs [inferred: S1 §4.3.5]. The zone serial of any server can be read with an SOA query [S1 §4.3.5]. |

## 7. What this teaches us for P18

**Adopt**

- **One monotonic version per zone** as the only way to compare two copies (C2, C5). The standards do this with the SOA serial [S1 §4.3.5].
- **Atomic switch to a new version.** Never serve a mix of old and new data or a partially received copy (C2, C5) [S2 §6.1.2; S8 §6; S2 §6.3].
- **Persist before serving or distributing a version** (C4, C5), so a crash cannot leave other nodes with data that no longer exists here [S7 §2; S2 §6.1.2].
- **Bounded staleness** (C3, C4). A node that cannot confirm its copy for a fixed time stops answering authoritatively, as in EXPIRE [S1 §4.3.5; S2 §6.3].
- **Push for latency, pull as a safety net** (C2, C6). A notification is only a hint, and the node always re-checks the version with its source [S6 §3.8; S6 §3.11; S1 §4.3.5].
- **Incremental transfer with automatic fallback to a full transfer** when the history is missing (C5) [S7 §2; S7 §6].
- **Deduplicate repeated notifications** for the same event while one is in progress (C6) [S6 §4.4].
- **Own replication protocol is allowed** (C1). A DNS implementation need not speak AXFR, IXFR or NOTIFY, as long as it keeps its servers coherent [S8 §1.2].

**Discard** (candidates; confirm against the P18 requirements in RQ-01)

- **Single fixed primary without failover** (C1, C4). The standards have no election [inferred: S6 §2.1], and the test plan expects a leader-crash scenario (TS-01).
- **Poll-only propagation with long REFRESH** (C2, C3), which leaves long intervals of incoherence [S6 §1.1].
- **Unauthenticated, best-effort UDP notification as the trigger** (C7), since a forged one causes spurious SOA queries [S6 §5]. Inter-node messages in P18 need authentication (DS-03).
- **A 32-bit wrapping serial as the internal version** (C3), because some pairs are incomparable [S5 §3.2]. A wider counter avoids wraparound [inferred: S5 §3.2, §7]. The SOA serial can remain what clients and other servers see.
- **The old "MINIMUM floors every TTL" rule** (C3), deprecated by RFC 2308 [S4 §4].

**Open question**

- **RCODE for an expired or unloadable zone** (C4, DS-02). RFC 1035 says to answer "as if it were not supposed to possess the zone" without naming a code [S2 §6.3]. SERVFAIL means the server could not process the query due to a problem with the server and REFUSED means a policy refusal [S2 §4.1.1]. RFC 2308 lists "configured to be a server for the zone, but cannot obtain the zone data" as a server-failure case [S4 §7.1]. SERVFAIL looks like the better fit [inferred: S2 §4.1.1, S4 §7.1]; DS-02 must decide.
- **What "accepted" means in P18** (C2, DS-02). The standards give the administrator no acknowledgement point [inferred: S1 §4.3.5, S2 §6.1.2].
- **Administration protocol** (C6, C7, DS-03). Dynamic update and transaction authentication exist as RFC 2136 and RFC 8945 and were not surveyed [S9].
- **Wire compatibility** (C1, RQ-01, DS-01). Whether P18 nodes should speak NOTIFY, IXFR and AXFR so that a standard secondary could replicate from them, or only use them as design inspiration.

## 8. Open questions

- **Later RFCs were not read.** The ones in 2.5 change the base behavior (TCP requirements, EDNS(0), wildcards, case, ANY queries, stale data, dynamic update, TSIG). Their content is unknown to this survey; RQ-01 must decide which are in scope.
- **CNAME to a nonexistent name.** RFC 1034 says that when the name being sought was reached through a CNAME and does not exist, the server just exits and does not set a name error [S1 §4.3.2]. RFC 2308 shows NXDOMAIN responses whose answer section contains the CNAME [S4 §2.1]. RFC 6604 updates both RFC 1035 and 2308 and its title suggests it covers this case, but it was not read [S9].
- **No definition of an administrator acknowledgement** was found in the sections read: RFC 1034 section 4.3.5, RFC 1035 sections 5.2 and 6.3, RFC 1995 section 2, RFC 1996 and RFC 5936 section 2. Other sections were not read in full.
- **Deployed behavior.** Whether real servers follow these RFCs literally is not answered here; SA-03 covers that.

## 9. Sources

All sources are primary. Accessed 2026-11-03. Each is cited as `[S<n> §<section>]`.

- [S1] P. Mockapetris, "Domain Names - Concepts and Facilities", RFC 1034 (STD 13), November 1987. Sections used: 2.4, 3.6.2, 4.2, 4.2.1, 4.3.1, 4.3.2, 4.3.3, 4.3.5. https://www.rfc-editor.org/rfc/rfc1034.txt
- [S2] P. Mockapetris, "Domain Names - Implementation and Specification", RFC 1035 (STD 13), November 1987. Sections used: 2.3.3, 2.3.4, 3.3.13, 4.1, 4.1.1 to 4.1.4, 4.2, 4.2.1, 4.2.2, 5.2, 6.1.1, 6.1.2, 6.2, 6.3. https://www.rfc-editor.org/rfc/rfc1035.txt
- [S3] R. Elz, R. Bush, "Clarifications to the DNS Specification", RFC 2181, July 1997. Sections used: 4.1, 4.2, 5, 5.1, 5.2, 5.5, 6.1, 7.1, 7.3, 8, 9, 10.1, 11. https://www.rfc-editor.org/rfc/rfc2181.txt
- [S4] M. Andrews, "Negative Caching of DNS Queries (DNS NCACHE)", RFC 2308, March 1998. Sections used: 1, 2.1, 2.1.1, 2.2, 2.2.1, 3, 4, 5, 7.1. https://www.rfc-editor.org/rfc/rfc2308.txt
- [S5] R. Elz, R. Bush, "Serial Number Arithmetic", RFC 1982, August 1996. Sections used: 3.2, 7. https://www.rfc-editor.org/rfc/rfc1982.txt
- [S6] P. Vixie, "A Mechanism for Prompt Notification of Zone Changes (DNS NOTIFY)", RFC 1996, August 1996. Sections used: 1.1, 1.2, 2.1, 2.2, 3.1, 3.4, 3.6 to 3.8, 3.10 to 3.12, 4.1 to 4.5, 4.7, 5. https://www.rfc-editor.org/rfc/rfc1996.txt
- [S7] M. Ohta, "Incremental Zone Transfer in DNS", RFC 1995, August 1996. Sections used: 2, 3, 4, 5, 6. https://www.rfc-editor.org/rfc/rfc1995.txt
- [S8] E. Lewis, A. Hoenes (Ed.), "DNS Zone Transfer Protocol (AXFR)", RFC 5936, June 2010. Sections used: 1.2, 2.2, 2.3, 3, 3.2, 4, 4.1.2, 4.2, 5, 6. https://www.rfc-editor.org/rfc/rfc5936.txt
- [S9] RFC Editor, machine-readable metadata (title, status, updates, updated-by) of RFC 1034, 1035, 1982, 1995, 1996, 2136, 2181, 2308, 2845, 4343, 4592, 5936, 5966, 6604, 6891, 7766, 8020, 8482, 8767, 8945 and 9103. Fields used: title, status, updates, obsoletes, obsoleted_by, updated_by. `https://www.rfc-editor.org/rfc/rfc<number>.json`
