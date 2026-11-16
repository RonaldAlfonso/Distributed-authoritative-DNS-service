# Authoritative DNS servers: BIND and CoreDNS

| Field | Value |
|-------|-------|
| Type | authoritative DNS servers |
| Version surveyed | BIND 9.18.50 (Extended Support Version) in the official ISC image; BIND 9.18 manual and CoreDNS documentation from the `master` branch, read on 2026-11-15 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Pending (pull request review) |
| Issue | SA-03 |

## Scope and conventions

The study follows the [survey template](_template.md). It has two entries: **E1 BIND**, with the detail the plan asks for (SOA, NOTIFY, IXFR, expiry) and a reproducible experiment, and **E2 CoreDNS**.

- The P18 catalog names BIND and CoreDNS as the comparison references for authoritative servers. Knot, NSD and PowerDNS appear in the issue plan but not in the catalog, so they were **not surveyed**.
- A tag such as `[S2 "NOTIFY"]` is source 2, the section or option with that name. `[measured: X4]` is a result of the experiment in [experiments/bind-three-nodes](experiments/bind-three-nodes/README.md), scenario X4. `[inferred: ...]` is our reasoning from cited facts.
- **The experiment was run twice on one machine** (scenario X7 was added after the first run and has one sample), on 2026-11-15, with the SOA timers shortened to refresh 30 s, retry 10 s, expire 60 s and minimum 5 s. The behaviors repeated in both runs. The durations are not those of a real deployment, and timings that depend on a timer phase (X2) varied between runs, so they are given as ranges.
- Everything is single-machine: all nodes share one failure domain (Conference 3).
- CoreDNS was **not run**. Its entry comes from its documentation only, and what the pages read do not say is marked `Not covered in the pages read`.

## 1. Summary of the study

- **BIND is the model of the DNS replication that the standards describe**: one primary per zone, secondaries that copy it by transfer, NOTIFY as a hint, and polling by SOA timers as the fallback [S13 §4.3.5; S2 "NOTIFY"; S2 "Incremental Zone Transfers (IXFR)"].
- **Measured in BIND**: a change reached the secondaries in 0.0 to 0.6 s with NOTIFY, in about 4.4 to 4.9 s when it came right after another change, and in 17 to 24 s without NOTIFY [measured: X1, X2].
- **A secondary stays authoritative with old data until EXPIRE and then answers SERVFAIL without the AA flag** [measured: X3, X4]. The RFC leaves the response code open (SA-02); BIND chose SERVFAIL and documents it as a feature [S3 "Notes"].
- **A restart does not extend the staleness bound.** The expiry time of a cut-off secondary was the same before and after a restart, and it stopped answering at that time [measured: X7].
- **BIND does not honor short SOA timers by default.** It clamps the refresh time to at least 300 s and the retry time to at least 500 s [S1 "min-refresh-time"; "min-retry-time"]. In our run the secondary scheduled its refresh at about 261 s and its expiry at about 794 s instead of 30 s and 60 s [measured: X0 with default limits].
- **A repeated identical update changes nothing, and two concurrent updates are ordered with consecutive serials** [measured: X6].
- **BIND has no automatic failover of the primary.** Only one primary exists per zone [S14 §2.1], and nothing in the sections read elects another [inferred: S1; S2].
- **CoreDNS has no replication of its own.** A secondary zone is fetched by AXFR only and is not saved to disk, so a restart fetches it again [S6].

## 2. Entries

### E1. BIND 9

| Field | Value |
|-------|-------|
| Type | authoritative DNS server (also a resolver, not used here) |
| Version surveyed | 9.18.50 ESV in `internetsystemsconsortium/bind9:9.18`; manual from the `bind-9.18` branch |

**Summary.** BIND is the reference implementation of a primary and secondary authoritative server. The P18 catalog calls it the historical and practical reference for zones, records and conventional server behavior.

**Architecture.**

- A zone is `primary` (the source) or `secondary` (a copy obtained by transfer from a primary) [S1 "primaries"; S2 "NOTIFY"].
- A primary zone can be maintained from a file or by dynamic update. Changes made by dynamic update are written to a journal file, and the server writes the full zone to its zone file only occasionally, delayed by up to 15 minutes. After a crash or restart it replays the journal [S2 "The Journal File"].
- Changes that arrive by incremental transfer are journaled in the same way [S2 "The Journal File"].
- Administration uses `rndc` (for example `reload`, `reconfig`, `zonestatus`) and, for dynamic zones, `nsupdate`.

**Replication** (documented).

- **SOA serial.** The secondary compares serials to decide whether a transfer is needed [S13 §4.3.5].
- **NOTIFY.** A primary notifies its secondaries of a change. On receiving it, the secondary checks whether its copy is current and, if not, starts a transfer [S2 "NOTIFY"]. By default NOTIFY goes to the servers in the zone's NS records except the one named in SOA MNAME, and to any server in `also-notify` [S1 "notify"]. Because a secondary can be a primary for others, BIND by default sends NOTIFY for every zone it loads [S2 "NOTIFY"].
- **Postponed NOTIFY.** After a NOTIFY is sent for a zone a timer runs for `notify-delay`, 5 seconds by default. If the zone changes again before it ends, the NOTIFY for that change is postponed [S1 "notify-delay"].
- **IXFR and AXFR.** As a primary, BIND serves IXFR where it has the change history: zones maintained by dynamic update and secondary zones obtained by IXFR. For manually maintained zones and zones obtained by AXFR it needs `ixfr-from-differences` [S2 "Incremental Zone Transfers (IXFR)"]. A secondary tries IXFR unless disabled and falls back to AXFR if the other server does not support it [S1 "request-ixfr"]. The server may send AXFR when the incremental answer would be about as large, controlled by `max-ixfr-ratio` [S2 "Incremental Zone Transfers (IXFR)"].
- **How a copy is installed.** A secondary that receives AXFR builds a new copy of the zone and swaps it in, and queries are answered from the old copy meanwhile. With IXFR the changes are applied to the running zone, which may degrade query performance during the transfer [S2 "Incremental Zone Transfers (IXFR)"]. The pages read do not say whether partial changes can be seen during an IXFR.
- **Journal size.** `max-journal-size` bounds the journal; the oldest transactions are removed as it approaches the limit, and by default it can grow to twice the size of the zone [S1 "max-journal-size"].
- **Timers.** The SOA refresh and retry values are the ones the primary sets, but BIND lets the secondary's administrator clamp them. `min-refresh-time` defaults to 300 s and `min-retry-time` to 500 s, and `max-refresh-time` and `max-retry-time` to 4 weeks and 2 weeks [S1 "min-refresh-time"; "max-refresh-time"; "min-retry-time"; "max-retry-time"]. When a secondary transfers a zone from another secondary, it requests an EDNS EXPIRE value that says how much time remains before the zone data expires. From a primary the expiry comes from the SOA EXPIRE field [S1 "request-expire"].
- **Failed zones.** Queries to zones that failed to load return SERVFAIL rather than a non-authoritative response. The manual says this "is considered a feature" [S3 "Notes"].

**Flow of a change** (dynamic update).

1. `nsupdate` sends the update to the primary. By default BIND advances the SOA serial itself. **Accepted**: the primary has applied it and advanced the serial before `nsupdate` returns [measured: X1, X6; the serial read right after the update showed the new value].
2. The primary sends NOTIFY to the secondaries, unless the previous NOTIFY set for the zone was sent less than `notify-delay` ago [S1 "notify-delay"; measured: X1].
3. Each secondary checks the serial and transfers. The transfer carried 5 records for one added record, which matches an incremental transfer: the new SOA, the old SOA, the new SOA, the added record and the final SOA [measured: X1 log; S15 §4].
4. **Visible on a secondary** after the transfer completes. With the zone idle: 0.0 s on one secondary and 0.5 to 0.6 s on the other, measured from the end of `nsupdate` with a polling resolution of about 0.07 s [measured: X1, runs 1 and 2].
5. Without NOTIFY the secondary notices the change at its next refresh [S13 §4.3.5; measured: X2].

**What was measured** (two runs; times in seconds).

| Scenario | Result |
|----------|--------|
| X0. First copy | Each secondary had the zone within 0.0 and 0.2 s of starting |
| X1. Change with NOTIFY, zone idle | Visible after 0.0 and 0.5 s (run 1) and 0.0 and 0.6 s (run 2) |
| X1. Second change right after the first | Visible after 4.5 and 4.9 s (run 1) and 4.4 and 4.9 s (run 2). The primary log shows the two NOTIFY sets exactly 5.001 s apart |
| X2. Change with NOTIFY off | Visible after 22.3 and 23.8 s (run 1) and 17.2 and 21.7 s (run 2). Refresh was 30 s, so the value depends on the phase of the timer |
| X3. One secondary cut off for 11 s | The connected secondary saw the change at once. The cut-off secondary answered **NXDOMAIN with the AA flag** for a name that existed on the primary, serving serial 4 while the primary was at serial 5. After healing it caught up in 0.5 s in both runs, when a NOTIFY for serial 5 reached it |
| X4. Cut off for longer than EXPIRE | It answered with AA until exactly 60.0 s after the cut and then answered **SERVFAIL without AA**. This is the SOA EXPIRE, counted from the last successful transfer. After healing it recovered in 2.1 s and 2.0 s |
| X4. Restart of the cut-off secondary after expiry | It answered SERVFAIL from the first second. The log shows `loaded serial 5` and `expired` in the same second |
| X5. `kill -9` of the primary | The primary did not answer. Both secondaries kept answering NOERROR with serial 6. The primary answered again 0.3 and 0.2 s after restart with serial 6 and with the earlier records present, and sent NOTIFY at load |
| X6. Repeated and concurrent updates | The same `add` sent twice returned success both times and the serial went from 6 to 7 only once. Two different updates sent at the same time both succeeded, both records were present, and the serial advanced from 7 to 9 |
| X7. Restart before EXPIRE | The `expires` time of the secondary was 20:39:51 before the cut and the same 20:39:51 after the restart. It stopped answering 58.3 s after the cut, at about that time. The restart did not extend the bound |
| X0 with default limits | The secondary scheduled its next refresh in 261 s and its expiry in 794 s, instead of 30 s and 60 s |

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash and restart | The zone is loaded from disk and the earlier expiry time is respected [measured: X4, X7] | After expiry, SERVFAIL at once. Before expiry, answers as before |
| Primary crash | There is no election in the sections read. Secondaries keep answering with the last copy [measured: X5]. The primary replays its journal and keeps its records after `kill -9` [measured: X5] | No changes can be made while it is down. Reads continue until EXPIRE |
| Crash in the middle of a change | The journal replays changes made after the last dump [S2 "The Journal File"]. Not tested | Not tested |
| Network partition | A cut-off secondary keeps answering authoritatively from its copy, including negative answers, and then stops at EXPIRE [measured: X3, X4] | Stale answers with AA within the bound, SERVFAIL without AA after it |
| Lost, duplicated or delayed messages | NOTIFY is a hint, and the refresh timer is the fallback [measured: X2]. NOTIFY is retransmitted until acknowledged [S14 §3.6]. A NOTIFY for a serial reached the cut-off secondary right after healing [measured: X3] | Slower propagation, not wrong data |
| Node returning after a long absence | It transfers the missing changes, as IXFR when history exists or as AXFR [S1 "request-ixfr"; measured: X4, recovery in about 2 s] | Serves again after the transfer |
| Retry of an administrative operation | An identical `add` is accepted and changes nothing, and the serial is not advanced [measured: X6] | The same final state |
| Two concurrent administrative changes | Both are applied, in some order, with consecutive serials [measured: X6] | Both changes present |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | The primary of the zone only [S14 §2.1; measured: X5] |
| C2 | Accepted vs. visible | Accepted when the primary applies the change and advances the serial. Visible on a secondary after NOTIFY and transfer, or at its next refresh [measured: X1, X2] |
| C3 | Consistency | Eventual, with a stale window up to EXPIRE. A secondary can answer authoritatively that a name does not exist when it does on the primary [measured: X3] |
| C4 | Failure and partition behavior | Secondaries answer from their copy until EXPIRE, then SERVFAIL without AA [measured: X3, X4]. The primary has no automatic replacement |
| C5 | Node recovery | Transfer after reconnect or restart, IXFR when history exists. The expiry time survives a restart [measured: X4, X7] |
| C6 | Idempotency | An identical update is a no-op. Concurrent updates get distinct serials [measured: X6] |
| C7 | Admin security | Access lists such as `allow-transfer`, `allow-notify` and `allow-update` exist [S1]. The experiment used address-based `allow-update`. Other mechanisms were not read |
| C8 | Observability | `rndc zonestatus` shows the zone type, serial, next refresh and expiry [measured: X0]. Logs record NOTIFY, transfers, refresh and expiry [measured: X1, X4] |

**What this teaches us for P18.**

- **Adopt: a staleness bound counted from the last successful confirmation, that survives a restart** (C3, C4, R6.2, R8.1). BIND keeps the expiry time across a restart, so a restart cannot make old data fresh [measured: X7]. P18 must persist the time of the last confirmation.
- **Adopt: refuse to answer authoritatively after the bound** and answer SERVFAIL without AA (C4, R6.1). It is the behavior the standards leave undefined and BIND documents [S3 "Notes"; measured: X4].
- **Adopt: NOTIFY as a hint with polling as the fallback** (C2, C4) [measured: X2].
- **Adopt: an identical repeated operation changes nothing and is acknowledged as success** (C6, R9.1) [measured: X6].
- **Adopt: concurrent operations get a defined order and consecutive versions** (C2, R9.3) [measured: X6].
- **Adopt: install a full zone by building a copy and swapping it in** (C2, R5.3), not by applying changes to the live zone [S2 "Incremental Zone Transfers (IXFR)"].
- **Adopt: a status command that shows type, serial, next refresh and expiry** (C8, R7.1, R10.3) [measured: X0].
- **Discard: the single primary with no replacement** (C1, C4): P18 must survive the loss of the node that accepts writes (R5.2, SA-05).
- **Discard: serving a stale negative answer with AA without any indication** (C3, R7): BIND did this within the bound [measured: X3]. P18 should at least expose the staleness (R7.1, R10.1).
- **Discard: notification throttling that delays visibility** (C2): `notify-delay` made a change that followed another one wait about 5 s [measured: X1]. P18 defines its own visibility bound (R5.1).
- **Open question: how BIND keeps the expiry time across a restart** (C5). The pages read do not say how, and we did not inspect its files. P18 must choose its own mechanism and clock (SA-05 and the Conference 3 warning about local time).
- **Open question: whether BIND shows partial changes during an IXFR** (C2). The manual only mentions a possible slowdown.

### E2. CoreDNS

| Field | Value |
|-------|-------|
| Type | authoritative DNS server and forwarder built from plugins |
| Version surveyed | Documentation of the `master` branch, read 2026-11-15 |

**Summary.** CoreDNS is a DNS server written in Go that chains plugins, each performing one DNS function [S4]. It can serve zone data from a file, act as a secondary, serve from etcd or Kubernetes, forward, cache and export metrics [S4]. It has no replication protocol of its own beyond DNS zone transfers.

**Architecture.**

- A request goes through the chain of plugins configured for its zone [S4].
- `file` serves a preloaded RFC 1035 master file. The SOA owner must match the zone. **An invalid reload leaves the last successfully loaded zone in service** [S5]. `auto` loads zone files from a directory [S8].
- `secondary` fetches a zone from a primary by **AXFR only**. The retrieved zone **is not committed to disk**, which the documentation calls "a violation of the RFC": restarting CoreDNS retrieves all secondary zones again [S6].
- `transfer` answers outgoing AXFR and IXFR for `file`, `auto`, `secondary` and `kubernetes`. It answers IXFR with AXFR fallback if the zone has changed, and sends NOTIFY to the configured addresses [S7].
- `etcd` implements the older SkyDNS service discovery from etcd. The documentation says it is **not suitable as a generic DNS zone data plugin**: only a subset of record types is implemented and subdomains and delegations are not handled [S12].

**Replication.**

- Outgoing: `transfer` with `to` addresses sends NOTIFY and answers AXFR and IXFR, with access rules such as `allow type IXFR net ...` [S7].
- Incoming: `secondary` retries AXFR every 10 s if the primaries do not answer at startup. When the refresh timer fires a random jitter of 5 s is applied before fetching, and 2 s on retry. Transfer errors are logged [S6].
- `file` and `auto` reload a zone when the SOA serial changes, checked every minute by default, or by modification time with `reload_by_mtime` [S5; S8].
- Catalog zones (RFC 9432) can be consumed by `secondary` [S6].

**Flow of a change.** A new zone file is picked up when its SOA serial changes [S5; S8]. For a secondary, the primary's NOTIFY or the refresh timer triggers an AXFR [S6; S7]. Accepted and visible are not defined in the pages read.

**Behavior under failure.**

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash and restart | A secondary retrieves its zones again by AXFR, retrying every 10 s while the primaries do not answer [S6] | Not covered in the pages read |
| Primary crash | Not covered in the pages read | Not covered |
| Crash in the middle of a change | An invalid reload keeps the last good zone [S5] | The previous zone |
| Network partition | Not covered in the pages read. The `secondary` documentation does not mention an expiry | Not covered |
| Lost, duplicated or delayed messages | Not covered in the pages read | Not covered |
| Node returning after a long absence | Full AXFR on start [S6] | Not covered |
| Retry of an administrative operation | Not applicable: zones are managed as files or by transfer | |
| Two concurrent administrative changes | Not applicable | |

**Criteria summary.**

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | The source of the zone file or the external primary. CoreDNS adds none [S5; S6] |
| C2 | Accepted vs. visible | Not defined in the pages read. The serial change triggers reload [S5] |
| C3 | Consistency | Not covered in the pages read |
| C4 | Failure and partition behavior | Not covered in the pages read |
| C5 | Node recovery | A secondary refetches by AXFR on start [S6] |
| C6 | Idempotency | Not applicable |
| C7 | Admin security | Access rules on outgoing transfers [S7]. TSIG was not read |
| C8 | Observability | `/health` [S10], `/ready` that returns 503 with the list of plugins not ready [S9], and Prometheus metrics, including responses by zone, rcode and plugin [S11] |

**What this teaches us for P18.**

- **Adopt: a readiness endpoint that answers 503 and lists what is not ready** (C8, R8.3, R10.3) [S9]. It maps to "ready to answer authoritatively" with an explanation of why not.
- **Adopt: metrics labeled by zone and response code** (C8, R10.1) [S11].
- **Adopt: an invalid reload leaves the last good zone in service** (C2, R1.5, R5.3) [S5].
- **Adopt: a reload driven by a version change, not by the clock** (C2) [S5; S8].
- **Discard: a secondary that does not persist its zone** (C5, R8.1): the documentation itself calls it a violation of the RFC [S6].
- **Discard: AXFR-only transfers** (C5): a full transfer for every change [S6].
- **Open question: what CoreDNS answers when a secondary cannot reach its primary for a long time** (C4). The pages read do not describe an expiry. Reading the source or running it would settle it.

## 3. Comparison with the P18 requirements

Only what the sources and the experiment show. Blank means not covered.

| Requirement | BIND | CoreDNS |
|-------------|------|---------|
| R5 accepted vs. visible | Accepted at the primary; visible after NOTIFY and transfer, 0.0 to 0.6 s idle, about 5 s after another change, 17 to 24 s without NOTIFY [measured: X1, X2] | Not defined in the pages read |
| R6 queries when nodes are cut off | Authoritative answers until EXPIRE, then SERVFAIL without AA [measured: X3, X4] | Not covered |
| R7 detect and explain stale zones | `rndc zonestatus` and logs, but a stale secondary answers normally within the bound [measured: X0, X3] | `/ready` and metrics, with no staleness state in the pages read [S9; S11] |
| R8 recovery and readiness | Transfer after reconnect; expiry survives a restart [measured: X4, X7] | Full AXFR on start; `/ready` [S6; S9] |
| R9 repeated and concurrent operations | An identical update is a no-op; concurrent updates get consecutive serials [measured: X6] | Not applicable |
| R10 observability | Logs and `rndc zonestatus` [measured] | Health, readiness and Prometheus metrics [S9; S10; S11] |

## 4. Open questions of the study

- **Knot, NSD and PowerDNS were not surveyed.** The catalog does not name them.
- **CoreDNS was not run.** Its behavior under partition and expiry is the main gap.
- **The experiment is small.** One machine, one zone, three nodes, shortened timers and two runs. It does not test crashes in the middle of a change, a secondary restart before its first transfer, or large zones.
- **BIND's authentication mechanisms** (TSIG and others) were not read.
- **The mechanism that keeps BIND's expiry across a restart** is not known (see section 2).
- **The SOA fields are only what the primary says.** BIND lets the secondary clamp them (`min-refresh-time` and friends). Whether P18 should let a node override the zone's timers is a design question for DS-02.

## Sources

All accessed 2026-11-15.

- [S1] Internet Systems Consortium, "BIND 9 Administrator Reference Manual", branch `bind-9.18`, file `doc/arm/reference.rst`. Options used: `notify`, `notify-delay`, `also-notify`, `request-ixfr`, `request-expire`, `ixfr-from-differences`, `max-journal-size`, `min-refresh-time`, `max-refresh-time`, `min-retry-time`, `max-retry-time`, `primaries`. https://github.com/isc-projects/bind9/blob/bind-9.18/doc/arm/reference.rst
- [S2] Internet Systems Consortium, BIND 9.18 manual, file `doc/arm/advanced.inc.rst`. Sections "The Journal File", "NOTIFY", "Incremental Zone Transfers (IXFR)". https://github.com/isc-projects/bind9/blob/bind-9.18/doc/arm/advanced.inc.rst
- [S3] Internet Systems Consortium, BIND 9.18 manual, file `doc/arm/general.rst`, section "Notes" (footnote on RFC 1035). https://github.com/isc-projects/bind9/blob/bind-9.18/doc/arm/general.rst
- [S4] CoreDNS, `README.md`. https://github.com/coredns/coredns/blob/master/README.md
- [S5] CoreDNS, plugin `file`. https://github.com/coredns/coredns/blob/master/plugin/file/README.md
- [S6] CoreDNS, plugin `secondary`. https://github.com/coredns/coredns/blob/master/plugin/secondary/README.md
- [S7] CoreDNS, plugin `transfer`. https://github.com/coredns/coredns/blob/master/plugin/transfer/README.md
- [S8] CoreDNS, plugin `auto`. https://github.com/coredns/coredns/blob/master/plugin/auto/README.md
- [S9] CoreDNS, plugin `ready`. https://github.com/coredns/coredns/blob/master/plugin/ready/README.md
- [S10] CoreDNS, plugin `health`. https://github.com/coredns/coredns/blob/master/plugin/health/README.md
- [S11] CoreDNS, plugin `metrics` (documented as `prometheus`). https://github.com/coredns/coredns/blob/master/plugin/metrics/README.md
- [S12] CoreDNS, plugin `etcd`. https://github.com/coredns/coredns/blob/master/plugin/etcd/README.md
- [S13] P. Mockapetris, "Domain Names - Concepts and Facilities", RFC 1034, 1987. Section 4.3.5. https://www.rfc-editor.org/rfc/rfc1034.txt
- [S14] P. Vixie, "A Mechanism for Prompt Notification of Zone Changes (DNS NOTIFY)", RFC 1996, 1996. Sections 2.1, 3.6. https://www.rfc-editor.org/rfc/rfc1996.txt
- [S15] M. Ohta, "Incremental Zone Transfer in DNS", RFC 1995, 1996. Section 4. https://www.rfc-editor.org/rfc/rfc1995.txt
- Experiment: `docs/state-of-the-art/experiments/bind-three-nodes/bind_experiment.py` with BIND 9.18.50, two complete runs on 2026-11-15, plus two runs of scenario X0 with and without the BIND default refresh and retry limits.
