# Data model, persistence and administrative security

| Field | Value |
|-------|-------|
| Status | **Accepted** and built, in the Python and the Go node |
| Issue | DS-03 |
| Depends on | DS-01 ([ADR 0001](../adr/0001-replication-and-failure-model.md), accepted), DS-02 ([semantics](semantics.md), accepted) |
| Date | 2026-11-15 |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | The other member, on each pull request that changed it |

This document closes the technical details that the architecture needs: what a zone is in memory, what an administrative operation and a log entry look like, how the zone version relates to the SOA serial, what is written to disk and how a node recovers, and how the administrative interface is protected. Every format here is language-neutral, so the Python code of the first delivery and the Go code of the second can read each other's files and pass the same tests.

## 1. Sources and conventions

- **Tags.** `[ADR]` is ADR 0001 and `[DS-02]` is the semantics document. `Rn` is a requirement of the [requirements document](../requirements/requirements-and-scope.md). `[D2 E1]`, `[D3 E2]` and similar tags point to entries of the [state-of-the-art surveys](../state-of-the-art/README.md). `[S1 §x]` is a published source from the list at the end. `[inferred]` marks our own reasoning. `[proposal]` marks a value or choice to be confirmed by tests or by the team.
- **Constraint from the build rules.** Besides Ray, the first delivery uses only the Python standard library. Every mechanism below uses only `hashlib`, `hmac`, `zlib`, `json`, `os`, `socket`, `threading` and similar. The HTTP of section 7 is our own small server and client on sockets (`core/httpwire.py`, `adapters/httpserve.py`, `adapters/httpclient.py`), not `http.server` or `http.client`. The same mechanisms exist in the Go standard library.
- **What is decided here.** The ADR and DS-02 left these open: the form of the zone version (Q12), the history kept for catch-up and the snapshot policy (Q3), the protocol and the security of the administrative interface (Q8, Q10), and the hash that detects divergence (Q14). Each has a proposal in the sections below, and section 10 lists what is still open.

## 2. Data model

### 2.1 Names, record sets and zones

| Concept | Definition |
|---------|------------|
| Name | A sequence of labels, compared without regard to case and stored with the case the administrator wrote (R3.6). At most 255 bytes in wire form, labels of at most 63 bytes [S2 §3.1] |
| Record set (RRset) | All records with the same owner name, type and class IN. It has **one TTL** [S3 §5.2] and a set of rdata values with no duplicates. The order of the values is not significant and is not preserved |
| Rdata | Stored in **wire form without compression**, as the codec produces it, with the case of names kept as written. Two rdata values are equal when their canonical forms are equal (section 5.1) |
| Zone | A name (the apex), a version, and a map from (owner, type) to record set. The SOA and the NS records of the apex are ordinary record sets at the apex name |
| Node state | A table of zones, the deduplication table (section 4.3), `clock_hi` (section 4.3) and the index of the last applied entry |

A zone is an **immutable value**. Applying an operation builds a new zone value from the old one and replaces the reference to it in one step, so a query never sees part of a change (R5.3). Record sets that did not change are shared between the old and the new value [D1; D2 E1: atomic switch].

### 2.2 Validity rules

The function that applies an operation checks these rules.

**Where each rule is checked.** The rules that look at one record set alone (`invalid_rdata`, `invalid_ttl`, `limit_exceeded` for values and octets, one value for CNAME and SOA) need no state, so they are also checked **before the leader appends**: a request that breaks one is Refused as `malformed` (400), with the rule's code at the start of the detail, and never reaches the log. That keeps data that nothing could apply out of the replicated log. The same check runs again when the entry is applied, so an entry from any source gets the same answer on every node. The rules that need the state of the zone (`zone_exists`, `no_such_zone`, `cname_conflict` against other data, `version_mismatch`, `last_apex_ns` and the rest) are checked only when applying, and the outcome is Rejected with the code.

**Batches.** A batch is one change, so the rules about the apex (it keeps its SOA and at least one NS) are those of the zone it ends with, not of each step: deleting the NS records and putting new ones in one batch is a replace. A batch that ends without them is Rejected (`last_apex_ns`, `soa_invalid`) and changes nothing. A single `delete_rrset` is its own final state. A failed check rejects the whole operation, with the same result on every node (R1.5).

| Code | Rule |
|------|------|
| `zone_exists`, `no_such_zone` | `create_zone` needs a zone that does not exist. Every other operation needs one that does |
| `no_such_rrset` | `delete_rrset` needs the record set to exist |
| `name_outside_zone` | Every owner name is the apex or a subdomain of it |
| `cname_conflict` | A name with a CNAME has no other type, and a CNAME is the only value of its set [S3 §10.1] |
| `apex_cname` | The apex has no CNAME |
| `soa_invalid` | The apex SOA exists, has exactly one value, and cannot be deleted by `delete_rrset` (use `delete_zone`) |
| `last_apex_ns` | The apex keeps at least one NS record |
| `ns_below_apex` | NS records exist only at the apex (no delegation, R1.5) |
| `wildcard_name` | No owner name has the label `*` (R1.5) |
| `invalid_rdata` | The rdata does not parse for its type, or a TXT string is longer than 255 bytes |
| `version_mismatch` | The operation carried `if_version` and the zone has another version |
| `limit_exceeded` | A limit of section 2.3 would be passed |
| `id_reused` | The operation ID was used by another operation (section 4.3) |

### 2.3 Limits [proposal]

Limits keep entries, snapshots and applying time bounded. They are checked when applying, so every node agrees.

| Limit | Value |
|-------|-------|
| Zones in the group | 64 |
| Records in a zone | 10 000 (the scale target of RQ-01) |
| Values in a record set | 64 |
| Octets of rdata in a record set | 16 384. A record cannot exceed 65 535 octets on the wire (RDLENGTH has 16 bits) and a reply over TCP cannot exceed 65 535 (its length prefix); this keeps one set far inside both, so that anything the apply function accepts can be hashed, put in a snapshot and answered. An earlier rule let a TXT of 65 792 octets in, and the first node to hash it stopped, then every node that replayed the entry |
| Operations in a batch | 100 |
| Size of one log entry | 1 MiB |
| Size of an administrative request body | 256 KiB |

## 3. Zone version and SOA serial (Q12)

**Proposal.** The **version of a zone is the index of the last log entry that changed it.** The SOA serial the nodes publish is the **version modulo 2³²**. Neither is chosen by the administrator. A serial in an SOA value that the administrator sends is ignored when applying.

| Option | Consecutive | Same on all nodes | Never reused | Needs extra state |
|--------|-------------|-------------------|--------------|-------------------|
| A. Per-zone counter, +1 per change | Yes | Yes | No: delete and create restarts it | One counter per zone |
| B. Date-based serial (YYYYMMDDnn) | No | Only if the leader chooses it | No | The date, which is a nondeterministic input |
| **C. Log index of the last change (chosen)** | No (gaps) | Yes, by the log matching property [D4 E1] | **Yes** | None |

- **Why C.** It is deterministic and needs no state of its own. It never goes back, even when a zone is deleted and created again, so a resolver that cached an SOA never sees an old serial return. A no-op operation occupies a log index but does not change the zone, so the version stays [DS-02 4.1].
- **Gaps.** Operations that were rejected, duplicated or did not change the zone consume indexes. A serial may advance by any amount up to 2³¹ − 1 [S1 §3.1], so DNS does not need consecutive serials. The metrics show the lag in entries, not in serial values.
- **Wrap-around.** A log index is a 64-bit number. The serial uses its low 32 bits and follows serial number arithmetic [S1 §3]. A serial is correctly ordered as long as fewer than 2³¹ entries pass between two observations, which a deployment of this size never reaches.
- **Other SOA fields.** MNAME, RNAME, REFRESH, RETRY, EXPIRE and MINIMUM are data that the administrator edits. They do not drive the replication of P18 [DS-02 section 7, Q5]. MINIMUM is the TTL of negative answers (R2.2).

## 4. Operations and log entries

### 4.1 Operation kinds

An **operation** is one request of the administrator. Every operation has a client-chosen **ID** (1 to 64 characters from `A-Z a-z 0-9 - _`; UUIDs are the recommendation) and, except `create_zone`, may carry `if_version`, a precondition on the version of its zone (`create_zone` has none: it needs a zone that does not exist, and one that carries `if_version` is Refused as malformed). If the version is different when the operation is applied, it is rejected with `version_mismatch`. This is optimistic concurrency, which gives two administrators a clear error instead of a silent overwrite (R9.3; A15 of the synthesis).

| Kind | Fields | Effect |
|------|--------|--------|
| `create_zone` | zone, SOA fields, at least one apex NS | Creates the zone with its SOA and NS (R1.1) |
| `delete_zone` | zone | Deletes the zone with all its records (R1.3) |
| `put_rrset` | zone, name, type, ttl, rdata list | Replaces the whole record set. Creates it if missing (R1.2) |
| `delete_rrset` | zone, name, type | Removes the record set (R1.2) |
| `batch` | zone, list of `put_rrset` and `delete_rrset` | Applies the items in order to a working copy. Either all succeed and the zone changes once, or the batch is rejected and says which item failed (R5.3) |

`create_zone` and `delete_zone` are not allowed inside a batch.

**Presentation form against stored form.** The administrative interface accepts rdata in text form (`10.0.0.9`, `mail.example.test.`). The administrative core converts it to the wire form and normalizes names **before** the leader appends the operation. The log therefore holds validated, typed content, and applying an entry never depends on a parser that may change between versions or languages.

### 4.2 Outcomes and where each is produced

| Outcome | Produced | Codes |
|---------|----------|-------|
| Accepted | When applying: committed, and it changed the zone (`applied`) or left it as it was (`no_change`) | `applied`, `no_change` |
| Rejected | When applying: committed, and a rule of section 2.2 failed | The codes of section 2.2 |
| Refused | Before appending, on the node that received the request | `unauthenticated`, `forbidden`, `bad_time`, `malformed`, `too_large`, `id_reused`, `not_leader`, `no_leader`, `not_ready`, `rate_limited` |
| Unknown | The administrator's client did not get an answer | None. It retries with the same ID |

These are the four outcomes of DS-02 section 4.1. `no_change` happens only when a `put_rrset` writes exactly the current record set, or a batch changes nothing.

### 4.3 Operation ID and the deduplication table

The deduplication table is **part of the replicated state**. It maps an operation ID to a record: the principal, the digest of the content, the outcome and code, the resulting version and the index of the entry. So every leader and every recovered node knows what was done [DS-02 4.2].

- **Digest of the content.** SHA-256 of the canonical JSON (section 5.1) of the operation as it is logged, without its ID and principal. Two requests that mean the same thing in different spelling, such as an IPv6 address written two ways, have the same digest because the stored form is normalized.
- **Rule at the leader, before appending.** Look up the ID in the table and in the operations appended but not committed. A match with the same principal and digest returns the recorded outcome, or Unknown if it is not committed yet. A match with another principal or digest is Refused (`id_reused`). No match means a new operation [DS-02 4.2].
- **Rule when applying.** The leader's check is not enough: after a leader change a retry can reach the new leader while the first copy is still in its log, so two entries with the same ID can both be committed. The apply function looks up the ID in the table. If the ID is present with the same principal and digest, the entry changes nothing and its outcome is that of the first one. If the ID is present with another principal or digest, the entry is **Rejected** with `id_reused`. Both decisions are the same on every node.
- **Eviction.** The table keeps the last **100 000** operations by log index and forgets the oldest when there are more. Only the order of the log decides, so every node forgets the same records, and no clock is involved. An earlier rule dropped records by the wall-clock time at which the leader received the request (`at`, 24 hours behind the highest `at` applied); one entry stamped by a leader whose clock was a day ahead made the table forget every record stamped by a correct clock, and a retry of an operation that had been applied was applied again. The cap must be larger than the operations that can be applied while an ID is in use: the replay window of a signed request (300 s, 8.4) and the longest a client keeps retrying, at the most the group can write. The leader appends at most `max_write_rate` operations a second (100) with a burst of `write_burst` (1000), and a node does not start with values for which the table is too small (`1000 + 100 × 2F` is 61 000, below the 100 000 kept). Without that limit a group that writes 587 operations a second (EXP-6, with the group commit) forgets an ID after about 170 s, inside the 600 s of 8.4. The records carry no time, and the snapshot has no `clock_hi`. [proposal]

### 4.4 Log entry

One log for the group (ADR 4.2). An entry has these fields:

| Field | Meaning |
|-------|---------|
| `i` | Index, from 1, consecutive |
| `t` | Term of the leader that created it |
| `k` | `"op"` for an operation, `"noop"` for the empty entry a new leader appends at the start of its term [ADR 4.3] |
| `id` | Operation ID (operations only) |
| `p` | The principal (identity) that authenticated the request |
| `at` | Leader wall-clock time in milliseconds when the request was received. **Informational and for eviction only.** Applying never compares it with the clock of the node |
| `op` | The normalized operation: kind, zone, `if_version`, and the typed content |

The leader adds `at` before appending. It is the only nondeterministic input an operation carries, together with the serial, which is derived from the index [ADR 4.2; D4 §5].

## 5. Canonical encodings

### 5.1 Canonical JSON

Every JSON document that is stored, hashed or compared is encoded as **canonical JSON**, so that equal values give equal bytes on every node and in both languages:

- UTF-8 without a byte order mark, and no whitespace between tokens.
- Object keys are unique strings, sorted by code point, which is the same as sorting their UTF-8 bytes.
- Numbers are integers in the signed 64-bit range, in plain decimal: no fraction, no exponent, no `-0`, no leading zeros.
- The other values are strings, `true`, `false`, `null`, arrays and objects. Binary values such as rdata are lowercase hexadecimal strings.
- Inside strings only these are escaped: `"` as `\"`, `\` as `\\`, U+0008, U+0009, U+000A, U+000C and U+000D as `\b`, `\t`, `\n`, `\f`, `\r`, and the other characters below U+0020 as `\u00xx` with lowercase hexadecimal. Every other character, including U+007F, U+2028, U+2029, `/`, `<`, `>` and `&`, is written as its UTF-8 bytes.

A reader accepts only this form: valid JSON written in any other form is refused, so two encodings of one value never coexist. Python's `json.dumps` with `sort_keys=True`, `separators=(",", ":")` and `ensure_ascii=False` writes this form, and `p18.core.canonical` adds the checks. Go's `encoding/json` does not: it escapes `<`, `>` and `&` unless told not to, and always escapes U+2028 and U+2029 [Go `encoding/json` documentation], so the Go version needs its own encoder. The golden vectors of `tests/test_canonical.py` fix the bytes for both languages (TS-01).

### 5.2 Zone hash (Q14)

The hash of a zone detects divergence (DS-02 4.5). It does not depend on JSON. It is SHA-256 over this byte sequence:

```
"P18-ZH2"
zone apex name, wire form, lowercase
number of record sets (4 bytes)
the sum of the digests of the record sets, modulo 2^256 (32 bytes)
```

The digest of a record set is SHA-256, read as a 256-bit integer, over a byte sequence built in the canonical form of DNS security [S4 §6.1 to §6.3]:

```
"P18-RS1"
owner name, wire form, lowercase
type (2 bytes), class (2 bytes, IN), TTL (4 bytes), number of values (4 bytes)
for each value, ordered as unsigned byte strings of its canonical form:
    length (4 bytes), canonical rdata
```

The canonical rdata has the names inside NS, CNAME, MX and SOA lowercased [S4 §6.2]. The SOA serial is the derived one, so two nodes at different versions have different hashes. The leader sends, with its messages, a list of (zone, version, hash). A follower compares the zones where its version equals the leader's.

**Cost.** The sum is kept by the zone: a change of one record set costs two digests (the old set out, the new one in) and not a pass over the zone, and the hash is then a constant-time function of the sum. The first design hashed every record set again on every change, in every node: a write on a zone of 9 000 records took 120 ms instead of 10 ms, the loop of the node was busy for that long, and with persistence on the leader missed the acknowledgements it waits for and stepped down. The sum does not depend on order, which is what makes it incremental. It is a check for bugs and damage between copies that are not adversaries (a node that lies is outside the failure model, ADR 0001 5.2 N1), not a defence against someone who chooses record sets that collide.

## 6. Persistence

### 6.1 What is stored

One directory per node, outside the directory of the Ray session, because a killed actor loses its memory and a session directory may be removed [architecture prototype results]:

```
node-<id>/
  meta                 format version, node ID, group ID, joining, boot          atomic replace: at creation, at each start (boot), when joining ends
  hardstate            current term and vote                                     atomic replace, fsync
  hint                 time of last confirmation, highest known commit index    atomic replace, fsync at most once per τ
  log/<first-index>.seg   append-only segments of log entries                    fsync before acknowledging
  snapshots/<index>.snap  complete state at an index                             atomic replace, fsync
  audit.log            audit records of requests handled by this node            append, hash chain (8.5)
  audit.log.<seq>      the audit files after it, from the record <seq> on        the same chain; at most 8 files
```

### 6.2 File formats

**Record.** Every file except snapshots is a sequence of records:

```
length: 4 bytes, big-endian        payload size, at most 1 MiB + 4 KiB
crc:    4 bytes, big-endian        CRC-32 (IEEE) of the length bytes and the payload
payload: length bytes              canonical JSON
```

The CRC covers the length so a damaged length is detected. A length above the limit is treated as damage and nothing is allocated. CRC-32 IEEE exists in the Python `zlib` and the Go `hash/crc32` modules.

- **Segment.** Records with log entries (section 4.4). Indexes are consecutive across records and segments. A segment is closed and a new one started at 8 MiB. The file name is the index of its first entry.
- **`hardstate`.** One record `{"term", "voted_for"}`. It is replaced as a whole, and the new value is durable before the node replies to any message [ADR 4.3; S5 Figure 2].
- **`hint`.** One record `{"last_current_ms", "commit"}`. `last_current_ms` is the wall-clock time in milliseconds of the end of the last freshness lease [DS-02 4.4]. `commit` is the highest commit index the node has learned. It is rewritten at most every τ (1 s) while the node is fresh and when the node stops being fresh.
- **Snapshot.** `"P18SNAP1"`, an 8-byte length, the body as canonical JSON, and a SHA-256 of everything before it. The body has the index, the term of that entry, `clock_hi`, every zone (version and record sets) with its hash of section 5.2, and the deduplication table.

### 6.3 Write discipline

| Step | Rule | Why |
|------|------|-----|
| Appending entries | Write, `fsync`, then acknowledge or count toward the majority. Several entries may share one `fsync` | A committed entry must not be lost [ADR 4.3] |
| Term and vote | Replace `hardstate` and `fsync` the file and its directory before replying to any message | A node that forgets a vote can vote twice in a term [S5 Figure 2] |
| Snapshot | Write to a `.tmp` name, `fsync`, rename, `fsync` the directory. Delete older files only after that | A crash leaves either the old or the new snapshot, never half of one |
| `hint` | Replace and `fsync` at most once per τ | A crash can lose at most the last τ. An older `last_current_ms` makes the node believe it has been away longer, which errs toward not answering [DS-02 4.4]. An older `commit` makes it replay a little less, and its data is at most τ behind what it had [inferred]. A consequence for what a client sees: after a restart a node can answer, as Stale data, a serial older than the last one it answered before it stopped, by what was committed in the last τ. While a node runs its serial never goes down, and after a restart it never goes back further than that (INV-8 of TS-01 checks both) |

**The `hint` file goes beyond Raft.** In Raft the commit index can restart from zero and the state machine is rebuilt only when a leader announces what is committed [S6 §3.8]. That would leave a restarted node with nothing to answer from, even in the stale window of DS-02. The `commit` hint lets it replay the entries that it already knew were committed, and serve them stale. Entries after the hint are never applied until a leader announces them.

### 6.4 Snapshots, history and compaction (Q3)

| Rule | Value [proposal] |
|------|------------------|
| A node takes a snapshot of its applied state when | 1000 entries have been applied since the last one, or the log since then exceeds 8 MiB |
| Snapshots kept | The latest two |
| Log kept | Whole segments that contain any entry from `latest snapshot index − 1000` onward. In memory the log is dropped exactly to that point (`log_keep`, `snapshot_every` and `segment_size` are the parameters of the node) |
| A follower whose next needed entry is no longer in the leader's log | The leader sends its latest snapshot in chunks of at most 256 KiB, each answered with where the follower is, then the following entries (R8.4). A follower whose log already holds the last entry of the snapshot, in the same term, applies the entries from its own log and installs nothing. After an installation the follower's log starts after the snapshot |
| Installing a snapshot | Verify its SHA-256, recompute each zone hash and compare with the snapshot, build the whole state, then swap it in one step [D3 E1; D4 E1]. The file is written first, then the old log is removed **newest segment first**, so that a crash at any point leaves a log without a gap, behind a snapshot that is ahead of it (6.5 step 4) |
| Who does the work | The core captures the applied state when a snapshot is due (references, not data: zones and deduplication records are immutable), and the runtime encodes it **on another thread** (`PrepareSnapshot` and `SnapshotPrepared`, `core/node.py`). The files are written by the loop when the answer comes, because they have one owner. With the encoding in the loop, a zone of 9 000 records stopped it for over 100 ms at every snapshot and the leader stepped down |

Zones are small, so the leader sends a snapshot as a whole. Each node takes snapshots on its own, at its own applied index. Two snapshots of the same index are identical because the state and the canonical encoding are deterministic.

### 6.5 Recovery procedure (R8.1, R8.2)

On start, in order. The repairs (deleting `.tmp` files in step 1, cutting a torn tail in step 5, writing `meta` for a new node in step 2) are made only after every check has passed, so a node that stops leaves its files as they were, for an operator to look at:

1. Delete `*.tmp` files.
2. Read `meta`. If it is missing while other files exist, or damaged, **stop** (`damaged_meta`). An unknown format version stops the start (`unknown_format`), and so does a node or group ID that differs from the configuration (`wrong_node`): the files of another node hold its votes, and a node that inherited them could vote twice in a term. A new node, with no files, writes `meta`, as a **founder** if the configuration says it is one of the nodes the group was created with (`bootstrap`), and as **joining** in any other case (step 9). The files say what the node is, and later starts do not read the configuration for it: a node does not become a founder by being restarted. `meta` also keeps `boot`, the number that tells the peers one process of this node from the next: every start takes a number above the last one written and above the last wall time in the hint, so a clock that went back cannot make the peers take the new process for an old one and drop its frames.
3. Read `hardstate`. If it is missing and there is no log or snapshot, the node is new (term 0, no vote). If it is missing or damaged while a log or snapshot exists, **stop** (`damaged_hardstate`): a node that cannot prove its vote must not vote [S6 §3.8].
4. Pick the newest snapshot whose SHA-256 matches and that agrees with the log: its index is in the log and the entry there has the snapshot's term, or it is at the entry just before the log starts, or it is ahead of the end of the whole log, or **it is inside the log with another term at its entry**. The last two are an installation from the leader that was interrupted: the snapshot is written first, so what is left of the old log is behind it or does not agree with it, and the whole log is dropped. (A node never disagrees with its own snapshot, because a snapshot holds applied entries and those are never replaced.) A snapshot that ends before the log starts leaves a gap and is skipped. Any other is skipped and the previous one is used, or the log is replayed from entry 1 if the log starts there. If the file of a snapshot exists that the log cannot stand in for (its index is beyond the end of what can be recovered), **stop** (`damaged_snapshot`): the node had applied those entries and cannot rebuild them, and starting would take a rollback for a clean start with its term and vote kept.
5. Read the segments. The first one may start after entry 1 (the entries before it were compacted); check that the indexes are consecutive from there. The log starts after `base`, and a node whose log does not start at entry 1 needs a whole snapshot to start from.
6. Read `hint`. If missing or damaged, `last_current_ms` is unknown and the node is Expired, and the commit hint is zero. A commit hint beyond the end of the log means the node **lost entries that it had acknowledged**: **stop** (`damaged_log`). The commit index only covers entries on this node's disk (a node acknowledges an entry after its `fsync`, and a leader commits after its own), so a log that ends before the hint cannot be a torn tail. Those entries may be part of a majority, and a node that votes without them can elect a leader that does not have them. The hint is therefore a lower bound of what was durable, and the node does not start without it being true.
7. Load the snapshot and apply every entry up to the commit hint, in order. Build each zone as one value.
8. Enter the Starting regime of DS-02, and leave it as DS-02 5.1 says: with state loaded (a snapshot or a commit hint) the node is Stale if `last_current_ms` is within W of the wall clock and Expired if older or unknown; a node with nothing loaded stays Starting until it has been fresh once.
9. **A joining node** (`meta.joining`) follows the leader and takes its entries and snapshots, and acknowledges them, but it **gives no vote and no Pre-Vote and does not stand for election**. It may have promised votes and acknowledged entries that it no longer remembers, and a majority that counted it could elect a leader without an entry the group had committed (the case: the entry is on A and B, A is down, B is replaced by an empty disk with the same name, and B and the third node elect each other). It stops joining when it is Fresh for the first time: it holds then everything the leader had committed. It takes its vote in the term it sees to be for that leader, so that a request for the same term that was delayed in the network cannot get a second vote from it, makes that durable, and then clears `joining` in `meta` (an atomic replace). If the node stops before that, it is joining again at the next start. A group in which no node can vote, because every one is joining, does not elect a leader: the operator starts the founders with `bootstrap`.

| Situation on disk | Treatment |
|-------------------|-----------|
| The last record of the last segment is cut short, or its CRC fails, and nothing valid follows | **Torn tail.** The write was interrupted before it was acknowledged. Truncate the file there and log it. Safe, because entries are acknowledged only after `fsync` |
| A bad record or a gap in the indexes with valid records after it | **Corruption in the middle.** Stop (`damaged_log`). Dropping entries that may have been committed is not safe. Detection and stopping is what the ADR promises for N4 |
| The log ends before the commit hint, or a snapshot file exists beyond what the log and the good snapshots can rebuild | Stop (`damaged_log`, `damaged_snapshot`). Acknowledged or applied entries are missing |
| A whole snapshot inside the log with another term at its entry | An interrupted installation. Take the snapshot and drop the log |
| All snapshots damaged and the log does not start at 1 | Stop (`damaged_snapshot`) |
| A `.tmp` snapshot | Ignore and delete. It never became the snapshot |
| An entry that fails to apply because of a bug (the state machine raises) | The entry is **rejected with the code `internal_error`**, the same on every node, and nothing changes: every node that applies it fails in the same way, so stopping would stop the whole group, and a restart would replay the entry and stop it again. Running out of memory or of stack depth is not the same on every node and is not caught. Any other exception in the core stops the node with its reason (`NodeCore.handle`) |

`p18.core.store.recover` does steps 1 to 6 and returns, with what it read, a note for each repair and each skipped snapshot or hint. The node writes them to its log, since the core does no input or output itself. `p18.core.node.rebuild_state` does step 7, and `NodeRuntime.recover` runs both before it builds the node.

A node that stopped for damage is reported by the status view with the reason (R7). To return it to service, an operator wipes its directory and starts it with the same identity and **without** `bootstrap`. It starts as joining (step 9), so that what it forgot cannot count against the group [S6 §3.8]: it neither votes nor stands for election until a leader has brought it up to date, which needs a majority of the group to be up. Changing the members of the group, or giving a node a new identity, is a membership change, which is out of scope in both deliveries [ADR N7]. Two cases are not covered: a node that is wiped and started with `bootstrap` (it is a founder by the operator's word, and the old problem returns), and the loss of the disks of a majority at once (the entries of the group are gone, and no rule of the log can bring them back).

## 7. The administrative interface (Q10)

### 7.1 Protocol [proposal]

HTTP with JSON bodies. The wire format is the plain HTTP/1.0 subset that `curl`, `http.client` and Go's `net/http` all speak (a request line, headers, a body of `Content-Length` bytes, one request for each connection; no chunked bodies, no keep-alive), written here on sockets with a fixed pool of workers and a bounded queue, so that a burst of requests waits or is refused and never makes a thread for each. One thread accepts connections and reads their heads without blocking (a selector), and only a connection whose head has arrived whole goes to a worker: connections that say nothing, or a byte at a time, cost a place in a table (256 in all, 32 for one address, 5 s to send the head) and never a worker, so eight of them cannot stop the interface. An accept that fails for a reason that passes (no file descriptors left) is counted and tried again. When the queue is full the answer is 429 `rate_limited` at once. The same small server is rewritten for the Go delivery on `net.Listener`, or replaced by `net/http`, which provides the same format. It works with `curl` and with a test client of a few lines. The interface is a separate endpoint from the DNS port, so queries keep working when administration is down [A14 of the synthesis].

| Request | Meaning | Answered by |
|---------|---------|-------------|
| `POST /v1/ops` | Submit an operation (section 4.1) | The leader. Others answer `not_leader` with the leader's identity when known |
| `GET /v1/ops/{id}` | State of an operation: accepted, rejected, or not found, with version and index. This is how an administrator resolves an Unknown (R5.1) | Any node, from its deduplication table. It may be behind |
| `GET /v1/zones` and `GET /v1/zones/{zone}` | The zones and the content and version of one (R1.4) | Any node, with its regime |
| `GET /v1/status` | Role, regime, applied index, zone versions and the zone states of DS-02 4.5, with reasons (R7.1, R10.3) | Any node, in every regime |
| `GET /v1/metrics` | The metrics of the node as one JSON object (R10.1): role, term, indexes, recovery time, the lag of each follower on the leader, the state of each zone with its reason and when it began, queries by RCODE and the share answered with authority, operations by outcome, queues, drops and `fsync` time. Counts are since the process started | Any node, in every regime. Needs `read` on some zone, like `/v1/status` |

When the node has stopped (its loop ended, and `GET /v1/status` says why), every other `GET` answers 503 `not_ready` with the reason, and a write is refused `not_ready` at once: a 404 would tell the administrator that an operation was never accepted, and that is the answer he needs most when it is not known. The same holds for a node that is only busy: a read that the node cannot answer in time (the queue of the loop is full, or the time is up) answers 503 "the node did not answer" with `Retry-After`, and only a read that the loop answered with "no such zone or operation" is a 404. `GET /v1/metrics` still answers, with what the process still knows.

| Outcome | HTTP status |
|---------|-------------|
| Accepted | 200 |
| Rejected | 409, with the code and the item that failed |
| Refused: `malformed`, `too_large` | 400 and 413 |
| Refused: `unauthenticated`, `bad_time` | 401 |
| Refused: `forbidden` | 403 |
| Refused: `id_reused` | 409 |
| Refused: `not_leader` | 421, with the leader's identity in the body |
| Refused: `no_leader`, `not_ready` | 503 |
| Refused: `rate_limited` | 429 |

A request that has no answer before the write timeout is Unknown. The client reads `GET /v1/ops/{id}` on any node, or sends the same operation again.

## 8. Security of the administrative interface (Q8)

### 8.1 What is protected, and against whom

| Threat | Covered |
|--------|---------|
| A host on the network that is not an administrator sends operations | Yes: authentication (8.2) |
| An administrator tries to change a zone it does not own | Yes: authorization (8.3) |
| An attacker records a valid request and sends it again | Yes: replay protection (8.4) |
| An attacker modifies a request in transit | Yes: the signature covers the method, the path and the body |
| An attacker forges an answer, such as a false Accepted | Yes: signed responses (8.2) |
| Someone later asks who changed a record | Yes: audit (8.5) |
| An attacker reads the traffic | **No.** Requests carry no secret and zone data is published by DNS itself. Optional TLS can be added by the deployment |
| A compromised node | **No.** Out of the model [ADR N1]. Every node holds every administrator key, so a compromised node can forge requests |
| Overload and denial of service | Only bounded sizes and a limit on failed requests (8.6) [ADR N8] |

### 8.2 Authentication: signed requests

**Choice.** Every request is signed with HMAC-SHA256 under a secret that only the administrator and the nodes know. This follows the design of the DNS transaction signature (TSIG): a key name, a signed time and a tolerance, and a signature over the content [S7 §5.1, §5.2]. It is not TSIG on the wire, because the interface is HTTP.

| Header | Content |
|--------|---------|
| `X-P18-Key` | The key ID of the administrator identity |
| `X-P18-Time` | Time of the request in whole seconds since the Unix epoch, in decimal with no leading zero |
| `X-P18-Signature` | Lowercase hexadecimal HMAC-SHA256, under the key, of the string `METHOD \n path-and-query \n time \n key-id \n hex(SHA-256(body))` [S8] |

The signed string is ASCII: the five fields joined by a line feed, with no line feed at the end, and the hash in lowercase hexadecimal. Each field has one form only, and none can hold a line feed, so two requests never sign the same string: the method is 1 to 16 capital letters, the path and query are exactly as in the request line (printable ASCII with no space, starting with `/`), the time is as in its header, and the key ID follows the rule of 8.3. A field in another form is `unauthenticated`.

The node checks, in this order: the body is within the size limit; the key ID is known; the signature is correct, compared in constant time (`hmac.compare_digest` in Python, `hmac.Equal` in Go); the time is within the window (8.4). Any failure is Refused (`unauthenticated` or `bad_time`) with no detail about which check failed beyond the time case, and it is audited. Since the time is checked last, only a request with a correct signature can get `bad_time`.

**Signed responses.** The answer carries `X-P18-Response-Signature`, the HMAC of the request signature, the status and the hash of the response body: lowercase hexadecimal HMAC-SHA256 under the same key of `request-signature \n status \n hex(SHA-256(body))`, with the status in decimal. A client that verifies it knows the answer came from a node that holds the key [S7 §5.3 does the same for answers], and that it answers this request and not an earlier one. A node signs an answer only when the request signature was correct, `bad_time` included.

`p18.core.auth` implements this section and 8.4. The vectors in `tests/golden/auth.json` fix the strings and the signatures for the Go version, and are checked with `openssl`.

| Option | Needs outside software | Replay | Notes |
|--------|------------------------|--------|-------|
| Static bearer token | No | Open to replay, leaks through logs | Rejected: fails R4.3 |
| Mutual TLS with client certificates | Yes: a tool to make certificates. The Python standard library cannot create them | Covered by TLS | Strong, but the setup is heavy and conflicts with the build-from-scratch rule for delivery 1. May be added as a transport option |
| **HMAC-signed requests (chosen)** | No | Time window and operation IDs (8.4) | Every node must know every key |
| Public-key signatures (Ed25519) | Not in Python's standard library. Yes in Go's | Same as above | The best fit for delivery 2: a node would hold only public keys |

### 8.3 Authorization

Each identity has a **key** and a list of **grants**. A grant names a zone or `*` and a set of permissions. A grant on a zone covers that zone only, not the zones below it, and the permissions are independent: none implies another.

| Permission | Allows |
|------------|--------|
| `read` | `GET` requests for the zone (and `status`, the list of zones and the state of an operation, which need `read` on any zone or `*`) |
| `write` | `put_rrset`, `delete_rrset` and `batch` in the zone |
| `zone_admin` | `create_zone` and `delete_zone` for the zone |

The check happens **at the leader, before appending** [R4.2]. It uses the identity from the signature, and the leader writes the principal into the entry. Applying an entry never checks permissions, so the result does not depend on the key file of the node that applies it. Changing a permission affects the next requests and never an entry that is already in the log.

The identities live in a file that every node reads, `admin-keys.json`, with the same content on every node and permission 0600 (owner only). A key is 32 random bytes from `secrets` or the operating system. Storing identities in the replicated state is possible but not done here: it makes the first administrator a bootstrap problem [proposal]. The file is plain JSON, read by `p18.core.auth.read_keys`:

```json
{"format": 1,
 "identities": [
   {"principal": "alice",
    "keys": {"alice-2026-11": "<64 lowercase hexadecimal digits>"},
    "grants": [{"zone": "example.com.", "allow": ["read", "write"]},
               {"zone": "*", "allow": ["read"]}]}]}
```

- Principals and key IDs have 1 to 64 characters from `A-Z a-z 0-9 - _`, like operation IDs. The principal is what the leader writes into the entry.
- An identity may hold several keys, so a key is replaced without a pause: add the new key to the file on every node, move the clients to it, then remove the old one.
- A node reads the file once, when it starts, and does not start if the file is refused or if the group or others may read it (`p18.adapters.admin_http.load_keys`). A change takes effect when each node restarts. Restarting one node at a time keeps a majority, so the group keeps taking writes while a key is replaced. A command to re-read the file without a restart is not built [proposal].
- `p18.adapters.admin_keys` makes a key (32 bytes from `secrets`), adds it to the file and writes the administrator's credentials, both with permission 0600; it also removes a key. `p18.adapters.admin_client` signs requests with those credentials and believes no answer before checking its signature. The Ray driver's own calls (`RayCluster.admin`) travel on Ray's channel and are not signed (8.7).
- A key ID appears once in the file, and so does a secret: two identities that shared a secret could sign as each other.
- A zone is written with its final dot, or as `*`.
- Unknown fields, a repeated field, a fraction and an unknown `format` are errors. Any error refuses the whole file, with the place of the first fault, so a typing mistake never leaves a node with other permissions than the operator meant.

### 8.4 Replay protection

- **Time window.** The leader rejects a request whose time differs from its own clock by more than **F = 300 seconds**, the value RFC 8945 recommends [S7 §10]. Both times are compared in whole seconds, as the header carries them. A larger value helps replay, and a smaller one fails when clocks differ [S7 §10]. This check is made by the leader on the request, never when applying.
- **Operation IDs.** Inside the window, a replayed operation has the same ID and content, and the deduplication table returns the recorded outcome without a second change (section 4.3). After the window the signature is stale. A replay can meet an evicted record only if the leader appended more operations than the table keeps while the copy was valid. A signature is valid for F on either side of the clock, so a copy can arrive up to 2 × F = 600 s after the operation was appended, and the leader appends at most `write_burst + max_write_rate × 2F` operations in that time (section 4.3), fewer than the table keeps. Retention by time was dropped, and so this limit on the rate is what takes its place.
- **We do not keep the latest time per key.** RFC 8945 suggests caching it, and says this can reject valid requests that arrive out of order [S7 §5.2.3]. The operation ID makes it unnecessary.
- **Residual risk.** A request that was Refused before being appended (for example `not_leader`) can be replayed within the window and then applied, because it was never recorded. The `if_version` precondition limits the effect. A node that checks time needs its clock within F of the administrators' clocks.
- **Reads** can be replayed within the window. They return zone data that DNS publishes anyway and status data that is not secret.

### 8.5 Audit (R4.4)

Each node writes one record for every request it handles, including the ones it refuses or does not authenticate. The record of a write that the node took (`accepted`, `rejected`, `unknown`) is written, with `fsync`, **before the reply**. The record of a **read that was answered** (`read`) or of a **refusal** (`refused`), which changed nothing, is made durable lazily: it is appended before the reply, but without an `fsync` of its own, and it becomes durable with the next `fsync` of the file (the next record of a write flushes everything before it), or at the first record of any kind written more than 1 s after the oldest one that was not flushed, or when the node stops. There is no timer thread. The reason is cost: every record paid an `fsync` on the disk of the Raft log, and a client that polls `GET /v1/status` doubled the cost of a write; a flood of refused requests would do the same. What a **power cut** can lose is the records of the last reads and refusals, those since the last flush, and never that of a write that was answered; a process that is killed loses none, since the bytes are already in the page cache.

| Field | Content |
|-------|---------|
| `seq`, `time_ms` | Sequence number and local wall-clock time |
| `node`, `remote` | The node and the address of the sender |
| `key`, `principal` | The key ID that was claimed and the identity, if it authenticated |
| `request` | Method, path, operation ID, kind and zone |
| `status` | The HTTP status of the answer |
| `outcome`, `code`, `version`, `index` | As in section 4.2: `accepted`, `rejected` or `unknown` for a write the node took, `refused` for any refusal, and `read` for a read that was answered |
| `prev` | SHA-256 of the previous record |

A request that the server refuses before the handler sees it (a head that is malformed, too long or late, a connection turned away) has a record too, with the method and path `-` and the code `http_<status>`. These cost their sender nothing, so at most 20 are written each second and the next record says how many were left out (`not_recorded_<n>`). They also count against the address as failures (8.6).

If a write of the audit file fails, the file is cut back to the last whole record, so that the failure leaves no trace in the chain (a full disk is not tampering); if that fails too, the node writes no more records and so answers no more requests, because no answer goes out without its record.

**Format.** A file holds one record per line in canonical JSON (5.1), which escapes every line feed inside a text, so a line is always one record. `prev` is the SHA-256, in lowercase hexadecimal, of the previous line without its line feed, and null for the first record of the node; `seq` counts from 1. A path longer than 256 characters is cut, so a request cannot make the file grow by its own size. A last line with no line feed is a write that a crash interrupted: a write was never answered, so the node cuts the line off when it starts (for a read or a refusal the answer may have gone out, which is the loss allowed above). `p18.core.audit` implements the format and the chain check, and `internal/admin` is its port to Go.

**The file is cut in segments, and the trail is bounded.** A record that would take the file past 64 MiB starts a new one, `audit.log.<seq>`, named by the `seq` of its first record; `audit.log` is the file that starts at 1. The chain goes on across the files as if they were one: `prev` of the first record of a file is the hash of the last record of the file before. The file left behind is flushed first, and the first record of a new file is always flushed, so every file but the newest is whole on the disk. At most 8 files are kept and the oldest are removed, which bounds the trail of a node to about 512 MiB. A file that cannot be removed is tried again at the next change of file and does not stop the writes. The cost is that **the oldest records are lost**: whoever needs them for longer has to copy the files elsewhere before they are removed.

The `prev` field **chains** the records, so removing or editing one is detected by checking the chain: the break shows at the next line, whose `prev` or `seq` no longer fits. A file removed from between two others, or put back, breaks the chain at the first line of the file after it. Three changes are not detected: removing whole records from the end; changing the last record, which has no next line to witness it; and removing the oldest files, which looks the same as the node's own removal (the check says from which `seq` the records left start). The chain is not signed, so someone who controls the node can rebuild it, and it only shows a casual change. Beyond that, every operation that was accepted or rejected carries its principal in the log entry, so any node can say who did it, until log compaction removes the entry. The deduplication table keeps the principal of the last 100 000 operations (4.3). The audit files go back further than the log, up to the bound above.

Each node keeps the files on its own disk, in the directory of the store (`internal/adminhttp/auditlog.go`; `p18.adapters.audit_log` in Python). One lock orders the records of requests answered in parallel; if a record cannot be written, the answer is 500. Every method goes through the same checks, so a `PUT` is audited too. When the node starts it goes on from the last whole record of the newest file, found by reading only the last 64 KiB of the file when the store allows it, and does not judge the rest: a broken chain does not stop a node, since otherwise editing the file would be a way to stop it. `python -m p18.adapters.audit_check DIR...` takes one argument for each node, the directory that holds its audit files or its `audit.log`, checks all the files of the node as one chain, and reports where it first breaks (SEC-10), with the exit status 0 when every chain is whole, 1 when one is broken and 2 when a file cannot be read. A torn last line is reported apart, not as a break.

### 8.6 Limits on failed requests [Could]

A node counts failures per remote address: failed authentications, and the requests that the server refuses before the handler because the head is malformed, too long or late. After 20 failures in one minute it answers `rate_limited` to that address for the next minute without checking signatures. This bounds the cost of guessing and of flooding with bad signatures.

Built (`p18.core.auth.FailureLimit`, used by the endpoint with the node's wall clock): a failure is `unauthenticated` or `bad_time`, or a request that the server refuses before the handler (a head that is malformed, too long or late; `AdminHttp._refused_before_the_handler`, pinned by `tests/test_admin_rate_limit.py`). A `forbidden` refusal does not count, since its signature was right, and neither does a 429, which is the server's own doing. A blocked address is refused before its body is read, and its request is still audited (8.5), so a flood from one address costs one audit record per request but no signature check. A good request does not wipe the count, and when the block ends the count starts again. At most 4096 addresses are watched: past that, the ones whose failures are older than the window are forgotten first, then the ones watched longest, so many addresses cannot make the table grow without end. The count is per node and lives in memory: a restart forgets it.

### 8.7 Messages between nodes (R4.5)

In the first delivery the nodes are Ray actors and the messages travel on Ray's own channel, whose security we do not rely on [assumption: a trusted cluster network]. The transport port of AR-01 carries messages with the sender, a sequence number and an HMAC under one cluster key, so the second delivery can authenticate frames on real sockets. The mechanism is the one of 8.2.

## 9. Coverage of the requirements

| Requirement | Where |
|-------------|-------|
| R1.1 to R1.5 | Sections 2.2, 4.1 |
| R1.4 | `GET /v1/zones/{zone}` (7.1) |
| R2.1, R2.2 | Section 2.1 and the SOA rule of section 3 |
| R4.1 | 8.2 |
| R4.2 | 8.3 |
| R4.3 | 8.2, 8.4 |
| R4.4 | 8.5 |
| R4.5 | 8.7 (design only in delivery 1) |
| R5.1, R5.3 | 4.2, 7.1; 2.1 (immutable zone value) |
| R7.1 | `GET /v1/status` (7.1) |
| R8.1 to R8.4 | 6.3 to 6.5 |
| R9.1, R9.2, R9.3 | 4.1 (`if_version`), 4.3 |
| R10.2 | The operation ID in the entry and in the audit record |

## 10. Open questions

| ID | Question | Issue |
|----|----------|-------|
| Q17 | Returning a damaged node to service. A wiped node that may have voted needs a safe way back, which in Raft is a membership change with a new identity. Delivery 1 only stops and reports | ADR N7, team |
| Q18 | Where the identities and keys live. The file model needs an edit on every node (a key is replaced without a pause by giving the identity a second key, section 8.3). A replicated model needs a bootstrap rule | AR-01 |
| Q19 | Authentication of messages between nodes while they are Ray actors, and whether Ray's own channel is a sufficient trust boundary. Not evaluated | AR-01 |
| Q20 | Whether TLS is an option offered to the deployment, and how it is tested without outside certificate tools | AR-01, TS-01 |
| Q21 | Whether the system must also expose the zone through DNS zone transfer (AXFR). The requirements leave it out | RQ-01 |
| Q22 | Whether the canonical JSON and the zone hash agree between Python and Go. Golden vectors must be created | TS-01 |

Q3, Q12 and Q14 of earlier documents have a proposal here. Q8 and Q10 have a proposal and are not closed until the team confirms the HMAC choice.

## Sources

All accessed 2026-11-15.

- [S1] R. Elz, R. Bush, "Serial Number Arithmetic", RFC 1982, 1996. Sections 3, 3.1. https://www.rfc-editor.org/rfc/rfc1982.txt
- [S2] P. Mockapetris, "Domain Names - Implementation and Specification", RFC 1035, 1987. Section 3.1 (name limits). https://www.rfc-editor.org/rfc/rfc1035.txt
- [S3] R. Elz, R. Bush, "Clarifications to the DNS Specification", RFC 2181, 1997. Sections 5.2 (one TTL per RRset) and 10.1 (CNAME). https://www.rfc-editor.org/rfc/rfc2181.txt
- [S4] R. Arends et al., "Resource Records for the DNS Security Extensions", RFC 4034, 2005. Section 6 (canonical name order, canonical RR form, ordering within an RRset). Used for the canonical encoding only, not for DNSSEC. https://www.rfc-editor.org/rfc/rfc4034.txt
- [S5] D. Ongaro, J. Ousterhout, "In Search of an Understandable Consensus Algorithm (Extended Version)", 2014. Figure 2 (persistent state). https://raft.github.io/raft.pdf
- [S6] D. Ongaro, "Consensus: Bridging Theory and Practice", PhD dissertation, Stanford University, 2014. Section 3.8 (persisted state and server restarts). https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf
- [S7] D. Eastlake, M. Andrews, "Secret Key Transaction Authentication for DNS (TSIG)", RFC 8945, 2020. Sections 5.1, 5.2, 5.2.3, 5.3, 10. https://www.rfc-editor.org/rfc/rfc8945.txt
- [S8] H. Krawczyk, M. Bellare, R. Canetti, "HMAC: Keyed-Hashing for Message Authentication", RFC 2104, 1997. https://www.rfc-editor.org/rfc/rfc2104.txt
- Internal: [ADR 0001](../adr/0001-replication-and-failure-model.md), [semantics](semantics.md), the [synthesis](../state-of-the-art/README.md), the [requirements](../requirements/requirements-and-scope.md) and the [prototype results](../architecture/prototype-results.md).
