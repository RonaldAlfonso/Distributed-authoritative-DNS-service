# 4. One operation end to end

One `put_rrset` (`www.example.test. A 192.0.2.10`), signed by the administrator `root`, followed from the client to a `dig` on a follower,
on five Go processes of the service. The client first sends the write to a follower, as a client that does not know the leader would. Then
it sends the write to the leader, then the same write once more, as a client whose answer was lost would.

The run is [`trace_write.py`](trace_write.py). It starts five `p18-node` processes with the live harness, the same keys, flags and ports as
a deployment, and prints the table below. Any run gives the same steps; the times vary by a few milliseconds.

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    PYTHONPATH=src python3 docs/report/trace_write.py


> **How we got here.** Two steps of this trace exist because of failures. The retry that gets `"duplicate": true` and the same index is
> the deduplication table, which Ray's behaviour forced on us (episode [5](0-story.md#5-a-call-in-flight-when-the-actor-dies-the-outcome-is-unknown) of [section 0](0-story.md)); it forgets by log order, not
> by clock, since a leader with a clock a day ahead once made a retry apply twice ([10](0-story.md#10-first-audit-no-invariant-broken-six-ways-to-stop-a-node)). And a node that cannot answer about an
> operation says 503, never 404, because "not found" invited a second write under a new ID ([13](0-story.md#13-a-timeout-answered-not-found)).

## 4.1 The run

Five nodes, `n0` to `n4` (the live harness counts from `n0`; a deployment names them `n1` to `n5`), `n1` the leader in term 1, `n0` the follower the client speaks to. Times are milliseconds from the first request. *event* is the
`op` event a node writes to its `events.jsonl`; *audit* is the record the endpoint writes to `audit.log`, with the time in whole
milliseconds.

| ms | source | node | what |
|---:|--------|------|------|
| 0.0 | client | n0 | POST /v1/ops `trace-www`, signed |
| 1.0 | event | n0 | replied: refused, `not_leader` |
| 1.1 | audit | n0 | seq 16, POST /v1/ops → 421 refused `not_leader` |
| 5.4 | client | n0 | answer: 421 `{"code": "not_leader", "leader": "n1", "status": "refused"}` |
| 5.4 | client | n1 | POST /v1/ops `trace-www` again, same ID |
| 9.9 | event | n1 | appended: index 3, term 1, principal `root` |
| 17.4 | event | n1 | applied: index 3, zone version 3 |
| 19.1 | audit | n1 | seq 17, POST /v1/ops → 200 accepted |
| 19.9 | event | n1 | replied: accepted, index 3 |
| 24.3 | client | n1 | answer: 200 `{"code": "applied", "index": 3, "status": "accepted", "version": 3}` |
| 73.8 | event | n0, n2, n3, n4 | applied: index 3, zone version 3 (the four followers within 0.1 ms) |
| 74.3 | client | n0 | `dig www.example.test. A`: NOERROR, aa, 192.0.2.10 |
| 75.0 | event | n1 | replied to the retry: accepted, index 3, no new entry |
| 75.1 | audit | n1 | seq 18, POST /v1/ops → 200 accepted |
| 79.1 | audit | n0 | seq 17, GET /v1/ops/trace-www → 200 read |
| 79.2 | client | n1 | retry answer: 200, `"duplicate": true`, index 3, version 3 |
| 80.0 | client | n0 | GET /v1/ops/trace-www: accepted, index 3, principal `root` |

## 4.2 Step by step

The components are those of section 3. Each step says which component acts, what it sends, what it decides and what state changes.

**1. The client signs the request (A13).** The body is `{"id": "trace-www", "op": {...}}`. The operation ID is chosen by the client and
makes the write safe to send again. The request carries `X-P18-Key` (the key ID `root-1`), `X-P18-Time` (the time in seconds) and
`X-P18-Signature`. The signature is the HMAC-SHA256, under the administrator's secret, of the method, the path, the time, the key ID and the
SHA-256 of the body.

**2. The follower `n0` refuses it, and says who leads (A4, A8, C4).**
- The HTTP server of the endpoint (A4) takes the connection on one of its 8 workers and reads the head (it must arrive within 5 s).
- The endpoint checks the signature, that the time is within 300 s of its own, that the address is not blocked by failed
  authentications, and that `root` has `write` on `example.test.`.
- It calls `Runtime.Admin` (A8), which puts the request on the admin queue of the loop (at most 256 waiting). The loop goroutine, the only
  owner of the node, hands it to the core (C4).
- The core sees that this node is a follower and answers `not_leader`, with the leader it knows, `n1`. Nothing is appended.
- The endpoint writes the audit record before it answers. A refused write changed nothing, so its record, like that of a read, is made
  durable by the next flush, at most a second later; only a write the node took waits for its fsync. The record holds the principal, the key, the request and the outcome, and is chained to the record before it by SHA-256.
- It answers 421 and signs the answer (`X-P18-Response-Signature`), so the client can trust the name of the leader.

**3. The client sends the same request to `n1`.** It sends the same ID and the same operation, signed again. The failover client of A13
(`--node` repeated) does this by itself. Here the trace script does it, so that each step shows.

**4. The leader `n1` appends the write (A4, A8, C4, C7, C5, C6, A5).**
- The endpoint makes the same checks as `n0`, and the request reaches the loop the same way. The loop takes every admin request waiting
  at that moment, up to 32, as one batch, so one write of the log and one frame to each peer serve them all.
- The core checks, in order:
  - that this node leads, and that the no-op of its term is committed, so it knows every committed entry;
  - that the operation is well formed (C7) and that the entry fits the size limit;
  - that the ID is not in the deduplication table of the replicated state (C5), and not in an entry of the log that is not yet applied;
  - that the write rate leaves room.
- It builds the command, made of the operation ID, the principal, the time and the operation, and gives it to Raft (C5, `ProposeMany`).
- Raft appends entry 3 of term 1 to its log. The store (C6) writes it to the current segment with a CRC, and the disk adapter (A5)
  `fsync`s it **before** the frames leave: a leader never counts an entry it could lose.
- Raft builds one `AppendEntries` per follower: the previous index and term, the entry, and the leader's commit index (still 2).
- The core logs `appended` (9.9 ms).

**5. The frames travel (C8, A8, A9).**
- Each `AppendEntries` becomes a frame (C8): the header `P18N`, the canonical JSON of the message, and an HMAC-SHA256 under the key of the
  group.
- It goes to the outbound queue of its peer (A8, at most 64 frames; a newer `AppendEntries` replaces one that still waits). The goroutine
  of that peer writes it on its TCP connection, prefixed by its length in 4 bytes (A9).

**6. Each follower stores it and acknowledges (A9, C8, A8, C5, C6).**
- The peer server of the follower reads the frame, and C8 checks its MAC and its shape before anything else reads it.
- `Runtime.Deliver` puts it on the inbox, and the loop hands it to the core.
- Raft checks that its log has the previous index with the previous term, appends entry 3, and the store `fsync`s it.
- Only then does it answer `AppendReply` with match index 3: its acknowledgement is a promise that the entry is on its disk.

**7. The leader commits and applies (C5, C4).**
- With its own copy and the first two acknowledgements, entry 3 is on three disks of five: a majority, and of the leader's current term.
  Raft moves the commit index to 3.
- The core applies the entry to the replicated state (C5):
  - `www.example.test.` gets the new A record. The version of a zone is the index of the last entry that changed it, so the zone goes from
    version 2 (its creation) to 3, and its SOA serial, derived from the version, becomes 3 on every node;
  - the deduplication table records `trace-www`: its principal, the digest of its content, and its outcome (accepted, index 3, version 3).
- The core publishes a new view (an atomic pointer that the DNS workers read without locks), and logs `applied` (17.4 ms). The 7.5 ms from
  `appended` are two TCP hops and the `fsync` of the followers.
- The core hands the outcome to the request that waited for it.

**8. The leader answers (A4).** The audit record of the accepted write is made durable (19.1 ms), then the answer goes out, signed: 200
accepted, index 3, version 3 (the client has it at 24.3 ms).

**9. The followers apply it, and DNS answers it (C5, C4, A1, C3).**
- A follower learns that entry 3 is committed from the commit index of the next `AppendEntries`. Here that is the heartbeat, every 100 ms,
  which came 56 ms after the commit. The four followers apply entry 3 within the same 0.1 ms (73.8 ms) and publish their views.
- `dig` on `n0`: the DNS server (A1) reads the view and the resolver (C3) answers from it.
- The view is Fresh: `n0` holds a lease from the leader's heartbeats, and has applied everything up to the commit index the leader
  announced. So the answer is authoritative (aa), with the new address (74.3 ms).
- Between 24.3 ms and 73.8 ms, `n0` still answered the old data. That is the bounded staleness of section 1: a follower answers what it
  has applied, and it is Fresh only while it can prove it is not far behind.

**10. The retry is answered, not applied again (C4, C5).**
- The same request again reaches the leader. The core finds `trace-www` in the deduplication table, with the same principal and the same
  digest.
- It answers the recorded outcome, marked `duplicate`, without appending: there is no `appended` event and no new index.
- A retry with the same ID and a different content would be refused as `id_reused`.

**11. Any node can say what became of the write.** `GET /v1/ops/trace-www` on the follower `n0` reads its own copy of the deduplication
table. The table is replicated state, so every node that applied index 3 answers it: accepted, index 3, principal `root`.

## 4.3 Where a failure on this path leaves the client

The path has one decision point, the commit in step 7. A failure before it leaves nothing written. A failure after it leaves the write
done. In every case the client can find out which, with the same operation ID.

| The failure | What the client gets | Why it is safe |
|-------------|----------------------|----------------|
| The node it speaks to is down, or is a follower | No answer, or 421 with the leader | Nothing was appended. It sends again, to another node or to the leader |
| The leader fails before it appends (step 4) | No answer, or 503 | Nothing was appended. It sends again |
| The leader fails after it appends and before the commit | No answer, or 504 Unknown | The entry is on at most a minority of disks. The next leader either has it and commits it, or does not, and it is gone. A retry with the same ID either gets the recorded outcome, or is appended for the first time: one effect either way |
| The leader fails after the commit, before it answers (step 8) | No answer, or 504 Unknown | The entry is on a majority of disks, and every later leader has it (Raft's leader completeness). The retry gets the recorded outcome, marked `duplicate` |
| A follower fails, or lags | Nothing: the write needs only a majority | The follower catches up from the leader when it is back, or from a snapshot. Until it has applied up to the announced commit it is not Fresh, and its DNS answers say so (section 5) |

`GET /v1/ops/{id}` on any node answers the same question without sending the write again.
