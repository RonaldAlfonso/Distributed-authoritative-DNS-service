# 0. How we got here: the problems we hit and the decisions they forced

The five sections that follow describe the service as it is. This one tells how it came to be that way. Most of what the service does
was decided by something that went wrong first: a measurement that contradicted a belief, a test that failed, a review that found a hole.
Each episode below has the same parts, so it can be read on its own:

> **We believed** what we expected or were doing · **What happened** the failure or the measurement, with its number · **How we saw it**
> the test, experiment or review · **We decided** and why, with what we rejected · **It cost** the trade-off we accepted · **Evidence**

`#n` is pull request *n* of the [repository on GitHub](https://github.com/RonaldAlfonso/Distributed-authoritative-DNS-service/pulls?q=is%3Apr); every other piece of evidence is a file here.


---

## Act I. Deciding what to guarantee, before any code (October and November)

### 1. A DNS service that must keep answering, and must not lie

**We believed** the hard part would be replication. The requirement said more: every node answers every zone, a change made by an
administrator is never lost once accepted, and the service survives two nodes failing at once.

**We decided** on a leader-based replicated log with majority commit (Raft) on a fixed group, five nodes by default because two failures
need five. **We rejected** a primary with asynchronous copies (it loses accepted changes when a copy is promoted), an election without a
majority rule (two leaders under a partition), last-writer-wins or CRDTs (they cannot protect the rule that a CNAME stands alone, and they
need clocks), and etcd or Consul (the course asks us to build the distributed part ourselves). Viewstamped Replication would have done the
same job; Raft has the more complete published description.

**It cost** every write going through one leader, and a membership that is fixed when the group is made.

**Evidence:** [ADR 0001](../adr/0001-replication-and-failure-model.md) §3 and §5; [decision record](decisions.md), rows *Replication* and
*Membership*; #26.

### 2. Reads cannot wait for the leader: three regimes

**We believed** at first that a node should answer only while it can prove its data is current. **What happened** on paper: every change of
leader would then stop DNS answers for an election time, one to two seconds, on every node. BIND does the opposite: a secondary keeps
answering until its zone's EXPIRE.

**We decided** that each node answers from its own copy, in one of three regimes. **Fresh** while it holds a lease from a leader it has
caught up with; **Stale** for a window W after that, still with the authoritative flag, because an answer seconds old is better than none;
**Expired** after W, SERVFAIL with the extended error 24, because an answer hours old is worse than none. W is at least three times the
longest election, so a normal election never expires a node. The time a node was last current is kept on disk in wall-clock time, so a
restart cannot stretch the window.

**It cost** that a client on the minority side of a partition may read data up to W old.

**Evidence:** [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.5; [semantics](../design/semantics.md), the parameter table;
#27, and the BIND experiment in #17.

### 3. Ray now, Go later, and one core for both

**We believed** we would write the service once. **What happened:** Phase 1 had to run on Ray, and Ray has no official Go API (GoRay is a
third-party project that still needs the Python runtime). Phase 2 had to run without Ray.

**We decided** to write a portable core that touches no network, disk, thread or clock, behind ports, with Ray confined to thin adapters;
`tests/test_boundaries.py` fails if Ray leaks into the core. **We rejected** writing Python and then rewriting everything in Go, a Go core
supervised by Ray (kept as a plan B), and GoRay.

**It cost** writing the core twice, in two languages. It paid back in Act V, when the Python node became the specification of the Go one.

**Evidence:** [ADR 0002](../adr/0002-language-and-tooling.md), *Options considered*; #22, #23.

---

## Act II. What Ray taught us by failing (November)

### 4. Ray restarts an actor, not its state

**We believed** Ray gave us restarts. **What happened:** after `kill -9`, the first call failed with `ActorUnavailableError` 1.1 s later,
and the next one reached a new process with **empty** memory.

**How we saw it:** a throwaway prototype of five actors, before any design was fixed.

**We decided** that persistence and recovery are ours, even on Ray, and that a node restarted with nothing is a normal state: it must
catch up before it answers with authority.

**Evidence:** [prototype results](../architecture/prototype-results.md) §2; #24.

### 5. A call in flight when the actor dies: the outcome is unknown

**We believed**, and wrote down before running it, that a failed call means the write did not happen. **What happened:** the caller got
the same error 1.1 to 2.0 s after the kill whether the write had happened or not. With Ray's automatic retries on, writes that had already
happened ran **twice**, 100 times out of 100.

**How we saw it:** the initial experiment, with the prediction written before the run; three of its seven parts held.

**We decided** that an administrative answer can be *unknown*, and that every write carries an operation ID chosen by the client, kept in a
deduplication table that is part of the replicated state. A retry with the same ID gets the recorded outcome, from any node, after any
change of leader. Ray's retries stay off. These were not design preferences: the runtime forced them.

**Evidence:** [initial experiment](../architecture/initial-experiment.md) §4.1, §5, §6; [DS-03](../design/data-persistence-security.md)
§4.3; #105.

### 6. Ray replays a restarted actor's arguments, so a wiped node founded a second history

**What happened:** a node restarted with an empty disk voted at once. In the simulator this broke leader completeness in 5 seeds of 5: a
change the group had accepted could be lost. The cause was Ray: it restarts an actor with the arguments of its first start, so the flag
"this node founded the group" was true again.

**How we saw it:** the second audit of the code.

**We decided** that a node with no files is *joining*: it does not vote until a leader has brought it up to date. What decides it is the
node's own `meta` file, not its configuration. SC-15 became the test.

**Evidence:** #106; [Ray dependency map](../architecture/ray-dependency-map.md) §5; [ADR 0001](../adr/0001-replication-and-failure-model.md)
§4.4.

---

## Act III. The simulator and the chaos runs as our harshest reviewer (November)

### 7. The first chaos run: a restarted leader announced a commit it had not earned

**What happened:** in the Raft spike's first random run, a restarted leader announced an old commit index before committing anything in
its own term, and followers counted themselves Fresh on it.

**We decided** that heartbeats carry a `ready` flag, and a leader serves Fresh only after the no-op of its term commits. We kept Pre-Vote
too, though not for safety: the slowest recovery went from 2521 ms to 1739 ms with it. After the fix, 2000 runs broke no invariant.

**Evidence:** [Raft spike results](../architecture/raft-spike-results.md) §3.1 to §3.3; #25.

### 8. A paused node woke up and claimed it was current (the first time)

**What happened:** chaos runs 0 and 2 on Ray broke INV-6: a node answered serial 8 as Fresh when 16 had been committed more than 500 ms
earlier. While a node was paused, heartbeats queued up; when it woke, each of them renewed the lease *from now*, because the loop stamped a
frame with the time it took it out of the queue.

**How we saw it:** the chaos scenario on Ray. The simulator had hidden it, because it dropped the frames sent to a paused node.

**We decided** that a frame is handled with the time it arrived, never later than that and never earlier than the last event the core saw.
The simulator now keeps the frames of a paused node, and SC-11a and SC-11b are the regression tests. This hazard came back twice more
(episodes 18 and 22).

**Evidence:** #65; [scenarios README](../testing/scenarios/README.md), row `sc-11a`, `sc-11b`.

### 9. Our measurements were wrong too, and we kept them

**What happened:** the first EXP-1 counted late writes as never visible; the first EXP-7 counted load-shedding REFUSED answers as
malformed; a full disk broke two EXP-3 rows; Ray's out-of-memory killer lost scenarios on a 15 GB laptop.

**We decided** never to delete a failed run: it stays in the results with a note saying what was wrong, and the run is repeated.

**Evidence:** [results](../testing/results.md), the notes of 2026-11-21, 11-22 and 11-30; #76.

---

## Act IV. The core held; the edges did not (late November)

### 10. First audit: no invariant broken, six ways to stop a node

**What happened:** 400 seeds in six chaos configurations broke no invariant of the replication. The edges were another matter. A TXT of more
than 65 535 octets stopped every node for good. Each write hashed the whole zone, 10 ms at first and 120 ms at 9 000 records, until the
leader stepped down. Eight idle connections stopped the administrative endpoint. A 4 KB packet of name pointers cost 54 ms of CPU. And the
deduplication table forgot entries by the leader's wall clock, so one leader with a clock a day ahead made a retry apply twice.

**We decided**, each with a failing test first: bounded record sizes, an incremental zone hash, bounded connections, and a deduplication
table that keeps the last 100 000 operations by log order, with no clock at all. Write latency at p50 went from 105–167 ms to 12 ms.

**Evidence:** #104; [DS-03](../design/data-persistence-security.md) §4.3.

### 11. Second audit: one timer was doing two jobs

**What happened:** a leader paused for 300 to 600 ms lost its role in 6 runs of 10. One timer decided both "I can no longer prove I am
current" and "I give up being leader".

**We decided** to split them: S = 300 ms to stop answering as Fresh, Q = 800 ms to give up the role. Deposed runs went from 6 of 10 to 0.
The same audit added group commit: with 16 writers, 173 writes a second became 587; with 64 writers, the old code lost its leader and
refused 1356 of 1920 writes, the new one accepted all of them.

**Evidence:** #106; [ADR 0001](../adr/0001-replication-and-failure-model.md) §4.4.

### 12. Going faster broke a security guarantee

**What happened:** at 587 writes a second the deduplication table of 100 000 IDs covers about 170 s. But a signed request is valid for up to
600 s (300 s either side of the node's clock), so a copy replayed late could find its ID forgotten and apply twice. The optimisation of
episode 11 had quietly weakened the replay protection.

**We decided** to limit writes on the leader to 100 a second with a burst of 1000: in 600 s at most 1000 + 100 × 600 = 61 000 operations,
fewer than the 100 000 the table keeps. A node refuses to start with settings for which the table would be too small.

**It cost** a ceiling of 100 writes a second, which a DNS zone does not approach.

**Evidence:** #108; [DS-03](../design/data-persistence-security.md) §4.3, §8.4; [decision record](decisions.md), row *Retries*.

### 13. A timeout answered "not found"

**What happened:** asking a node about an operation it could not reach in time answered 404. A client could read that as "never applied",
send the change again under a new ID, and apply it twice.

**We decided** that a node that cannot answer says 503 with `Retry-After`, never 404.

**Evidence:** #107, #110.

---

## Act V. Leaving Ray (late November to December)

### 14. Our own frames on TCP, and the bug Ray had been hiding

**We decided** on length-prefixed frames, each with a MAC under the key of the group, one connection per peer, fire and forget. Raft's
messages are one-way and survive loss; an RPC framework such as gRPC would hide connection management and retries, which the course
says our code must own, and would be the first dependency of the module.

**What happened** on real processes: failover took p99 3.8 s. The kernel accepts the first write on a connection the peer has already
closed, so after a peer restarted, the first frame to it, often a Pre-Vote reply, vanished and a second election round was needed in 4
kills of 6. On Ray this could not happen: its transport keeps no connection.

**We decided** to check whether an idle connection is readable before writing on it, and reconnect at once. p99 fell to 1.85 s.

**Evidence:** #85, #92; [results](../testing/results.md), notes of 2026-11-24; [decision record](decisions.md), row *Communication*.

### 15. Our own HTTP server

**What happened:** with sixteen writers, the standard library's server started a thread per request, starved the node's loop, and the
leader stepped down.

**We decided** on a strict HTTP/1.0 server of our own: 8 workers, a queue of 32, 429 at once when it is full, deadlines on the head and the
body. In Go we kept it instead of `net/http`, which starts a goroutine per connection without bound and accepts a repeated header, and a
repeated header would make the signed text ambiguous.

**It cost** writing and testing a parser, limits and timeouts ourselves.

**Evidence:** #103; [decision record](decisions.md), row *Communication*.

### 16. Docker may run the processes, and decide nothing

**We decided** on one plain `docker run` per node, without Compose. Then an audit of what Docker did for us removed three things that
were doing our job: Docker's name resolution (now fixed addresses on a subnet of our own), the restart policy, and the health check. A node
that dies stays dead until an operator or a test starts it; who is alive, who leads and what happens then are decided by our code.

**It cost** restarting a dead node by hand; the gain is that every failure in a test is one our code handled.

**Evidence:** #87, #89, #97; [operations](../operations.md); [comparison](../testing/comparison.md), row *A node dies*.

### 17. Branches that only meet at the end

**What happened** when the Phase 1 work without Ray was merged into `main` for Phase 2: it merged without a conflict and broke. Since
episode 6 a node with no files votes only if it founded the group, and on Ray that flag came from Ray; a group of processes had no way to
set it, so a new group **elected nobody**. Later the flood scenarios failed on both nodes: the administrative flood was unsigned, so after
20 failures the per-address block shut out the test's own probes. Each feature was right; they had never met.

**We decided** on a `--bootstrap` flag given only on the first start of a group, and on a signed flood (one run: 1353 writes accepted,
10 423 refused with 429). The DNS flood check asked for at least one REFUSED from a node that was answering everything; it now checks that
no more than a queue's worth goes unanswered.

**Evidence:** #119, #144.

### 18. Go as a translation, checked against Python

**We believed** the Go node had to be designed anew. **What happened:** Ray was imported by three adapters only, and the core was a pure
function from an event to actions.

**We decided** to translate, not redesign, and to make the Python node the specification: every Go package replays inputs recorded from
Python and must give the same outputs. 86 148 Raft calls on 66 nodes, 40 store runs with power cuts, 9 814 DNS queries byte for byte,
11 747 master-file cases with their error texts, 5 894 endpoint cases. The misses were instructive: zlib on the CI machine compressed the
same text to different bytes, a Python patch release printed IPv4-mapped addresses differently, and Go's `encoding/json` cannot produce
canonical JSON, so it was written by hand.

Then the scenarios found a bug only Go had. On a follower with a slow disk, the Go node answered Fresh with an entry missing (3 runs of 5;
Python passed 5 of 5). Go's `select` picks at random among ready channels, so a tick could run before frames that were waiting, move the
clock to now, and let a queued heartbeat renew the lease with an old commit: **the hazard of episode 8, the second time**. Frames now go
first, as in Python.

**Evidence:** [Phase 2 plan](../phase2-plan.md) §2, §5; #122 to #140; #145; [results](../testing/results.md), *The scenarios on the Go
node, 2026-12-23*.

---

## Act VI. The last week: review, campaign, QA (December 29 to 31)

### 19. Every refused request cost an fsync

**What happened** in a review of the Go node: each audit record was flushed before its answer, refusals included, so a stream of refused
requests spent the disk of the Raft log. Also, the send path waited 1 ms to detect a closed peer, which capped a peer below 1000 frames a
second, and the body of an administrative request was read before its signature was checked.

**We decided** that only the record of a write the node took waits for its fsync; reads and refusals are flushed lazily, within a second.
The closed-peer check became a non-blocking peek, and the head is checked before the body is read. Then the audit file was cut in segments
of 64 MiB, at most 8 kept, with the hash chain running across them.

**It cost** losing, on a power cut, the records of the last reads and refusals (never those of an answered write), and losing the oldest
audit records unless someone copies them out.

**Evidence:** #147, #149; [DS-03](../design/data-persistence-security.md) §8.5.

### 20. The campaign: a check narrower than its own clock

**What happened:** of 102 scenario runs on Go, one failed: SC-05a. Every invariant held; the check found no sample in its window, because at
level 3 the window shrinks by 200 ms at each end and was left 100 ms wide, while status is sampled every 103 ms.

**We decided** to widen the end of the window, not its start, which is the bound that matters. 10 of 10 after.

**Evidence:** [results](../testing/results.md), notes of 2026-12-30; #152.

### 21. Slower writes in Go, and it was the disk

**What happened:** one writer got 63 writes a second on Go against 211 on Ray. On macOS Go's `File.Sync` empties the drive's cache
(`F_FULLFSYNC`, 3.96 ms) where a plain `fsync` takes 0.05 ms, and each write waits for three of them. The Ray numbers were taken on Linux.

**We concluded** that the experiment measured a stronger durability, not the language, and said so in the comparison. The experiments the
protocol's timers decide (failover, propagation, the age of Stale answers) are the same on both; those the code decides are faster in Go
(restart, and DNS at p99 0.32 ms against 4.36 ms).

**Evidence:** [comparison](../testing/comparison.md); #152.

### 22. A paused node claimed it was current (the third time), and a judge that was wrong about clocks

**What happened:** chaos seed 0 on five nodes. A follower paused for 13 s woke to 130 frames; the loop takes at most 64 a turn, so the rest
were handled after the tick, with its time, and an old heartbeat renewed the lease: Fresh with serial 29 while 43 was committed. Both
runtimes had it; the simulator did not, since it handles every frame at its arrival.

**We decided** that every frame that arrived before the time of the turn is handled before the tick, past the 64 if it must, without
reordering. SC-11c reproduces it: 0 of 5 on Go and 0 of 2 on Python before, all passing after.

The same sweep failed two other seeds, and those were our fault: the judge counted W in real time, while a node counts it on its own
clock, and the seeds had slowed that clock by 18 %. The node was right. The judge now stretches the bound by the clock's rate.

**Evidence:** [QA](../testing/qa.md); #153.

---

## The thread: one hazard, found three times

Episodes 8, 18 and 22 are one mistake seen from three places. A lease says "I heard the leader recently". If a heartbeat is handled with a
later time than it arrived, an old message renews the lease and the node answers Fresh with old data. It appeared first in Ray's runtime
(stamped when dequeued), then in Go's `select` (a tick before waiting frames), then in the batch of 64 frames (the rest after the tick). Each
time the rule moved closer to the core, and each time a scenario stayed behind to keep it fixed: SC-11a and SC-11b, SC-13b, SC-11c. What
found it every time was not reading the code. It was the invariant INV-6, checked on every answer of every run.

## What we accepted and still carry

- A lease can be renewed by heartbeats that piled up while the **whole process** was frozen, for up to one lease; the freshness bound holds
  while the delay of a heartbeat stays below about 480 ms ([section 5](5-failures.md)).
- A zone that differs between nodes is detected and answered with SERVFAIL, not repaired automatically ([semantics](../design/semantics.md)).
- Traffic is authenticated, not encrypted; the audit chain is not signed ([DS-03](../design/data-persistence-security.md) §8).
- Membership is fixed; the failure of Ray's own control service was never measured, and no longer matters.

## What we would tell ourselves at the start

1. **Write the prediction before the run.** The most useful finding of Phase 1, that a failed call can still have done the write, came from
   an experiment whose prediction was wrong.
2. **The core is rarely where it breaks.** Two audits found nothing in the replication and a dozen ways to stop a node at its edges.
3. **An optimisation can weaken a guarantee somewhere else.** Group commit shortened the memory of the deduplication table below the life
   of a signed request.
4. **Keep the failed runs.** They are the record of what the tests could and could not see.
5. **A second implementation is a test.** Translating to Go against recorded Python behaviour found bugs in both.
