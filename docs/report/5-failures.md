# 5. Two failures and recovery

The rule of the course, for both oral defenses: *the system must maintain client-side functionality and recover when any two components fail
simultaneously*: two processes, two nodes, or a process and a node, where losing a node takes down every process it hosts. This section asks
us to *explain why the design covers every pair of components* (grouping pairs that behave alike, with a reason), and *for one representative
pair, to trace the same request through failure and recovery, say what the client observes, and how we verify it*.

"Client-side functionality" is the contract of section 1: **DNS answers** from the nodes, by their regime, and **writes** through the leader,
each ending in one of the four outcomes. Both must go on.


> **How we got here.** The node that comes back with an empty disk and does not vote (P3, SC-15) is there because one once founded a
> second history: Ray restarted it with the arguments of its first start (episode [6](0-story.md#6-ray-replays-a-restarted-actors-arguments-so-a-wiped-node-founded-a-second-history) of [section 0](0-story.md)). The pause scenarios
> SC-11a, SC-11b and SC-11c, and SC-13b, each keep fixed one appearance of the same hazard, a heartbeat handled later than it arrived
> renewing a lease on old data, found on Ray, in Go's `select`, and in a backlog after a long pause ([8](0-story.md#8-a-paused-node-woke-up-and-claimed-it-was-current-the-first-time), [18](0-story.md#18-go-as-a-translation-checked-against-python), [22](0-story.md#22-a-paused-node-claimed-it-was-current-the-third-time-and-a-judge-that-was-wrong-about-clocks), and
> [the thread](0-story.md#the-thread-one-hazard-found-three-times)).

## 5.1 The components that can fail

A group is five nodes (the default; why five and not three is in 5.4). Each node is **one process in one container** with its own directory, so
"a node" and "the process of a node" fail together: a pair of processes of the service is a pair of nodes. The components of section 3 live
inside those processes; the ones that can fail apart from their process are the node's **disk**, its **network links**, its **clock**, and the
goroutines that serve one request or one connection. Outside the group are the **clients** (resolvers, the administrator's client) and the
**tools** that start the nodes or test them (`deploy.py`, the harness).

Each way one of them can fail falls in one of three classes, by what it does to the group:

| Class | Failure of one component | Example (fault of the course's library) | What the group sees |
|-------|--------------------------|----------------------------------------|---------------------|
| **Out**: a node leaves the group until it recovers | **Crash** of a node | `docker kill`, `kill -9`, a power cut that loses what was not flushed (F1, F2) | The node is silent; it comes back from its files |
| | **Stop**: the node stops itself | A write to its disk fails (`fail_after`), an invariant breaks | The node leaves the group but its process stays up: its status says why, its DNS answers go Stale, then SERVFAIL after W |
| | **Refusal** at start | Its files are damaged at rest: a flipped byte, a lost hard state, every snapshot damaged | The node does not start (exit status 1) and waits for an operator; a torn tail is repaired instead |
| | **Cut off**: its links to the others fail | A partition that isolates it (F5, F6) | Seen as down by the others; it answers DNS as Stale, then not at all, and takes no write |
| | **Pause**: the process is frozen | `SIGSTOP`, a frozen virtual machine (F3) | Silent while paused; it rejoins when it resumes, and steps down if it was leader |
| **Degraded**: the node stays in the group | **Slow** disk or network, loss, duplication, delay | `slow`, `loss`, `delay` (F3, F4, F9) | Replication is slower; Raft resends what is lost; a leader that cannot reach a majority within Q gives up the role |
| | **Clock drift** within the bound | `drift` up to 2 % | Nothing: every timer is on the node's own clock and none is compared between nodes |
| | **One goroutine fails** | A DNS worker or an HTTP handler panics on one request; a peer connection breaks; a sender's transport panics | Recovered where it happens: one query gets SERVFAIL, one frame is lost, one connection is closed and reopened; counted and reported as an event |
| **Outside** the group | A **client** fails | The administrator's client dies after sending a write (F8) | Nothing in the group; the client's outcome is Unknown until it asks again |
| | A **tool** fails | `deploy.py` or the harness dies | Nothing: there is no supervisor the nodes depend on, and no restart policy |

A failure inside the loop goroutine itself is not a class of its own: the runtime turns it into a **Stop**, so it is "Out".

## 5.2 Why every pair is covered

Two failures at once are two entries of the table above. With five nodes, a majority is three. The argument rests on one fact: **every single
failure takes at most one node out of the group.** So any pair takes out at most two nodes, and at least three remain: a majority, which can elect
a leader, commit writes and keep the leases of the nodes that answer DNS. The pairs then fall into seven groups that behave alike.

| Group | The pair | Why the service goes on | What a client observes | Recovery |
|-------|----------|------------------------|------------------------|----------|
| **P1** | Two **Out**, neither of them the leader | The leader and two followers are a majority: no election is needed | DNS: the three answer Fresh, with no gap. Writes: Accepted as before. The two out answer per their class (nothing, Stale, or SERVFAIL after W) | Each comes back from its files, catches up from the leader (by entries, or by a snapshot if the log it needs was compacted) and is Fresh again (C10) |
| **P2** | Two **Out**, one of them the leader | The three left elect a leader in 1 to 2 s (Pre-Vote): any majority of the five overlaps the majority that committed every accepted entry, and a candidate without those entries gets no vote, so nothing accepted is lost (C1, C9) | DNS: the three answer Stale during the election (from their data, AA set), then Fresh. Writes: 503 `no_leader` or 421 with the new leader's name during the gap, or Unknown for a write in flight; a retry with the same ID has one effect (C4) | As P1. The old leader, back, sees the higher term and follows |
| **P3** | Two **Out** on the **same** node (its process crashes and its disk is damaged) | One node out | As a single failure | The node waits for an operator if its files cannot be trusted (C11); a node restarted with an empty disk joins and does not vote until it is brought up to date (DS-03 6.5) |
| **P4** | Two links cut so that two nodes are on one side and three on the other | The side of three is P1 or P2 | Majority side: as P1 or P2. Minority side: no write is accepted (Refused or Unknown, C13); DNS from its data as Stale for W, then SERVFAIL (C8) | When the partition heals, the minority follows the majority's log; Pre-Vote kept it from raising the term while cut off, so it does not disturb the leader |
| **P5** | One **Out** and one **Degraded** | Four nodes in the group, one of them slow: still a majority of healthy ones | As P1 or P2, possibly with slower writes. A slow leader that loses its majority for Q gives up the role: then as P2 | As P1 or P2 |
| **P6** | Two **Degraded** | No node is out | Writes slower, and an election if the leader cannot keep a majority; DNS by regime throughout. Lost, repeated and delayed frames are part of the protocol | Nothing to recover |
| **P7** | Any failure and one **Outside**, or two **Outside** | The group is affected only by the first, as a single failure | A client that died with a write in flight learns its outcome by `GET /v1/ops/{id}` or by sending it again with the same ID (F8); a dead tool changes nothing | The client retries; the nodes need no tool to go on |

**Pairs we group with others, and why.** A crash and a power cut differ only in what the disk keeps, and recovery handles both (C1, C11).
Pause and cut-off look the same to the others; the difference is on resume, where a paused leader steps down on the first frame of a higher
term. A slow node that falls behind is caught up by entries or a snapshot, which is the same path as a node that comes back.

## 5.3 How it is verified

Each group is run as a scenario of the test plan (the course's library ids in brackets), on the simulator (level 2: simulated time, exact) and
on real processes (level 3), and, for the Go service, on real Go processes and containers.

| Group | Scenarios and tests | Runs on |
|-------|--------------------|---------|
| P1 | SC-14a, two followers of five crash at once [F1, F2] | Python: simulator in CI, processes on request; **Go: processes, 3 runs each ([campaign](../testing/campaign.md))** |
| P2 | SC-14b, the leader and a follower of five crash at once [F1, F2, F15]; SC-02 [F15]; `GoDockerDeploymentTest`: five Go containers run the demo writes, the leader and another are killed at once, the other three elect a leader in a later term, still answer DNS and take a new write, and the two come back on their files with that write | Python: simulator in CI, processes on request; **Go: processes, 3 runs each (traced in 5.5), containers in CI** |
| P2, P4 | `tests/test_go_live.py`: the live harness isolates the Go leader (a new one is elected, the old one stops being Fresh), heals, pauses a node (it answers no query), kills the leader and restarts it. `tests/test_livecluster.py` on Go nodes: signed writes, retries, a follower that names the leader, disk faults, restarts | **Go, processes, in CI** |
| P3 | SC-09a to SC-09e (damaged files); SC-13a (failing disk); SC-15 (a node with an empty disk); SC-07a to SC-07h (a crash at each point of a write) | Python: simulator in CI, processes on request; **Go: processes, 3 runs each ([campaign](../testing/campaign.md))**; the Go store replays the Python store's runs with power cuts and damaged files byte for byte (CI) |
| P4 | SC-05a, SC-05b, SC-05c [F5, F6, F7, F11] | Python: simulator in CI, processes on request; **Go: processes, 3 runs each ([campaign](../testing/campaign.md))** |
| P5, P6 | SC-06 lossy network [F4, F9]; SC-11a, SC-11b and SC-11c paused follower and leader, and a pause long enough to leave a backlog [F3]; SC-13b slow disk [F3]; SC-90, random faults over many seeds | Python: simulator in CI, processes on request (SC-13b on processes only); **Go: processes, 3 runs each ([campaign](../testing/campaign.md))**; **Go: 80 SC-90 seeds on 3 and 5 nodes ([QA](../testing/qa.md))** |
| P7 | SC-03 and SC-03b, a retry and a lost reply [F8, F9] | Python: simulator in CI, processes on request; **Go: processes, 3 runs each ([campaign](../testing/campaign.md))** |

"In CI" means on every pull request: every scenario file that runs at level 2 goes through the simulator (`tests/test_scenarios.py`; four
files, SC-12a, SC-12b, SC-13b and SC-16, need real sockets and run on processes only), and six of them run on real Python processes
(`tests/test_scenarios_live.py`). The full set on processes is run by hand (`P18_LEVEL3=all` for Python, `--node-command` for Go); the
runs are in [results](../testing/results.md). Every scenario checks the invariants throughout (one leader per term, no committed entry lost, every node applies the same entries, every DNS
answer matches the regime the node reported, no ID with two effects), and its own checks: writes accepted, a leader elected within a bound, the
nodes Fresh again after recovery.

The same scenario files run against Go processes through `--node-command`, unchanged (`scenario_cli --level 3 --node-command
native/bin/p18-node`). Of the 37 files, 35 run at level 3; SC-07c and SC-07d need points inside one write and run only on the simulator.
The runs of 2026-12-23 and 2026-12-30 (three runs of each file), on macOS, are in [results](../testing/results.md):
- Every file that runs at level 3 passes. SC-16 is the pair of P2 seen from the administrator: the
  leader and the node the administrator uses fail together, and a write sent right after through the failover client (A13) is accepted
  once by the new leader.
- SC-13b, a slow disk on a follower, found a bug of the Go runtime on its first runs: the follower answered Fresh behind the commit
  (INV-6) in 3 of 5 runs. The Go loop could handle a tick before frames that were already waiting, so a heartbeat that waited was taken
  as just arrived and renewed the lease with an old commit. The loop now takes the waiting frames first, as the Python runtime does, and
  SC-13b passes 10 of 10.
- The same hazard came back on 2026-12-31, in both runtimes, found by a random-fault seed: a node that woke from a pause of 13 s found more
  frames (130) than one turn of its loop takes (64), and the ones left over were handled after the tick. Every frame that arrived before
  the turn is now taken first. SC-11c, a follower paused for 12 s, reproduces it: it failed 5 of 5 runs on Go and 2 of 2 on Python, and
  passes them all now ([QA](../testing/qa.md); [section 0](0-story.md), episode 22).
- SC-12a and SC-12b passed only after a change to the scenarios (#144). Before it they failed the same way with the Python node, so the
  cause was in the scenarios, not in the node:
  - SC-12a, the DNS flood, asked the node to refuse at least one query. A node now answers the whole flood of one generator (about
    120 000 queries in 4 s, Go and Python alike), so it had nothing to refuse. The check is now that the node leaves no query it read
    without an answer or a REFUSED.
  - SC-12b, the admin flood, was unsigned. Its 20 failed authentications blocked 127.0.0.1 for a minute, as section 1 promises, and the
    probes of the scenario come from that address too. The flood is now signed, as an administrator who sends too much, and gets 429.

## 5.4 What is not covered, and why

| Case | Why it is outside, and what happens |
|------|--------------------------------------|
| **A group of three.** Two failures leave one node: no majority | Writes stop (C13) and DNS answers Stale for W, then SERVFAIL. This is why the default group is five, and why `deploy up` makes five |
| **The machine.** `deploy.py` starts every container on one host, so the host is a failure domain shared by all five | The rule counts processes and nodes, and each node is its own process and container. The node itself needs no shared host: it is given its peers' addresses, so the same `p18-node` runs one per machine; only the launcher is single-host |
| **A node that lies, or a disk that confirms a write it did not make** | Outside the failure model (ADR 0001 section 5.2): Raft tolerates crashes, not lies. The simulator's checker shows what a lying disk does, to prove it would notice |
| **A clock beyond the bound, or a freeze of the whole process** | A heartbeat read after a freeze can renew a lease on old data for up to L (known limit of the contract, 7.1). The design that closes it is listed there |
| **Two failures one after the other, faster than a node recovers** | Still at most two nodes out at any moment, so still covered; a third failure before one of them is back is three, beyond the rule |

## 5.5 One pair traced through failure and recovery

The pair: **the leader and a follower crash at the same moment**, in a group of five (group P2, scenario SC-14b). It is the hardest pair
for the service: it loses the only node that takes writes and a second copy of the data at once, and it leaves exactly a majority.

The run is SC-14b on five Go processes, with the scenario file as it is (the harness names the nodes `n0` to `n4`; a deployment names them `n1` to `n5`):

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    PYTHONPATH=src python3 -m p18.adapters.scenario_cli --level 3 --node-command native/bin/p18-node \
        docs/testing/scenarios/sc-14b-leader-and-a-follower-crash-at-once.json

The run kept its evidence in `runs/<time>-sc-14b-...-L3-1/`:
- `history.jsonl`: every request and DNS answer, with the regime the node reported;
- `events-<node>.jsonl`: the events of each node;
- `faults.jsonl`;
- `verdict.json`.

What follows is the run of 2026-12-22. The times are milliseconds from the moment the group was stable.

**The load.** For the 20 s of the scenario, a client writes twice a second and does not give up. `load-N` sets `www.example.test.` to
`10.1.0.N`, and `pair-N` writes a pair of names that must always be seen together. It sends each write to the node it believes leads. When it
gets no answer it tries the next node, and when it gets 421 it goes to the leader named, always with the same operation ID. Each of the five
nodes is asked `www.example.test. A` ten times a second.

### The timeline

| ms | What happens | What DNS answers |
|---:|--------------|------------------|
| 0 to 3000 | `n4` leads in term 1. Writes are accepted by `n4`. The last before the crash are `load-4` (index 6, at 2025) and `pair-5` (index 7, at 2522), both committed on a majority | Every node: NOERROR, aa, Fresh, `10.1.0.4` |
| 3001 | **`n4` (the leader) and `n0` (a follower) are killed with SIGKILL, together.** Their processes are gone; their files stay | `n1`, `n2`, `n3`: still Fresh, from the lease of the last heartbeat |
| about 3300 | No heartbeat for the lease (L, 300 ms): `n1`, `n2` and `n3` can no longer prove they are current | NOERROR, aa, `10.1.0.4`, now in the **Stale** regime: the last data they applied, which is within the window W |
| 3518, 3759 | The client's `load-6` and `pair-7` reach `n4` (no answer: it is down), then `n2` and `n1`, which answer 421 naming `n4`. They still name it: they heard it less than an election timeout ago | |
| 3960 to 3966 | No contact with `n4` for the minimum election timeout (1 s): `n1`, `n2` and `n3` forget it as leader (`role` events with `leader: null`). From now on they grant Pre-Votes | Stale |
| 4015 | The election timer of `n2` fires first (random, 1 to 2 s). Its Pre-Vote is granted by `n1` and `n3`, so it stands: it votes for itself in **term 2**, saves the term and vote to disk, and asks for votes | Stale |
| 4055 | `n2` has the votes of `n1` and `n3`: three of five, a majority. It is **leader of term 2**, 1054 ms after the crash. Its log has entries 1 to 7, as every voter's does: a voter refuses a candidate whose log is behind its own | |
| 4061, 4065 | `n1` and `n3` follow `n2` | |
| about 4100 | `n2` appends the no-op of term 2 (index 8) and commits it with `n1` and `n3`. Only now does it take writes: the commit of its own term proves that it knows every committed entry | `n2` Fresh again (4103); `n1` and `n3` once they have applied up to `n2`'s commit (4302) |
| 4266, 4294 | `load-8` at `n1` and `pair-7` at `n3`: 421, now naming `n2` | |
| 4522 to 4563 | `pair-9`, `load-8`, `load-6` and `pair-7` are accepted by `n2` (indexes 9 to 12). The three that were refused earlier keep their IDs, and each takes effect once | `10.1.0.6` from 4603 |
| 4055 to 10000 | The group of three takes every write: 2 a second, all accepted | `n1`, `n2`, `n3`: NOERROR, aa, Fresh, 38 or 39 answers each in this span (one Stale answer each on `n1` and `n3`, at the change of leader) |
| 10002 | **`n4` and `n0` are started again, on their own files.** They are not founders: they recover their log, term and vote from disk, and wait | |
| 10104 | Their files were last current 7 s before, beyond the window W of the scenario (5 s), so they start Expired: they will not answer from data they cannot prove current | `n0`, `n4`: **SERVFAIL** with extended error 24, regime Expired |
| 10153 | Both get `AppendEntries` from `n2` in term 2. `n4` takes the higher term and becomes a follower (`role` event: follower of `n2`, term 2). `n2` sends them the entries they missed, 8 onwards, from its log | |
| 10301 | They have applied up to `n2`'s commit and hold a lease: Fresh. The group has converged, 192 ms after the restart | `n0`, `n4`: NOERROR, aa, Fresh, `10.1.0.20`, the same as the other three |
| 10400 to 20000 | Five nodes, one leader, writes accepted | Every node: NOERROR, aa, Fresh, 64 answers each |

### What the client got

- 45 answers to writes, for 40 operations (the creation of the zone and 39 writes of the load). A request sent to a node that was down got
  no answer, and is not counted.
- **40 accepted**, each operation once.
- **5 refused with `not_leader`**: one at the start, when the client did not yet know the leader, and four during the change of leader.
  Every one of them was then accepted with the same ID.
- No write was answered Unknown, and none was lost.
- `load-4` and `pair-5`, accepted by `n4` just before it was killed, are in `n2`'s log and on every node at the end.

### Why it went this way

**Nothing committed was lost.** A write is accepted only once it is on a majority of disks, so on three of the five nodes. Any two crashed
nodes leave at least one of those three, and a node votes only for a candidate whose log is at least as complete as its own. So the next
leader has every accepted write: here `n2` had entries 1 to 7.

**The election waited for the leader to be gone.** A follower grants a vote or a Pre-Vote only after an election timeout without hearing a
leader. So an election cannot depose a leader that is still talking to a majority. Here the first candidate stood about 1 s after the crash,
and was elected 40 ms later.

**DNS never answered something it could not stand behind.**
- In the 1 s without a leader, the three survivors answered from what they had applied, in the Stale regime, within W. Section 1 promises
  exactly that: a bounded staleness, never a value that was not committed.
- The two restarted nodes answered SERVFAIL until they had caught up, because their files were older than W. They did not answer `10.1.0.4`,
  which later writes had replaced long before. This is recovery before authority (C10).

**Retries were safe.** The client sent `load-6`, `load-8` and `pair-7` to several nodes before one could take them. Each kept its ID, and
the deduplication table, which is replicated state and so survives the change of leader, gives each ID one effect.

**The verdict.** The scenario checked:
- the invariants throughout (one leader per term, no committed entry lost, the same entries applied everywhere, every answer in the
  regime its node reported, no ID with two effects);
- at least 20 writes accepted (40);
- a leader among the three survivors within 3.5 s (1.1 s);
- at least 20 authoritative answers on each survivor while the two were down (38 or 39 each);
- all five Fresh and converged within 8 s of the restart (0.2 s).

Every check passed.
