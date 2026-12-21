# 5. Two failures and recovery

The rule of the course, for both oral defenses: *the system must maintain client-side functionality and recover when any two components fail
simultaneously*: two processes, two nodes, or a process and a node, where losing a node takes down every process it hosts. This section asks
us to *explain why the design covers every pair of components* (grouping pairs that behave alike, with a reason), and *for one representative
pair, to trace the same request through failure and recovery, say what the client observes, and how we verify it*.

"Client-side functionality" is the contract of section 1: **DNS answers** from the nodes, by their regime, and **writes** through the leader,
each ending in one of the four outcomes. Both must go on.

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
| P1 | SC-14a, two followers of five crash at once [F1, F2] | Python: simulator in CI, processes on request |
| P2 | SC-14b, the leader and a follower of five crash at once [F1, F2, F15]; SC-02 [F15]; `GoDockerDeploymentTest`: five Go containers, the leader and another killed at once, the other three elect a leader in a later term and answer DNS, the two come back and follow it | Python: simulator in CI, processes on request; **Go: containers, in CI** |
| P2, P4 | `tests/test_go_live.py`: the live harness isolates the Go leader (a new one is elected, the old one stops being Fresh), heals, pauses a node (it answers no query), kills the leader and restarts it | **Go, processes, in CI** |
| P3 | SC-09a to SC-09e (damaged files); SC-13a (failing disk); SC-15 (a node with an empty disk); SC-07a to SC-07h (a crash at each point of a write) | Python: simulator in CI, processes on request; the Go store replays the Python store's runs with power cuts and damaged files byte for byte (CI) |
| P4 | SC-05a, SC-05b, SC-05c [F5, F6, F7, F11] | Python: simulator in CI, processes on request |
| P5, P6 | SC-06 lossy network [F4, F9]; SC-11a and SC-11b paused follower and leader [F3]; SC-13b slow disk [F3]; SC-90, random faults over many seeds | Python: simulator in CI, processes on request |
| P7 | SC-03 and SC-03b, a retry and a lost reply [F8, F9] | Python: simulator in CI, processes on request |

"In CI" means on every pull request: every scenario file runs on the simulator (`tests/test_scenarios.py`), six of them on real Python
processes (`tests/test_scenarios_live.py`), and all of them on real processes with `P18_LEVEL3=all`; the last full set on the processes is in
[results](../testing/results.md). Every scenario checks the invariants throughout (one leader per term, no committed entry lost, every node applies the same entries, every DNS
answer matches the regime the node reported, no ID with two effects), and its own checks: writes accepted, a leader elected within a bound, the
nodes Fresh again after recovery. **With the administrative endpoint of the Go node (lane A), the same scenario files run against Go processes**
through `--node-command`, unchanged; until then, the Go service is checked on the groups that need no write (the two rows marked Go).

## 5.4 What is not covered, and why

| Case | Why it is outside, and what happens |
|------|--------------------------------------|
| **A group of three.** Two failures leave one node: no majority | Writes stop (C13) and DNS answers Stale for W, then SERVFAIL. This is why the default group is five, and why `deploy up` makes five |
| **The machine.** `deploy.py` starts every container on one host, so the host is a failure domain shared by all five | The rule counts processes and nodes, and each node is its own process and container. The node itself needs no shared host: it is given its peers' addresses, so the same `p18-node` runs one per machine; only the launcher is single-host |
| **A node that lies, or a disk that confirms a write it did not make** | Outside the failure model (ADR 0001 section 5.2): Raft tolerates crashes, not lies. The simulator's checker shows what a lying disk does, to prove it would notice |
| **A clock beyond the bound, or a freeze of the whole process** | A heartbeat read after a freeze can renew a lease on old data for up to L (known limit of the contract, 7.1). The design that closes it is listed there |
| **Two failures one after the other, faster than a node recovers** | Still at most two nodes out at any moment, so still covered; a third failure before one of them is back is three, beyond the rule |

## 5.5 One pair traced through failure and recovery

*To write from a run of SC-14b on the Go processes once the administrative endpoint is in:* the same `put_rrset` sent before, during and after
the crash of the leader and a follower, with the messages, decisions and state changes of each step, what `dig` on each node answers at each
moment, and the outcome the client gets. The run leaves its evidence in `runs/` (`history.jsonl`, `events-<node>.jsonl`, `verdict.json`).
