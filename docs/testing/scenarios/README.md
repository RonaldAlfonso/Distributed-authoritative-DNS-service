# Scenario files

Each `*.json` file here is one failure scenario of `docs/testing/test-plan.md` section 5. The reader is
`p18.core.scenario.parse_scenario`; it says where a file is wrong. `tests/test_scenarios.py` runs every file on the simulator
(level 2) and fails if one does not pass. To run one by hand:

```python
import json
from p18.core.scenario import parse_scenario
from p18.adapters.scenario_sim import run_scenario

scenario, error = parse_scenario(json.load(open("docs/testing/scenarios/sc-02-leader-crash.json")))
print(run_scenario(scenario))
```

The same seed gives the same run, byte for byte. A failing seed is kept as a file.

## Two levels

The same file runs on the simulator (level 2, simulated time, exact) and on real nodes (level 3, real processes and real time):

```python
from p18.adapters.scenario_process import run_scenario_process   # the processes of the service: the standard library only
print(run_scenario_process(scenario))
```

At level 3 every node is a process of `python -m p18.adapters.server`, the same program that runs in each container, with its own files and
its own ports. They talk over TCP. Writes are signed requests to the administrative endpoint, as an administrator's would be. Faults are
commands on the control channel (`adapters/control.py`), which a node has only when it is started for tests with `--faults`; `kill` is
SIGKILL and `restart` starts a new process on the same files. Each DNS answer is asked of the node on its control channel, which answers as
the front end does and says in which regime it did. The older harness on Ray actors runs the same files with `--backend ray` (it needs Ray, which
is not part of the service). A run is not exact to the millisecond: timing checks allow one heartbeat plus the sampling period (200 ms with
the defaults), a window in which something must hold shrinks by that at both ends, and a restart takes the time of starting a
process. Write a file so that it holds at both levels: give windows room, and ask for `min` answers that fit the shrunk window.
`tests/test_scenarios_live.py` runs six scenarios on the processes by default; `P18_LEVEL3=all` runs all of them. `tests/test_scenarios_ray.py` does the same on Ray when Ray is installed.

## Running from the command line, and what a run leaves

```
PYTHONPATH=src python3 -m p18.adapters.scenario_cli docs/testing/scenarios/sc-02-leader-crash.json
PYTHONPATH=src python3 -m p18.adapters.scenario_cli --level 3 --repeat 5 docs/testing/scenarios/sc-0*.json                      # real processes
PYTHONPATH=src ~/.venvs/p18-ray/bin/python -m p18.adapters.scenario_cli --level 3 --backend ray docs/testing/scenarios/sc-0*.json   # Ray, if installed
```

`--repeat N` runs a scenario N times and it passes only if every run passes (5 of 5 for acceptance, test-plan section 9). On the
simulator the runs use the seeds `seed` to `seed + N - 1`; at level 3 they are the same scenario each time. The exit status is 0 if
everything passed, 1 if a scenario failed (the report and the directory of the evidence are printed) and 2 if a file is unreadable.

Every run writes a directory under `--runs` (default `runs/`, ignored by git):

| File | Content |
|------|---------|
| `scenario.json` | The scenario as it ran; it can be run again |
| `faults.jsonl` | Every command executed, with its time and, if it failed, the error |
| `history.jsonl` | What an observer saw: `q` DNS answers, `w` replies to requests, `s` status samples |
| `events-<node>.jsonl` | What each node reported through its sink (roles, divergence, stops). `t` is the node's clock: simulated ms on the simulator, wall ms on Ray; `verdict.json` gives the stable start on that clock (`t0_ms`, `t0_wall_ms`) |
| `metrics.json` | Answers by class and node, share of AA by regime, leaders seen, time without a fresh leader, replication lag, time from `restart` to Fresh, requests by final status |
| `verdict.json` | Each invariant and each check with pass or fail and the evidence, and the conditions: commit, Python, Ray, platform, load average |

## Random faults (SC-90)

`p18.adapters.chaos.generate(seed, nodes)` writes a scenario from a seed: partitions, isolation, crashes with restarts, pauses, loss,
duplication, delay and drift under a steady load for 20 s, then every fault removed one after another and 20 s to settle. It checks
the invariants, that the group is whole again and that some changes were accepted. The same seed gives the same file.

```
PYTHONPATH=src python3 -m p18.adapters.scenario_cli --chaos 0-499 --nodes 5 --keep docs/testing/scenarios
```

`--keep DIR` writes the scenario of every failing seed there as `sc-90-seed-<seed>-n<nodes>.json`, a fixed regression scenario.
The directory of a chaos run that passed is deleted unless `--keep-passing`; the evidence of a failure stays. The test suite runs
`P18_SEEDS` seeds (default 12); on Ray, a few seeds with `--level 3`.

## Time and names

- Times are milliseconds from the moment the group is **stable**: a leader exists and every node is Fresh. That is time 0.
- Nodes are `n0` to `n8`, or a name that means whoever it is at time 0: `$leader`, and `$follower`, `$follower2`, ... for the
  other nodes in the order of their names. `"kill" "$leader"` works with any seed.
  Two names are resolved when the action runs and not at time 0: `$now_leader` (whoever leads then) and `$last_killed` (the node the last `kill` stopped). With them
  one scenario kills the leader again and again, and starts each node it killed. If there is nobody for the name at that moment the action does not happen and `faults.jsonl` says `skipped`.

## Fields

| Field | Meaning |
|-------|---------|
| `name` | Text shown in the report |
| `nodes` | Group size, 1 to 9 |
| `seed` | Fixes the whole run at level 2 (default 0) |
| `fault_ids` | The scenarios of the course's library (F0 to F21) that this one exercises, for example `["F5", "F7"]`; empty or absent for a scenario of our own that the library has no id for (SC-10, a divergent zone). Written into `scenario.json` and `verdict.json` of every run, so that results can be compared with other projects. See "The course library" below |
| `levels` | Where it runs: `[2]`, `[3]` or `[2, 3]` (default both). A scenario with a `flood` is `[3]`: the simulator has no sockets or queues to overload. A runner given a file that is not for its level says so; the command line skips it |
| `params` | Raft parameters in ms: `heartbeat_ms`, `election_min_ms`, `election_max_ms`, `lease_ms`, `stepdown_ms`, `quorum_timeout_ms`, `stale_window_ms`, plus `max_batch`. The rest keep the defaults of DS-02 section 3 |
| `setup` | Actions at the start: `create_zone`, `write`. A `create_zone` is sent again until the group takes it. A `write` is sent once, to the leader, so give it a time after the zone exists (the files use 800 ms) |
| `load` | `writes_per_s`, `queries_per_s`, `names` (inside the zone `setup` creates), optional `zone`, `pairs`, `watch` (names, in other zones, that are asked about and never written: they show that a fault does not reach another zone) and `soa_only` (ask only for the SOA, which the experiments poll). Writes keep retrying with one ID each, to the leader. Every node is asked about `names` and about the SOA at `queries_per_s`. With `pairs`, every second write changes two record sets of one name in one batch and every node is asked about that name too: that is the evidence for INV-4 |
| `faults` | Actions at a time `at` (below) |
| `end` | When the run stops |
| `expect` | The checks (below). INV-1 to INV-8 are judged on every run; `invariants` makes the result of that part visible |

### Actions

`{"at": ms, "do": ..., ...}`

| `do` | Fields |
|------|--------|
| `create_zone` | `zone`, optional `ttl` |
| `write` | `zone`, `name`, `value`; optional `id` (default `write-N`), `type` (`A` default, `CNAME`, `TXT`), `node` (default the leader), `if_version`, `ttl`, `tries` (send it that many times at once). Not retried: what the scenario writes is what happens |
| `client_write` | Level 3 only. `node`, `zone`, `name`, `value`; optional `id`, `type`, `ttl`, `deadline_ms` (default 20000). An administrator's write through the failover client (`admin_client.FailoverClient`, A13), as the command line makes it with `--node` repeated: `node` is the node the administrator uses, asked first, then the others. The client follows `not_leader`, moves on from a node that does not answer, and sends the same ID every time. The final answer is the reply of the write; `faults.jsonl` keeps what each node said |
| `partition` | `groups`: lists of nodes, at least two. Nodes in different groups cannot talk |
| `isolate` | `node`: it cannot talk to anyone |
| `heal` | Every node can talk again |
| `loss`, `duplicate` | `rate` from 0 to 1 for every frame |
| `delay` | `min`, `max` ms for every frame |
| `kill`, `restart` | `node`. A kill is a power cut: the disk keeps only what was flushed |
| `pause`, `resume` | `node`: the process stops and keeps its memory (`SIGSTOP`, `SIGCONT`). It receives nothing and answers nothing |
| `drift` | `node`, `rate` from 0.5 to 2: its clock runs at that speed |
| `corrupt` | `node`, `zone`, `name`, `value` (an IPv4 address): changes a record without a new version |
| `crash_at` | `node`, `point`, optional `nth` (default 1): the power goes off the nth time the node reaches the point. File points: `before_log_flush` (an entry appended, not yet flushed), `after_log_flush` (durable, nobody told), `before_hardstate` and `after_hardstate` (recording a term or a vote), `before_snapshot` and `after_snapshot`. On the simulator the node also loses its memory and the bytes it had not flushed, and two more points exist, `after_commit` (the commit is known, the entry is not applied) and `after_apply` (applied, not answered), so a file that uses them is `levels: [2]`. On Ray the process ends as if killed (`kill -9`) and stays down until a `restart`; the bytes it had written stay in the page cache, so what a power cut would lose is not lost there |
| `damage_disk` | `node`, `how`: `cut_last_record` (the tail of the last record), `flip_byte` (a byte in the middle of the log), `delete_hardstate`, `damage_snapshot` (the newest one: the node falls back to the older one and the log), `damage_all_snapshots` (a log that starts late then has nothing to start from: `damaged_snapshot`), `wipe_all` (every file is removed: the disk was replaced by an empty one, and the node starts again as a node that joins, DS-03 6.5 step 9). The node must be stopped (`kill` first); the `restart` that follows then starts it or not, as DS-03 6.5 says |
| `fail_after` | `node`, `writes`: after that many writes every write of the node fails with an `OSError` (a disk that is full or gone). The node stops and says why: its status view answers `stopped` with the reason, its data goes Stale and then Expired. A stop nobody asked for is a violation |
| `slow` | `node`, `ms`: every flush and replace of the node takes that much longer, in real time. Level 3 only (`levels: [3]`). 0 puts it right |
| `reply_loss` | `node`, `rate` from 0 to 1: that share of the answers of the node to the administrator never arrives. The change is made, the administrator does not hear (SC-03). 0 puts it right |
| `flood` | Level 3 only. `node`, `kind` (`dns`: UDP queries to its DNS port; `admin`: HTTP writes to its administrative port), `rate` (requests per second, at most), `duration_ms`; optional `probe_after_ms`. A load generator in another process aims at the node while a probe, one request at a time, asks it the way an ordinary client would; the probe goes on for `probe_after_ms` after the flood to see the node recover. On a group whose endpoint takes signed requests, an `admin` flood is signed with the group's administrator, as a client that sends too much: unsigned, it would be refused at the door, and after 20 failures the endpoint refuses its address for a minute (DS-03 8.6), and with it the probes, which come from the same address |

### Checks

| `check` | Fields | It passes when |
|---------|--------|----------------|
| `invariants` | optional `ids` | none of the invariants listed (default all) was broken |
| `regime` | `node`, `between` [from, to], `is` or `not` | in every 100 ms sample of the window the node was (or was not) in that regime: `fresh`, `stale`, `expired`, `starting`, `down` |
| `leader_elected` | `within_ms`, optional `among`, `after` | a leader that is Fresh exists among those nodes within the time. Counts from `after`, or from the first fault |
| `stepped_down` | `node`, `within_ms`, optional `after` | the node is not a leader within the time |
| `answers` | `node`, `from`, `to`, optional `rcode`, `aa`, `ede` (a code or `null`), `regime`, `name`, `qtype`, `min` (default 1) | at least `min` queries of the window, and every one has the fields asked for |
| `converged` | `within_ms`, optional `after` | one leader, every node Fresh and the same zones, within the time |
| `outcome` | `id`, optional `status`, `code`, `duplicate`, `between`; or `absent: true` | the last reply to that ID (inside the window if given) has those fields. With `absent` there is no reply at all in the window (the reply was lost) |
| `exclusive` | `ids` (two or more request IDs), `winner` and `loser` (each an object with `status` and/or `code`) | of these requests exactly one ends with the winner outcome and every other with the loser outcome, by the last reply to each. Two administrators who write one name at once are in a race the scenario cannot decide, and which one wins is not checked. SC-04 uses it |
| `replies` | `from`, `to`, `only` (a list of `accepted`, `rejected`, `refused`, `unknown`), optional `min` (default 1) | at least `min` replies to requests in the window, and every one has one of those statuses. SC-02 uses it: a request made while there is no leader is refused or unknown, never accepted |
| `refused_to_start` | `node`, `code` | the node refused to start on its files and every refusal had that reason (`damaged_log`, `damaged_hardstate`, `damaged_meta`, `damaged_snapshot`, `unknown_format`, `wrong_node`). SC-09 |
| `stopped` | `node`, optional `reason` | the node stopped itself while it ran and, if `reason` is given, every reason contains that text |
| `counter` | `node`, `name`, `at_least` and/or `at_most` | a counter of the node at the end of the run, summed over its labels (`snapshot_taken`, `snapshot_installed`, `frame_sent`...) |
| `propagation` | `p99_ms` | from the Accepted reply of every change to the first SOA answer with its serial on every node, over the whole run: p99 at most that long (plus the tolerance on Ray). The load must poll the SOA (`soa_only`) |
| `term_unchanged` | `node`, `from`, `to` | the term of the node is the same in every sample of the window: Pre-Vote keeps a node that cannot reach the others from raising it (SC-05) |
| `accepted_at_least` | `count` | that many different operation IDs were accepted |
| `probes` | `node`, `kind` (`dns` or `admin`), `from`, `to`, and `answered_at_least` and/or `ok_at_least` (shares from 0 to 1) | of the probes of that node in the window, at least that share got an answer of any kind (`answered`) or a normal one (`ok`: NOERROR or NXDOMAIN, or an administrative request that was decided). Level 3 |
| `flood` | `node`, `kind`, and `refused_at_least` or `silent_at_most` or both | `silent_at_most` (a `dns` flood): of the queries the node read, at most that many got no answer, neither the answer nor a REFUSED. The queries still in its queue when it is counted are among them, so the bound to give is the size of that queue (1024). It holds whether the node was fast enough to answer the whole flood, refusing nothing, or had to refuse; the datagrams the kernel drops before the node reads them are not the node's. `refused_at_least`: the node refused at least that many requests of its flood explicitly: its DNS queue was full (REFUSED, counted by the node), or its administrative side answered `rate_limited` (429) or not ready or no leader (503). A 421, the node naming another leader, is not a refusal: under a flood of writes the leader can lose its leadership, and the flood entry in `faults.jsonl` keeps the count of answers by HTTP status. Level 3 |

`after` is a time, or `heal`, `restart`, `resume`, `end`: the time of the first fault of that kind. If it is missing,
the first fault counts. A check that points at a fault that did not run fails and says so.

## Invariants

The judge (`p18.core.scenario_judge`) reads a `History`: the replies a client got, every DNS answer with its regime and serial,
and the status of every node sampled every 100 ms (role, term, commit index, applied index, last log index, and a hash of every
zone). It has no access to anything else, so the simulator (level 2) and Ray (level 3) are judged by the same code. At level 2
the simulator's own checks, which see the whole system, are added on top.

| ID | How it is judged |
|----|------------------|
| INV-1 | No two operations were accepted at one index, and every accepted index was committed at the end (some node's commit index reached it) |
| INV-2 | All final replies to one operation ID name one index, and at most one of them is not marked as a repeat |
| INV-3 | Two nodes that applied the same index hold the same zones. A node the injector corrupted (`corrupt`) is not held to this after that |
| INV-4 | The `pair` name shows both record sets or neither, and with the same counter |
| INV-5 | Every answer fits the table of DS-02 section 6 for the regime the node had when it answered |
| INV-6 | A Fresh node answers with a serial at least as new as the newest committed 500 ms earlier; a Stale one, W + 500 ms. "Committed" is read from the samples, so it is never later than it really was |
| INV-7 | One leader per term; a node first seen as leader has a log that reaches every index committed before |
| INV-8 | The SOA serial of a node never goes down while it runs. After a restart it may go back by the lag of its commit hint (DS-03 6.3): not to anything committed more than τ plus 500 ms before its last answer |

## The course library

The course keeps a library of fault and workload scenarios with stable ids, so that experiments are comparable between projects. Each file here names the ones it exercises in `fault_ids`:

| Id | Scenario of the library | Files |
|----|-------------------------|-------|
| F0 | Baseline | `sc-00` |
| F1 | Single process crash | `sc-02`, `sc-07a`, `sc-07b`, `sc-07d`, `sc-13a`, `sc-14a`, `sc-14b`, `sc-16` |
| F2 | Crash and restart | `sc-01`, `sc-07a` to `sc-07h`, `sc-08a`, `sc-08b`, `sc-09a` to `sc-09e`, `sc-14a`, `sc-14b`, `sc-15`, `sc-16` |
| F3 | Slow node | `sc-11a`, `sc-11b`, `sc-11c`, `sc-13b` |
| F4 | Packet loss | `sc-06` |
| F5 | Minority partition | `sc-05a`, `sc-05b` |
| F6 | Symmetric application partition | `sc-05c` |
| F7 | Heal and reconcile | `sc-05a` to `sc-05c`, `sc-08a`, `sc-08b` |
| F8 | Lost response after a successful effect | `sc-03b` |
| F9 | Duplicate request delivery | `sc-03`, `sc-03b`, `sc-06` |
| F11 | Stale replica read | `sc-05a` to `sc-05c`, `sc-11a` to `sc-11c` |
| F12 | Concurrent conflicting writes | `sc-04` |
| F15 | Leader failure | `sc-02`, `sc-05a`, `sc-07a`, `sc-07b`, `sc-07d`, `sc-11b`, `sc-14b`, `sc-16` |
| F16 | Overload | `sc-12a`, `sc-12b` |
| F20, F21 | Unauthorized operation, replay of an authenticated mutation | the security cases SEC-01 to SEC-10 of the test plan (tests, not scenario files) |

Not used, because the design has no such mechanism: F10 (stale discovery: the group is static), F13 and F14 (two-phase commit: an operation changes one zone and is one entry of the log), F17 (retry amplification), F18 (churn: no dynamic membership) and F19 (CRDTs: one order of writes, given by the leader). `sc-10` has no id: a zone that diverges silently on one node is a scenario of this project, which the library has no id for.

**Two failures at once.** `sc-14a` (two followers of five) and `sc-14b` (the leader and a follower of five) are the level-two fault tolerance that the final examination asks for: the service goes on answering, a write is accepted by the three that remain, and when the two nodes are started again they catch up. `sc-16` is the same pair seen from the administrator: the leader and the node the administrator uses fail together, and a write the administrator sends right after, through the failover client, is accepted once by the new leader. A group of three has one failure to give, which is why the group of the service is five; a test shows that a third failure in `sc-14a` makes the scenario fail.

## The files

| File | Case |
|------|------|
| `sc-00-baseline` | SC-00: a healthy group with load and no fault: the reference run (F0) |
| `sc-01-follower-restart` | SC-01 |
| `sc-02-leader-crash` | SC-02 |
| `sc-03-retry-same-id` | SC-03: retries in parallel, later, after a leader change, and with another content |
| `sc-03b-lost-reply` | SC-03: the answer to an accepted change is lost, the administrator asks again and gets the recorded outcome as a duplicate |
| `sc-04-concurrent-writers` | SC-04: a CNAME and an A at one name; two writes with a stale `if_version` |
| `sc-05a-minority-with-old-leader`, `sc-05b-minority-without-leader`, `sc-05c-three-nodes-two-and-one` | SC-05 |
| `sc-06-lossy-network` | SC-06 |
| `sc-07a` to `sc-07f` | SC-07: the power goes off before and after the flush of the log, as a vote is recorded (before and after `hardstate`), after a commit is known and before the entry is applied, and after a change is applied and before it is answered. Each node restarts from its disk, the group settles, and every invariant holds (a retried request has one effect, no pair is seen in part). `sc-07c` and `sc-07d` are for the simulator |
| `sc-07g`, `sc-07h` | SC-07: the power goes off as a snapshot is about to be written and after it was written and before the log was dropped |
| `sc-08a` | SC-08: a node is away for longer than W and the leader still holds the log: it restarts Expired (SERVFAIL, EDE 24) because the hint says how long it was away, catches up from the log and installs no snapshot |
| `sc-08b` | SC-08: the group compacts its log while a node is away: the node installs a snapshot, then the entries after it |
| `sc-09a`, `sc-09b`, `sc-09c`, `sc-09d`, `sc-09e` | SC-09: the last record is cut and the node starts; a byte of the log is changed and it refuses with `damaged_log`; the newest snapshot is damaged and the node starts from the older one and the log; the hardstate is deleted and it refuses with `damaged_hardstate`; every snapshot is damaged on a log that starts late and it refuses with `damaged_snapshot`. The others keep the majority and keep answering |
| `sc-15-node-with-empty-disk` | SC-15: in a group of three an entry is acknowledged by the leader and one follower while the third is cut off, then both are killed, the follower gets an empty disk, and the group is whole again except for the leader. The follower joins (it neither votes nor stands for election) and the third node, which lacks the entry, cannot lead: nobody is elected until the leader returns, and then no acknowledged change is lost. Without the rule (every start a founder) INV-1 and INV-3 fail |
| `sc-14a`, `sc-14b` | SC-14: two nodes of five crash at once (two followers; the leader and a follower), the service goes on, and both catch up when they return |
| `sc-16-leader-and-the-administrators-node-fail-at-once` | SC-16, level 3 only: the leader and the node the administrator uses are killed together in a group of five. A write the administrator sends 50 ms later with the failover client (A13) finds its node down and the others naming the dead leader, waits, and is accepted once by the new leader, with the same ID throughout. A write sent before the failures, to the same node, was redirected to the leader |
| `sc-13a`, `sc-13b` | SC-13: the disk of a follower fails (the node stops with the reason and its data expires); the disk of a follower is slow (replication slows, queries do not; Ray only) |
| `sc-10-divergent-zone` | SC-10, up to the point of marking the zone, and that another zone of the same node is not affected; the return to Current needs `InstallSnapshot` |
| `sc-11a-paused-follower`, `sc-11b-paused-leader` | SC-11. They are also the regression test of a rule found by the first chaos run on Ray: a frame is handled with the time it arrived, not the time the loop takes it, so a heartbeat that queued up in a paused process has expired when it is read (a fault the simulator reproduces: `NodeSim(arrival_stamps=False)` makes both scenarios fail INV-6) |
| `sc-11c-long-pause-backlog` | SC-11 with a pause of twelve seconds, found by the chaos run on the Go node (seed 0 on 5 nodes). The node wakes to more frames than one turn of its loop takes (64); every frame that arrived before the turn must be handled before the tick of that turn, or the ones left over get the time of the tick and a heartbeat that waited renews the lease with an old commit: a Fresh answer behind the commit (INV-6). Both runtimes failed it until they took the whole backlog first |
| `sc-12a-dns-flood`, `sc-12b-admin-flood` | SC-12, level 3 only: a follower flooded with DNS queries, the leader flooded with administrative requests |

SC-07, SC-08 and SC-09 run as scenarios with a node inside a group, and the store alone is covered by `tests/test_crash.py`. `params` take, besides the timers of the log, the parameters of the node and its files: `snapshot_every`, `log_keep`, `hint_every_ms` and `segment_size` (a small one makes the log many segments, so that compaction removes some), and `snapshot_chunk`. The load takes `until_ms`, the time at which the writes stop.

## Experiments

`python -m p18.adapters.experiments exp1|exp2|exp3|exp4|exp5|exp6|exp7` runs the experiments of the test plan on these scenarios and writes their numbers to `docs/testing/results.md` (see `results.md` for how to read them).
