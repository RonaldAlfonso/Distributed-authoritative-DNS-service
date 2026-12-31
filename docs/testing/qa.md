# QA of the Go node, 2026-12-31

A pass over the Go node looking for faults the scenario library does not reach: random fault sequences, the DNS server against the
reference, and a group in Docker watched for false failures. Conditions: macOS 26.6 arm64, 10 cores, 24 GB, Go 1.27.5, Python 3.12.16,
Docker 29.10.1 (Docker Desktop). It found one defect of both nodes and one false alarm of the judge, both fixed here.

## What was run

| Test | How | Result |
|------|-----|--------|
| Go unit tests | `go vet ./...`, `go test -race ./...` | every package passes, no race |
| Random faults (SC-90) | `scenario_cli --level 3 --node-command native/bin/p18-node --chaos 0-39 --nodes 3`, and `--nodes 5` | 80 of 80 seeds pass after the two fixes below |
| DNS, golden vectors | the 22 vectors of `tests/golden/vectors.json` asked with `dig` of `p18-standalone` | 22 of 22; a truncated answer is retried over TCP |
| DNS, differential | 5059 UDP and 210 TCP questions (every owner, upper case, missing names, out of zone, 21 types, 4 classes, EDNS sizes and DO, odd opcodes, 0 and 2 questions, QR set) to the Go server and to the Python one | every answer the same, byte for byte |
| DNS, fuzz | 12 000 mutated packets (bit flips, cuts, random bytes, pointer loops, wrong counts) | the server stays up, no malformed answer, it drops or answers exactly the packets the Python one does with the same rcode |
| False failures | 5 Go nodes in Docker (`deploy up`), status of each read every ~150 ms, DNS every 300 ms, a write every 0.4 s; 180 s quiet, then 120 s with 20 busy processes on 10 cores | no election, no node out of Fresh in any sample |
| Real kills | `deploy kill` of a follower, then of the leader | the container is `exited` and its DNS port silent; a follower's death changes neither leader nor term; a new leader in 0.9 to 1.4 s; both come back Fresh in about 0.6 s and their return causes no election |
| Pauses | `docker pause` of the leader: 0.5 s five times, then 4 s | 0.5 s: no election, followers Stale for a moment (the lease is 300 ms) and never Expired; 4 s: another leader, the old one back as a follower |
| End state | after every phase | never two leaders in a term, every node at the same index, every node answers the last accepted value of all 40 names |

## Defect: a node that wakes to a long backlog answered Fresh behind the commit

Found by seed 0 on 5 nodes: a follower paused for 13 s answered "Fresh" with serial 29 while 43 was committed (INV-6). The loop of a node
takes at most 64 frames a turn and then runs the tick with the current time; the core's clock never goes back, so a frame left for the next
turn was handled with the time of that tick. A paused node wakes to more than 64 frames (130 here), and a heartbeat that had waited seconds
then renewed the lease from now while announcing an old commit. Both runtimes (`native/internal/runtime`, `src/p18/adapters/runtime.py`)
had it; the simulator, which handles every frame at its arrival, did not.

`sc-11c-long-pause-backlog` reproduces it: a follower paused for 12 s failed 5 of 5 runs on Go and 2 of 2 on Python, and passes them all
now. The fix: every frame that arrived before the time the tick and the requests of the turn run at is handled first, past the 64 if it
must; the first frame that arrived later is kept for the next turn, so a stream of frames cannot starve the tick and none is reordered.
Tests: `TestABacklogLongerThanOneTurnIsTakenBeforeTheRequestsOfTheTurn` (Go) and
`test_a_backlog_longer_than_one_turn_is_taken_before_the_tick_and_with_the_times_it_arrived` (Python) fail without it.

## False alarm: INV-6 measured W in real time under clock drift

Seeds 10 and 37 on 3 nodes failed INV-6 on a Stale answer. Both slow one node's clock (rate 0.815 and 0.841). W is counted on the node's
own clock, as every timer is, so at rate r it lasts W / r of real time: 6.1 s for W = 5 s, beyond the 5.5 s the judge allowed. The node
was right (the Python node fails the seed the same way, 2 of 8 runs, and the seed without its drift passes 4 of 4). The judge now
stretches the Stale bound by the slowest rate the node's clock had in the time W can span; a fast clock does not shorten it. Four tests
in `tests/test_scenarios.py` (`StaleBoundOnTheNodesOwnClockTest`).

## What looked like failures and was not

- **Connection resets on the published ports.** In the Docker test about a third of the status reads, a few writes and some DNS queries
  got no answer, in bursts from about a minute in, on every node at once. Read at the same time from inside the Docker network, the same
  nodes answered 4900 of 4900; from the host, through the port forwarding of Docker Desktop, 862 were reset and 170 DNS queries lost. The
  nodes answer; the forwarding of Docker Desktop on macOS drops under a sustained rate of new connections. A test that counts on the host
  side must retry, as the administrator's client does.
- **A rejoined node one write behind.** Asked one after the other, a follower that just rejoined is sometimes one write behind the leader:
  replication delay, under the 500 ms the contract allows a Fresh answer.
