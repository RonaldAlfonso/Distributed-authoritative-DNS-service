# Results of the experiments

The numbers of the experiments of the test plan (`docs/testing/test-plan.md` section 8.2): EXP-1 to EXP-7.

Each section below was written by `python -m p18.adapters.experiments` (see its docstring for the command) and gives the conditions: the level (the simulator, where time is simulated and the seed fixes the run, or Ray, where every node is a process and time is real), the commit, the versions and the load of the machine. **Results are never replaced: a rerun adds a section with its date.**

How to read them:

- A time at level 2 is simulated milliseconds. The simulator delays every message by 1 to 30 ms and its clocks drift by up to 1%; it says nothing about the speed of Python or of the machine. Level 3 is the one that includes them, on one laptop, which is one failure domain (test plan section 10).
- Times taken from queries have the resolution of the query period (20 ms in EXP-1) and times taken from the node status the resolution of the sampling period (100 ms). "Visible" is the first SOA answer of a node, Fresh or Stale, whose serial is at least the version of the change.
- A row passes if its experiment's threshold holds and no run broke an invariant or a check of its scenario. The thresholds are the proposals of the plan, not requirements.
- Differences from the plan are said in the section that has them.

### EXP-4 on the simulator, 2026-11-21

| Nodes | Runs | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|
| 3 | 1000 | 0 | 1400 / 1900 / 3000 / 4000 | 2500 ms | NO |
| 5 | 1000 | 0 | 1300 / 1700 / 2800 / 3000 | 2500 ms | NO |

Question: How long is there no leader? Commit `9c438a2e0c`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.6, 1.9, 1.7.

### EXP-1 on the simulator, 2026-11-21

| Nodes | Load | Runs | Changes seen | Never visible | Per node p50 / p95 / p99 / max (ms) | Visible on every node p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|---|
| 3 | idle | 100 | 71700 | 0 | 45 / 124 / 139 / 158 | 72 / 132 / 145 / 158 | 500 ms | yes |
| 3 | burst | 100 | 6000 | 0 | 15 / 62 / 98 / 117 | 32 / 89 / 114 / 117 | 2000 ms | yes |
| 5 | idle | 100 | 119500 | 0 | 52 / 127 / 139 / 158 | 72 / 136 / 146 / 158 | 500 ms | yes |
| 5 | burst | 100 | 10000 | 0 | 23 / 55 / 75 / 136 | 33 / 75 / 92 / 136 | 2000 ms | yes |

Question: How long from Accepted to visible? Commit `9c438a2e0c`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.2, 1.3, 1.5. Each run lasts 120 s.

### EXP-2 on Ray, 2026-11-21

| Scenario | Runs | Answers by class (every node) | Authoritative or stale until W after the fault | Authoritative or stale on the majority side | Missing on the majority side | SERVFAIL before expiry | Pass |
|---|---|---|---|---|---|---|---|
| sc-02-leader-crash | 5 | authoritative 7538, stale 1332 | 100.00% | 100.00% | 3 | 0 | yes |
| sc-05a-minority-with-old-leader | 5 | authoritative 37599, servfail 3688, stale 6643 | 100.00% | 100.00% | 3 | 0 | yes |
| sc-05b-minority-without-leader | 5 | authoritative 39131, servfail 3813, stale 4980 | 100.00% | 100.00% | 4 | 0 | yes |
| sc-05c-three-nodes-two-and-one | 5 | authoritative 24390, servfail 1905, stale 2488 | 100.00% | 100.00% | 3 | 0 | yes |

Question: How available are answers during failures? Commit `9c438a2e0c`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.8, 1.7, 1.6.

### EXP-5 on Ray, 2026-11-21

| Scenario | Runs | Stale answers | Age of the data p50 / p95 / p99 / max (ms) | Limit | Pass |
|---|---|---|---|---|---|
| sc-05a-minority-with-old-leader | 5 | 1299 | 652 / 3556 / 3862 / 4092 | 5500 ms | yes |
| sc-05b-minority-without-leader | 5 | 996 | 2707 / 4955 / 5155 / 5207 | 5500 ms | yes |
| sc-05c-three-nodes-two-and-one | 5 | 498 | 2673 / 4923 / 5123 / 5176 | 5500 ms | yes |

Question: How old can a stale answer be? Commit `9c438a2e0c`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 0.7, 1.2, 1.5.

### EXP-4 on Ray, 2026-11-21

| Nodes | Runs | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|
| 3 | 30 | 0 | 1336 / 1735 / 1829 / 1829 | 2500 ms | yes |

Question: How long is there no leader? Commit `9c438a2e0c`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.3, 1.2, 1.3.

### EXP-1 on Ray, 2026-11-21

| Nodes | Load | Runs | Changes seen | Never visible | Per node p50 / p95 / p99 / max (ms) | Visible on every node p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|---|
| 3 | idle | 5 | 1785 | 6 | 37 / 102 / 116 / 123 | 60 / 104 / 119 / 123 | 500 ms | NO |
| 3 | burst | 5 | 300 | 0 | 4 / 22 / 62 / 64 | 8 / 31 / 63 / 64 | 2000 ms | yes |
| 5 | idle | 5 | 2975 | 0 | 42 / 103 / 118 / 160 | 60 / 112 / 121 / 160 | 500 ms | yes |
| 5 | burst | 5 | 500 | 0 | 4 / 28 / 98 / 113 | 11 / 87 / 99 / 113 | 2000 ms | yes |

Question: How long from Accepted to visible? Commit `9c438a2e0c`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.5, 1.9, 1.5. Each run lasts 60 s.

### EXP-1 on Ray, 2026-11-21

| Nodes | Load | Runs | Changes seen | Never visible | Per node p50 / p95 / p99 / max (ms) | Visible on every node p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|---|
| 3 | idle | 5 | 1755 | 0 | 37 / 101 / 116 / 123 | 60 / 103 / 117 / 123 | 500 ms | yes |
| 3 | burst | 5 | 240 | 0 | 4 / 29 / 88 / 90 | 7 / 36 / 90 / 90 | 2000 ms | yes |
| 5 | idle | 5 | 2925 | 0 | 49 / 105 / 113 / 260 | 58 / 111 / 115 / 260 | 500 ms | yes |
| 5 | burst | 5 | 0 | 0 | - | - | 2000 ms | NO |

Question: How long from Accepted to visible? Commit `d1646b3490`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.5, 3.0, 2.5. Each run lasts 60 s.

### EXP-1 on Ray, 2026-11-21

| Nodes | Load | Runs | Changes seen | Never visible | Per node p50 / p95 / p99 / max (ms) | Visible on every node p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|---|
| 5 | idle | 2 | 1170 | 0 | 52 / 111 / 117 / 121 | 70 / 115 / 118 / 121 | 500 ms | yes |
| 5 | burst | 2 | 200 | 0 | 4 / 47 / 98 / 98 | 15 / 76 / 98 / 98 | 2000 ms | yes |

Question: How long from Accepted to visible? Commit `d1646b3490`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.1, 2.3, 2.3. Each run lasts 60 s.


## Notes on the runs of 2026-11-21

- **EXP-4 on the simulator does not meet the threshold of the plan.** p99 is 3.0 s on 3 nodes and 2.8 s on 5 (the plan proposes 2.5 s), with a worst case of 4.0 s, over 1000 seeds each. The median is 1.3 to 1.4 s and p95 is 1.7 to 1.9 s. The cause is a split vote: in the runs over 2.5 s both followers time out within the same moment (their election timeouts are drawn from 1000 to 2000 ms and a message takes 1 to 30 ms), both become candidates in the same term, nobody wins, and the next round comes 1 to 1.3 s later (seeds 44 and 82 on 3 nodes show two candidates in term 2 and a leader in term 3). The fraction of runs over 2.5 s is about 1 to 3%, which is what the chance of two timeouts landing within one message delay predicts. On Ray the 30 runs on 3 nodes give p99 1.8 s, but 30 runs cannot show a tail of 1 to 3%. It is a parameter question for the team (a wider range of election timeouts, or a bias that makes the follower with the most up-to-date log time out first); no parameter was changed.
- **EXP-1 on Ray, first run (commit `9c438a2`).** Six changes were counted as never visible on 3 nodes idle. They were accepted in the last moments of a run, before the nodes could be asked about them. The measure now leaves out changes accepted in the last second (`d1646b3`). The first run is kept as it is.
- **EXP-1 on Ray, second run (commit `d1646b3`).** The row of 5 nodes with a burst has no changes: none of the 20 writes of the burst was accepted in any of the five runs. The cause was not found: the machine was loaded (load average 3.0) and its disk was almost full, and the run left no history to look at. It is a failed run and not a measure. The row was run again alone (two runs, the last section of EXP-1): 200 changes, p99 98 ms. Both are kept.
- **EXP-2.** The queries without an answer on the majority side are 3 to 4 in about 25 000 expected per scenario; they are at the start and the end of a run, where the asking threads begin and stop.
- **EXP-5.** The oldest Stale answer is 5.2 s old on Ray (W is 5 s): the sampling of the nodes is every 100 ms and the check allows W plus 500 ms.
- **Differences from the plan.** On Ray EXP-1 runs 60 s and not 120 s, and EXP-4 runs on 3 nodes only, to keep the total time reasonable. The simulator runs follow the plan: 100 seeds of 120 s for EXP-1 and 1000 seeds for EXP-4. EXP-3, EXP-6 and EXP-7 are not done.

### EXP-4 on the simulator, 2026-11-21

| Nodes | Runs | Kills of the leader | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|
| 3 | 200 | 1000 | 0 | 1400 / 1900 / 3000 / 4300 | 2500 ms | NO |
| 5 | 200 | 1000 | 0 | 1300 / 1700 / 2500 / 3100 | 2500 ms | yes |

Question: How long is there no leader? Commit `9793df6c74`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.4, 1.7, 1.5.

### EXP-3 on the simulator, 2026-11-21

| Entries | Away | Reads | Runs | Never fresh | Restart to Fresh p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|
| 100 | 2 s | the whole log | 5 | 0 | 100 / 100 / 100 / 100 | 4000 ms | yes |
| 100 | 2 s | a snapshot and the log after it | 5 | 0 | 100 / 100 / 100 / 100 | 4000 ms | yes |
| 100 | 10 s | the whole log | 5 | 0 | 100 / 100 / 100 / 100 | 4000 ms | yes |
| 100 | 10 s | a snapshot and the log after it | 5 | 0 | 100 / 100 / 100 / 100 | 4000 ms | yes |
| 1000 | 2 s | the whole log | 5 | 0 | 100 / 100 / 100 / 100 | 4000 ms | yes |
| 1000 | 2 s | a snapshot and the log after it | 5 | 0 | 100 / 100 / 100 / 100 | 4000 ms | yes |
| 1000 | 10 s | the whole log | 5 | 0 | 100 / 100 / 100 / 100 | 4000 ms | yes |
| 1000 | 10 s | a snapshot and the log after it | 5 | 0 | 100 / 100 / 100 / 100 | 4000 ms | yes |
| 10000 | 2 s | the whole log | 5 | 0 | 100 / 100 / 100 / 100 | reported | yes |
| 10000 | 2 s | a snapshot and the log after it | 5 | 0 | 100 / 100 / 100 / 100 | reported | yes |
| 10000 | 10 s | the whole log | 5 | 0 | 100 / 100 / 100 / 100 | reported | yes |
| 10000 | 10 s | a snapshot and the log after it | 5 | 0 | 100 / 100 / 100 / 100 | reported | yes |

Question: How long does recovery take? Commit `9793df6c74`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.0, 1.0, 1.0.

### EXP-4 on Ray, 2026-11-21

| Nodes | Runs | Kills of the leader | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|
| 3 | 3 | 30 | 0 | 1287 / 1721 / 1758 / 1758 | 2500 ms | yes |

Question: How long is there no leader? Commit `9793df6c74`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 0.5, 0.8, 0.9.

### EXP-3 on Ray, 2026-11-21

| Entries | Away | Reads | Runs | Never fresh | Restart to Fresh p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|
| 100 | 2 s | the whole log | 3 | 0 | 543 / 544 / 544 / 544 | 4000 ms | yes |
| 100 | 2 s | a snapshot and the log after it | 3 | 0 | 534 / 544 / 544 / 544 | 4000 ms | yes |
| 100 | 10 s | the whole log | 3 | 0 | 464 / 554 / 554 / 554 | 4000 ms | yes |
| 100 | 10 s | a snapshot and the log after it | 3 | 0 | 465 / 562 / 562 / 562 | 4000 ms | yes |
| 1000 | 2 s | the whole log | 3 | 0 | 654 / 655 / 655 / 655 | 4000 ms | yes |
| 1000 | 2 s | a snapshot and the log after it | 3 | 0 | 567 / 644 / 644 / 644 | 4000 ms | yes |
| 1000 | 10 s | the whole log | 3 | 1 | 658 / 2360 / 2360 / 2360 | 4000 ms | NO |
| 1000 | 10 s | a snapshot and the log after it | 3 | 1 | 569 / 573 / 573 / 573 | 4000 ms | NO |

Question: How long does recovery take? Commit `9793df6c74`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.9, 1.4, 1.1.

### EXP-6 on Ray, 2026-11-21

| In flight | Writes | Runs | Accepted in each run | Writes per second (median / best of the runs) | Latency of a write, p50 of the runs (median / max, ms) | Latency p99 of the runs (median / max, ms) |
|---|---|---|---|---|---|---|
| 1 | 1000 | 3 | 1000, 1000, 1000 | 66 / 70 | 14.4 / 16.6 | 25.6 / 25.8 |
| 4 | 1000 | 3 | 1000, 1000, 1000 | 130 / 131 | 31.1 / 31.5 | 53.8 / 56.6 |
| 16 | 1000 | 3 | 999, 1000, 1000 | 122 / 124 | 65.6 / 70.6 | 1144.2 / 1162.7 |

Question: What does administration cost? Commit `9793df6c74`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.0, 1.6, 1.2.

### EXP-7 on Ray, 2026-11-21

| Rate asked | Achieved | Answered | REFUSED | SERVFAIL | Malformed | p50 (ms) | p99 (ms) | Max (ms) |
|---|---|---|---|---|---|---|---|---|
| 500 /s | 500 /s | 100.0% | 0 | 0 | 0 | 0.55 | 0.84 | 2.59 |
| 1000 /s | 1000 /s | 100.0% | 0 | 0 | 0 | 0.39 | 0.70 | 2.18 |
| 2000 /s | 2000 /s | 100.0% | 0 | 0 | 0 | 0.28 | 0.69 | 3.40 |
| 4000 /s | 4000 /s | 100.0% | 0 | 0 | 0 | 0.24 | 0.64 | 3.31 |
| 8000 /s | 8000 /s | 100.0% | 0 | 0 | 0 | 0.22 | 0.65 | 3.42 |
| 16000 /s | 16000 /s | 100.0% | 0 | 0 | 0 | 0.27 | 0.73 | 2.29 |

Question: What does one node serve? Commit `9793df6c74`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.7, 1.6, 1.3.

### EXP-3 on Ray, 2026-11-22

| Entries | Away | Reads | Runs | Never fresh | Restart to Fresh p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|
| 1000 | 10 s | the whole log | 3 | 0 | 665 / 665 / 665 / 665 | 4000 ms | yes |
| 1000 | 10 s | a snapshot and the log after it | 3 | 0 | 557 / 565 / 565 / 565 | 4000 ms | yes |

Question: How long does recovery take? Commit `9793df6c74`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.0, 1.7, 1.4.

### EXP-7 on Ray, 2026-11-22

| Rate asked | Achieved | Answered | REFUSED | SERVFAIL | Malformed | p50 (ms) | p99 (ms) | Max (ms) |
|---|---|---|---|---|---|---|---|---|
| 24000 /s | 23998 /s | 85.3% | 0 | 0 | 29793 | 52.02 | 64.53 | 75.83 |
| 32000 /s | 31999 /s | 62.7% | 0 | 0 | 35947 | 58.30 | 67.62 | 71.49 |
| 48000 /s | 47998 /s | 39.4% | 0 | 0 | 35190 | 62.36 | 69.56 | 86.70 |

Question: What does one node serve? Commit `9793df6c74`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.9, 2.0, 1.5.

### EXP-7 on Ray, 2026-11-22

| Rate asked | Achieved | Answered | REFUSED | SERVFAIL | Malformed | p50 (ms) | p99 (ms) | Max (ms) |
|---|---|---|---|---|---|---|---|---|
| 24000 /s | 23994 /s | 66.2% | 21438 | 0 | 0 | 78.09 | 139.70 | 158.79 |
| 32000 /s | 31999 /s | 43.5% | 19684 | 0 | 0 | 90.02 | 181.55 | 193.17 |
| 48000 /s | 47994 /s | 30.4% | 20020 | 0 | 0 | 89.26 | 137.30 | 172.05 |

Question: What does one node serve? Commit `9793df6c74`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 5.0, 2.4, 1.6.


## Notes on the runs of 2026-11-22

These runs came after the node learned to write snapshots and hints and to catch up by snapshot (layer L4), and after EXP-4 was changed to kill the leader several times in one run.

- **EXP-4 and the threshold of the plan: decision.** On Ray, 30 kills of the leader on 3 nodes give p99 1.76 s and a worst case of 1.76 s, under the 2.5 s of the plan. On the simulator the same experiment gives p99 3.0 s on 3 nodes and 2.5 s on 5 (1000 kills each). The difference is the network of the simulator, which delays every message by 1 to 30 ms: two followers whose election timeouts (drawn from 1000 to 2000 ms) fall within one message delay of each other both become candidates and split the vote, and the next round comes 1 to 1.3 s later. The chance of that is about twice the delay over the range, a few percent in the simulator and a fraction of a percent with the 1 to 2 ms of a call between Ray actors. So **the timers stay as they are** (heartbeat 100 ms, election 1000 to 2000 ms: no parameter was changed), and **the threshold of 2.5 s is the one for level 3**. On the simulator the time is reported and not judged, and the split vote is the explanation of its tail. Thirty kills cannot show a tail of a fraction of a percent: if one is wanted, run more kills with `--kills` and `--runs`.
- **EXP-3.** Recovery from the point of view of a client is the time from the `restart` command to the first Fresh sample. On Ray it is 0.46 to 0.67 s for logs of 100 and 1000 entries, with the whole log or with a snapshot and the log after it, after 2 or 10 s away, under the 4 s of the plan. The difference between reading the whole log and reading a snapshot is below the resolution of the samples (100 ms) at these sizes. The time includes starting the process. On the simulator it is always 100 ms: the replay takes no simulated time, and the result is only that every node comes back Fresh. **Two rows of the first Ray run are marked as failed** (1000 entries, 10 s away, one run each did not become Fresh): the disk of the machine was full during that run (`No space left on device` in the log of Ray). The two rows were run again alone, in the last EXP-3 section: 3 of 3 runs Fresh in both (0.67 s and 0.56 s). The size of 10 000 entries is only in the simulator, because 100 writes per second for 100 s on each of many runs was too long on Ray.
- **EXP-6.** 1000 writes over the administrative endpoint, three runs each. One request at a time gives 66 writes per second (14 ms per write), four in flight 130 per second (31 ms), and sixteen in flight no more (122 per second, 66 ms, and a p99 of 1.1 s). The node loop is the limit: each write needs a round of replication and the HTTP threads wait their turn. 999 of 1000 writes were accepted in one run with 16 in flight; the one that was not got no answer in time. Written changes are rare, so this is a sanity check.
- **EXP-7.** One node answers 16 000 queries per second over UDP with p99 0.7 ms, all answered, no REFUSED and no malformed answer. At 24 000 per second the queue fills and the node sheds: 66% are answered, the rest are REFUSED, and the p99 of the ones answered is 140 ms. The generator and the node share the cores of one laptop, so the knee between 16 000 and 24 000 per second depends on both. **The first section of 24 000 and more counted the shed answers as malformed**: a REFUSED that sheds load has no question section by design (R3.12), and the generator took it for a bad answer. It was fixed (`rate_probe` counts it as REFUSED) and the three rates were run again, in the section after it. Both are kept.
- **Acceptance on Ray.** Every scenario file that runs on Ray passed 5 of 5 runs (27 files; the two points of SC-07 that exist only in the simulator are not on Ray): SC-01 to 06, SC-07a, b, e to h, SC-08a and b, SC-09a to e, SC-10, SC-11a and b, SC-12a and b, SC-13a and b, and SC-03b.
- **Differences from the plan.** EXP-3 on Ray has the sizes 100 and 1000 only, and three runs of each. EXP-7 runs 10 s at each rate and not 30 s, one run.

### EXP-4 on the processes of the service, 2026-11-24

| Nodes | Runs | Kills of the leader | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|
| 3 | 6 | 30 | 0 | 1812 / 3312 / 3793 / 3793 | 2500 ms | NO |

Question: How long is there no leader? Commit `48b6b21d0c`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.7, 1.4, 1.2.

### EXP-1 on the processes of the service, 2026-11-24

| Nodes | Load | Runs | Changes seen | Never visible | Per node p50 / p95 / p99 / max (ms) | Visible on every node p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|---|
| 3 | idle | 3 | 1053 | 0 | 40 / 116 / 120 / 124 | 65 / 117 / 121 / 124 | 500 ms | yes |
| 3 | burst | 3 | 180 | 0 | 7 / 20 / 84 / 84 | 11 / 47 / 84 / 84 | 2000 ms | yes |

Question: How long from Accepted to visible? Commit `48b6b21d0c`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.2, 1.8, 1.4. Each run lasts 60 s.

### EXP-3 on the processes of the service, 2026-11-24

| Entries | Away | Reads | Runs | Never fresh | Restart to Fresh p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|
| 100 | 2 s | the whole log | 3 | 0 | 441 / 443 / 443 / 443 | 4000 ms | yes |
| 100 | 2 s | a snapshot and the log after it | 3 | 0 | 430 / 433 / 433 / 433 | 4000 ms | yes |
| 100 | 10 s | the whole log | 3 | 0 | 362 / 437 / 437 / 437 | 4000 ms | yes |
| 100 | 10 s | a snapshot and the log after it | 3 | 0 | 337 / 340 / 340 / 340 | 4000 ms | yes |
| 1000 | 2 s | the whole log | 3 | 0 | 447 / 454 / 454 / 454 | 4000 ms | yes |
| 1000 | 2 s | a snapshot and the log after it | 3 | 0 | 447 / 2297 / 2297 / 2297 | 4000 ms | yes |
| 1000 | 10 s | the whole log | 3 | 0 | 375 / 465 / 465 / 465 | 4000 ms | yes |
| 1000 | 10 s | a snapshot and the log after it | 3 | 0 | 362 / 364 / 364 / 364 | 4000 ms | yes |

Question: How long does recovery take? Commit `48b6b21d0c`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.6, 1.7, 1.5.

### EXP-6 on the processes of the service, 2026-11-24

| In flight | Writes | Runs | Accepted in each run | Writes per second (median / best of the runs) | Latency of a write, p50 of the runs (median / max, ms) | Latency p99 of the runs (median / max, ms) |
|---|---|---|---|---|---|---|
| 1 | 1000 | 3 | 1000, 1000, 1000 | 54 / 57 | 19.2 / 19.4 | 28.3 / 28.6 |
| 4 | 1000 | 3 | 1000, 1000, 1000 | 72 / 73 | 53.3 / 54.2 | 99.1 / 102.0 |
| 16 | 1000 | 3 | 193, 33, 32 | 15 / 38 | 311.0 / 321.5 | 1025.9 / 1337.2 |

Question: What does administration cost? Commit `48b6b21d0c`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 3.1, 2.1, 1.7.

### EXP-7 on the processes of the service, 2026-11-24

| Rate asked | Achieved | Answered | REFUSED | SERVFAIL | Malformed | p50 (ms) | p99 (ms) | Max (ms) |
|---|---|---|---|---|---|---|---|---|
| 500 /s | 500 /s | 100.0% | 0 | 0 | 0 | 0.47 | 0.89 | 4.34 |
| 1000 /s | 1000 /s | 100.0% | 0 | 0 | 0 | 0.49 | 0.73 | 1.68 |
| 2000 /s | 2000 /s | 100.0% | 0 | 0 | 0 | 0.29 | 0.70 | 6.85 |
| 4000 /s | 4000 /s | 100.0% | 0 | 0 | 0 | 0.22 | 0.60 | 2.32 |
| 8000 /s | 8000 /s | 100.0% | 0 | 0 | 0 | 0.23 | 0.81 | 4.88 |
| 16000 /s | 15999 /s | 100.0% | 0 | 0 | 0 | 0.34 | 7.26 | 12.83 |

Question: What does one node serve? Commit `48b6b21d0c`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.3, 2.1, 1.7.

### EXP-4 on the processes of the service, 2026-11-24

| Nodes | Runs | Kills of the leader | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|
| 3 | 6 | 30 | 0 | 1290 / 1803 / 1848 / 1848 | 2500 ms | yes |

Question: How long is there no leader? Commit `48b6b21d0c`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.3, 1.2, 1.0.

## Notes on the runs of 2026-11-24

These runs are the first on **the processes of the service** (`python -m p18.adapters.server`, one process per node, talking over TCP), with the scenario runner of level 3 and the standard library only. Before, level 3 was Ray actors. Commit `48b6b21d0c` plus the changes of this branch.

- **EXP-4 found a bug, and the first run is kept because it shows it.** The first run of EXP-4 on the processes (the first of the two sections above) gives p99 3.8 s, over the 2.5 s of the plan, with one election per kill. The elections were not failing: the reply of the voter was lost. `TcpTransport` kept a connection to a peer that had been killed and started again by the scenario, wrote the next frame on it, and the frame was lost (the first write to a connection the peer closed is accepted by the kernel); an election reply is such a frame, and the candidate waited for its next election timeout, 1 to 2 s more. In 4 of 6 kills a second round was needed (counted with the `PreVote` frames of the nodes). The Ray harness could not show it, because Ray's transport does not hold a connection. The fix finds a closed connection before the write and sends the frame again on a new one, with a test that fails without it. **The second EXP-4 section, with the fix, gives p50 1.29 s, p99 1.85 s and a worst case of 1.85 s for 30 kills: it passes the 2.5 s.** The decision of 2026-11-22 (the timers stay) holds on the real transport.
- **EXP-6 at sixteen requests in flight is not a throughput: the leader steps down.** One request at a time gives 54 writes per second (19 ms per write) and four in flight 72 per second (53 ms). With sixteen in flight, 193, 33 and 32 of 1000 writes were accepted. The reason is not the endpoint: after about 2500 records in the zone the leader's loop spends 31 ms (measured in `ReplicatedState`) recomputing the hash of the whole zone after each change, to send it with the next frame; with sixteen writers the loop falls behind, does not hear a majority in 300 ms (`stepdown_ms`) and steps down (`role` events: leader, follower, candidate with term 2, leader again 1.3 s later). The requests then get `no_leader` at once, and the generator does not retry, so most of the 1000 are refused. It happens with the same load on a zone of 300 records only after it has grown. It is a defect of the replication spine and not of the harness: the hash of a zone should be incremental (docs/design/data-persistence-security.md, the incremental hash of the digests), so that a change costs the size of the change. Open.
- **EXP-1, EXP-3 and EXP-7** on the processes agree with Ray: a change is visible on every node with p99 121 ms when idle and 84 ms under a burst; recovery of a node is 0.34 to 0.47 s with one outlier of 2.3 s (1000 entries, a snapshot, 2 s away; one run in three); one node answers 16 000 queries per second with p99 7 ms and nothing malformed, no REFUSED.
- **Acceptance on the processes.** Every scenario file that runs at level 3 (29 of the 31; the two points of SC-07 that exist only in the simulator are not at level 3) passed 5 of 5 runs, after SC-04 was changed to check that exactly one of the two writers gets the name (`exclusive`): which one wins is a race, and the first run on real processes lost it the other way.
- **Differences from the plan.** EXP-1 runs 60 s, 3 nodes, 3 runs; EXP-3 has the sizes 100 and 1000 only; EXP-4 only 3 nodes; EXP-7 10 s at each rate, one run. Of the two EXP-4 sections on the processes, the first (2026-11-24, p99 3.8 s) was made before the fix of the transport and the last, just above these notes, after it. Neither is removed.
