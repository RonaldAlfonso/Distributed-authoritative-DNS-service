# Results of the experiments

The numbers of the experiments of the test plan (`docs/testing/test-plan.md` section 8.2): EXP-1 to EXP-7.

Each section below was written by `python -m p18.adapters.experiments` (see its docstring for the command) and gives the conditions: the level (the simulator, where time is simulated and the seed fixes the run, or Ray, where every node is a process and time is real), the commit, the versions and the load of the machine. **Results are never replaced: a rerun adds a section with its date.**

**Which code these numbers come from.** The sections dated 2026-11-21 and 22 are from before the audits of 27 and 29 November (pull requests #104 and #106), and their commits are not in `main`. Those audits changed things that the numbers depend on, so every experiment that runs on Ray was run again on 2026-11-30 and its section is added at the end, with the notes of that day. The older sections are kept as they were (test plan 8.3).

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

### EXP-4 on Ray, 2026-11-30

| Nodes | Runs | Kills of the leader | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|
| 3 | 6 | 30 | 0 | 1339 / 1812 / 1870 / 1870 | 2500 ms | yes |

Question: How long is there no leader? Commit `32e1944963`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.2, 2.3, 2.8.

### EXP-1 on Ray, 2026-11-30

| Nodes | Load | Runs | Changes seen | Never visible | Per node p50 / p95 / p99 / max (ms) | Visible on every node p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|---|
| 3 | idle | 5 | 855 | 0 | 45 / 108 / 110 / 111 | 67 / 109 / 111 / 111 | 500 ms | yes |
| 3 | burst | 5 | 300 | 0 | 7 / 26 / 114 / 115 | 12 / 50 / 114 / 115 | 2000 ms | yes |
| 5 | idle | 5 | 1425 | 0 | 48 / 107 / 110 / 115 | 67 / 108 / 110 / 115 | 500 ms | yes |
| 5 | burst | 5 | 500 | 0 | 7 / 35 / 99 / 102 | 19 / 62 / 102 / 102 | 2000 ms | yes |

Question: How long from Accepted to visible? Commit `32e1944963`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.9, 2.8, 2.9. Each run lasts 30 s.

### EXP-2 on Ray, 2026-11-30

| Scenario | Runs | Answers by class (every node) | Authoritative or stale until W after the fault | Authoritative or stale on the majority side | Missing on the majority side | SERVFAIL before expiry | Pass |
|---|---|---|---|---|---|---|---|
| sc-02-leader-crash | 5 | authoritative 7899, stale 1169 | 100.00% | 100.00% | 1 | 0 | yes |
| sc-05a-minority-with-old-leader | 5 | authoritative 38076, servfail 3786, stale 6313 | 100.00% | 100.00% | 5 | 0 | yes |
| sc-05b-minority-without-leader | 5 | authoritative 39400, servfail 3789, stale 4970 | 100.00% | 100.00% | 4 | 0 | yes |
| sc-05c-three-nodes-two-and-one | 5 | authoritative 24449, servfail 1882, stale 2487 | 100.00% | 100.00% | 4 | 0 | yes |

Question: How available are answers during failures? Commit `32e1944963`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.9, 2.5, 2.7.

### EXP-5 on Ray, 2026-11-30

| Scenario | Runs | Stale answers | Age of the data p50 / p95 / p99 / max (ms) | Limit | Pass |
|---|---|---|---|---|---|
| sc-05a-minority-with-old-leader | 5 | 1298 | 440 / 3380 / 3678 / 3927 | 5500 ms | yes |
| sc-05b-minority-without-leader | 5 | 993 | 2734 / 4981 / 5182 / 5232 | 5500 ms | yes |
| sc-05c-three-nodes-two-and-one | 5 | 496 | 2687 / 4935 / 5135 / 5178 | 5500 ms | yes |

Question: How old can a stale answer be? Commit `32e1944963`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.5, 2.0, 2.4.

### EXP-3 on Ray, 2026-11-30

| Entries | Away | Reads | Runs | Never fresh | Restart to Fresh p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|
| 100 | 2 s | the whole log | 3 | 0 | 518 / 617 / 617 / 617 | 4000 ms | yes |
| 100 | 2 s | a snapshot and the log after it | 3 | 0 | 620 / 622 / 622 / 622 | 4000 ms | yes |
| 100 | 10 s | the whole log | 3 | 0 | 533 / 634 / 634 / 634 | 4000 ms | yes |
| 100 | 10 s | a snapshot and the log after it | 3 | 0 | 531 / 544 / 544 / 544 | 4000 ms | yes |
| 1000 | 2 s | the whole log | 3 | 0 | 630 / 732 / 732 / 732 | 4000 ms | yes |
| 1000 | 2 s | a snapshot and the log after it | 3 | 0 | 526 / 529 / 529 / 529 | 4000 ms | yes |
| 1000 | 10 s | the whole log | 3 | 0 | 742 / 825 / 825 / 825 | 4000 ms | yes |
| 1000 | 10 s | a snapshot and the log after it | 3 | 0 | 543 / 645 / 645 / 645 | 4000 ms | yes |

Question: How long does recovery take? Commit `32e1944963`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.8, 2.2, 2.3.

### EXP-6 on Ray, 2026-11-30

| In flight | Writes | Runs | Accepted in each run | Refused by the limit of the leader | Writes per second (median / best of the runs) | Latency of a write, p50 of the runs (median / max, ms) | Latency p99 of the runs (median / max, ms) |
|---|---|---|---|---|---|---|---|
| 1 | 1000 | 3 | 1000, 1000, 1000 | 0, 0, 0 | 211 / 231 | 4.1 / 4.3 | 8.3 / 9.3 |
| 4 | 1000 | 3 | 726, 680, 605 | 274, 320, 395 | 326 / 351 | 10.1 / 11.0 | 21.2 / 25.9 |
| 16 | 1000 | 3 | 110, 93, 70 | 890, 907, 930 | 100 / 100 | 19.4 / 24.7 | 34.2 / 39.7 |

Question: What does administration cost? Commit `32e1944963`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.9, 2.2, 2.4. Limit of the leader: 100 writes a second.

### EXP-6 on Ray, 2026-11-30

| In flight | Writes | Runs | Accepted in each run | Refused by the limit of the leader | Writes per second (median / best of the runs) | Latency of a write, p50 of the runs (median / max, ms) | Latency p99 of the runs (median / max, ms) |
|---|---|---|---|---|---|---|---|
| 1 | 1000 | 3 | 1000, 1000, 1000 | 0, 0, 0 | 180 / 198 | 4.9 / 5.7 | 9.2 / 13.8 |
| 4 | 1000 | 3 | 1000, 1000, 1000 | 0, 0, 0 | 294 / 308 | 12.2 / 13.4 | 28.4 / 32.0 |
| 16 | 1000 | 3 | 1000, 1000, 1000 | 0, 0, 0 | 357 / 377 | 43.5 / 50.5 | 72.0 / 80.1 |

Question: What does administration cost? Commit `32e1944963`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 4.5, 2.7, 2.6. Limit of the leader: none.

### EXP-7 on Ray, 2026-11-30

| Rate asked | Achieved | Answered | REFUSED | SERVFAIL | Malformed | p50 (ms) | p99 (ms) | Max (ms) |
|---|---|---|---|---|---|---|---|---|
| 500 /s | 500 /s | 100.0% | 0 | 0 | 0 | 0.50 | 0.82 | 1.18 |
| 1000 /s | 1000 /s | 100.0% | 0 | 0 | 0 | 0.41 | 0.75 | 2.41 |
| 2000 /s | 2000 /s | 100.0% | 0 | 0 | 0 | 0.27 | 0.73 | 18.08 |
| 4000 /s | 4000 /s | 100.0% | 0 | 0 | 0 | 0.21 | 0.54 | 1.48 |
| 8000 /s | 7999 /s | 100.0% | 0 | 0 | 0 | 0.21 | 0.59 | 3.22 |
| 16000 /s | 15999 /s | 100.0% | 0 | 0 | 0 | 0.31 | 4.36 | 10.81 |

Question: What does one node serve? Commit `32e1944963`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.5, 2.0, 2.2.


### EXP-4 on the simulator, 2026-11-30

| Nodes | Runs | Kills of the leader | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|
| 3 | 200 | 1000 | 0 | 1400 / 1900 / 3000 / 4300 | 2500 ms | NO |
| 5 | 200 | 1000 | 0 | 1300 / 1700 / 2500 / 3100 | 2500 ms | yes |

Question: How long is there no leader? Commit `32e1944963`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.4, 1.3, 1.0.

### EXP-1 on the simulator, 2026-11-30

| Nodes | Load | Runs | Changes seen | Never visible | Per node p50 / p95 / p99 / max (ms) | Visible on every node p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|---|
| 3 | idle | 20 | 14220 | 0 | 40 / 124 / 137 / 155 | 67 / 131 / 144 / 155 | 500 ms | yes |
| 3 | burst | 20 | 1200 | 0 | 16 / 42 / 77 / 86 | 30 / 72 / 86 / 86 | 2000 ms | yes |
| 5 | idle | 20 | 23700 | 0 | 54 / 123 / 139 / 158 | 74 / 135 / 146 / 158 | 500 ms | yes |
| 5 | burst | 20 | 2000 | 0 | 23 / 59 / 75 / 85 | 32 / 75 / 85 / 85 | 2000 ms | yes |

Question: How long from Accepted to visible? Commit `32e1944963`, Python 3.10.12, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 1.3, 1.4, 1.2. Each run lasts 120 s.

## Notes on the runs of 2026-11-30

These runs are of `main` at `32e1944` (the commit that each section names) with the changes of three pull requests of that day applied: a read that the node cannot answer is 503 and not 404, the leader limits writes to 100 a second, and the demonstration explains the crash. The first changes the code that answers `GET /v1/ops` and the second the code that the writes of EXP-6 go through; the third does not touch what is measured. EXP-1 ran 30 s per run and not 60, and EXP-6 ran with the limit and without it.

- **Conditions of the machine.** A laptop with 15 GB of memory, of which about 1.5 GB were free during the runs, and a disk that was 95% full (Ray warns of it in its log). The first run of every scenario at level 3 (`P18_LEVEL3=all`) passed all of them except SC-07a and SC-07b, and in both the observer reports `OutOfMemoryError: ... killed due to the node running low on memory`: Ray killed workers, and the checks that failed are the ones about a node that was supposed to be there. The two were run again alone, with SC-05a and SC-15, and passed. A second run of the whole set lost SC-13a (`GetTimeoutError` of the calls to the nodes, `n0 did not stop`, no out-of-memory this time) and it passed when run alone. A third run of the whole set passed all 33 scenarios in one go (724 s). All three runs had between 1.5 and 2.2 GB of memory available, and the code of the second and the third is the same: the margin of this machine is small, and a run can lose a scenario to the load, which is why the failures are not in the same scenario. The numbers below were taken on the same machine, and its load average is in each section.
- **EXP-4.** 30 kills of the leader on 3 nodes: p99 1.87 s and worst case 1.87 s, under the 2.5 s of the plan. On 2026-11-22 it was 1.76 s: the leader still takes about 1.3 s to be replaced, and the new rule (the old leader keeps the role until Q) does not slow the election of the others.
- **EXP-1.** All four rows pass. On 3 nodes idle no change was left unseen (on 2026-11-21 six were, a problem of the measure explained above, and not of the node).
- **EXP-2 and EXP-5.** Every scenario passes. The oldest Stale answer is 5.23 s old (W is 5 s, the limit is W plus 500 ms), as on 2026-11-21 (5.21 s): separating S (when the leader stops counting as current) from Q (when it gives up the role) did not change how old a Stale answer can be.
- **EXP-3.** Restart to Fresh is 0.5 to 0.8 s for logs of 100 and 1000 entries, with the whole log or with a snapshot, after 2 or 10 s away: the same as on 2026-11-22. A node that restarts with its files is not *joining*, so the new rule should not apply to it, and the numbers agree.
- **EXP-6.** What the limit does is visible in the two tables. With no limit, one writer gets 180 writes per second, four get 294 and sixteen get 357, and all 1000 writes of every run were accepted (on 2026-11-21 it was 66, 130 and 122). With the default limit of 100 a second (and a burst of 1000), one writer is under it and gets 211; four in flight use up the burst that the same group has left after the first row and the leader refuses 274 to 395 of 1000 with 429; sixteen are held at 100 writes per second, 70 to 110 accepted of 1000. The refusals are the 429 `rate_limited` that the contract promises (a write that was refused was not applied), and no write failed for another reason. PR #106 measured 587 writes per second with 16 clients on its own harness; this one reaches 357, and the difference was not looked into. What the limit is for is in the behavioral contract, 4.3 and 7.1.
- **EXP-7.** One node answers 16 000 queries per second with all of them answered and no REFUSED or malformed answer; p99 is 4.4 ms at that rate, against 0.7 ms on 2026-11-22. The difference was not looked into: the machine was short of memory (first note), and nothing in the path of a query changed since.
- **EXP-4 on the simulator** does not meet the threshold on 3 nodes, as on 2026-11-21 and 22: p99 3.0 s with the limit at 2.5 s, over 1000 kills, and a worst case of 4.3 s (4.0 s on 2026-11-21). On 5 nodes p99 is 2.5 s and it passes. It is the tail of split votes that the notes of 2026-11-21 explain and the decision of 2026-11-22 accepts. The numbers are the same as then.
- **EXP-1 on the simulator.** All four rows pass, with 20 runs of 120 s each and no change left unseen.
- **Not run again.** The 5 of 5 runs of every scenario of the acceptance of 2026-11-22: each scenario ran once at level 3 in the third run of the set, and the first two runs are described above.

## The scenarios on the Go node, 2026-12-23

Every scenario file at level 3, on five or three processes of the Go node (`native/bin/p18-node`), judged by the same harness and the same
checks as the Python node:

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    PYTHONPATH=src python3 -m p18.adapters.scenario_cli --level 3 --node-command native/bin/p18-node docs/testing/scenarios/*.json

**Conditions.** `main` at `13f22e1` with the changes of two pull requests applied: #144 (the flood scenarios, SC-12a and SC-12b) and the
one that adds this section (SC-16, the Go node by default, and the fix of the Go loop below). macOS 26.6 on arm64, 10 cores, 24 GB of
memory; Go 1.27.5; Python 3.12.16 for the harness. Load average 2.8 at the start. One run of each file; the whole set took 10 minutes.

| Result | Scenarios |
|--------|-----------|
| Passed (34 of 34) | SC-00, SC-01, SC-02, SC-03, SC-03b, SC-04, SC-05a, SC-05b, SC-05c, SC-06, SC-07a, SC-07b, SC-07e, SC-07f, SC-07g, SC-07h, SC-08a, SC-08b, SC-09a to SC-09e, SC-10, SC-11a, SC-11b, SC-12a, SC-12b, SC-13a, SC-13b, SC-14a, SC-14b, SC-15, SC-16 |
| Not at level 3 | SC-07c and SC-07d: points of a write that exist only in the simulator |

**What the runs found on the way.**

- **A bug of the Go runtime, found by SC-13b.** The first full run on the Go node, before the fix, passed every file but SC-13b (a slow disk
  on a follower), which failed INV-6 in 3 of 5 runs: the follower answered Fresh with an entry missing more than 500 ms after its commit.
  The Python node passed it 5 of 5. The Go loop woke on a `select`, which picks at random among the ready channels, so a tick could be
  handled before frames that were already waiting. The tick moves the clock of the core to now, and a heartbeat that waited behind it was
  then taken as just arrived: its lease ran from now while the commit it announced was old. The loop now takes the waiting frames first,
  as `runtime.py` does; a test pins that order, and SC-13b passed 10 of 10 after the fix.
- **SC-08b on the first runs on Go** failed because the Go runtime did not give the counters of the core in its stats, where the harness
  reads `snapshot_installed`. Fixed in #143.
- **SC-12a and SC-12b** failed the same way on the Go node and on the Python node, for reasons in the scenarios: the node answered the
  whole DNS flood and had nothing to refuse, and the unsigned admin flood blocked the address of the probes. Changed in #144.
- **SC-16 is new.** The leader and the node the administrator uses are killed together; the administrator's write, sent 50 ms later
  through the failover client, tried its own node (down), the others (naming the dead leader) and the dead leader, and was accepted once by
  the new leader, about 1.8 s after it was sent.

## The campaign on the Go node, 2026-12-30

The fault and workload campaign of Phase 3 (`docs/testing/campaign.md` gives each experiment its record): every scenario file three
times at level 3, then EXP-1 to EXP-7, on processes of the Go node (`native/bin/p18-node`), judged by the same harness as before.

    cd native && go build -o bin/p18-node ./cmd/p18-node && cd ..
    export PYTHONPATH=src P18_NODE_COMMAND=native/bin/p18-node
    python3 -m p18.adapters.scenario_cli --level 3 --repeat 3 --node-command native/bin/p18-node docs/testing/scenarios/*.json
    python3 -m p18.adapters.experiments exp4 --level 3 --runs 10 --nodes 3,5          # and exp1, exp2, exp5, exp3, exp6, exp7 as below

**Conditions.** The node of `main` at `026185c` (the runs were made from `237385e`, which changes only the console in `ui/`). macOS 26.6
on arm64, 10 cores, 24 GB of memory; Go 1.27.5; Python 3.12.16 for the harness and the clients. One machine, so one failure domain.
The load average of each section is in it.

**The scenarios.** 34 files at level 3, 3 runs each: 101 of 102 runs passed. The run that failed is explained in the notes; with the window
of its check widened, SC-05a passed 10 of 10 at level 3 and 20 of 20 on the simulator.

| Result | Scenarios |
|--------|-----------|
| 3 of 3 | SC-00, SC-01, SC-02, SC-03, SC-03b, SC-04, SC-05b, SC-05c, SC-06, SC-07a, SC-07b, SC-07e, SC-07f, SC-07g, SC-07h, SC-08a, SC-08b, SC-09a to SC-09e, SC-10, SC-11a, SC-11b, SC-12a, SC-12b, SC-13a, SC-13b, SC-14a, SC-14b, SC-15, SC-16 |
| 2 of 3, then 10 of 10 | SC-05a (a check that sampled nothing: see the notes) |
| Not at level 3 | SC-07c and SC-07d: points of a write that exist only in the simulator |

### EXP-4 on the processes of the service, 2026-12-30

| Nodes | Runs | Kills of the leader | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|
| 3 | 10 | 50 | 0 | 1324 / 1905 / 1936 / 1936 | 2500 ms | yes |
| 5 | 10 | 50 | 0 | 1255 / 1516 / 1612 / 1612 | 2500 ms | yes |

Question: How long is there no leader? Commit `237385e5b8`, Python 3.12.16, macOS-26.6-arm64-arm-64bit, load average 2.0, 1.6, 1.8.

### EXP-1 on the processes of the service, 2026-12-30

| Nodes | Load | Runs | Changes seen | Never visible | Per node p50 / p95 / p99 / max (ms) | Visible on every node p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|---|
| 3 | idle | 3 | 513 | 0 | 27 / 103 / 106 / 122 | 61 / 104 / 113 / 122 | 500 ms | yes |
| 3 | burst | 3 | 180 | 0 | 0 / 35 / 71 / 74 | 7 / 44 / 74 / 74 | 2000 ms | yes |
| 5 | idle | 3 | 855 | 0 | 41 / 102 / 117 / 120 | 59 / 105 / 118 / 120 | 500 ms | yes |
| 5 | burst | 3 | 300 | 0 | 13 / 40 / 46 / 60 | 24 / 44 / 60 / 60 | 2000 ms | yes |

Question: How long from Accepted to visible? Commit `237385e5b8`, Python 3.12.16, macOS-26.6-arm64-arm-64bit, load average 2.4, 1.9, 1.8. Each run lasts 30 s.

### EXP-2 on the processes of the service, 2026-12-30

| Scenario | Runs | Answers by class (every node) | Authoritative or stale until W after the fault | Authoritative or stale on the majority side | Missing on the majority side | SERVFAIL before expiry | Pass |
|---|---|---|---|---|---|---|---|
| sc-02-leader-crash | 3 | authoritative 4711, stale 585 | 100.00% | 100.00% | 0 | 0 | yes |
| sc-05a-minority-with-old-leader | 3 | authoritative 22825, servfail 2288, stale 3960 | 100.00% | 100.00% | 3 | 0 | yes |
| sc-05b-minority-without-leader | 3 | authoritative 23696, servfail 2271, stale 2990 | 100.00% | 100.00% | 1 | 0 | yes |
| sc-05c-three-nodes-two-and-one | 3 | authoritative 14745, servfail 1145, stale 1493 | 100.00% | 100.00% | 0 | 0 | yes |

Question: How available are answers during failures? Commit `237385e5b8`, Python 3.12.16, macOS-26.6-arm64-arm-64bit, load average 3.2, 2.6, 2.2.

### EXP-5 on the processes of the service, 2026-12-30

| Scenario | Runs | Stale answers | Age of the data p50 / p95 / p99 / max (ms) | Limit | Pass |
|---|---|---|---|---|---|
| sc-05a-minority-with-old-leader | 3 | 772 | 462 / 3362 / 3615 / 3717 | 5500 ms | yes |
| sc-05b-minority-without-leader | 3 | 597 | 2655 / 4863 / 5063 / 5160 | 5500 ms | yes |
| sc-05c-three-nodes-two-and-one | 3 | 298 | 2668 / 4916 / 5139 / 5239 | 5500 ms | yes |

Question: How old can a stale answer be? Commit `237385e5b8`, Python 3.12.16, macOS-26.6-arm64-arm-64bit, load average 3.0, 2.5, 2.2.

### EXP-3 on the processes of the service, 2026-12-30

| Entries | Away | Reads | Runs | Never fresh | Restart to Fresh p50 / p95 / p99 / max (ms) | Limit p99 | Pass |
|---|---|---|---|---|---|---|---|
| 100 | 2 s | the whole log | 3 | 0 | 386 / 386 / 386 / 386 | 4000 ms | yes |
| 100 | 2 s | a snapshot and the log after it | 3 | 0 | 374 / 376 / 376 / 376 | 4000 ms | yes |
| 100 | 10 s | the whole log | 3 | 0 | 286 / 374 / 374 / 374 | 4000 ms | yes |
| 100 | 10 s | a snapshot and the log after it | 3 | 0 | 242 / 264 / 264 / 264 | 4000 ms | yes |
| 1000 | 2 s | the whole log | 3 | 0 | 319 / 380 / 380 / 380 | 4000 ms | yes |
| 1000 | 2 s | a snapshot and the log after it | 3 | 0 | 301 / 320 / 320 / 320 | 4000 ms | yes |
| 1000 | 10 s | the whole log | 3 | 0 | 238 / 241 / 241 / 241 | 4000 ms | yes |
| 1000 | 10 s | a snapshot and the log after it | 3 | 0 | 290 / 325 / 325 / 325 | 4000 ms | yes |
| 10000 | 2 s | the whole log | 3 | 0 | 382 / 400 / 400 / 400 | reported | yes |
| 10000 | 2 s | a snapshot and the log after it | 3 | 0 | 302 / 348 / 348 / 348 | reported | yes |
| 10000 | 10 s | the whole log | 3 | 0 | 330 / 471 / 471 / 471 | reported | yes |
| 10000 | 10 s | a snapshot and the log after it | 3 | 0 | 294 / 313 / 313 / 313 | reported | yes |

Question: How long does recovery take? Commit `237385e5b8`, Python 3.12.16, macOS-26.6-arm64-arm-64bit, load average 2.6, 2.4, 2.2.

### EXP-6 on the processes of the service, 2026-12-30

| In flight | Writes | Runs | Accepted in each run | Refused by the limit of the leader | Writes per second (median / best of the runs) | Latency of a write, p50 of the runs (median / max, ms) | Latency p99 of the runs (median / max, ms) |
|---|---|---|---|---|---|---|---|
| 1 | 1000 | 1 | 1000 | 0 | 63 / 63 | 15.9 / 15.9 | 30.9 / 30.9 |
| 4 | 1000 | 1 | 1000 | 0 | 88 / 88 | 45.2 / 45.2 | 66.1 / 66.1 |
| 16 | 1000 | 1 | 1000 | 0 | 126 / 126 | 126.1 / 126.1 | 172.0 / 172.0 |

Question: What does administration cost? Commit `237385e5b8`, Python 3.12.16, macOS-26.6-arm64-arm-64bit, load average 2.1, 2.3, 2.2. Limit of the leader: 100 writes a second.

### EXP-7 on the processes of the service, 2026-12-30

| Rate asked | Achieved | Answered | REFUSED | SERVFAIL | Malformed | p50 (ms) | p99 (ms) | Max (ms) |
|---|---|---|---|---|---|---|---|---|
| 500 /s | 500 /s | 100.0% | 0 | 0 | 0 | 0.13 | 0.17 | 0.41 |
| 1000 /s | 1000 /s | 100.0% | 0 | 0 | 0 | 0.13 | 0.15 | 0.43 |
| 2000 /s | 2000 /s | 100.0% | 0 | 0 | 0 | 0.13 | 0.23 | 0.60 |
| 4000 /s | 4000 /s | 100.0% | 0 | 0 | 0 | 0.20 | 0.25 | 0.73 |
| 8000 /s | 7997 /s | 100.0% | 0 | 0 | 0 | 0.27 | 0.52 | 5.34 |
| 16000 /s | 15998 /s | 100.0% | 0 | 0 | 0 | 0.16 | 0.32 | 1.09 |

Question: What does one node serve? Commit `237385e5b8`, Python 3.12.16, macOS-26.6-arm64-arm-64bit, load average 1.3, 2.1, 2.1.

## Notes on the runs of 2026-12-30

- **SC-05a, run 3 of 3.** Every invariant and every other check passed; the check `regime not fresh` on the old leader between 3400 and
  3900 ms found no sample. At level 3 a window in which something must hold shrinks by 200 ms at both ends (the scenario README), so this
  one was 3600 to 3700 ms, 100 ms, while the observer samples the status about every 103 ms: the samples fell at 3599 and 3702 ms. Both
  said what the check asks: the old leader was Stale from 3288 ms and a follower from 3804 ms. The window now ends at 4400 ms (the old
  leader stays not Fresh until the heal at 12 000 ms), which leaves 600 ms after the shrink; the start, the bound that matters (not Fresh
  within 400 ms of the partition), is unchanged. No other scenario has a window that a shrink can leave shorter than one sample.
- **EXP-6 is slower than on Ray, and the disk is why.** One writer gets 63 writes a second on the Go node here and got 211 on the Python
  node on Ray (2026-11-30). On macOS Go's `File.Sync` is `fcntl(F_FULLFSYNC)`, which empties the cache of the drive; Python's `os.fsync`
  and a plain `fsync` do not. Measured on this machine with 200 appends of one line: `File.Sync` 3.96 ms each, plain `fsync` 0.05 ms,
  Python's `os.fsync` 0.03 ms. An accepted write waits for the log of the leader, the log of a follower and the audit record, so about
  16 ms at p50. The Ray numbers were taken on Linux, where `fsync` is the call that both languages make. So the Go node on macOS pays
  for a stronger durability than the Python node did there; the numbers measure the disk call, not the language. With 1000 writes and the
  burst of 1000 of the limit, no write was refused.
- **EXP-7.** One node answers 16 000 queries a second, all of them, p99 0.32 ms at that rate (the Python node on Ray: 4.36 ms, on another
  machine).
- **EXP-3.** Restart to Fresh is 0.24 to 0.47 s, for logs of 100, 1000 and 10 000 entries, with or without a snapshot (the Python node on
  Ray: 0.52 to 0.83 s for up to 1000 entries).
- **EXP-4.** 100 kills of the leader, 50 on 3 nodes and 50 on 5: the worst time without a Fresh leader is 1.94 s, under the 2.5 s of the
  plan. Most of it is the election timeout (DS-02); the process itself is not part of it, since the others elect a leader while the old
  one is dead.
- **EXP-1, EXP-2 and EXP-5** pass every row, with the same shape as on Ray: a change is visible on every node within 122 ms at most, the
  majority side always answers, and the oldest Stale answer is 5.24 s old (W is 5 s, the limit W plus 500 ms).
