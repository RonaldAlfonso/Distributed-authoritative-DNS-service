# Results of the experiments

The numbers of the experiments of the test plan (`docs/testing/test-plan.md` section 8.2) that the scenario runners can carry out: EXP-1, EXP-2, EXP-4 and EXP-5. EXP-3 (recovery time) needs snapshots and log compaction, and EXP-6 and EXP-7 are load tests of the administrative interface and of one node; they are not here yet.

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
