# BIND experiment: one primary and two secondaries

Reproducible experiment for SA-03. It runs the official BIND 9.18 image with one primary and two secondaries, injects failures and records what each server answers and how long propagation takes. The results and their reading are in [servers.md](../../servers.md).

## What it needs

- Linux with Docker (the user must be able to run `docker`), `dig` and `nsupdate` from the BIND utilities, and Python 3.
- Network access the first time, to pull `internetsystemsconsortium/bind9:9.18` (about 41 MB).
- Two free subnets, `172.30.53.0/24` and `172.30.54.0/24`. Edit the constants at the top of the script if they clash with yours.
- Free ports are not needed: the containers are reached by their addresses on the Docker networks, not by published ports.

## How to run

    python3 bind_experiment.py                  # every scenario, about 6 minutes
    python3 bind_experiment.py --only X1,X2     # some scenarios (X0 always runs)
    python3 bind_experiment.py --default-limits # keep BIND's default refresh and retry minimums
    python3 bind_experiment.py --keep           # leave the containers running afterwards

Run it from a scratch directory. It writes `bind_experiment_results.json` in the current directory and removes its containers, networks and temporary files when it ends.

## Setup

- Two Docker networks. `client` is where `dig` and `nsupdate` reach the servers. `repl` carries NOTIFY and zone transfers. Disconnecting a secondary from `repl` cuts it off from the primary while clients can still query it.
- The zone `example.test` is dynamic on the primary and changed with `nsupdate`, which makes BIND advance the SOA serial by itself.
- The SOA timers are shortened to refresh 30 s, retry 10 s, expire 60 s and minimum 5 s so that scenarios finish quickly. Real zones use far larger values.
- BIND clamps the refresh time of a secondary to at least `min-refresh-time` (default 300 s) and the retry time to at least `min-retry-time` (default 500 s). The script lowers both on the secondaries so the short SOA timers take effect. `--default-limits` shows what happens without that.

## Scenarios

| ID | What it does |
|----|--------------|
| X0 | Starts the nodes and measures the first transfer |
| X1 | A change with NOTIFY on, with the zone idle, then a second change right after |
| X2 | A change with NOTIFY off, so secondaries depend on the refresh timer |
| X3 | Cuts one secondary off for less than EXPIRE, changes the zone, heals |
| X4 | Cuts one secondary off for longer than EXPIRE, restarts it while cut off, heals |
| X5 | `kill -9` of the primary, then restart |
| X6 | The same update twice, then two different updates at once |
| X7 | Restarts a cut-off secondary before EXPIRE and measures when it stops answering |

## Limits

- Single machine: all nodes share one failure domain, and Docker networking is not a wide-area network.
- Timings that depend on a timer phase (X2, X3) vary between runs. Run it more than once before quoting a number.
- The SOA values are artificially short. The behavior is the same, the durations are not.
