# The node process: the interface the harness and the deploy drive

| Field | Value |
|-------|-------|
| Status | **Accepted** with work package G0 of the [Phase 2 plan](../phase2-plan.md) |
| Components | A7 node process, A10 group configuration, A12 control channel ([component map](component-map.md) section 2.7) |
| Built by | `src/p18/adapters/server.py` (Python) and `native/cmd/p18-node` (Go) |
| Driven by | `adapters/livecluster.py` (the scenarios at level 3), `adapters/deploy.py` (Docker) |

A node is one operating-system process. Anything that starts it (the harness of the scenarios, the deploy script, an operator) knows it only through what this page lists: its command line, one line on standard output, its exit status, its signals, its files and its ports. The Python node and the Go node keep the same interface, so the same harness and the same scenarios judge both:

    PYTHONPATH=src python3 -m p18.adapters.scenario_cli --level 3 --node-command native/bin/p18-node docs/testing/scenarios/sc-02-leader-crash.json

`--node-command`, or the environment variable `P18_NODE_COMMAND`, replaces `python -m p18.adapters.server`; the flags after it are the same.

## 1. Command line

| Flag | Value | Default | Rule |
|------|-------|---------|------|
| `--id` | the ID of this node, for example `n1` | required | |
| `--cluster` | the name of the group | `p18` | A frame of another group is dropped |
| `--peer` | `ID=HOST:PORT` of another member's peer port | none | Repeated, once per other member. Not this node's ID, never twice the same ID |
| `--bootstrap` | | off | This node is a founder of a new group. Given on the first start of a new group only. Without it, a node that starts with no files joins and does not vote until a leader has brought it up to date (DS-03 6.5) |
| `--data` | the data directory | required | The node keeps its files under `<data>/store` and its events in `<data>/events.jsonl` |
| `--cluster-key-file` | the key of the group in hexadecimal, 32 to 64 bytes | required | The file must not be readable by others (mode 0600). The MAC of every frame between nodes |
| `--no-cluster-key` | | off | Tests only: frames without MAC. Without it, `--cluster-key-file` is required |
| `--admin-keys` | `admin-keys.json` | none | The administrative endpoint then takes signed requests only. Without it, the endpoint listens on the loopback address only |
| `--peer-listen` | `HOST:PORT` | `0.0.0.0:7000` | TCP |
| `--dns` | `HOST:PORT` | `0.0.0.0:5353` | UDP and TCP on the same port |
| `--admin` | `HOST:PORT` | `0.0.0.0:8800` | HTTP/1.0 |
| `--raft` | `NAME=MS` | | Repeated. A field of `raft.Config`: `heartbeat_ms`, `election_min_ms`, `election_max_ms`, `lease_ms`, `stepdown_ms`, `stale_window_ms`, `max_batch`, `snapshot_chunk`, `quorum_timeout_ms`. The node refuses timers that break the rules S+L<E_min and Q<E_min |
| `--node-option` | `NAME=N` | | Repeated. `admin_timeout_ms`, `view_refresh_ms`, `max_entry_bytes`, `snapshot_every`, `log_keep`, `hint_every_ms`, `max_write_rate` (0 is no limit), `write_burst` |
| `--file-option` | `segment_size=N` | | The size of a log segment in bytes |
| `--faults` | | off | Tests only: the node takes fault commands. Needs `--control` |
| `--fault-seed` | integer | 0 | Fixes which frames the loss and delay faults pick |
| `--control` | `HOST:PORT` | none | Tests only: the control channel (section 5). Needs `--faults` and `--control-token-file` |
| `--control-token-file` | a file with 16 to 128 visible characters, mode 0600 | none | Every control request carries this token |
| `--events` | a file | `<data>/events.jsonl` | Where the events go |
| `--quiet` | | off | Do not copy the events to standard output |

A name the node does not know, a value it cannot read, or a combination that breaks a rule above is refused with exit status 2 and one line `error: <reason>` on standard error. The Go node checks the command line in `native/internal/config`, with the same refusals as `server.py` (`config_test.go`).

## 2. Start, ready, stop

1. The node reads its keys, recovers from `<data>/store` and opens its listeners: peers, DNS (UDP and TCP), administration and, for tests, control.
2. When everything listens it writes **one line** on standard output, a JSON object with sorted keys:

       {"admin": ["127.0.0.1", 8801], "control": 9001, "dns": ["127.0.0.1", 5301], "event": "ready", "node": "n0", "peers": 7001}

   `control` is present only when the channel is open. The harness waits for the text `"event": "ready"` in the output of the process, so the key and its value must be written exactly so: a colon and one space.
3. The node runs until SIGTERM or SIGINT, or until a `stop` on the control channel, and then closes its listeners and exits.

## 3. Exit statuses

| Status | When |
|--------|------|
| 0 | Stopped by SIGTERM, SIGINT or `stop`, after running normally |
| 1 | Its files cannot be trusted at start (`error: this node does not start, its files cannot be trusted: <reason>`), or it stopped itself while running because a write to its disk failed. In the second case the process stays up until it is told to stop: its status says `stopped` and why, it answers DNS until its data are no longer current, then SERVFAIL |
| 2 | A bad argument, an unreadable key, or a port that cannot be opened |

A SIGKILL is a crash. The next process on the same `--data` recovers from the files; it is never given `--bootstrap` again.

## 4. Files and events

The node writes under `--data` only. The layout of `<data>/store` (hard state, log segments, snapshots, hint) is DS-03 section 6. The Go node must write the same bytes as the Python node, so that a node can be restarted on files written by the other.

Events are JSON objects, one per line, with at least `event` and `node`. They go to `--events` and, without `--quiet`, to standard output, which may be a pipe (`docker logs`). Their names and fields are those of the Python node; the scenario judge reads them.

## 5. Control channel (tests only)

Only with `--faults --control HOST:PORT --control-token-file F`. One JSON request per line over TCP and one JSON answer per line; a request is at most 64 KiB.

    {"token": "...", "cmd": "status", "wait": 0.4}                 -> {"ok": true, "data": {...}}   (data is null if the node did not answer in time)
    {"token": "...", "cmd": "fault", "command": {"do": "pause"}}   -> {"ok": true, "data": {"ok": true, ...}}
    {"token": "...", "cmd": "observe", "wire": "<hex of a query>"} -> {"ok": true, "data": {"reply": "<hex>", "regime": "fresh", "divergent": false}}
    {"token": "...", "cmd": "stats"}                               -> {"ok": true, "data": {...}}
    {"token": "...", "cmd": "stop"}                                -> {"ok": true, "data": {}}, then the process ends as on SIGTERM

A wrong token (compared in constant time), a request that is not JSON or is too long, or an unknown command is `{"ok": false, "error": "..."}`.

- `status` is the status view of the node, the same document as `GET /v1/status`. The harness reads `role`, `regime`, `term`, `commit_index`, `last_applied`, `last_index`, `leader`, `stopped` and the state of each zone.
- `fault` takes the commands of `adapters/faults.py` (network, clock, disk, pause, crash points). The Go node must accept the same commands with the same answers.
- `stats` holds the counters of the queues, the transport, the DNS front end and the disk.

## 6. What makes a Go node acceptable

The Go node keeps this interface when, with `--node-command native/bin/p18-node`:

1. `P18_NODE_COMMAND=native/bin/p18-node PYTHONPATH=src python3 -m unittest tests.test_livecluster` passes (the suite of the launcher, the first to point at the Go node);
2. the scenarios at level 3 pass, five runs each;
3. the Docker deploy starts a group of Go containers that `deploy status` and `deploy demo` accept.
