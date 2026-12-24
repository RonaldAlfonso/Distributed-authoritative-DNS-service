# Running the service

| Field | Value |
|-------|-------|
| Status | **Draft** for team review |
| Audience | Whoever starts, watches and administers a group of nodes |
| Needs | Docker (the `docker` command and a running daemon) and Python 3.10 or newer on the machine that starts the group |
| Related | [architecture](architecture/architecture.md) section 2.5 (how a node runs), [DS-03](design/data-persistence-security.md) 7 and 8 (the administrative interface), [test plan](testing/test-plan.md) |

The service is a group of 3, 5, 7 or 9 nodes. Each node is one operating-system process in one container: by default the Go node of `native/` (`p18-node`), the service handed in on 2027-01-01; with `--python`, the Python node of `src/` that it was translated from. The nodes talk to each other over TCP, each keeps its files in a directory, and each answers DNS over UDP and TCP and takes administrative requests over HTTP.

**Two rules hold for everything in this document.**

1. **Docker, without Compose.** Every container is started with one plain `docker run`, on one user-defined network made with `docker network create`. There is no Compose file and no orchestrator. `python -m p18.adapters.deploy` only builds those `docker` command lines (they are in `docker ps` and `docker inspect`). **Docker is used to run the processes and to give them a network, and for nothing else:** a node is told the fixed address of each peer (`--ip` on the network of the group, which is made with a range of our own: the one `--subnet` asks for, or the first free /24 of 172.16.0.0/12 that Docker accepts, since Docker takes `--ip` only on a network with a user-configured subnet), so no name is resolved by Docker's name service; there is no restart policy, so a node that dies stays dead until the operator, or a test, starts it; and the image has no health check. Who is a member, who is the leader, when a node is suspected and what happens then are decided by our code.
2. **No third-party code.** The Go node uses the Go standard library and this repository, and nothing else: `native/go.mod` has no `require`, and the CI checks it. The launcher and the administrator's client use the Python standard library only, and so does the Python node (its image is the `python:3.10-slim` runtime plus `src/`; nothing is installed with `pip`; `tests/test_deploy.py`, `NoThirdPartyTest`, fails if a module it loads imports anything outside the standard library and `p18`). Ray is not part of the service: it is used only by the test harness at level 3 (`adapters/ray_node.py`, `cluster.py`).

## 1. Start a group

From the root of the repository:

    export PYTHONPATH=src
    python3 -m p18.adapters.deploy up

The group has **5 nodes** unless `--nodes` says 3, 7 or 9. Five is the size for the course's rule of two failures at once: with any two nodes down, three are a majority and the group goes on writing, and every node left answers fresh. With 3 nodes, two failures stop writes and the queries expire after the stale window.

`up` does, in this order: checks that Docker answers; makes `./p18-deploy/keys/` (the key of the group and one administrator) and `./p18-deploy/data/<node>/`; builds the image `p18-node-go:latest` (`p18-node:latest` with `--python`; every time, which is quick when nothing changed, so the image is never older than the source; `--no-build` uses an existing one); creates the network `p18-net` (with the range `--subnet` asks for, or the first free /24 of 172.16.0.0/12 that Docker accepts) and gives each node a fixed address in it; starts `p18-n1`, `p18-n2`, ... at those addresses; writes `./p18-deploy/deployment.json`. If a node cannot start, the ones already started and the network are removed and nothing is left behind.

    python3 -m p18.adapters.deploy status

shows each node. It asks each node for its signed status, so it also proves that the keys work. It exits 0 only when every node is `fresh`.

    node   docker     role      regime    term   leader  applied
    n1     running    leader    fresh     1      n1      1
    n2     running    follower  fresh     1      n1      1
    n3     running    follower  fresh     1      n1      1

The nodes need a few seconds to elect a leader (an election timeout is 1 to 2 seconds).

### The Go node and the Python node

`up` runs the node of `native/` (the service of 2027-01-01; `--go` says it explicitly). The image `p18-node-go:latest` is built from `native/Dockerfile` in two stages: the official Go toolchain, pinned by digest, compiles one static binary from the standard library only, and the image that runs holds that binary and nothing else (about 6 MB). `up --python` runs the Python node instead, from the `Dockerfile` at the root: the containers get the same `docker run`, the same network, ports, keys and flags, and `kill`, `start`, `stop`, `restart` and `logs` work the same. `status` and `demo` ask the administrative endpoint of the Go node as they ask the Python one. `tests/test_deploy.py`, `GoDockerDeploymentTest`, starts five Go containers, runs `demo`, kills two at once (the leader among them) and checks that the other three elect another leader, still answer DNS and take a new write, and that the two come back on their files with that write; CI runs it.

### What `up` made

| Path | What |
|------|------|
| `keys/cluster.key` | The key of the group, 32 random bytes in hexadecimal, mode 0600. Every frame between nodes carries a MAC under it (R4.5), so a host that reaches the peer port and has no key is ignored |
| `keys/admin-keys.json`, `keys/root.json` | The identities of the administrative endpoint (DS-03 8.2 to 8.4) and the credentials of the one made here: `root`, with every right on every zone. Mode 0600 |
| `data/<node>/store/` | What the node keeps: term, vote, log, snapshots, hint |
| `data/<node>/events.jsonl` | The events of the node, one JSON object per line. They also go to standard output, so `docker logs` shows them |
| `deployment.json` | The name, the image, the network and its subnet, and for each node its container, its fixed address and its ports |

The containers run as the user that ran `up` (`--user`), so the files belong to that user and the keys stay 0600. The first `up` of a group starts every node with `--bootstrap`: they are its founders, and may vote with no files. Any later start is not a founder (`start` and `restart` make a new container without the flag, and an `up` after `down` finds the files), so a node that lost its disk joins the group and does not vote until the leader has brought it up to date (DS-03 6.5). A second `up` in the same directory is refused; `down` and `up` again start from the same keys and data.

### Ports

| What | Where | Default |
|------|-------|---------|
| DNS, UDP and TCP | `--listen` address, port `--dns-port` + the index of the node | 127.0.0.1:5301, 5302, 5303 |
| Administration, HTTP | `--listen` address, port `--admin-port` + the index | 127.0.0.1:8801, 8802, 8803 |
| Peers, TCP | Port 7000 of each container, at its fixed address on the network of the group (`deployment.json` has it). It is not published | |

Ports are published on 127.0.0.1 unless `--listen` says otherwise. Publishing the administrative port on another address is allowed because it takes signed requests only, but nothing here encrypts it: put it behind a network you trust.

## 2. Try it

    python3 -m p18.adapters.deploy demo

creates the zone `example.test.` and two records through the leader and then asks every node for `www.example.test.`. The same operation ID again is a safe retry, so `demo` can be run twice. With `dig`:

    dig @127.0.0.1 -p 5302 www.example.test +norecurse

The answer carries `aa`: the node is authoritative for the zone while its data is current (DS-02 section 4).

## 3. Administer

Every request is signed. The tool of the repository signs, and checks that the answer is signed for that very request:

    C="python3 -m p18.adapters.admin_client --node 127.0.0.1:8801 --credentials p18-deploy/keys/root.json"
    $C status
    $C zones
    $C zone example.test.
    $C submit change-1 '{"kind":"put_rrset","zone":"example.test.","name":"mail","type":"A","ttl":60,"rdata":["192.0.2.20"]}'
    $C op change-1

Only the leader takes a write; any other node answers `not_leader` and names the leader. The ID is yours: sending the same ID and the same operation again returns the recorded outcome and changes nothing (R9); the same ID with other content is refused.

More identities, with fewer rights, are made with `python -m p18.adapters.admin_keys add` (DS-03 8.3). Changed keys reach a node when it restarts, one node at a time.

## 4. See what happens

    python3 -m p18.adapters.deploy logs n2            # the last 100 lines
    $C status                                         # role, regime, term, indexes, the state of each zone

`GET /v1/status` says the regime of the node: **fresh** (it proves its data is current), **stale** (it cannot prove it, for less than 30 s: it still answers, with AA), **expired** (SERVFAIL with the extended error 24) or **starting** (recovering). A node whose files cannot be trusted at start does not start: exit status 1 and the reason in `docker logs`. Docker never restarts it: there is no restart policy. A node whose disk fails while it runs stops itself but **the process stays up**: `deploy status` shows `STOPPED` with the reason, it answers DNS from the last data it proved current until the window ends and then SERVFAIL with the extended error 24, and it exits with status 1 when it is stopped (DS-03 6.5).

## 5. Break it

All of these are Docker commands; the group has to survive each of them, which is what the failure scenarios of the [test plan](testing/test-plan.md) check.

| Drill | Command | What to expect |
|-------|---------|----------------|
| A node crashes | `deploy kill n2`, then `deploy start n2` | The others stay fresh (two of three are a majority). `n2` recovers its files, catches up (by log or by snapshot) and is fresh again in seconds |
| The leader crashes | `deploy kill n1` | Another node is elected in 1 to 2.5 s; writes are refused with `no_leader` meanwhile |
| A node stops cleanly | `deploy stop n3` | The process exits 0 and frees its ports |
| A node freezes | `docker pause p18-n1`, `docker unpause p18-n1` | The group goes on; `n1` is stale or expired while it is frozen and never answers from data older than it can prove |
| A node is cut off | `docker network disconnect p18-net p18-n3`, then `docker network connect p18-net p18-n3` | `n3` stops being fresh within about a second, and answers SERVFAIL after 30 s; it is fresh again a few seconds after it is connected. While disconnected its published ports do not answer either |
| The whole group stops | `deploy stop n1`, `n2`, `n3`, then `start` them | Every node comes back from its disk |

## 6. Stop

    python3 -m p18.adapters.deploy down            # remove the containers and the network; keep the keys and the data
    python3 -m p18.adapters.deploy down --purge    # also delete them

## 7. One node by hand, and the limits

`python -m p18.adapters.server --help` lists everything one node takes (`--id`, `--peer ID=HOST:PORT`, `--bootstrap` on the first start of a new group only, `--data`, `--cluster-key-file`, `--admin-keys`, the three listen addresses, and `--raft`, `--node-option`, `--file-option` for the timers and sizes). It is what the container runs, and it works the same outside Docker: `tests/test_server.py` starts three of them as processes on the loopback address.

- **One Docker host.** `deploy` starts the whole group on one machine. A group over several machines needs the peer port of each container published and `--peer` pointing at the host addresses; `server` supports it, `deploy` does not do it.
- **Static membership.** The group is fixed when it is made (ADR 0001); adding a node is not supported.
- **No encryption.** Frames between nodes are authenticated, not encrypted, and the administrative HTTP is signed, not encrypted (DS-03 8 lists what that does and does not protect).

## 8. Failure tests on the same processes

The scenarios of the [test plan](testing/test-plan.md) run on real nodes: each node is `python -m p18.adapters.server`, the program of the container, started by the harness on this machine.

    PYTHONPATH=src python3 -m p18.adapters.scenario_cli --level 3 --repeat 5 docs/testing/scenarios/sc-0*.json

A run starts a group, drives it with the load and the faults of the scenario file (kill, restart, partition, pause, loss, delay, clock drift, a power cut at a named point of a write, a damaged, failing or slow disk, a flood), records what an outside observer could see, and judges it with the same code as the simulator. What the run leaves is described in `docs/testing/scenarios/README.md`.

What goes through the real interfaces: writes are signed requests to the administrative endpoint, DNS is asked on the real port, and the nodes talk over TCP. What does not: a fault is a command on a **control channel** (`adapters/control.py`) that a node opens only when started with `--faults --control HOST:PORT --control-token-file FILE`. That channel is for tests. `deploy up` never starts a node with it, a request needs the token of the file (mode 0600), and a test checks that the command line of a deployed node has none of those flags.

## 9. Check that it works

    PYTHONPATH=src python3 -m unittest tests.test_tcptransport tests.test_server tests.test_deploy     # no Docker needed
    PYTHONPATH=src python3 -m unittest tests.test_control tests.test_livecluster tests.test_scenarios_live   # failure tests on real processes
    P18_DOCKER=1 PYTHONPATH=src python3 -m unittest tests.test_deploy.DockerDeploymentTest              # three real containers

The first line starts real processes on the loopback address: three nodes elect a leader, take a change and answer `dig`; one is killed with SIGKILL and comes back with its data; a node away while the others compact their logs catches up by snapshot over TCP. The second starts three containers, runs the demo, kills and starts a node, and removes everything.
