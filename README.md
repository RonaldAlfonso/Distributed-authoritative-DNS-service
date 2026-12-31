# Distributed-authoritative-DNS-service

P18 (Distributed Systems 2026): distributed authoritative DNS service.

- **Where to start reading: [docs/README.md](docs/README.md)**, the index of the documents
- Phase 2, the service without Ray: the Go node in [native/](native) and the [architecture report](docs/report/README.md); the
  [work plan](docs/phase2-plan.md)
- Phase 1 (Ray prototype and its documents): [docs/phase1.md](docs/phase1.md)
- Plan: [docs/project-plan.md](docs/project-plan.md)
- Contribution rules: [CONTRIBUTING.md](CONTRIBUTING.md)

## Run the service

The service is a group of five nodes, each one process of the Go program in [native/](native) (`p18-node`), in its own Docker container,
started with plain `docker run`: no Compose file and no orchestrator. The node uses the Go standard library only; nothing in it comes from Ray
or from a library that hides a distributed operation. The launcher and the administrator's client are Python, standard library only. You need
Docker and Python 3.10 or later; Go is not needed, because the image compiles the node in its first stage.

    export PYTHONPATH=src
    python3 -m p18.adapters.deploy up                # keys, the image of the Go node, five containers
    python3 -m p18.adapters.deploy status            # role, regime and term of each node
    python3 -m p18.adapters.deploy demo              # a zone through the leader, then every node answers
    dig @127.0.0.1 -p 5302 www.example.test +norecurse

Two failures at once (`status` says which node leads; with five nodes any two may fail, the leader among them, and the other three keep a majority):

    python3 -m p18.adapters.deploy kill n1           # docker kill: a crash
    python3 -m p18.adapters.deploy kill n2
    python3 -m p18.adapters.deploy status            # the other three have elected a leader
    dig @127.0.0.1 -p 5303 www.example.test +norecurse
    python3 -m p18.adapters.deploy start n1          # back on its own files, it catches up
    python3 -m p18.adapters.deploy start n2
    python3 -m p18.adapters.deploy down

All of it, with administration, drills and limits, is in [docs/operations.md](docs/operations.md).

**The Python node.** `src/p18` holds the same node in Python: the version of Phase 1 and of the move away from Ray, from which the Go node
was translated, and against which it was checked on recorded inputs (`tests/golden/`). `deploy up --python` runs it. The scenario harness
judges either one: `python3 -m p18.adapters.scenario_cli --level 3 --node-command native/bin/p18-node docs/testing/scenarios/*.json` runs
every scenario on Go processes (build the binary first with `cd native && go build -o bin/p18-node ./cmd/p18-node`).

## Run the Ray prototype (Phase 1)

The first version of the service runs on Ray: each node is a Ray actor in its own process, with its own files, and Ray carries our frames between
the actors. Ray is its one dependency (it was tested with 2.60.0 on Python 3.10 and 3.12).

    pip install ray==2.60.0
    export PYTHONPATH=src
    python3 -m p18.adapters.ray_demo --nodes 3

The command starts the nodes, creates a zone through the leader's signed administrative endpoint, asks every node for the records over UDP, kills
the actor of a follower, writes while it is down, starts it again and shows it catching up. Then it waits, and prints the `dig` and
`admin_client` commands to use the nodes from another terminal; Ctrl-C stops everything. `--exit-after-demo` stops after the demonstration,
`--no-failure` skips the kill, `--dir DIR` keeps the keys and the files. Without Ray it says how to install it. See
`python3 -m p18.adapters.ray_demo --help`.

### Use the nodes from other terminals

**Terminal A: start the nodes and keep them up.** `--no-demo` skips the scripted demonstration, and `--dir` keeps the keys and the files of the nodes
where the next commands can find them.

    export PYTHONPATH=src
    python3 -m p18.adapters.ray_demo --nodes 3 --no-demo --dir /tmp/p18

It prints a line for each node with its DNS port (UDP and TCP) and its administration port (HTTP). The ports change on every run: write the ones it
printed in the commands below (`<dns n0>` is the DNS port of `n0`, `<admin n0>` its administration port). The group is empty: there is no zone yet.
Ctrl-C stops the nodes. Started again with the same `--dir`, the group keeps its zones.

**Terminal B: the administrator.** Every request is signed with the key in `/tmp/p18/keys/root.json`. Only the leader takes a write: a follower answers
`not_leader` and names the leader.

    export PYTHONPATH=src
    python3 -m p18.adapters.admin_client --node 127.0.0.1:<admin n0> --credentials /tmp/p18/keys/root.json status | grep -E '"(node|role|leader)"'

`role` and `leader` say which node takes writes (below it is `n0`; use its administration port if it is another). With the leader's port in `A` (the
commands are for bash), make a zone and two records in it:

    A="python3 -m p18.adapters.admin_client --node 127.0.0.1:<admin n0> --credentials /tmp/p18/keys/root.json"
    $A submit zone-1 '{"kind":"create_zone","zone":"example.test.","ttl":300,"ns":["ns1"],"soa":{"mname":"ns1","rname":"hostmaster","refresh":"1h","retry":"10m","expire":"1d","minimum":120}}'
    $A submit rec-1  '{"kind":"put_rrset","zone":"example.test.","name":"ns1","type":"A","ttl":300,"rdata":["192.0.2.1"]}'
    $A submit rec-2  '{"kind":"put_rrset","zone":"example.test.","name":"www","type":"A","ttl":60,"rdata":["192.0.2.10"]}'

The first argument is the operation ID. Sending the same ID and operation again is a safe retry: it gets the recorded outcome and changes nothing
twice. The operations are `create_zone`, `delete_zone`, `put_rrset` (replaces the whole record set of a name and type), `delete_rrset` and `batch`
(up to 100 `put_rrset` and `delete_rrset` on one zone, all or none); the behavioral contract, section 4.1, has their fields. `$A zones` lists the zones and
`$A zone example.test.` shows one.

**A client that reads.** Any node answers, and all of them give the same answer (`dig` is optional: it comes with the package `dnsutils` or
`bind-utils`).

    dig @127.0.0.1 -p <dns n0> www.example.test. +norecurse
    dig @127.0.0.1 -p <dns n1> www.example.test. +norecurse
    dig @127.0.0.1 -p <dns n2> www.example.test. +norecurse

**Many simulated clients.** `p18.adapters.clients` runs resolvers as threads, each with its own socket. They ask the nodes in turn, over UDP, and
report for each node how many questions were answered, with what RCODE, how many timed out or came back malformed, and the p50, p99 and maximum
time to an answer.

    python3 -m p18.adapters.clients --node <dns n0> --node <dns n1> --node <dns n2> --name www.example.test. --clients 8 --seconds 10

`--qps N` holds all the clients to N questions per second (without it they ask as fast as they are answered), `--name` can be repeated, `--type`
chooses A, AAAA, NS, SOA, MX, TXT or CNAME, and `--json` prints the result as JSON. With `--expect VALUE` the clients also check the data: an answer is
*wrong* unless it holds exactly the records given. That shows whether a write reached every node. Write a new address, give the followers a moment
to apply it, and ask for it:

    $A submit rec-3 '{"kind":"put_rrset","zone":"example.test.","name":"www","type":"A","ttl":60,"rdata":["192.0.2.99"]}'
    sleep 1
    python3 -m p18.adapters.clients --node <dns n0> --node <dns n1> --node <dns n2> --name www.example.test. --expect 192.0.2.99 --seconds 3

The leader has applied a change when it answers *accepted*; a follower applies it a little later, a few tens of milliseconds on one machine. Without the
`sleep`, the first answers of the followers can still hold the old address and the clients count them as wrong: that is the propagation delay.

The exit status is 0 when every question got a well-formed answer and none was wrong, 1 when some question had no answer, a malformed one or a wrong
one, and 2 for arguments that cannot be used.

### One node without Ray

`standalone` serves master files from one node and has no replication or administration. It is for trying the resolver:

    python3 -m p18.adapters.standalone --listen 127.0.0.1:5300 --zone tests/golden/example.test.zone=example.test.
    dig @127.0.0.1 -p 5300 www.example.test. +norecurse
    python3 -m p18.adapters.clients --node 5300 --clients 4 --seconds 5

### A visual console

`ui/` holds a console that walks through the service from a page. It brings up a group of Go nodes in Docker and draws it live: the leader, the
followers, the regime of each node, the messages they send, the lag of each follower, and how long each write took to be applied on every node. Cards in
order build the image, bring up the group, write records, and break things: kill a follower or the leader, take a node off the network, freeze it, stop
it and start it again. Every card shows the real command before it runs it and explains what to watch. The page is in Spanish. It is a tool next to
the service and not a part of it: nothing in `src/` or `native/` knows about it.

    python3 ui/server.py

It needs Docker and Python 3.10 or newer, and prints an address with a token, `http://127.0.0.1:8080/?t=...`: open that one. [ui/README.md](ui/README.md)
has the options, what each card runs, where each thing on the screen comes from, and how the server guards who may use it.

## Development

The service handed in is the Go module in [native/](native). It needs Go 1.27 and uses only the standard library.

    cd native
    go vet ./... && go test -race ./...
    go build -o bin/p18-node ./cmd/p18-node

The Python code needs Python 3.10 or newer, and only Ray's own adapters need anything outside the standard library. From the root:

    PYTHONPATH=src python3 -m unittest discover -s tests -v

| Path | What it holds |
|------|---------------|
| `native/cmd/p18-node` | The node, the program that runs in each container |
| `native/cmd/p18-standalone` | One node with no replication, for trying the resolver |
| `native/internal` | The packages of the node: the portable core, which reaches no network, disk or clock, and the adapters around it. [Component profiles](docs/report/3-components.md) has a section for each component |
| `src/p18/core`, `ports`, `adapters` | The Python node with the same split, and the tools that stay in Python: the launcher (`deploy`), the administrator's client, the audit check and the scenario harness |
| `tests` | The Python suite, and the tests that drive Go nodes. `tests/golden` has the recorded cases that both nodes must repeat |
| `ui` | The visual console |

Why the core is kept apart from the adapters: [ADR 0002](docs/adr/0002-language-and-tooling.md). The tests on real processes and containers:
[operations](docs/operations.md), section 9. How to propose a change: [CONTRIBUTING.md](CONTRIBUTING.md).
