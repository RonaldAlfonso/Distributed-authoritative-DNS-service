# Console of the P18 DNS service

A page that brings up a group of Go nodes in Docker, draws how they talk to each other and replicate, and walks through the service step by step:
every card runs a real command, shows that exact command before it runs, explains what it does and why, and says what to watch on the map while it
happens. The page is in Spanish.

Nothing on the page is simulated. The nodes are the `p18-node` containers that `deploy up` starts, the commands are the ones of
[docs/operations.md](../docs/operations.md), and everything the map draws comes from a real source (see "Where each thing comes from").

It is a tool next to the service and not a part of it: nothing in `src/`, `native/` or `tests/` knows about it, and deleting this folder leaves the
repository as it was. It needs Python 3.10 or newer, Docker, and `dig` for the DNS cards; the page loads no font, script or image from outside.

## Start it

    python3 ui/server.py

It prints an address with a token, `consola: http://127.0.0.1:8080/?t=...`, and opens it. Then follow the "Recorrido" tab from the top: build the
image, bring up the group, write, and break things.

| Option | Default | |
|---|---|---|
| `--port` | 8080 | Port of the console; `0` picks a free one |
| `--dir` | `~/p18-consola` | `deploy --dir`: the keys, the data of each node and `deployment.json`. The same directory again finds the same group |
| `--name` | `p18c` | Name of the group: prefix of its containers and of its network |
| `--dns-port` | 5401 | DNS port of the first node on the host; node *i* uses this + *i* − 1 |
| `--admin-port` | 8901 | Admin port of the first node on the host |
| `--python` | this one | Interpreter of the project commands (`deploy`, `admin_client`, `clients`) |
| `--no-open` | | Do not open the browser |

Ctrl-C stops the console and leaves the group running: the "Apagar el grupo" card, or `deploy --dir DIR down`, stops it. A console started again
with the same `--dir` picks the group up where it was.

The group gets its own name and ports so that it does not collide with a group started by hand with the defaults of `deploy` (`p18`, 5301, 8801).

## The tabs

**Recorrido**: five chapters of cards, from the simple to the complex.

| Chapter | Cards |
|---|---|
| 1. Levantar el grupo | build the image; `deploy up` with 3, 5, 7 or 9 nodes; `deploy status` |
| 2. Escribir y replicar | create `example.test.`; write a record through the leader; write through a follower (and see `not_leader`); `dig` every node |
| 3. Fallas: nodos que caen | kill a follower; kill the leader (an election); kill the leader and a follower at once; start what is down |
| 4. Fallas: red y procesos | take the leader off the network and back; freeze the leader (`docker pause`) and unfreeze it; stop (SIGTERM) and start a node |
| 5. Tamaño y apagado | change the size of the group; `deploy down`, with or without the data |

A card shows its command when it scrolls into view ("Ver comando" shows it again with the current choices), and "Ejecutar" runs it. A card that
cannot run now says why under its buttons (no group yet, no leader, nothing down...).

**Laboratorio**: the same actions without the explanations. Each node has the buttons that fit its state (a node that is down can only be started,
an isolated one can be reconnected...), a form writes any operation through all the nodes or through one, and there are `dig`, the simulated clients
and the state of an operation by its id.

**Comandos**: every job the console ran, with the exact line of each step, its output and its exit code. A running job can be cancelled.

**Zona**: the content of a zone as the leader has it, with its version and its hash.

## What each card runs

Every command is a fixed list of arguments for `subprocess`, never text for a shell ([p18ui/commands.py](p18ui/commands.py)), so nothing typed in a
form can become a second command. What is typed is checked first: zone and record names, record types, numbers and their range, node names
(`n1`..`n99`, and the node must be in the group).

| Action | Command |
|---|---|
| build, up, status, down | `python3 -m p18.adapters.deploy --dir DIR build` / `up --nodes N --name NAME --dns-port P --admin-port P` / `status` / `down [--purge]` |
| kill, stop, start, restart a node | `python3 -m p18.adapters.deploy --dir DIR kill n2` |
| isolate, reconnect | `docker network disconnect NET CONTAINER`, `docker network connect --ip IP NET CONTAINER` (the same address its neighbours know) |
| freeze, unfreeze | `docker pause CONTAINER`, `docker unpause CONTAINER` |
| write | `python3 -m p18.adapters.admin_client --node n1=127.0.0.1:8901 ... --credentials DIR/keys/root.json --deadline 20 submit ID JSON` |
| state of an operation | `python3 -m p18.adapters.admin_client --node ... op ID` |
| dig | `dig @127.0.0.1 -p PORT NAME TYPE +norecurse +time=2 +tries=1` |
| clients | `python3 -m p18.adapters.clients --node 127.0.0.1:PORT ... --name NAME --clients N --seconds S --json` |
| resize | `deploy down --purge`, then `deploy up --nodes N`: the group is fixed, so a new size is a new group |

A write "por todos" gives the client every node: it follows the node that says it is the leader. A write through one node shows what that node
answers, so a follower answers `not_leader`. An exit code of 1 from `admin_client` is a refused operation, an answer of the service, and the step
counts as done. "Líder" and "un seguidor" are resolved when the card runs, with what the console sees at that moment.

Only one job that changes the whole group (build, up, down, resize) runs at a time. After every step that changes containers the console reads
Docker again, so the next card does not decide with an old picture.

## Where each thing comes from

[p18ui/observer.py](p18ui/observer.py) reads four sources every half second:

- **`deployment.json`**, written by `deploy up`: the nodes, their containers, their fixed addresses and their ports.
- **Docker**: `docker ps -a --filter name=^NAME-` gives the state of each container (running, paused, exited) and its networks. A running container
  that is not on the network of the group is drawn as isolated.
- **The signed status of each node**: `GET /v1/status` with the key of the administrator, only for the nodes that are running and on the network.
  It gives the role, the term, the leader it knows, the regime (Fresh, Stale, Expired), the indexes, and on the leader the `match_index` and the lag
  of each follower. Its counters `frame_sent,type=...` say how many frames of each type the node sent.
- **The events of each node**: `DIR/data/NODE/events.jsonl`, read from the disk as the node writes it, so they keep coming from an isolated node.
  The role changes become lines in the "Eventos" panel; the steps of each operation (`appended` on the leader, `applied` on each node, `replied` to
  the client) become the bars of the replication panel, with the milliseconds between them.

The dots that travel on the map come from the counters: how many frames of each type each node sent since the previous reading. The counter does
not say to whom; the map infers it from the role (an AppendEntries goes from the leader to its followers, a reply goes back to the leader, a vote
request goes to every node).

## Who may use it

The server runs commands on the machine, so it guards who asks ([p18ui/app.py](p18ui/app.py)):

- It listens on `127.0.0.1` only.
- Every `/api` call carries the token printed at start (the page keeps it in the tab's session storage and drops it from the address bar).
- The `Host` header must be the loopback address of the console, so a page reached through another name (DNS rebinding) is refused.
- A call with an `Origin` must come from the console itself, and there are no CORS headers, so no other page can read an answer.
- A refused request closes its connection, so its body is never read as a second request.
- The key of the administrator stays on the server: the page never sees it.

## Tests

    cd ui && python3 -m unittest discover -s tests -t .

They check what is typed, the arguments of every command, the plan of every action and of every card of the guide with each of its options, the
observer against fake Docker and status sources and real event files, the job runner with real processes, and the HTTP server with its guards.
They need neither Docker nor a group.
