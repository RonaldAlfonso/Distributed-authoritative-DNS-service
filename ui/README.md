# Console of the P18 DNS service

A page that starts the group of nodes, shows how it comes up, and lets an administrator and simulated clients use it. Every button runs one of the
commands of the README ("Use the nodes from other terminals") and shows the line it runs before and after. Nothing is simulated: the nodes are the
Ray actors of the prototype, and what the diagram shows is what they say about themselves.

It is a tool next to the project and not a part of it. It lives in this folder, nothing in `src/` or `tests/` knows about it, and deleting the folder
leaves the repository as it was. It uses the project in two ways: it runs its commands, and to read the state of the nodes it uses
`p18.adapters.admin_client` as a library (reads only). It needs Python 3.10 or newer and nothing else; the page loads no font, script or image from
outside, so it works with no network.

## Start it

    python3 ui/server.py --ray-python ~/.venvs/p18-ray/bin/python

It prints an address with a token, `http://127.0.0.1:8080/?t=...`; open that one. `--ray-python` is the interpreter that has Ray (`pip install ray==2.60.0`);
it is used only to start the nodes, and every other command uses `--python` (by default, the interpreter that runs the console).

| Option | Default | |
|---|---|---|
| `--bind` | `127.0.0.1` | Address to listen on. Only a container needs another one (`0.0.0.0`): see "With Docker" |
| `--port` | 8080 | Port of the console; `0` picks a free one |
| `--public-port` | `--port` | The port that the browser uses, if the container publishes another |
| `--dir` | `/tmp/p18` | Where the group keeps its keys and files. The same directory again keeps the zones |
| `--python` | this one | Interpreter of `admin_client`, the clients and the rest |
| `--ray-python` | `--python` | Interpreter that has Ray |
| `--no-open` | | Do not open the browser |

Ctrl-C in the terminal stops the console and, if the group is running, the group: Ctrl-C is sent to the nodes' command as a person would.

## Language

The page is in English and Spanish. It starts in the language of the browser; the EN / ES switch at the top right changes it at once, in everything
(buttons, diagram, tables, the labels of the jobs that already ran, and the messages of the server) and the choice is remembered in the browser.

What the project prints itself, such as the output of a command or the messages of `ray_demo`, stays as it is: it is the output of the command and not
a text of the console. The values of the protocol (`applied`, `not_leader`, the RCODEs) are not translated either. The texts are in `static/i18n.js`. The
server sends its own messages in English with a key and its parameters, and the page looks the key up in its Spanish catalog; a test checks that the two
languages have the same keys and the same placeholders, that every text that the HTML or the script asks for exists, and that every message of the server
is translated.

## What each button runs

| Button | Command (the page shows it, with the real ports) |
|---|---|
| Start group | `PYTHONPATH=src python3 -m p18.adapters.ray_demo --nodes N --no-demo --dir DIR` |
| Stop group | Ctrl-C to that command |
| Create `example.test.` | three `python3 -m p18.adapters.admin_client --node LEADER --credentials DIR/keys/root.json submit ID '{...}'`: zone, `ns1`, `www` |
| Write, wait, ask all | one `submit` of a `put_rrset`, `sleep 1`, and `python3 -m p18.adapters.clients --node ... --expect ADDRESS --json` |
| Send operation | one `submit` of `create_zone`, `delete_zone`, `put_rrset` or `delete_rrset`, to the leader or to the node you choose (a follower answers `not_leader` and names the leader) |
| Run clients | `python3 -m p18.adapters.clients --node ... --name ... --clients N --seconds S [--qps R] [--expect V] --json` |
| Ask (dig) | `dig @127.0.0.1 -p PORT NAME TYPE +norecurse +short`, only if `dig` is installed |

Operation IDs are made by the console, one for each operation, so a button can be pressed again. The one difference from the README is `--json` on the
clients, which the page needs to draw the table; the command that is shown has it.

## What the page shows, and where it comes from

| On the screen | Source |
|---|---|
| A node appears | The table of ports that `ray_demo` prints as each node starts. Nodes that have not printed yet are dashed slots |
| Role, term, regime, `idx`, leader | `GET /v1/status` of each node, once a second, signed with the key of the group. A node that does not answer is *down*; one that never answered is *starting* |
| A dot from the leader to a follower | The follower's applied index grew between two polls: an entry was replicated. It is an observation drawn as an animation, not a trace of the frames |
| Dots from the administrator or the clients, lit links | A job with that command is running now |
| Note beside the administrator | The JSON that `admin_client` printed (`accepted`, `refused`, `rejected`, and the leader to ask) |
| Notes beside the nodes | The result of the clients: answered, p99, and lost or wrong answers |
| Zones tab | `GET /v1/zones` and `GET /v1/zones/{zone}` of the leader |
| Commands tab | Every command that ran, its output (the last 300 lines) and its exit status |

Right after a write, a follower can still answer with the old value for a few tens of milliseconds. "Write, wait, ask all" waits a second for that; the
clients, asked without waiting, count those answers as wrong.

## Safety

The console starts commands, so it is careful about who asks. It listens on `127.0.0.1` only. Every call to `/api` carries the token that is made at each
start (it is in the address that the console prints); a request with another `Host` (a DNS rebinding) or another `Origin` is refused, and no CORS header
is sent. A button is a fixed command: what a person types is checked (names, types, TTL, numbers, at most 64 clients for 60 s) and goes in as one
argument of a list, never to a shell. The clients can only ask the nodes of the group. The key of the group is read on the server and never sent to the
page. Every dynamic text goes into the page as text, never as HTML.

## With Docker

The image holds the whole prototype (Python 3.10, Ray 2.60.0, `dig`, `src/` and this console), so nothing has to be installed on the machine but Docker,
and the `--ray-python` option is not needed. It is 382 MB. From the root of the repository:

    docker build -f ui/Dockerfile -t p18-console .
    docker run --rm --init --stop-timeout 60 -p 127.0.0.1:8080:8080 -v p18-data:/data p18-console

It prints the address with the token (`http://127.0.0.1:8080/?t=...`). Why each flag:

| Flag | Why |
|---|---|
| `-p 127.0.0.1:8080:8080` | Inside the container the console listens on every interface, so that the host can reach it. The host must publish the port **on its loopback only**: with `-p 8080:8080` it would be open to the network, protected by the token and the check of the `Host` header alone (the console warns of it when it starts). Another port of the host, such as `-p 127.0.0.1:9000:8080`, needs `--public-port 9000` after the name of the image |
| `--init` | Ray starts many processes; a minimal init reaps them |
| `--stop-timeout 60` | `docker stop` sends SIGTERM, the console stops the group with Ctrl-C as it does in a terminal. With 3, 5 and 9 nodes it took 2, 1.4 and 1.4 s, always with exit status 0; 60 s is a margin for a machine that is loaded |
| `-v p18-data:/data` | The group keeps its keys and zones there. A new container on the same volume found the zone again |

**What is pinned.** The base image is pinned by its digest (`python:3.10-slim`, which is Python 3.10.22 on Debian 13 today), Ray is at `2.60.0`, as in
`pyproject.toml`, and the packages that it pulls in are at the versions of `ui/constraints.txt` (18 pins, Ray among them). A build later gives the same Python environment as one
today; a test checks that every package in the file is pinned and that Ray is the version of the project. What is not pinned is `dnsutils`, the package
with `dig` that is taken from the Debian archive when the image is built: only the *Ask (dig)* button uses it. To update the pins, see the header of the
file.

The container runs as a user that is not root. The ports of the nodes (DNS and administration) are inside the container and are not published: use the
buttons of the console, or `docker exec`.

**About `/dev/shm`.** With the 64 MB that Docker gives by default, Ray warns in the output of the group that its object store is on the disk of the
container and "will harm performance". For this prototype it did not: a new container started the group of three nodes in 6 s with the default, with
`--shm-size=1g` and with `--shm-size=8g` (three rounds of each, interleaved), and eight clients over six seconds got 68.9 to 70.5 thousand answers with a p99 of
1.7 ms in all of them. `--shm-size=8g` makes the warning disappear and changes nothing else that was measured.

**About the time to start.** About 6 s on a machine that is quiet, in a new container each time. When the machine is loaded it takes much longer: it took 47 s
with a load average above 20, and once, in that state, the group did not come up in two minutes (`GetTimeoutError` from `ray_demo`). It did not happen again
in thirty-odd starts on a quiet machine, so the cause is the load of the machine and not the container; the console then says what the command said.

The prototype also runs with no console, by changing the command:

    docker run --rm --entrypoint python p18-console -m p18.adapters.ray_demo --nodes 3 --exit-after-demo

This is one container with all the nodes inside, as Ray actors, as on a machine without Docker. A container for each node, with its own network and disk,
is what the native implementation of the second phase does (`delivery-2`, `docs/operations.md`): the nodes of this prototype do not talk over sockets but
through Ray, so there is nothing for a network between containers to carry.

## Not built

- Killing, stopping and starting one node, and cutting the network between nodes. They are methods of `RayCluster`, which only exist in the process
  that started the group, so they need the console to own the group instead of running `ray_demo`. Not done: this version only runs commands.
- A section to manage the server (keys, users, metrics), as the consoles of other DNS servers have.
- More than one group at a time, and choosing the ports: `ray_demo` picks them.

## Tests

    PYTHONPATH=src:ui python3 -m unittest discover -s ui/tests -t ui

They cover the commands and what is refused, the job runner with real subprocesses (output, failure, Ctrl-C, a command that ignores it), the state of the
group from the output of `ray_demo` and from fake polls, and the HTTP server with its token, host and origin checks. They need no Ray and no browser.
