# Distributed-authoritative-DNS-service

P18 (Distributed Systems 2026): distributed authoritative DNS service.

- Plan: [docs/project-plan.md](docs/project-plan.md)
- Contribution rules: [CONTRIBUTING.md](CONTRIBUTING.md)

## Run the service

The service is a group of nodes in Docker containers (plain `docker run`, no Compose) and uses the Python standard library only.

    export PYTHONPATH=src
    python3 -m p18.adapters.deploy up --nodes 3      # keys, image, three containers
    python3 -m p18.adapters.deploy status
    python3 -m p18.adapters.deploy demo              # a zone through the leader, then every node answers
    dig @127.0.0.1 -p 5302 www.example.test +norecurse
    python3 -m p18.adapters.deploy down

All of it, with administration, drills and limits, is in [docs/operations.md](docs/operations.md).

## Run the Ray prototype (Phase 1)

The first version of the service runs on Ray: each node is a Ray actor in its own process, with its own files, and Ray carries our frames between
the actors. Ray is its one dependency (it was tested with 2.60 on Python 3.10).

    pip install ray
    export PYTHONPATH=src
    python3 -m p18.adapters.ray_demo --nodes 3

The command starts the nodes, creates a zone through the leader's signed administrative endpoint, asks every node for the records over UDP, kills
the actor of a follower, writes while it is down, starts it again and shows it catching up. Then it waits, and prints the `dig` and
`admin_client` commands to use the nodes from another terminal; Ctrl-C stops everything. `--exit-after-demo` stops after the demonstration,
`--no-failure` skips the kill, `--dir DIR` keeps the keys and the files. Without Ray it says how to install it. See
`python3 -m p18.adapters.ray_demo --help`.

## Development

The first delivery is written in Python 3.10 or newer. The core uses only the standard library.

    PYTHONPATH=src python3 -m unittest discover -s tests -v

Layout: `src/p18/core` (portable core), `src/p18/ports` (interfaces), `src/p18/adapters` (Ray, sockets and other runtime code). See `docs/adr/0002-language-and-tooling.md`.
