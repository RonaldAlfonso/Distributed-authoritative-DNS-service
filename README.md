# Distributed-authoritative-DNS-service

P18 (Distributed Systems 2026): distributed authoritative DNS service.

- Plan: [docs/project-plan.md](docs/project-plan.md)
- Contribution rules: [CONTRIBUTING.md](CONTRIBUTING.md)

## Development

The first delivery is written in Python 3.10 or newer. The core uses only the standard library.

    PYTHONPATH=src python3 -m unittest discover -s tests -v

Layout: `src/p18/core` (portable core), `src/p18/ports` (interfaces), `src/p18/adapters` (Ray, sockets and other runtime code). See `docs/adr/0002-language-and-tooling.md`.
