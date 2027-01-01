# Documentation

Where to start, by what you want to do. The service handed in is the Go node in [`native/`](../native); `src/p18` holds the Python node it was
translated from.

| I want to | Read, in this order |
|-----------|---------------------|
| **Run it** | The [README](../README.md) of the repository, then [operations](operations.md): start a group, administer it, break it, check it |
| **Understand or assess it** | The [architecture report](report/README.md), sections 1 to 5: the guarantees, the architecture without Ray, each component, one write from end to end, and two failures at once |
| **Know what a client can rely on** | The [behavioral contract](architecture/behavioral-contract.md) |
| **Know why it is built this way** | The [decision record](report/secciones/decisions.md) for the summary, then [ADR 0001](adr/0001-replication-and-failure-model.md) (replication and failure model) and [ADR 0002](adr/0002-language-and-tooling.md) (language and tooling) |
| **See the evidence** | The [test plan](testing/test-plan.md) (what is claimed and how it is checked), the [scenarios](testing/scenarios/README.md) and the [results](testing/results.md); then the [fault campaign](testing/campaign.md) (a record for each fault of the course library), the [comparison with Ray](testing/comparison.md) and the [QA of the Go node](testing/qa.md) (random faults, the DNS server against the reference, false failures in Docker) |
| **Change the code** | [CONTRIBUTING](../CONTRIBUTING.md), then the profile of the component in the [report, section 3](report/secciones/3-components.md) |
| **See the Phase 1 delivery** | [Phase 1](phase1.md): the Ray prototype and its five artifacts |

## Which document says what

Each subject is explained in full in one document, and the others should link to it. When the code changes, that document changes in the same pull
request.

| Subject | Document |
|---------|----------|
| Requirements and the DNS subset | [requirements-and-scope](requirements/requirements-and-scope.md) |
| What accepted, visible, fresh, stale and expired mean; what a node answers in each state | [semantics](design/semantics.md) (DS-02) |
| Zones and limits, file formats, recovery, the administrative interface, signatures, audit | [data, persistence and security](design/data-persistence-security.md) (DS-03) |
| Every component, with its Go package | [component map](architecture/component-map.md) |
| The flags, files and exit statuses of a node | [node process](architecture/node-process.md) |
| Modules, interfaces and messages between nodes, written for the Python node | [architecture](architecture/architecture.md) |
| Ports, commands, failure drills | [operations](operations.md) |
| The visual console | [ui/README](../ui/README.md) |
| Use of AI assistants | [ai_use.yml](../ai_use.yml) |

## Background and history

These explain how the project got here. They are not kept up to date with the code.

- **State of the art:** the [synthesis](state-of-the-art/README.md) of four surveys: [DNS standards](state-of-the-art/dns-standards.md),
  [servers](state-of-the-art/servers.md), [managed services and stores](state-of-the-art/managed-and-stores.md), and
  [replication and failures](state-of-the-art/replication-and-failures.md).
- **Phase 1, on Ray:** the [architecture diagram](architecture/architecture-diagram.md), the [Ray dependency map](architecture/ray-dependency-map.md),
  the [initial experiment](architecture/initial-experiment.md), the [prototype results](architecture/prototype-results.md) and the
  [replication spike](architecture/raft-spike-results.md).
- **Plans:** the [issues](project-plan.md) before the code, the [schedule](schedule.md) of Phase 1 and the [plan of Phase 2](phase2-plan.md).
