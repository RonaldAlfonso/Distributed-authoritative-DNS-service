# Phase 1: the Ray prototype and its documents

What the course asks for in Phase 1 (15 %), and where each part is in this repository. The submission is one GitHub issue with the topic, the full name and class group of each student, and the link to this repository. The repository is private, so the instructors need access to it.

| # | Artifact | Where |
|---|----------|-------|
| 1 | Working Ray prototype, with several nodes in separate processes | [README](../README.md#run-the-ray-prototype-phase-1): `python3 -m p18.adapters.ray_demo --nodes 3`. To keep the nodes up, write to them and simulate many clients from other terminals, command by command: [README](../README.md#use-the-nodes-from-other-terminals). A page that starts the group, draws it and runs the same commands with buttons, in English and Spanish, with a Docker image: [ui/README.md](../ui/README.md). The code is in `src/p18/` (the Ray parts are `adapters/ray_node.py` and `adapters/cluster.py`). Acceptance: `docs/testing/results.md` |
| 2 | Architecture diagram: application components and the Ray components they depend on | [architecture-diagram.md](architecture/architecture-diagram.md). The modules and the node at run time are in [architecture.md](architecture/architecture.md) sections 2 and 4 |
| 3 | Behavioral and API contract, with no Ray internals | [behavioral-contract.md](architecture/behavioral-contract.md), gathered from the [requirements](requirements/requirements-and-scope.md), the [semantics](design/semantics.md), the [data model and administrative interface](design/data-persistence-security.md) and [ADR 0001](adr/0001-replication-and-failure-model.md) |
| 4 | Middleware dependency map | [ray-dependency-map.md](architecture/ray-dependency-map.md) |
| 5 | Initial experiment, with its prediction | [initial-experiment.md](architecture/initial-experiment.md): what happens to a call in flight when a Ray actor dies. Code: `python -m p18.adapters.experiment_inflight`. Other measurements on Ray: [results](testing/results.md) (EXP-1 to EXP-7) and [prototype results](architecture/prototype-results.md) |
| | AI use disclosure | [ai_use.yml](../ai_use.yml) |

## The five questions of the exit gate

1. **What problem does the application solve?** An authoritative DNS service for a set of zones on a group of independent nodes, with a protected interface to change the zones, and defined behavior when nodes fail. [behavioral-contract.md](architecture/behavioral-contract.md) sections 1 to 3.
2. **What visible behavior must survive the redesign?** The contract: DNS answers by node regime, the four outcomes of an administrative operation, retries by operation ID, the guarantees C1 to C13, and the limits of section 7. Only section 8 of that document may change in Phase 2.
3. **What behavior comes from our code?** Everything that decides something: the DNS codec and resolver, the replicated log and the leases, the regimes, durability and recovery, the deduplication of operations, the administrative interface and its authentication, the audit log, the metrics. [ray-dependency-map.md](architecture/ray-dependency-map.md) section 3, column "Who provides the behavior".
4. **What behavior comes from Ray?** A process for each node, a registry of names, a restart of a dead process with an empty memory, and a call channel for our frames. Nothing on the path of queries or of administration. [architecture-diagram.md](architecture/architecture-diagram.md) section 2.
5. **Which failure semantics did we observe and not assume?** [ray-dependency-map.md](architecture/ray-dependency-map.md) section 5 lists them with their source. The ones about calls in flight, the asynchronous `ray.kill`, the late error and the effect of Ray's retry setting are in [initial-experiment.md](architecture/initial-experiment.md) section 5.
