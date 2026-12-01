# Architecture diagram: application components and the Ray runtime they depend on

| Field | Value |
|-------|-------|
| Status | Delivered with Phase 1 (1 December 2026). Phase 1 artifact 2 of the course ("architecture diagram") |
| Scope | The Phase 1 prototype: a group of nodes, each a Ray actor, on one machine (`python -m p18.adapters.ray_demo`, `RayCluster`) |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Ronald Alfonso Pérez (pull request #105) |
| Related | [architecture](architecture.md) (modules, one node at run time), [middleware dependency map](ray-dependency-map.md) (what each Ray call is for), [behavioral contract](behavioral-contract.md), [initial experiment](initial-experiment.md) |

The diagrams are Mermaid, so they render on GitHub and in most editors. The course asks for the logical components of the application **and** the Ray runtime components they depend on. Section 1 draws both, section 2 says which line is which, and sections 3 and 4 follow two paths through them: a change, and the death of a node.

**Tags.** **[code]** can be checked in the repository. **[measured]** was observed in a run (see the dependency map, section 5, and the initial experiment). **[reasoned]** follows from Ray's documented design and was not observed here: the names of Ray's internal components are from its documentation, not from our tests.

## 1. Components and dependencies

```mermaid
flowchart TB
    subgraph clients["Clients (outside the service, no Ray)"]
        resolver["DNS client<br/>(dig, resolver)"]
        admin["Administrator<br/>(admin_client, curl)"]
        operator["Operator<br/>(status, metrics)"]
    end

    subgraph machine["One machine = one failure domain"]
        subgraph rayrt["Ray runtime (middleware)"]
            gcs["GCS: control service<br/>actor registry and names,<br/>restart decisions"]
            raylet["Raylet: local scheduler,<br/>worker pool, resource accounting"]
            rpc["Actor call channel<br/>(gRPC between worker processes)"]
        end

        subgraph driver["Driver process (our launcher)"]
            launcher["RayCluster<br/>cluster.py"]
            scen["Scenario and experiment drivers<br/>scenario_ray.py, experiments*.py, ray_demo.py"]
        end

        subgraph n0["Worker process: node n0 (Ray actor NodeActor)"]
            shell0["ray_node.py<br/>thin shell: deliver, read, admin, fault, stats"]
            dns0["DNS front end<br/>UDP and TCP threads"]
            http0["Admin HTTP endpoint<br/>own sockets, signed requests"]
            loop0["NodeRuntime loop thread<br/>owns the core"]
            core0["Core (pure)<br/>raft, node, zone, resolver,<br/>codec, dedup, auth, audit"]
            disk0[("FsFileStore<br/>log, hard state,<br/>snapshots, hint")]
            dns0 --> core0
            http0 --> loop0
            shell0 --> loop0
            loop0 --> core0
            loop0 --> disk0
        end

        n1["Worker process: node n1<br/>(same parts)"]
        n2["Worker process: node n2<br/>(same parts)"]
    end

    resolver -- "DNS, UDP/TCP" --> dns0
    admin -- "HTTP, signed" --> http0
    operator -- "HTTP" --> http0

    launcher -. "ray.init, .remote(spec),<br/>ray.kill, ray.shutdown" .-> gcs
    scen -. "ray.get, ray.wait" .-> rpc
    gcs -. "creates, names, restarts" .-> raylet
    raylet -. "starts the worker process" .-> shell0
    shell0 -. "peer.deliver.remote(frame)<br/>ray.get_actor(name)" .-> rpc
    rpc -. "our bytes" .-> n1
    rpc -. "our bytes" .-> n2

    classDef ours fill:#d6efec,stroke:#0e7c74,color:#12202d
    classDef ray fill:#fbe9d2,stroke:#b35a00,color:#12202d
    classDef ext fill:#e9eff5,stroke:#55677a,color:#12202d
    class shell0,dns0,http0,loop0,core0,disk0,n1,n2,launcher,scen ours
    class gcs,raylet,rpc ray
    class resolver,admin,operator ext
```

Green is ours, orange is Ray, grey is outside. A **solid line** is a path with no Ray on it. A **dashed line** goes through Ray.

What the picture says:

- **Queries and administration never touch Ray.** A DNS client and an administrator talk to the node on sockets that the node opens itself. Ray is not on the data path of the service's clients.
- **Ray carries two things:** the frames between nodes (`peer.deliver.remote(frame)`, our bytes inside a Ray call) and the control of the driver (create, kill, read status). It also owns the life of the process: it starts it, names it and starts it again.
- **The core is pure.** `core/` imports no Ray, no sockets, no threads, no time. `tests/test_boundaries.py` fails if it does.
- **All the durable state is ours.** The disk belongs to the node and is not Ray's. Ray's only state for a node is a name and a process.
- **The console is not in the picture.** `ui/` is a page that runs the commands of the README and reads `GET /v1/status`. It uses the service as an administrator and a client do, on the sockets of the node, so it adds no component to it. See [ui/README.md](../../ui/README.md).

## 2. Which application component depends on which Ray component

| Application component | Ray component it depends on | What it needs from it | Source |
|-----------------------|-----------------------------|-----------------------|--------|
| The node as a process (`ray_node.py`) | **Raylet** and its worker pool | A process of its own for each node, started from the constructor arguments, with `num_cpus=0.25` of logical resources | [code]; one process per actor [measured] |
| Names of the nodes (`RayTransport`, `get_actor`) | **GCS** | A registry that maps `p18-n0` to the live actor, and an error when the name is taken | [code]; "already taken" after a crash [measured, in scenarios] |
| Restart of a dead node (`max_restarts=-1`) | **GCS** (actor manager) and **Raylet** | Noticing that the worker died, starting a new one with the same arguments, keeping the name. The new process serves again 0.4 to 0.9 s after the kill, with an empty memory. A caller is told of the failure only 1.1 to 2.0 s after it, because Ray waits a grace period of 1 s and a timer of 1 s before it reports it | [measured] (prototype results section 2, [initial experiment](initial-experiment.md) section 6) |
| Knowing that the node is a restart (`was_current_actor_reconstructed`) | **Core worker** of the actor | Because the arguments are the same, the node asks Ray whether it was started again. If so it is not a founder of the group: a restart with no files joins and does not vote until a leader has made it fresh | [code]; the consequence is scenario SC-15 |
| Frames between nodes (`deliver.remote`) | **Actor call channel** | Moving a `bytes` frame to another process in 1 to 5 ms. No delivery guarantee: a frame sent to a dead actor is lost | [measured] (architecture 4.4) |
| Method threads inside a node (`max_concurrency=32`) | **Core worker** of the actor | A pool of threads for incoming calls, so that `deliver` is not queued behind an `admin` call | [code]; reason in `ray_node.py` |
| Calls that fail when a node dies (`max_task_retries=0`) | **Core worker** and **GCS** | An exception at the caller, and no silent re-execution. What exactly is raised, and when, is the [initial experiment](initial-experiment.md) | [code]; the behavior was [measured] in the [initial experiment](initial-experiment.md) |
| The driver (`RayCluster`) | **Driver connection to the GCS and raylet** | `ray.init`, create by name, `ray.get` with a timeout, `ray.kill`, `ray.shutdown` | [code] |
| The short socket path | **Raylet** (local sockets, 107-byte limit) | `RAY_TMPDIR` must be short | [measured] |

**Ray components the service does not use:** the object store (frames are small and travel inline in the call; `ray.put` and `ObjectRef` are never used as a store), task scheduling, placement groups, autoscaling, the dashboard. **[code]**

## 3. A change, end to end

```mermaid
sequenceDiagram
    autonumber
    participant A as Administrator
    participant L as Leader node n0 (own sockets)
    participant R as Ray actor call channel
    participant F as Follower node n1
    participant D as Disk (FsFileStore)

    A->>L: POST /v1/ops (signed, with an operation ID)
    Note over L: checks signature, time, rights, ID in the dedup table
    L->>D: append the entry, fsync
    L-)R: deliver.remote(AppendEntries frame) to n1 and n2
    R-)F: our bytes
    F->>D: append the entry, fsync
    F-)R: deliver.remote(ack frame)
    R-)L: our bytes
    Note over L: majority holds it: commit, apply, publish the new view
    L-->>A: 200 Accepted, version
    Note over F: the next heartbeat carries the commit index, so n1 applies and publishes
```

Ray appears in four steps (the `deliver.remote` calls), and only as a courier of bytes. Everything that decides something (what is accepted, what is committed, when the answer is sent) is in the node.

## 4. A node dies

```mermaid
sequenceDiagram
    autonumber
    participant T as Test or fault
    participant G as Ray GCS and raylet
    participant N as Node n1 (worker process)
    participant P as Peers n0, n2
    participant D as Disk

    T->>G: ray.kill(n1) (or the process crashes)
    G--xN: the worker process ends, memory is gone
    P-)G: deliver.remote(frame) to n1: lost, nothing is held
    Note over P: the group keeps its majority. n1 is silent: the leader's lease and the regimes of n0 and n2 do not change
    G->>N: starts a new worker with the same spec (max_restarts=-1), serving again 0.4 to 0.9 s after the kill
    N->>G: was_current_actor_reconstructed? yes, so not a founder of the group
    N->>D: NodeRuntime.recover: read hard state, log, snapshot, hint
    Note over N: Starting, then Stale. It does not answer as Fresh yet. With no files it is joining: it does not vote until a leader has made it fresh
    P-)N: heartbeat with the commit index (peer handles are looked up again after 1 s)
    Note over N: catches up, holds a valid lease: Fresh
```

Steps 2, 3 and 5 are Ray's. Step 4 is the protocol's own assumption (a lossy network), and step 6 onwards is ours: Ray gives back a blank process, and the node, not Ray, decides when it can say it is current. This is the split the exit gate asks about (questions 3 and 4).

## 5. What changes when Ray is removed

| Box in section 1 | In Phase 2 |
|------------------|------------|
| GCS (names, restart decisions) | The configuration lists the nodes and their addresses. A supervisor (systemd, Docker, a launcher loop) restarts a dead process |
| Raylet (worker pool) | The supervisor starts the process with the same `spec` |
| Actor call channel | `TcpTransport` behind the same transport port. Length-prefixed frames on TCP |
| `ray_node.py` shell | The process entry point of the node. `read`, `admin`, `fault` and `stats` become HTTP and a control channel |
| `RayCluster` and drivers | A launcher that starts N processes, and the HTTP client for the operator |
| Everything else in the node box | Unchanged |
