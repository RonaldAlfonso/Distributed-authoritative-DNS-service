# Middleware dependency map: what Ray does for the prototype

| Field | Value |
|-------|-------|
| Status | Delivered with Phase 1 (1 December 2026). Phase 1 artifact 4 of the course ("middleware dependency map") |
| Scope | The Phase 1 prototype, on Ray 2.60 (the group of nodes of `p18.adapters.ray_demo` and `RayCluster`) |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Ronald Alfonso Pérez (pull request #105) |
| Related | [architecture](architecture.md) (AD1, AD2, AD5, sections 2.4 and 4.4), [prototype results](prototype-results.md), [results of the experiments](../testing/results.md), [component map](component-map.md) section 3 (superseded by this document) |

The question of Phase 1 is not whether Ray can solve the problem but **what Ray had to do** for the application code to work across processes. This document answers it from the code and from what was measured, for every distributed requirement of the service, and says what each one would need once Ray is removed.

**How to read the tags.** **[code]** is read from the repository and can be checked there. **[measured]** was observed in a run described in the [prototype results](prototype-results.md), in section 4.4 of the architecture or in the [results of the experiments](../testing/results.md). **[reasoned]** follows from Ray's documented behavior or from our configuration but was not tested here. Nothing was tested on more than one machine.

## 1. The shape of the dependency

The service was built so that Ray is a thin layer under a portable core (rule P1 of [ADR 0002](../adr/0002-language-and-tooling.md), enforced by `tests/test_boundaries.py`, which fails if the core imports `ray`, sockets or threads).

```
 clients ── DNS over UDP/TCP ───────────────┐          no Ray on either path:
 administrator ── signed HTTP ──────────────┤          each node opens its own sockets
                                            ▼
        ┌───────────────── one Ray actor per node (ray_node.py) ─────────────────┐
        │ NodeRuntime (adapters/runtime.py)   loop thread, DNS and HTTP threads  │
        │ NodeCore    (core/)                 Raft-family log, leases, zones     │
        │ FsFileStore (adapters/storage_fs.py) the only durable state            │
        └───────────▲────────────────────────────────────────────▲───────────────┘
   peer.deliver.remote(frame)  (Ray carries our bytes)    driver calls: read, admin, fault, stats
                    │                                            │
        Ray runtime: processes, names, restart              RayCluster (cluster.py): the launcher
```

Ray touches the service in **three places only**, all in the adapters:

| Place | File | Lines | What it does |
|-------|------|------:|--------------|
| The node as an actor, and the transport between actors | `adapters/ray_node.py` | 219 | `@ray.remote` class, `get_actor`, `deliver.remote`, `get_runtime_context` |
| The launcher and the driver | `adapters/cluster.py` | 250 | `ray.init`, `.options(...).remote`, `ray.get`, `ray.kill`, `ray.shutdown` |
| The test and experiment drivers | `adapters/scenario_ray.py`, `scenario_cli.py`, `experiments.py`, `experiments_load.py`, `ray_demo.py`, `run_record.py`, `experiment_inflight.py` | | Use `RayCluster`; `scenario_ray.py` also calls `ray.wait` and `ray.get` directly; `run_record.py` records `ray.__version__`; `experiment_inflight.py` (the [initial experiment](initial-experiment.md)) uses `ray.init`, `ray.remote`, `ray.kill`, `ray.get` and `ray.wait` itself, with an actor of its own, to observe Ray's behavior without our node in the way |

Everything else (the DNS codec and resolver, the replicated log, leases and regimes, persistence and recovery, the administrative endpoint and its authentication, the audit log, metrics, the fault injector) is ours and does not import Ray. The transport port also has a Ray-free implementation, `adapters/tcptransport.py` (length-prefixed frames on TCP, tested on real sockets). The process entry point, the multi-process launcher and the Docker deploy that use it belong to Phase 2 and are in PR #101 (`delivery-2`), not in the Phase 1 prototype.

## 2. The Ray calls we make

This is the whole surface. There is no other use of Ray in `src/`.

| Ray API | Where | Why | Without Ray |
|---------|-------|-----|-------------|
| `ray.init(num_cpus, include_dashboard=False, namespace="p18", _temp_dir, runtime_env={"env_vars": {"PYTHONPATH": ...}})` | `cluster.py` | Start the local Ray runtime; give every actor the import path; keep the socket path short | A launcher that starts processes (the Phase 2 launcher and deploy script of PR #101) |
| `@ray.remote(max_restarts=-1, max_task_retries=0, max_concurrency=32, num_cpus=0.25)` | `ray_node.py` | A node is a long-lived process with threaded method calls, restarted on death, never retried by Ray | A process started by a supervisor; threads of our own |
| `Actor.options(name=..., namespace=..., max_restarts=0).remote(spec)` | `cluster.py` | Create the node process by name with its configuration | The supervisor starts the binary with the same `spec` as arguments |
| `ray.get_runtime_context().was_current_actor_reconstructed` | `ray_node.py` (`NodeActor.__init__`) | Ray starts an actor again with the arguments of its first start, so the `spec` that says "this node is a founder of the group" is true again. The node asks Ray whether this is a restart, and if it is, it does not take itself for a founder: with its files it recovers, and with no files it joins and does not vote until a leader has brought it up to date (DS-03 6.5 step 9) | The supervisor tells the process that it is a restart; the files already say it (`meta`), and `RayCluster.start_node` does the same for a node that ran before. In Ray 2.60 the method reads a property that Ray itself marks as deprecated and warns on every call (`RayDeprecationWarning`); the actor silences that warning (`_was_reconstructed`), and the version of Ray is fixed (`ray==2.60.0`) so that a newer one is checked for this call before it is used |
| `ray.get_actor(name, namespace)` | `ray_node.py` (`RayTransport`) | Find a peer by name the first time a frame goes to it, and again every second | The list of node addresses in the configuration |
| `handle.deliver.remote(frame)` | `ray_node.py` | Send one frame to a peer, fire and forget | A TCP connection with our framing (`tcptransport.py`) |
| `handle.ping.remote()`, `handle.pid.remote()` | `cluster.py`, `experiment_inflight.py` | `ping` tells the driver that the actor is up and has made its node; `pid` gives the process id, so that the driver can crash the node with `SIGKILL` | A health check of the supervisor; the pid is the one it started |
| `handle.observe.remote(query)` | `scenario_ray.py` | The scenarios at level 3 ask a node a DNS question through the actor call and not through UDP, and get the answer with the regime the node was in | A socket client of the DNS port, with the regime read from the status |
| `ray.get(ref, timeout)` | `cluster.py`, `scenario_ray.py` | The driver reads a node's status, sends an administrative operation, asks for stats and faults | The HTTP endpoint and a control channel of our own |
| `ray.wait(refs, num_returns, timeout)` | `scenario_ray.py` | Ask every node for its status in parallel with one deadline | Concurrent requests with a deadline |
| `ray.kill(handle, no_restart)` | `cluster.py` | Frees the name and tells Ray whether to restart the actor. The crash itself is a `SIGKILL` sent by the driver to the worker, whose pid the actor reports (`pid()`), because `ray.kill` is asynchronous and calls sent right after it were still served by the old process (initial experiment) | `SIGKILL` to the process |
| `ray.shutdown()` | `cluster.py` | Stop the runtime and every actor | The supervisor stops the processes |

## 3. The map, requirement by requirement

The first three columns are the format of the course. The last two say who provides the behavior today and what the native design has to decide.

| Requirement | Phase 1 mechanism | Who provides the behavior | Question for the native redesign |
|-------------|-------------------|---------------------------|----------------------------------|
| **Remote execution of a node** | An actor in its own worker process, created with `.remote(spec)` **[code]**. The first start of 5 actors took 1.3 to 2.5 s, and starting Ray itself 5.9 s **[measured]** | Ray starts and hosts the process. Everything that runs inside is ours | What starts a node and gives it its `spec`: a supervisor, a deploy script, a container? Which port and which directory does each get? |
| **Stateful node, owner of state** | Actor memory, which is empty after a restart **[measured: `kill -9` with `max_restarts=2`, the zone held before the kill was gone]** | Ray gives a process and loses its memory. Durability, recovery and the rebuild of state are ours: `FsFileStore`, `Store.recover`, replay, snapshots (DS-03) | Nothing changes: the node already treats a blank start as normal and recovers from disk. The question is only how a restart is triggered |
| **Discovery of peers** | Named actors in the namespace `p18`, found with `ray.get_actor` **[code]** | Ray holds the name registry. Our code looks a handle up on first use and again after 1 s, because an actor started again under the same name is a new actor and the old handle points at the dead one **[code, found by a scenario: peers kept talking to the dead actor]** | Static bootstrap list of `host:port` per node is enough for a fixed group of 3 to 5. A registry or gossip only if nodes may join at run time |
| **Membership** | None that the service reads. The group is the fixed list `peers` of the `spec` **[code]**. Ray's own view of which workers are alive is not used to decide anything | Ours: the configuration, and the log of the leader | Static membership (the group is the configuration) or reconfiguration through the log. Joint consensus is out of scope unless the requirements ask for it |
| **Inter-node transport** | `peer.deliver.remote(frame)`: our `bytes` frame in a Ray actor call, fire and forget **[code]**. One-way delay p50 1.1 to 2.5 ms, p99 2.5 to 4.2 ms, `.remote()` returns in 0.4 to 0.7 ms **[measured, one machine]** | Ray moves the bytes and serializes the call. The frame format, ordering rules, duplicate and loss handling, queue bounds and fault injection are ours (`core/msg.py`, `runtime.py`) | A TCP connection per peer with length-prefixed frames, reconnection after a peer restarts, and a bounded outbound queue. Built in `tcptransport.py`; what is open is what happens to a frame when the connection is down |
| **Delivery guarantee** | A frame sent to a dead actor is **lost**, not held for its restart **[measured]**. A call to a restarting actor raised `ActorUnavailableError` after about 1.1 s **[measured]** | Ray gives no guarantee we rely on. The protocol assumes a network that loses, delays, duplicates and reorders, and recovers by retransmission and by the log | Same assumption, now enforced by our transport. Which frames are retransmitted by the protocol itself (heartbeats, `AppendEntries`) and which are dropped |
| **Remote result, driver calls** | `ray.get(ref, timeout=...)` on `read`, `admin`, `stats`, `fault` **[code]** | Ray returns the value or raises. We set the timeouts and decide what a timeout means | The operator uses the HTTP endpoint, which is already the real client path. A control channel for tests and faults. What a timeout means for a write is already in the contract: outcome *unknown*, resolved by operation ID |
| **Retry** | **Turned off:** `max_task_retries=0` **[code]**. Ray does not re-send a call that failed because the actor died **[measured: initial experiment; at `-1` Ray runs the call again on the new process and a write already done is done twice]** | Ours entirely. A client retries with the same operation ID and the node deduplicates through the replicated log (`core/dedup.py`); replicas retransmit by heartbeat | The real retry semantics are decided already: writes are idempotent by ID, reads are safe. Open: client backoff with jitter and a budget (the admin client retries without them today) |
| **Failure detection** | Ray's runtime notices a dead worker and restarts the actor **[measured]**. The service never reads that signal | Ours: heartbeats, election timeout, Pre-Vote, the lease and the regimes Fresh, Stale and Expired (`core/raft.py`, `core/view.py`). A node answers *stale* or *refuses* by its own clock, not by what Ray says | Nothing to replace for detection of leaders and of staleness. What needs deciding is who restarts a dead process and how quickly |
| **Supervision and restart** | `max_restarts=-1`, so Ray starts a killed actor again with the same arguments **[code]**. In test mode (`faults=True`) `max_restarts=0`, so a crashed node stays down until the test starts it **[code]** | Ray restarts the process. Our code recovers its state and catches up before answering as Fresh. A node that Ray restarted with no files does not vote until a leader has made it fresh (it is *joining*) | Restart policy of the supervisor (systemd, Docker `restart`, a loop in the launcher), with a backoff so a crash loop does not hide a bug |
| **Scheduling and placement** | Default scheduling on one machine. No placement strategy, no node affinity **[code]** | Nothing is scheduled: every node is a long-lived replica with a fixed role in the group | None needed: the application has no work to move. Placement matters only as failure domains (one machine today) and is decided by the deploy |
| **Resource assignment** | `num_cpus=0.25` per actor and `num_cpus=8` for the runtime: logical numbers that let 5 actors share a machine **[code]**. They limit nothing physically | Ray's resource accounting decides whether an actor starts. Real limits (the DNS queue, the HTTP pool, the 1024-frame inbox) are ours | Which limits matter: memory, file descriptors, disk. All our queues are already bounded by the code |
| **Concurrency inside a node** | `max_concurrency=32`: a threaded actor, so `deliver` is never queued behind an `admin` call that waits for the replication those frames carry **[code, design reason in `ray_node.py`]**. Our loop thread owns the core | Ray provides the method thread pool. The single-threaded core, the immutable published `View` and the bounded queues are ours | Plain threads and sockets: `NodeRuntime` already owns its loop thread and its DNS and HTTP threads, and only the method pool of the actor goes away |
| **Serialization** | Ray pickles what crosses a call. We pass only `bytes` and plain dicts, so nothing of ours depends on Ray's format **[code, rule P3]** | Ours: the frame and operation formats are specified byte by byte (`core/msg.py`, `core/canonical.py`) | Nothing: the format is ours and already independent of the runtime |
| **Durability** | None. Ray is not a database | Ours: log, hard state, snapshots, hint, checksums, torn-tail repair | Nothing changes |
| **Consistency between replicas** | None. Ray gives no replication of actor state | Ours: replicated log, majority commit, current-term rule, leases (ADR 0001, DS-02) | Nothing changes |
| **Security of the channel** | Ray 2.60 turns on authentication by token for the runtime that `ray.init()` starts (`enable_token_auth_by_default` in `ray/_private/worker.py`, token in `~/.ray/auth_token`, unless `RAY_AUTH_MODE` says otherwise) **[code, checked in the installed Ray]**. It is one token for the whole runtime, so there is no identity per node: whoever holds it can call any actor, and the channel is trusted **[reasoned]** | Authentication of administrators is ours: signed HTTP requests, grants per zone, replay protection, audit chain, rate limit (DS-03 section 8). The driver's `admin()` call on Ray is **not signed** and is documented as trusted (DS-03 8.7) | Mutual authentication between nodes (the cluster key is optional today) and a threat model for the node-to-node channel |
| **Observability** | Ray's dashboard is off. Ray writes worker logs we do not use **[code]** | Ours: node events as JSONL, `GET /v1/metrics`, the status view, the run records of the experiments | The evidence we use is already ours. Ray's logs were only needed to find why a worker died |
| **Fault injection** | `SIGKILL` of the worker ends a process, and `ray.kill` then frees the name **[code]**. Delay, loss, duplication, partitions and disk faults cannot be done from outside because the traffic travels on Ray calls, not on a socket a proxy could sit on | Ours: the `Faults` wrapper around the transport port and `FaultyFileStore` around the disk (architecture section 7) | On our own sockets the same wrapper works, and an external proxy becomes possible as a second tool |

**Not provided by Ray and not needed:** task scheduling, object store (`ray.put`, `ObjectRef` as a result store), placement groups, autoscaling, `ray.wait` on results as a queue. The service uses none of them, which is why the map is short: a replicated authoritative service needs a fixed group of long-lived replicas, and Ray's strength (moving short work to free workers) is not in the problem.

## 4. Where the contract stays Ray-free

The externally visible behavior is the DNS protocol on UDP and TCP and the administrative HTTP interface ([DS-03](../design/data-persistence-security.md) section 7): *create zone, put record set, delete, read zone, read operation outcome, status, metrics*. A client never names an actor or holds an `ObjectRef`. The two exceptions are in the driver and are not part of the contract:

- `RayCluster.admin()`, a shortcut for tests that reaches the leader through Ray instead of HTTP. It does not authenticate. The contract path is the signed HTTP endpoint, and the demo (`ray_demo`) uses that one.
- `RayCluster.fault()` and `stats()`, test tools.

## 5. What Ray did and what we observed

For the exit gate of Phase 1: which failure behavior was **observed** and which was assumed.

| Behavior | Source | Status |
|----------|--------|--------|
| A killed actor under `max_restarts>0` comes back as a new process with empty state, that serves again 0.4 to 0.9 s after the kill; callers get `ActorUnavailableError` for 1.1 to 2.0 s, the time Ray takes to tell them ([initial experiment](initial-experiment.md) section 6) | [prototype results](prototype-results.md) section 2 | Measured |
| Under `max_restarts=0` every later call fails at once with `ActorDiedError` | same | Measured |
| Neighbor actors are not affected by a kill | same | Measured |
| Peers' handles to an actor that Ray itself restarted keep working | architecture 4.4 | Measured |
| An actor created again by name after we stopped it is a **new** actor: the old handle is dead for good, so peers look handles up again after 1 s | `RayTransport`, found while running the scenarios with `stop_node` and `start_node` | Observed in scenarios; no isolated measurement |
| Frames sent to a dead actor are lost and none arrives late after a kill (largest delay 4 ms) | architecture 4.4 | Measured |
| A stale heartbeat queued behind a pause renewed a follower's lease: the runtime must stamp a frame with its **arrival** time | #65, scenarios SC-11a and SC-11b | Observed, fixed in our code |
| An actor that died by itself at a crash point keeps its name registered, so creating it again fails with "already taken": `start_node` kills the dead handle and tries again | `cluster.py` `start_node` | Observed in scenarios |
| A restarted node may find its port taken, because the driver chose the port before Ray placed the process: the node now retries with new ports | PR #102 | Observed, fixed in our code |
| Ray replays the constructor arguments when it restarts an actor, so a flag in the `spec` cannot say "first start": the node asks `was_current_actor_reconstructed`. A node restarted with no files would otherwise be a founder with a blank log and vote at once, which can lose a change the group had accepted | `ray_node.py`, DS-03 6.5 step 9, scenario SC-15 | Reasoned from the documented behavior of actor restarts; the consequence is shown by SC-15 on the simulator and on Ray (a wiped disk), not by a Ray-level measurement |
| Ray refuses to start in a long path (Unix socket limit of 107 bytes), so `RAY_TMPDIR` must be short | prototype results | Measured |
| Ray warns above 95% disk use, and a full disk broke two EXP-3 runs | results of the experiments | Observed |
| Leader gap after killing the leader: p99 1.76 s over 30 kills on 3 nodes | EXP-4 on Ray | Measured |
| A real `SIGSTOP` of a worker would make Ray treat the node as dead, so the pause fault is cooperative (the node loop stops, the worker lives) | `ray_node.py`, `faults.py` | Reasoned, not tested |
| A call in flight when the actor dies fails with `ActorUnavailableError` (never `ActorDiedError`) 1.1 to 2.0 s after the kill, whether its effect had happened or not (Ray detects the death in about 10 ms but holds the error for a 1 s grace period, to wait for the cause of the death, and checks it on a 1 s timer; with `max_restarts=0` the error is `ActorDiedError` and immediate), and is not executed again at `max_task_retries=0`. At `-1` it is executed again on the new process and a write already done is done twice | [initial experiment](initial-experiment.md), 20 trials | Measured |
| `ray.kill` is asynchronous: calls sent right after it were still served by the old process. SIGKILL of the worker is the faithful crash | [initial experiment](initial-experiment.md) | Measured |
| A call with no `ray.get` to a dead actor raises nothing at the caller; with SIGKILL it is lost, and at `max_task_retries=-1` it is held and run on the new process | [initial experiment](initial-experiment.md) | Measured |
| Behavior on more than one machine, a partition between Ray nodes, death of the Ray control service (GCS) | architecture 4.4 | **Not measured** |
| Sender blocking when a receiver is slow, very large frames (snapshots through one call) | architecture 4.4 | **Not measured** |

## 6. What changes at the Ray boundary

Removing Ray touches these things and nothing else:

1. **A launcher** that starts N processes with a `spec`, with fixed addresses, a data directory and a restart policy. Replaces `RayCluster` and the `ray.init`, `.options().remote` and `ray.kill` of it.
2. **The transport:** `RayTransport` becomes `TcpTransport` behind the same port. Everything above the port (runtime, core, fault wrapper) is unchanged.
3. **Discovery:** names become addresses in the configuration.
4. **The driver channel** (`read`, `admin`, `fault`, `stats`): becomes the HTTP endpoint plus a small control channel for tests.
5. **Deployment and failure domains:** a machine, a container or a process is the failure domain, and the placement is chosen by us, not by Ray.

Ray must not return through another component. The check is simple: after the boundary, `grep -r ray src/` finds nothing outside comments, and the test that already forbids it in the core (`tests/test_boundaries.py`) is extended to every package.
