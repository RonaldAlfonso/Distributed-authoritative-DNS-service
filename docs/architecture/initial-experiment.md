# Initial experiment: calls in flight when a Ray actor dies

| Field | Value |
|-------|-------|
| Status | Delivered with Phase 1 (1 December 2026). The prediction (section 3) was written before the first run. The results (sections 4 and 5) were added after it and do not change it |
| Scope | Phase 1 artifact 5 of the course ("initial experiment"). Ray 2.60, one machine |
| Author | Camilo Humberto Pérez Fleita |
| Reviewer | Ronald Alfonso Pérez (pull request #105) |
| Related | [middleware dependency map](ray-dependency-map.md) section 5 (the row "a call in flight when the actor dies: not measured"), [prototype results](prototype-results.md) sections 2 and 3, [architecture](architecture.md) section 4.4 |
| Code | `src/p18/adapters/experiment_inflight.py` (`python -m p18.adapters.experiment_inflight`; `--hold` and `--max-restarts` for the extra runs of sections 4 and 6) |

## 1. Why this experiment

The earlier measurements say what happens to **state** (an actor that restarts has an empty memory) and to **later calls** (`ActorUnavailableError` for about 1.1 s, then they work). They do not say what happens to a call that is **already running or already sent** when the process dies. That is the case that decides how a client must treat a timeout or an error from a write, and it is the place where Ray's retry setting (`max_task_retries`) matters. The service sets it to 0. This experiment checks what that setting does and what it would do at the other value, so that the choice is observed and not assumed. It is the last open item of section 3 of the prototype results and the row marked "not measured" in section 5 of the dependency map.

## 2. Record of the experiment

| Item | Content |
|------|---------|
| **Scenario** | A node-like actor, created with the options of our `NodeActor` (`max_restarts=-1`, `max_concurrency=32`, `num_cpus=0.25`), receives 30 calls at once. The process is killed 0.5 s later. Then the client keeps calling it for 8 s |
| **Workload** | Each call is a write that appends its operation ID and the process ID to a file with `fsync`. Three kinds of call: **control** (does the write at once and returns, so it is finished before the kill), **before** (waits 1.5 s, then writes: the effect has not happened at the kill) and **after** (writes at once and then waits 1.5 s before returning: the effect has happened at the kill but the reply has not been sent). Ten calls of each kind. Also 5 calls with no `ray.get`, like `deliver.remote(frame)`, sent right after the kill |
| **Claim under test** | With `max_task_retries=0`, Ray never executes a call twice and never hides a failure, but a client cannot tell from the error whether the effect happened. At `max_task_retries=-1` Ray executes the call again on the new process |
| **Configuration** | Two kill methods (`ray.kill(no_restart=False)`, which is what `RayCluster.kill` does, and `SIGKILL` to the worker process, which is a crash) times two values of `max_task_retries` (0, ours, and -1, the counterfactual). 5 trials of each combination, a new actor in each. One machine, one Ray runtime, so one failure domain |
| **Fault trigger** | 0.5 s after the 30 calls were sent |
| **Evidence collected** | For each call: the exception type or the value, the time from the send to the outcome. The file of effects (lines per operation ID, with the PID that wrote them). For each call after the kill: its time and outcome until the first success. The PID before and after |
| **Prediction** | Section 3, written before the first run |
| **Observed result, conclusion, remaining uncertainty** | Sections 4 and 5, after the runs |

## 3. Prediction (before the first run)

I predict this, from the earlier measurements and from reading Ray's documentation. The ones I am less sure of are marked.

| # | Prediction |
|---|------------|
| P1 | **`max_task_retries=0`, every kill method.** Each call of the kinds *before* and *after* ends in an exception at the client. None returns a value and none is executed again: every operation ID has at most one line in the file. The *control* calls return normally |
| P2 | **The effect is invisible in the error.** Of the *after* calls, all have exactly one line in the file and an exception at the client. This is the lost response after a successful effect, and it happens at the level of Ray, before any of our protocol. The *before* calls have no line |
| P3 | **Exception type.** With `ray.kill` the in-flight calls raise `ActorDiedError`. With `SIGKILL` they raise `ActorUnavailableError` or `ActorDiedError` (**not sure which**). Both are subclasses of `RayActorError` |
| P4 | **Time to the error.** In-flight calls fail within 0.5 s of the kill with `ray.kill`, and within about 1.1 s with `SIGKILL`, the time Ray took to notice earlier (**not sure** it is the same for a call in flight) |
| P5 | **Calls after the kill.** They raise `ActorUnavailableError` while the actor restarts, and the first one that returns a value does so between 1 s and 3 s after the kill, from a **new PID** |
| P6 | **Fire and forget.** `.remote()` does not raise at the caller when the actor is down. None of the 5 calls without `ray.get` ever writes a line, not even after the restart |
| P7 | **`max_task_retries=-1` (counterfactual).** Ray executes the in-flight calls again on the new process: the *before* and *after* calls end with a value some seconds after the kill. The *after* calls have **two lines** each, written by two different PIDs (**less sure** that this holds for `ray.kill` as well as for `SIGKILL`) |

If P1 and P2 hold, the consequence for the design is that the delivery of a call in flight is at most once and the client learns nothing about the effect, so the outcome *unknown* of the contract, resolved by the operation ID, is a necessary consequence of the runtime and not a choice. If P7 holds, turning Ray's retry on would give at-least-once delivery of administrative writes with no protection against duplicates, and the setting of 0 is correct.

## 4. Results

Run of 2026-11-27, 5 trials of each of the four combinations (20 trials; 30 calls in each, and about 40 later calls). Every number below is from `python -m p18.adapters.experiment_inflight --trials 5`. The kinds are those of section 2: *control* finished before the kill, *before* had not written when the process died, *after* had written and had not replied.

| Kill | `max_task_retries` | Trials | Kind | Calls | What the client saw | Lines in the file (number of lines: calls) | Calls written by two PIDs | Time of the error after the kill, s (min / median / max) | Time of the value after the kill, s |
|---|---|---|---|---|---|---|---|---|---|
| ray_kill | 0 | 5 | control | 50 | value: 50 | 1: 50 | 0 | - | 0.05 / 0.05 / 0.05 |
| ray_kill | 0 | 5 | before | 50 | ActorUnavailableError: 50 | 0: 50 | 0 | 1.16 / 1.54 / 2.02 | - |
| ray_kill | 0 | 5 | after | 50 | ActorUnavailableError: 50 | 1: 50 | 0 | 1.16 / 1.54 / 2.02 | - |
| ray_kill | -1 | 5 | control | 50 | value: 50 | 1: 50 | 0 | - | 0.05 / 0.05 / 0.05 |
| ray_kill | -1 | 5 | before | 50 | value: 50 | 1: 50 | 0 | - | 2.17 / 2.22 / 2.52 |
| ray_kill | -1 | 5 | after | 50 | value: 50 | 2: 50 | 50 | - | 2.17 / 2.22 / 2.52 |
| sigkill | 0 | 5 | control | 50 | value: 50 | 1: 50 | 0 | - | 0.05 / 0.05 / 0.05 |
| sigkill | 0 | 5 | before | 50 | ActorUnavailableError: 50 | 0: 50 | 0 | 1.11 / 1.51 / 1.87 | - |
| sigkill | 0 | 5 | after | 50 | ActorUnavailableError: 50 | 1: 50 | 0 | 1.11 / 1.51 / 1.87 | - |
| sigkill | -1 | 5 | control | 50 | value: 50 | 1: 50 | 0 | - | 0.05 / 0.05 / 0.05 |
| sigkill | -1 | 5 | before | 50 | value: 50 | 1: 50 | 0 | - | 2.12 / 2.14 / 2.48 |
| sigkill | -1 | 5 | after | 50 | value: 50 | 2: 50 | 50 | - | 2.12 / 2.14 / 2.48 |

| Kill | `max_task_retries` | Calls after the kill (outcomes) | First success after the kill, s (min / median / max) | Trials where the PID changed | Calls with no `ray.get` (sent / raised at the caller / written) |
|---|---|---|---|---|---|
| ray_kill | 0 | ActorUnavailableError: 15, value: 185 | 0.05 / 0.05 / 0.86 | 2 of 5 | 25 / 0 / 25 |
| ray_kill | -1 | value: 200 | 0.05 / 0.05 / 0.76 | 2 of 5 | 25 / 0 / 26 |
| sigkill | 0 | ActorUnavailableError: 19, value: 181 | 0.66 / 0.86 / 0.86 | 5 of 5 | 25 / 0 / 0 |
| sigkill | -1 | value: 200 | 0.61 / 0.66 / 0.76 | 5 of 5 | 25 / 0 / 25 |

Commit `7e8d1ac0b5`, Python 3.10.12, Ray 2.60.0, Linux-6.8.0-149-generic-x86_64-with-glibc2.35, load average 2.8, 2.3, 2.1.

Two further runs of 3 trials each, with `--methods sigkill --retries 0` and `--hold 0.5` and `--hold 3.0` (the wait of the *before* and *after* calls), put the error of the in-flight calls at 1.4 to 1.7 s and at 1.4 to 1.9 s after the kill, against 1.1 to 1.9 s with the default of 1.5 s. The time of the error does not depend on how long the call was going to take.

Also seen: with `max_task_retries=-1` Ray logs, for each call, "Task Writer.write failed. There are infinite retries remaining, so the task will be retried", and with SIGKILL it logs that the worker "unexpectedly exits with a connection error".

### 4.1 Prediction against observation

| # | Prediction | Observed | Verdict |
|---|------------|----------|---------|
| P1 | With `max_task_retries=0` every *before* and *after* call ends in an exception, none returns a value, none is executed twice | 100 of 100 *before* and 100 of 100 *after* calls (both kill methods) ended in an exception. No operation ID has more than one line. The 100 *control* calls returned | **Holds** |
| P2 | An *after* call has one line and an exception; a *before* call has no line | 100 of 100 *after* calls: one line and an exception. 100 of 100 *before* calls: no line and an exception | **Holds** |
| P3 | `ray.kill` raises `ActorDiedError`; SIGKILL raises `ActorUnavailableError` or `ActorDiedError` | Every one of the 200 errors, with either method, is `ActorUnavailableError`. `ActorDiedError` never appeared | **Wrong for `ray.kill`**; the SIGKILL part was left open. `ActorDiedError` needs Ray to record the actor as DEAD, which it never does while restarts are left: section 6 |
| P4 | The error arrives within 0.5 s of the kill with `ray.kill` and about 1.1 s with SIGKILL | It arrives **1.1 to 2.0 s** after the kill with both methods (median 1.5 s), at one instant for all the calls of a trial, and the time does not depend on the length of the call. It arrives **after** the restarted actor already answers new calls (first success at 0.66 to 0.86 s) | **Wrong**: later than predicted, and the same for both methods. Explained in section 6: a grace period of 1 s plus a timer of 1 s |
| P5 | Calls after the kill raise `ActorUnavailableError` while the actor restarts, and the first value comes 1 to 3 s after the kill, from a new PID | With SIGKILL the calls sent in the first 0.6 s after the kill raised `ActorUnavailableError` (19 of 200 calls), and the first value came **0.66 to 0.86 s** after the kill, from a new PID in 5 of 5 trials. The unavailable window is shorter than predicted | **Partly**: the errors and the new PID hold, the 1 to 3 s does not |
| P6 | `.remote()` does not raise when the actor is down, and no call without `ray.get` is ever written | Nothing was raised at the caller (0 of 100). After SIGKILL none of the 25 was written, as predicted. After `ray.kill` **25 of 25 were written**, by the old process: `ray.kill` returns before the process is gone: calls sent within about 2 ms of it were still served, and calls sent 200 ms later already failed | **Holds for a crash, wrong for `ray.kill`** |
| P7 | With `max_task_retries=-1` Ray executes the in-flight calls again on the new process, and the *after* calls have two lines from two PIDs | All 200 *before* and *after* calls returned a value, 2.1 to 2.5 s after the kill. 100 of 100 *after* calls have two lines from two different PIDs, with `ray.kill` as well as with SIGKILL. The calls with no `ray.get` were also run on the new process (25 written with SIGKILL, 26 with `ray.kill`: one was run twice) | **Holds**, including for `ray.kill` |

## 5. What it shows

**What Ray did, and what our code must do.**

1. **At most once, and no information about the effect.** With the setting we use (`max_task_retries=0`) Ray delivers a call at most once and tells the caller only that the actor was unavailable. The error is the same whether the write was never done (*before*) or done and not acknowledged (*after*): 100 of 100 in each case, with the same exception. The caller cannot tell them apart. So the outcome *unknown* of the [behavioral contract](behavioral-contract.md), resolved by `GET /v1/ops/{id}` or by resending the same operation ID, is a consequence of the runtime and not a design choice, and the deduplication table (guarantee C4) is what makes the resend safe. This is the lost response after a successful effect (course scenario F8), obtained without injecting anything.
2. **The error is late.** The caller waits 1.1 to 2.0 s to learn that a call failed, while the restarted actor is already answering other calls. A client timeout shorter than that turns a definite error into an Unknown. The administrative write timeout must be well above it, and a client must not conclude "the node is dead" from a slow answer.
3. **Turning Ray's retry on would add at-least-once delivery with duplicates.** At `max_task_retries=-1` every in-flight call ends with a value, and a write that had already been done is done a second time by the new process (100 of 100). For administration the operation ID would make that harmless, but the same setting also holds the frames sent while the node is down and delivers them to the new process after the restart (25 of 25 with SIGKILL), which breaks the assumption of the transport that a frame to a dead node is lost ([architecture](architecture.md) section 4.4). The setting of 0 is right, and now it is observed and not only chosen.
4. **`ray.kill` is not a crash.** It is asynchronous by a few milliseconds: calls sent within about 2 ms of it were still served by the old process, in 3 of 5 trials with each setting (the ones sent 200 ms later already failed). For fault injection, SIGKILL of the worker is the faithful crash. The scenarios of the prototype use `ray.kill` through `RayCluster.kill`, which injects a crash that comes a little late and is not sharp. In Phase 2 the injector kills the process.
5. **The sender is not told.** A call with no `ray.get` to a dead actor raised nothing at the caller in 100 of 100 cases. The protocol must infer a dead peer from silence, as it does (heartbeats, election timeout, leases).

**Answer for the exit gate (question 5).** Observed: the loss of the response and its lateness, the duplicate from the retry, and the asynchronous `ray.kill`. The delay of 1.1 to 2.0 s was first an open question and is now explained and tested (section 6): a grace period of 1 s that Ray waits for the cause of the death, checked on a 1 s timer. Still assumed: that the same holds in other versions of Ray, and on more than one machine.

**Remaining uncertainty.** One machine, one Ray runtime and one version (2.60.0), so one failure domain. The two internal settings of section 6 are not part of Ray's public interface. Five trials of each combination, and a kill at 0.5 s into the run. The actor is threaded (`max_concurrency=32`), as ours is. Not tried: an actor that dies by itself with an exception or by the memory limit, a kill of the node that hosts the control service, and calls in flight across more than one machine.

## 6. Why `ActorUnavailableError`, and why 1.1 to 2.0 s

The two predictions that failed (P3 and P4) were investigated with three sources: the logs of Ray's own components for one trial (SIGKILL, `max_task_retries=0`), the source of Ray 2.60.0 (tag `ray-2.60.0`: `src/ray/core_worker/task_submission/actor_task_submitter.cc`, `src/ray/core_worker/core_worker.cc`, `src/ray/common/ray_config_def.h`), and runs that change one setting at a time. The logs are in `/tmp/rt/session_latest/logs` of each run (`python-core-driver-*.log`, `gcs_server.out`, `raylet.out`).

### 6.1 Timeline of one trial

Times are from the logs of one run. The log does not record the moment of the SIGKILL, which is a few tens of milliseconds before the first line.

| Time | Component | Event |
|------|-----------|-------|
| 58.480 | GCS, driver | The actor was created and is ALIVE |
| 58.988 | raylet | `DisconnectClient`: the worker is gone |
| 58.989 | GCS | "Worker exits, type=SYSTEM_ERROR". "Actor is failed ... need_reschedule = 1, remaining_restarts = -1, num_restarts = 0": the actor is **not dead**, it will be restarted |
| 58.990 | driver (core worker) | For each call in flight: "PushActorTask failed because of network error, this task will be stashed away and waiting for Death info from GCS", with `ACTOR_UNAVAILABLE`, "Connection reset by peer". **The caller is not told yet** |
| 58.991 | driver | Notification from GCS: the actor state is `RESTARTING` |
| 58.993 | raylet | A new worker process is started |
| 59.428 | driver | Notification from GCS: the actor is `ALIVE` again, at a new address (0.44 s after the failure) |
| 60.043 | driver | "Task failed: RpcError ... Connection reset by peer" for all the stashed calls at once. **Now the `ray.get` of the client raises** |

So Ray noticed the death in about 10 ms and had the new process serving 0.44 s later. The 1.1 s is not the time to detect the failure. It is the time to tell the caller.

### 6.2 The mechanism, in Ray's code

1. **A failed push is a temporary failure.** In `ActorTaskSubmitter::HandlePushTaskReply`, when the push fails because of the network and the actor is not recorded as DEAD, the error is built as `ACTOR_UNAVAILABLE`, with the comment "The actor may or may not be dead, but the request failed. Consider the failure temporary".
2. **The caller is told after a grace period.** With no retries left, the call is not failed. It goes to `wait_for_death_info_tasks_` with a deadline of now plus `timeout_ms_task_wait_for_death_info`, **1000 ms by default**. The comment on that setting says why: if the actor dies Ray wants to report the **cause**, and for "tasks that can't be sent because of network error, we'll never receive a DEAD notification, in this case we'll wait for a fixed timeout value and then mark it as failed".
3. **A restartable actor is never DEAD.** For an actor with restarts left, GCS publishes `RESTARTING` and not `DEAD`, so the death information never arrives. The grace period always runs to its end, and the error stays `ACTOR_UNAVAILABLE`. **This is P3**: `ActorDiedError` needs the DEAD state. With `max_restarts=0` GCS publishes DEAD at once, the caller finds `is_actor_dead` and fails the call immediately with the cause (`ActorDiedError` in 5 to 6 ms, as the prototype results saw).
4. **The deadline is checked on a clock tick.** `CoreWorker::InternalHeartbeat` calls `CheckTimeoutTasks()` every `core_worker_internal_heartbeat_ms`, **1000 ms by default**. A stashed call fails at the first tick after its deadline, so between 1000 and 2000 ms after the failure, according to the phase of the tick. **This is P4.** The phase is set by the moment the driver started: the driver was initialized at `:58.04` (its log), and the failures come at `:00.043`, two ticks later. All the calls stashed before the same tick fail at the same instant, which is what the runs showed.
5. **Calls sent while the actor is restarting go the same way.** `SendPendingTasks` fails a call submitted while the actor is RESTARTING with an `IOError("The actor is restarting")` (the `fail_if_actor_unreachable` path), and that error is handled by the same function, so it also waits for the grace period and the tick. In the trial above, the calls sent 0.0, 0.2 and 0.4 s after the kill (all before the actor was ALIVE at 0.44 s) failed at 1.109, 2.061 and 2.061 s, which are their deadlines (1.0, 1.2, 1.4 s) rounded up to the ticks at 1.1 and 2.06 s. The calls sent from 0.6 s on succeeded. This is P5. That the failure of these calls goes through this path is inferred from the code and the timing, not seen in a log line.

### 6.3 Test: change one setting at a time

`sigkill`, `max_task_retries=0`. The settings are internal environment variables of Ray (`RAY_<name>`), set in the driver before `ray.init`.

| Change | Error | Time of the error after the kill, s | Trials |
|--------|-------|-------------------------------------|--------|
| None (defaults: grace 1000 ms, tick 1000 ms) | `ActorUnavailableError` | 1.11 to 1.87 | 5 |
| `timeout_ms_task_wait_for_death_info=3000` | `ActorUnavailableError` | 3.07 to 3.28 | 4 |
| `timeout_ms_task_wait_for_death_info=500` | `ActorUnavailableError` | 1.05 to 1.23 | 4 |
| `timeout_ms_task_wait_for_death_info=100` | `ActorUnavailableError` | 0.12, 0.14, 1.05, 1.08 | 4 |
| `core_worker_internal_heartbeat_ms=100` | `ActorUnavailableError` | 1.06 to 1.11 | 4 |
| both at 100 | `ActorUnavailableError` | 0.12 to 0.25 | 4 |
| `--max-restarts 0` | **`ActorDiedError`** | 0.005 to 0.006 | 3 |

The model of 6.2 predicts each row: the error comes at the first tick after the failure plus the grace period. A longer grace moves it by the same amount (3 s). A shorter tick removes the spread of the default (1.0 to 2.0 s becomes 1.06 to 1.11 s). With a grace of 100 ms the error comes either at the next tick, soon after, or a whole period later, which is the 0.12 and 1.05 of the 100 ms row. Without restarts the error is immediate and of another type.

### 6.4 What it means

- **Ray's detection is fast. Its notification is not.** The delay is a deliberate wait for more evidence before telling the caller, plus the granularity of a timer. The caller is held for a second and often two, while the restarted actor already answers.
- **The type of the error says nothing about death.** `ActorUnavailableError` means "may or may not be dead". It is what a caller gets for a node that was restarted a moment ago and for one that is gone for good, as long as Ray has restarts left. The service must not conclude anything from it, and it does not: the frames to the other nodes have no `ray.get`, and the driver treats any exception from a status call as "down".
- **The settings are internal, and the service does not use them.** They are not part of Ray's public interface and may change. Lowering them would shorten the wait on this machine. Nothing in the service depends on it, and the experiment does not recommend it.
- **For Phase 2 this is a design question, not a Ray detail.** Without Ray, a connection that resets is noticed at once, and **what to tell the caller, and when,** is ours to decide: a bound on how long a client waits, what it is told, and what it may do next. The contract already answers the last part: the outcome of a write whose answer did not come is *unknown*, and the client resolves it with the operation ID.

**Limits of this investigation.** Ray 2.60.0 and one machine. The source was read at the tag of the installed version, and the timeline comes from the logs of one trial. The default of `fail_if_actor_unreachable` was not read: the behavior in 6.2 point 5 is what the timing shows. The moment of the kill is not in any log, so the intervals of 6.1 are from the first log line and not from the kill.
