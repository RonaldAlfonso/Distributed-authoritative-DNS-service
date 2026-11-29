# Prototype results

| Field | Value |
|-------|-------|
| Issue | ST-02 (throwaway prototype), WP0.2 of the [work plan](../schedule.md) |
| Date | 2026-11-15 |
| Environment | Linux 6.8, Python 3.10.12, Ray 2.60.0 installed from PyPI, 20 CPUs, 15 GB RAM, machine under load. Ray was started with `num_cpus=4` |
| Status | Measured on one machine. The code of both experiments is throwaway and is not in the repository |

Statements tagged **[measured]** were observed in these experiments. Nothing here was tested on more than one machine.

## 1. The codec against `dig`

**Question.** Does a real client understand the bytes produced by the codec (component C1)?

**Method.** A throwaway UDP server on `127.0.0.1` decoded each query with `decode_message`, built a reply with `encode_message` and sent it back. Three queries were made with `dig +noedns +norecurse`: an A record, an NS record and a name that does not exist (answered with NXDOMAIN and the zone SOA in the authority section).

**Result [measured].**

- `dig` printed the three answers with the expected header (`qr aa`, status `NOERROR`, `NOERROR`, `NXDOMAIN`), the A and NS records, and the SOA with all its fields.
- The NS target and the SOA names were written with compression and `dig` read them correctly.
- The server received exactly the three questions that were sent.

**What it does not show.** Queries with EDNS(0), TCP, truncation and unusual types were not tested. Those belong to WP1.4 and WP1.5.

## 2. Ray actors when a node dies

**Question.** What does Ray keep and what is lost when the process of a node-actor is killed? This turns the assumptions A2 and A3 of the [component map](component-map.md) into measurements.

**Method.** Five actors, each holding a small list as its state ("zone"), each started in its own Ray worker. The process of one actor was killed with `kill -9`. The experiment ran twice: with `max_restarts=0` and with `max_restarts=2`.

**Results [measured].**

| Observation | Result |
|-------------|--------|
| Ray start | 5.9 s |
| Start of 5 actors with state | 1.3 s and 2.5 s in the two runs; each actor ran in a different process |
| `kill -9` with `max_restarts=0` | Every later call raised `ActorDiedError` at once. The actor never came back |
| `kill -9` with `max_restarts=2` | The first call after the kill raised `ActorUnavailableError` after 1.1 s. The next call succeeded on a **new process** |
| State of the restarted actor | **Empty.** The zone held before the kill was lost |
| Other actors | Not affected. Calls to a neighbor still returned its state |

**Consequences for the design.**

- The assumption "Ray restarts a dead actor but not its state" is confirmed. Zone state has to come from our own persistence (C6, A5), so layer L2 is needed even in the first delivery. This informs decision D3 of the component map.
- A restarted actor starts blank. The core must therefore treat "I just restarted with no state" as a normal state of the node (C4) and catch up (C5) before answering authoritatively.
- A caller sees a short window of `ActorUnavailableError` during the restart. The caller needs a bounded retry.

**Other findings.**

- Ray refused to start in the project folder because its socket path exceeds the 107-byte limit of Unix sockets: `AF_UNIX path length cannot exceed 107 bytes`. The path of this repository on the author's machine contains spaces and is long. Ray's temporary directory must be set to a short path (`RAY_TMPDIR`) for local runs. Setup instructions should say so.
- Ray printed a warning that the disk holding its temporary directory was more than 95% full. This is a property of the machine used here, not of Ray.

**What it does not show.**

- Behavior in a real multi-node cluster. All five actors shared one machine, one failure domain (decision D8).
- Death of the node that hosts the control service (GCS), network partitions, and calls that were in flight when the actor died.
- Behavior under the CPU limit of a team member's laptop. The experiment used four CPUs on a loaded machine.

## 3. Open items

- Repeat the Ray experiment with a call in flight at the time of the kill, to see whether Ray retries it and how that interacts with idempotent operations (DS-03). **Done 2026-11-27:** see the [initial experiment](initial-experiment.md).
- Decide the bounded retry policy once the transport (decision D2) is chosen.
