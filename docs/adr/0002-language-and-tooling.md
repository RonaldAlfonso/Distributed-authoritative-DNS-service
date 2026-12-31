# ADR 0002: Language, delivery plan and portable architecture

| Field | Value |
|-------|-------|
| Status | **Accepted** and followed: the portable core ran on Ray in Phase 1 and was translated to Go for Phase 2 |
| Date | 2026-11-15 |
| Issue | ST-01 |
| Depends on | none |

## Context

- The course has two deliveries: a first version built **with Ray**, and a later final distributed version. This was reported by a team member from the professor and is not yet in writing. [Open question 1]
- The team decided that the final version is written in **Go**, entirely by the team, with no prebuilt DNS, consensus, RPC or storage components. Use of Go's standard library is assumed, not confirmed. [Open question 3]
- Ray is a middleware that takes over distribution of computation: it decides where Tasks and Actors run, finds them, moves data and reschedules Tasks when a node dies. It is not a database and gives no distributed ACID. Its control state lives in the GCS, which is a critical point (Conference 2, "Ray: qué es", "Ray bajo las 6 dimensiones", "La realidad operativa de Ray").
- Conference 1 presents Ray as a temporary scaffold: "primero sientes la magia, luego la desmontas". The team reads the first delivery as solving the problem with Ray carrying the distribution, and the second as building that part ourselves. This reading is the team's, not the professor's. [Open question 1]
- Ray's official language APIs are Python, Java and C++. No official Go API was found. A third-party project, GoRay, offers Go bindings but still needs the Python Ray SDK, and its maintenance was not verified. Sources: [Ray cross-language docs](https://docs.ray.io/en/master/_sources/ray-core/cross-language.rst.txt), [GoRay](https://github.com/ray4go/go-ray). Checked 2026-11-15 by web search only; confirm against the current official docs. [Open question 2]

The consequence is a language change between deliveries. The goal of this ADR is to make that change a translation of a well-defined core, not a rewrite of the system.

## Decision

1. **Delivery 1:** Python, using Ray.
2. **Delivery 2:** Go, without Ray.
3. **Architecture, in both deliveries:** a *portable core* and a *thin Ray adapter*. Ray appears only in the adapter.
4. **Portability rules** (section below) apply from the first line of code.
5. Documents, protocol specification and tests are language-neutral and shared by both deliveries.

### Portable core and adapter

```
dns clients ─UDP/TCP─►  [front end]                     (per delivery)
                            │
                  ┌─────────▼──────────┐
                  │   PORTABLE CORE    │   no Ray, no network, no clock
                  │ DNS codec          │   inside: only data in, data out
                  │ zone store         │
                  │ query resolution   │
                  │ node state machine │
                  └─────────▲──────────┘
                            │ ports (interfaces)
        ┌───────────────────┴────────────────────┐
  Delivery 1: Ray adapter                  Delivery 2: own implementation
  Actor wraps a core object                goroutines + own transport,
  Ray places, finds, supervises            own membership and failure detection
```

Ports are the abstract transport, clock, storage and timer interfaces already required by AR-01 (an abstract transport replaceable by a network simulator).

The node state machine is a function from `(state, event)` to `(new state, actions)`. Time and messages are events; sends, timers and disk writes are actions. The adapter or runtime executes the actions. This keeps the core deterministic and testable without Ray or sockets.

### Portability rules

| ID | Rule | Reason |
|----|------|--------|
| P1 | The core never imports Ray. A check in the tests fails if it does. | Keeps Ray replaceable |
| P2 | The wire format between nodes and the DNS format are specified byte by byte in `docs/`. Implementations follow the specification. | The same specification serves both languages |
| P3 | Anything that crosses an adapter boundary is `bytes` in our format. Python objects are not the protocol. | Ray would otherwise define our protocol |
| P4 | Field numbers of our messages are never reused or removed once released. | Schema evolution (Conference 4) |
| P5 | Fixed-width integers are explicit. The SOA serial is a 32-bit value compared with RFC 1982 arithmetic, implemented with masks in Python. | Python integers do not overflow, Go's do |
| P6 | Domain names are bytes with case-insensitive comparison, never plain strings. | DNS names are binary strings (RFC 2181 section 11) |
| P7 | Errors are returned values in the core. Exceptions are not used for control flow. | Maps directly to Go |
| P8 | Core types are plain typed records. No dynamic dictionaries as messages. | Maps directly to Go structs |
| P9 | The core has no threads, locks or async. Concurrency belongs to the adapter. | The concurrency models differ (Actors vs goroutines) |
| P10 | Tests are black box: golden vectors (query bytes to expected response bytes), `dig` conformance, and failure scenarios as data files run by an external runner. The fault injector is a separate UDP/TCP proxy. | The same tests validate both deliveries |

### What carries over and what does not

| Carries over unchanged | Translated line by line | Rebuilt |
|------------------------|-------------------------|---------|
| All documents (state of the art, requirements, semantics, ADRs) | Core: DNS codec, zone store, query resolution, state machine | Concurrency model (Actors to goroutines) |
| Wire format specification | | Node discovery and membership (Ray GCS to our own) |
| Golden vectors, scenario files, `dig` cases | | Failure detection and recovery supervision |
| Fault injector proxy | | Persistence glue |

The translated core is accepted when it passes the same golden vectors and scenarios as the Python core.

## Options considered

| Option | Verdict | Why |
|--------|---------|-----|
| A. Everything in Python with Ray, then rewrite everything in Go | Rejected | Throws away the design effort and tests; every piece is written twice |
| B. Go for the codec, zone store and UDP/TCP server from the start; Python with Ray only launches and supervises Go processes | Plan B | Least duplicated code, but Ray becomes a launcher instead of the base of the logic. Needs the professor to accept it as "the Ray version" |
| C. Everything in Go, using the third-party GoRay bindings | Rejected for now | Third-party, needs the Python SDK, maintenance unverified. Risky for a graded delivery |
| D. Portable core plus thin Ray adapter (this ADR) | **Chosen** | Keeps Ray genuinely central in delivery 1 and makes delivery 2 a translation of the core plus a rebuild of the distribution layer |

Plan B becomes the choice if the professor allows Go in delivery 1.

## Consequences

**Positive**

- Most of the intellectual work (semantics, protocol, tests) is written once.
- The core can be tested in milliseconds without Ray, sockets or a cluster.
- The translation to Go has a precise acceptance test: same vectors, same scenarios.

**Negative and risks**

- The core is written twice (Python and Go). The cost is bounded by keeping it small and free of Ray, Python idioms and concurrency.
- Discipline is needed. A shortcut that uses Ray objects as messages breaks portability. Rule P1 is checked by a test and P3 by review.
- Delivery 1 may expose little of the hard distributed problems, because Ray hides them. The semantics and test documents must not be reduced to match what Ray gives for free.
- A Ray Actor loses its state if it dies, so persistence and recovery of zone state remain our own work in delivery 1 (Conference 2: Ray is not a database).

## Open questions

1. **Delivery rules.** Exact scope and dates of both deliveries, what the first one must demonstrate, and whether the second may use Ray. To ask the professor.
2. **Go and Ray.** Whether "everything in Go" also covers delivery 1, and whether Go with Ray (option B or C) is accepted there.
3. **Dependencies.** Whether third-party libraries are allowed in either delivery, and the exact standard-library use. This includes the cryptographic primitives for admin authentication (DS-03): the proposal is to use the standard library's primitives and design the protocol ourselves.
4. **Tooling, not decided here.** Python version, formatter, linter, CI, test runner, and who owns which module. These are part of ST-01 and need the team's input.

## Follow-ups in other issues

Not applied by this ADR. They change the text of issues owned by the team and need agreement first.

| Issue | Suggested change |
|-------|------------------|
| AR-01 | Define the portable core, the ports and the Ray adapter as the architecture, with the abstract transport as a port |
| DS-03 | Specify the message format byte by byte (rules P2 to P6) |
| TS-01 | Design the tests as black box and language-neutral (rule P10) |
| ST-02 | Schedule both deliveries, with dates, and the translation step between them |
