# Golden vectors (T1)

Byte-level cases shared by the Python and the Go versions. There are twelve sets, each with a script that writes it and fails with `--check` when it is out of date:

| File | What it fixes | Described in |
|------|---------------|--------------|
| `vectors.json` | DNS answers to queries against `example.test.zone` | This file |
| `frames.json` | Frames of the inter-node protocol | `frames.md` |
| `auth.json` | Signed administrative requests and answers (DS-03 8.2) | `auth.md` |
| `raft-traces.jsonl.gz` | Every call on a Raft node in ten seeded chaos runs, with what crossed its boundary, for `native/internal/raft` to replay | The docstring of `build_raft_traces.py` |
| `core-cases.jsonl.gz` | Names, DNS messages, rdata, operations, runs of the state machine and snapshots, most of them damaged on purpose, with what the Python core gave, for `native/internal/state` to replay | The docstring of `build_core_cases.py` |
| `store-traces.jsonl.gz` | Runs of the store with power cuts, damaged files and recoveries, with the bytes of every file after each step, and damaged copies of the files read as each format, for `native/internal/store` to replay | The docstring of `build_store_traces.py` |
| `node-traces.jsonl.gz` | Every call of the node simulator on a node core in five chaos runs (partitions, power cuts, retries, batches, reads, snapshots), with the actions it returned, for `native/internal/node` to replay | The docstring of `build_node_traces.py` |
| `masterfile-cases.jsonl.gz` | Zone files (most of them damaged on purpose) and single names, rdata values and times in master-file text, with what `masterfile.py` gave, for `native/internal/zone` to replay | The docstring of `build_masterfile_cases.py` |
| `resolver-cases.jsonl.gz` | Queries (clean, noisy, damaged and random) asked over UDP and TCP of views in every regime, with the bytes `resolver.py` answered, for `native/internal/resolver` to replay | The docstring of `build_resolver_cases.py` |
| `admin-cases.jsonl.gz` | Request bodies, key files, signed requests, HTTP heads, audit records and audit files (most of them damaged on purpose) and zones as the interface shows them, with what `admin.py`, `auth.py`, `audit.py` and `httpwire.py` gave, for `native/internal/admin` to replay | The docstring of `build_admin_cases.py` |
| `endpoint-cases.jsonl.gz` | Requests, signed and not, clean and damaged, sent in order to the administrative endpoint in front of a scripted node, with the exact answers (the metrics document of `observability.py` among them), the calls to the node and the audit lines of `admin_http.py` and `audit_log.py`, and the JSON, path and UTF-8 helpers of the answers, for `native/internal/adminhttp` to replay | The docstring of `build_endpoint_cases.py` |
| `audit-rotation.json` | Audit records written into files of a set size, with the writer reopened along the way, and the bytes of every audit file before and after a power cut, then sets of audit files (most of them damaged on purpose) with what `audit.py` reported, for `native/internal/adminhttp` and `native/internal/admin` to replay | The docstring of `build_audit_rotation.py` |

## DNS answers

Byte-level cases of the DNS conformance plan (`docs/testing/test-plan.md` section 4.1). A node must give exactly these answers.

- `example.test.zone` is the zone every vector is asked against, in master-file form.
- `vectors.json` has the list `vectors`. Each vector has:
  - `id`, `behavior`, `description`: the test plan case.
  - `transport`: `udp` or `tcp`. Over TCP the bytes below are framed by the caller with a two-octet length.
  - `query`: the query message as hex.
  - `response`: the exact response message as hex, or `null` when the node must stay silent.
  - `expect`: what the case requires, written by hand. `rcode` is the full RCODE including the OPT extension. `flags` lists the bits among `qr aa tc ra`. `counts` is `[qd, an, ns, ar]`. `answer`, `authority` and `additional` are records in master-file style (`name ttl IN TYPE rdata`), without OPT records.
  - `dig`: how to ask the same question with `dig`, or `null` when `dig` cannot send it.
- `build.py` writes both files. `PYTHONPATH=src python3 tests/golden/build.py --check` fails if they are out of date.

**What the bytes are.** The `response` bytes were produced by the Python resolver and frozen, then reviewed against `expect` and against `dig`. They catch changes. They do not prove the Python resolver right, and a Go node may differ in ways that are still correct, for example the order of record sets in the same section or compression. A Go runner should first check `expect`, and treat a difference in `response` as something to review, not as an automatic failure, until the team decides the bytes are normative.
