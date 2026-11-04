# Survey template

Every system in the state-of-the-art study (SA-02 to SA-05) is analyzed with the same structure and the same questions, so SA-06 can compare them side by side.

This file has three parts: the [source rule](#source-rule), the [comparison criteria](#comparison-criteria) and the [entry skeleton](#entry-skeleton). Copy the skeleton into the survey file of the issue you are working on, one entry per system. Do not change the criteria inside an entry: a change to C1 to C8 is a pull request against this file, because it affects every survey.

## Source rule

Every factual claim links to a source. No source, no claim.

- Tag each claim with `[S<n>]`, where `S<n>` is an entry in the **Sources** section of the same survey.
- A source entry gives the exact location, not just the site: RFC section, documentation page and anchor, paper section, or source file with tag or commit.
- Prefer primary sources (RFCs, official documentation, papers, source code). A blog post or talk is allowed only if its entry says it is a secondary source.
- Separate what the source says from what we conclude:

| Tag | Meaning |
|-----|---------|
| `[S3]` | Published: the source states it. |
| `[inferred: S3, S5]` | Our own reasoning from published facts. Add one sentence with the reasoning. |
| `[measured: <link>]` | Observed in an experiment of this repository. Link the experiment. |

- Record the version surveyed and the access date of every web source. Documentation changes.
- If you cannot find a source for something you believe is true, move it to **Open questions**.
- Managed services (SA-04) are described from public information only. Everything beyond what the provider publishes is tagged `[inferred]`.

## Comparison criteria

Eight fixed criteria. Each has an ID so other documents can refer to it (for example "C2 in the Knot entry"). Every entry answers all eight in its **Criteria summary** table: one line plus a source. The detail goes in the numbered sections.

| ID | Criterion | Question to answer |
|----|-----------|--------------------|
| C1 | Who accepts writes | Which node(s) accept a change: a single primary, an elected leader, any node, or an external system? What happens if a change reaches the wrong node? |
| C2 | Accepted vs. visible | When does the system acknowledge a change to the administrator (accepted) and when can a query observe it (visible), and on which nodes? Can the two differ, for how long, and what bounds the gap? |
| C3 | Consistency | What can a reader observe: linearizable, sequential, eventual or something else? Can a read be stale? Can the reader choose? |
| C4 | Failure and partition behavior | What happens on a node crash, a leader crash and a network partition? Which side keeps serving reads and which keeps accepting writes? What does it give up (availability or consistency)? |
| C5 | Node recovery | How does a node that was down, or a new node, catch up (log replay, snapshot, full transfer)? What does it answer while catching up, and how does it know it is done? |
| C6 | Idempotency | How is a retried or duplicated operation handled (operation IDs, serial comparison, naturally idempotent operations)? What can the administrator not know after a timeout? |
| C7 | Admin security | How are administrative changes authenticated and authorized, protected in transit, audited and protected against replay? How do nodes authenticate each other? |
| C8 | Observability | What metrics, logs and status endpoints expose role, health, replication lag and the zone version or serial? |

If a criterion does not apply to a system, write `Not applicable` and say why in one sentence. Never leave it empty.

## Entry skeleton

Copy everything inside the block, one entry per system.

```markdown
# <System name>

| Field | Value |
|-------|-------|
| Type | authoritative DNS server / managed DNS service / replicated store / protocol or algorithm |
| Version surveyed | <version or date> |
| Author | <name> |
| Reviewer | <name> |

## 1. Summary

What it is, what problem it solves and why it matters for P18, in two to five sentences.

## 2. Architecture

Components, the role of each node and where each piece of state lives (who owns it). Add a diagram if it helps.

## 3. Replication

What is replicated (zone, log, snapshot), between which nodes, synchronously or asynchronously, and how the copies are kept in agreement.

## 4. Flow of a change

Numbered steps from the administrator issuing a change until queries return it. Mark the step where the change is **accepted** and the step where it becomes **visible**, on each node.

## 5. Behavior under failure

For each scenario: what the system does and what a client observes. Write `Not applicable` plus the reason if the scenario cannot happen in this system.

| Scenario | What happens | What clients observe |
|----------|--------------|----------------------|
| Replica crash | | |
| Leader or primary crash | | |
| Crash in the middle of a change | | |
| Network partition (describe both sides) | | |
| Lost, duplicated or delayed messages | | |
| Node returning after a long absence | | |
| Retry of an administrative operation | | |
| Two concurrent administrative changes | | |

## 6. Criteria summary

| ID | Criterion | Answer (one line) |
|----|-----------|-------------------|
| C1 | Who accepts writes | |
| C2 | Accepted vs. visible | |
| C3 | Consistency | |
| C4 | Failure and partition behavior | |
| C5 | Node recovery | |
| C6 | Idempotency | |
| C7 | Admin security | |
| C8 | Observability | |

## 7. What this teaches us for P18

Each item names the criterion it relates to and the reason.

- **Adopt:** ...
- **Discard:** ...
- **Open question:** ...

## 8. Open questions

Things we believe but could not source, and things we could not find out.

## 9. Sources

- [S1] Title, author or organization. Exact location (section, anchor or file). Version or tag. URL. Accessed YYYY-MM-DD. Primary or secondary.
```

## Review checklist

The reviewer checks, before approving the pull request:

- [ ] Sections 1 to 9 are present and none is empty.
- [ ] All eight criteria (C1 to C8) are answered, or marked `Not applicable` with a reason.
- [ ] Every factual claim has a tag, and every `[S<n>]` exists in **Sources** with an exact location.
- [ ] Inferred and measured statements are tagged as such and not presented as published facts.
- [ ] Section 4 shows where the change is accepted and where it becomes visible.
- [ ] Section 7 gives at least one concrete lesson for P18.
