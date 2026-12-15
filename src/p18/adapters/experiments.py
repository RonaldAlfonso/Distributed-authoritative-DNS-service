"""The experiments of TS-01 section 8.2 that the scenario runners can carry out: EXP-1, EXP-2, EXP-4 and EXP-5.

Each experiment builds scenario objects, runs them on the simulator (level 2) or on real nodes (level 3: the processes of the service, or Ray), reads numbers from the history of every run
(``core/scenario_metrics``) and puts the runs together in a table with the pass threshold of the plan. Nothing is hidden: a run that broke an
invariant or a check is counted and named.

    PYTHONPATH=src python3 -m p18.adapters.experiments exp4 --level 2 --runs 300
    PYTHONPATH=src python3 -m p18.adapters.experiments exp1 --level 2 --runs 20 --nodes 3,5 --duration 120
    PYTHONPATH=src python3 -m p18.adapters.experiments exp2 --level 3 --runs 5 --append docs/testing/results.md     # real processes; --backend ray for the older harness

``--out DIR`` writes ``result.json`` there. ``--append FILE`` adds the result to a results file as a new section with its date, commit and
conditions: results are never replaced (test plan 8.3).

| Experiment | Question                                            | Threshold of the plan                                                       |
|------------|-----------------------------------------------------|-----------------------------------------------------------------------------|
| exp1       | How long from Accepted to visible?                  | idle p99 <= 500 ms, burst of 20 p99 <= 2 s                                  |
| exp2       | How available are answers during failures?          | majority side: no query without an answer; >= 99% authoritative or stale; SERVFAIL only after W |
| exp3       | How long does recovery take?                        | log of up to 1000 entries: p99 <= 4 s (Ray); the snapshot path is reported |
| exp4       | How long is there no leader after the leader dies?  | p99 <= 2.5 s                                                                |
| exp5       | How old can a Stale answer be?                      | at most W + 500 ms                                                          |

EXP-6 and EXP-7 (what administration costs, what one node serves) are in ``experiments_load``: they report numbers and have no threshold.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

from p18.core.scenario import parse_scenario
from p18.core.scenario_metrics import answer_class, leaderless_gaps, metrics, percentiles, stale_ages, visible_delays

from . import run_record

SCENARIOS = Path(__file__).resolve().parents[3] / "docs" / "testing" / "scenarios"
ZONE = "example.test."
WWW = "www." + ZONE
IDLE_P99_MS, BURST_P99_MS, LEADERLESS_P99_MS, STALE_SLACK_MS = 500, 2000, 2500, 500
RECOVERY_P99_MS = 4000
BURST = 20
MAJORITY = {  # the nodes on the side that has the majority (or all that stay up) in each scenario
    "sc-02-leader-crash": ["$follower", "$follower2"],
    "sc-05a-minority-with-old-leader": ["$follower2", "$follower3", "$follower4"],
    "sc-05b-minority-without-leader": ["$leader", "$follower3", "$follower4"],
    "sc-05c-three-nodes-two-and-one": ["$leader", "$follower"],
}


# --- running one scenario ---------------------------------------------------------------------------------------------


BACKEND = "process"  # what level 3 runs on: the processes of the service, or ``ray`` (the older harness)


def run_one(obj: dict, level: int):
    """Run a scenario object at a level and return its report (with ``report.history``)."""
    scenario, error = parse_scenario(obj)
    assert error is None, "%s: %s" % (obj.get("name"), error)
    if level == 3 and BACKEND == "ray":
        from .scenario_ray import run_scenario_ray

        return run_scenario_ray(scenario)
    if level == 3:
        from .scenario_process import run_scenario_process

        return run_scenario_process(scenario)
    from .scenario_sim import run_scenario

    return run_scenario(scenario)


def _setup() -> list:
    return [{"at": 0, "do": "create_zone", "zone": ZONE}]


def _base(name: str, nodes: int, seed: int, end_ms: int, **fields) -> dict:
    return {"name": name, "nodes": nodes, "seed": seed, "end": end_ms, "setup": _setup(), "expect": [{"check": "invariants"}], **fields}


def _file(stem: str) -> dict:
    return json.loads((SCENARIOS / (stem + ".json")).read_text())


def _problems(report) -> list:
    return [v for v in report.violations] + ["%s: %s" % (r.check, r.detail) for r in report.failures() if not r.check.startswith("invariants")]


# --- EXP-1: from Accepted to visible ---------------------------------------------------------------------------------


def exp1_scenario(nodes: int, mode: str, duration_s: int, seed: int) -> dict:
    """One write every 500 ms, an SOA asked of every node every 20 ms; in ``burst`` mode also 20 writes at once at a fifth of the way."""
    faults = []
    if mode == "burst":
        at = duration_s * 200
        faults = [{"at": at, "do": "write", "zone": ZONE, "name": WWW, "value": "10.9.%d.%d" % (i // 250, i % 250), "id": "burst-%d" % i} for i in range(BURST)]
    return _base("EXP-1 %s on %d nodes" % (mode, nodes), nodes, seed, duration_s * 1000, params={"stale_window_ms": 5000},
                 load={"writes_per_s": 2, "queries_per_s": 50, "names": [WWW], "soa_only": True}, faults=faults)


def exp1(level: int, runs: int, nodes=(3, 5), duration_s: int = 30, progress=print) -> dict:
    rows = []
    for size in nodes:
        for mode in ("idle", "burst"):
            delays, everywhere, unreached, problems = [], [], 0, []
            for k in range(runs):
                report = run_one(exp1_scenario(size, mode, duration_s, k + 1), level)
                problems += _problems(report)
                chosen = [d for d in visible_delays(report.history) if d["id"].startswith("burst-" if mode == "burst" else "load-")]
                by_write: dict = {}
                for d in chosen:
                    by_write.setdefault(d["id"], []).append(d["delay_ms"])
                    if d["delay_ms"] is None:
                        unreached += 1
                    else:
                        delays.append(d["delay_ms"])
                everywhere += [max(v) for v in by_write.values() if None not in v]
                progress("exp1 %d nodes %s run %d/%d: %d changes" % (size, mode, k + 1, runs, len(by_write)))
            limit = BURST_P99_MS if mode == "burst" else IDLE_P99_MS
            p = percentiles(delays)
            rows.append({"nodes": size, "mode": mode, "runs": runs, "samples": len(delays), "never_visible": unreached, "problems": problems[:3],
                         "per_node_ms": p, "everywhere_ms": percentiles(everywhere), "limit_p99_ms": limit, "pass": bool(p) and p[99] <= limit and not unreached and not problems})
    return {"experiment": "EXP-1", "question": "How long from Accepted to visible?", "level": level, "duration_s": duration_s, "rows": rows}


# --- EXP-3: how long does recovery take ----------------------------------------------------------------------------------


def exp3_scenario(entries: int, pause_s: int, snapshot: bool, seed: int) -> dict:
    """A group takes ``entries`` writes (100 per second), then a follower is stopped for ``pause_s`` seconds and started again. With ``snapshot``
    the nodes take snapshots and compact the log, so the restart reads a snapshot and the log after it; without, the whole log is read."""
    load_ms = entries * 10
    kill_at = load_ms + 3000  # a moment for the last snapshot and the hint
    restart_at = kill_at + pause_s * 1000
    params = {"stale_window_ms": 5000, **({"snapshot_every": 100, "log_keep": 50, "segment_size": 8192} if snapshot else {"snapshot_every": 10 ** 9})}
    return _base("EXP-3 %d entries, %d s, %s" % (entries, pause_s, "snapshot" if snapshot else "log"), 3, seed, restart_at + 12000, params=params,
                 load={"writes_per_s": 100, "queries_per_s": 5, "names": [WWW], "until_ms": load_ms},
                 faults=[{"at": kill_at, "do": "kill", "node": "$follower"}, {"at": restart_at, "do": "restart", "node": "$follower"}])


def exp3(level: int, runs: int, entries=(100, 1000, 10000), pauses=(2, 10), progress=print) -> dict:
    rows = []
    for count in entries:
        for pause in pauses:
            for snapshot in (False, True):
                times, problems = [], []
                for k in range(runs):
                    report = run_one(exp3_scenario(count, pause, snapshot, k + 1), level)
                    problems += _problems(report)
                    got = metrics(report.history)["recoveries"]
                    if got and got[0]["fresh_after_ms"] is not None:
                        times.append(got[0]["fresh_after_ms"])
                    progress("exp3 %d entries %d s %s run %d/%d" % (count, pause, "snapshot" if snapshot else "log", k + 1, runs))
                p = percentiles(times)
                limited = count <= 1000
                rows.append({"entries": count, "pause_s": pause, "path": "snapshot" if snapshot else "log", "runs": runs, "never_fresh": runs - len(times), "problems": problems[:3],
                             "restart_to_fresh_ms": p, "limit_p99_ms": RECOVERY_P99_MS if limited else None,
                             "pass": bool(p) and not problems and len(times) == runs and (not limited or p[99] <= RECOVERY_P99_MS)})
    return {"experiment": "EXP-3", "question": "How long does recovery take?", "level": level, "rows": rows}


# --- EXP-4: how long without a leader ---------------------------------------------------------------------------------


def exp4_scenario(nodes: int, seed: int, kills: int = 5) -> dict:
    """Kill whoever leads, start that node again 4 s later, wait for the group to be whole, and do it again, ``kills`` times in one run."""
    faults, at = [], 3000
    for _ in range(kills):
        faults += [{"at": at, "do": "kill", "node": "$now_leader"}, {"at": at + 4000, "do": "restart", "node": "$last_killed"}]
        at += 9000
    return _base("EXP-4 on %d nodes, %d kills" % (nodes, kills), nodes, seed, at + 2000, params={"stale_window_ms": 5000},
                 load={"writes_per_s": 2, "queries_per_s": 10, "names": [WWW]}, faults=faults)


def exp4(level: int, runs: int, nodes=(3, 5), kills: int = 5, progress=print) -> dict:
    rows = []
    for size in nodes:
        gaps, never, problems = [], 0, []
        for k in range(runs):
            report = run_one(exp4_scenario(size, k + 1, kills), level)
            problems += _problems(report)
            for gap in leaderless_gaps(report.history):
                if gap is None:
                    never += 1
                else:
                    gaps.append(gap)
            if (k + 1) % 20 == 0 or level == 3:
                progress("exp4 %d nodes run %d/%d" % (size, k + 1, runs))
        p = percentiles(gaps)
        rows.append({"nodes": size, "runs": runs, "kills": len(gaps) + never, "never_a_leader": never, "problems": problems[:3], "leaderless_ms": p, "limit_p99_ms": LEADERLESS_P99_MS,
                     "pass": bool(p) and p[99] <= LEADERLESS_P99_MS and not never and not problems})
    return {"experiment": "EXP-4", "question": "How long is there no leader?", "level": level, "rows": rows}


# --- EXP-2: how available are answers during failures -------------------------------------------------------------------


def _zone_ready_at(h) -> float:
    """When the setup of the zone was answered as accepted, plus a moment for it to reach every node."""
    reply = next((t for t, _, o in h.writes.get("setup-example-test", []) if o.status == "accepted"), 0.0)
    return reply + 500.0


def exp2_scenario(stem: str, seed: int) -> dict:
    obj = _file(stem)
    obj["seed"] = seed
    obj["load"] = {**obj["load"], "queries_per_s": 100, "pairs": False}
    obj["expect"] = [{"check": "invariants"}]
    return obj


def exp2(level: int, runs: int, progress=print) -> dict:
    rows = []
    for stem in MAJORITY:
        total, problems = {}, []
        missing_majority, answers_majority = 0, 0
        servfail_not_expired = 0
        before_w, before_w_good, majority_good = 0, 0, 0
        for k in range(runs):
            obj = exp2_scenario(stem, _file(stem)["seed"] + k)
            report = run_one(obj, level)
            problems += _problems(report)
            h = report.history
            ready = _zone_ready_at(h)  # the first moments, before the zone reaches the nodes, are the start of the group and not a failure
            seen = [q for q in h.queries if q["t"] >= ready]
            for q in seen:
                total[answer_class(q)] = total.get(answer_class(q), 0) + 1
            first_fault = min((f["t"] for f in h.faults if f["do"] not in ("create_zone", "write")), default=0)
            window = h.stale_window_ms
            early = [q for q in seen if q["t"] <= first_fault + window]  # until a node cut off at the first fault would expire
            before_w += len(early)
            before_w_good += sum(1 for q in early if answer_class(q) in ("authoritative", "stale"))
            majority = {h.node(ref) for ref in MAJORITY[stem]}
            majority_good += sum(1 for q in seen if q["node"] in majority and answer_class(q) in ("authoritative", "stale"))
            servfail_not_expired += sum(1 for q in seen if q["rcode"] == 2 and q["regime"] != "expired" and not q.get("divergent"))
            expected_per_node = (h.end - ready) * 100 / 1000.0
            for ref in MAJORITY[stem]:
                node = h.node(ref)
                answered = sum(1 for q in seen if q["node"] == node and ((q["qtype"] == 1 and q["name"] == WWW) or q["qtype"] == 6))
                answers_majority += answered
                missing_majority += max(0, expected_per_node - answered)
            progress("exp2 %s run %d/%d" % (stem, k + 1, runs))
        share_early = before_w_good / (before_w or 1)
        majority_total = answers_majority or 1
        rows.append({"scenario": stem, "runs": runs, "answers": total, "authoritative_or_stale_before_w": round(share_early, 4),
                     "majority_authoritative_or_stale": round(majority_good / majority_total, 4), "majority_side_missing": round(missing_majority),
                     "servfail_before_expiry": servfail_not_expired, "problems": problems[:3],
                     "pass": not problems and servfail_not_expired == 0 and share_early >= 0.99 and majority_good == answers_majority and missing_majority <= runs * len(MAJORITY[stem]) * 3})
    return {"experiment": "EXP-2", "question": "How available are answers during failures?", "level": level, "queries_per_s": 100, "rows": rows}


# --- EXP-5: how old can a Stale answer be -------------------------------------------------------------------------------


def exp5_scenario(stem: str, seed: int) -> dict:
    obj = _file(stem)
    obj["seed"] = seed
    obj["load"] = {**obj["load"], "queries_per_s": 20, "soa_only": True, "pairs": False}
    obj["expect"] = [{"check": "invariants"}]
    return obj


def exp5(level: int, runs: int, progress=print) -> dict:
    rows = []
    for stem in ("sc-05a-minority-with-old-leader", "sc-05b-minority-without-leader", "sc-05c-three-nodes-two-and-one"):
        ages, problems = [], []
        window = 5000
        for k in range(runs):
            obj = exp5_scenario(stem, _file(stem)["seed"] + k)
            window = obj["params"]["stale_window_ms"]
            report = run_one(obj, level)
            problems += _problems(report)
            ages += stale_ages(report.history)
            progress("exp5 %s run %d/%d" % (stem, k + 1, runs))
        p = percentiles(ages)
        rows.append({"scenario": stem, "runs": runs, "stale_answers": len(ages), "age_ms": p, "limit_ms": window + STALE_SLACK_MS, "problems": problems[:3],
                     "pass": bool(p) and p[100] <= window + STALE_SLACK_MS and not problems})
    return {"experiment": "EXP-5", "question": "How old can a stale answer be?", "level": level, "rows": rows}


# --- reporting ---------------------------------------------------------------------------------------------------------


def _fmt(p: dict) -> str:
    return " / ".join("%.0f" % p[k] for k in (50, 95, 99, 100)) if p else "-"


def markdown(result: dict, conditions: dict) -> str:
    """A section for the results file: a table, the conditions and the commit (test plan 8.3)."""
    head = "### %s on %s, %s\n\n" % (result["experiment"], ("Ray" if BACKEND == "ray" else "the processes of the service") if result["level"] == 3 else "the simulator", conditions["when"][:10])
    name = result["experiment"]
    if name == "EXP-1":
        lines = ["| Nodes | Load | Runs | Changes seen | Never visible | Per node p50 / p95 / p99 / max (ms) | Visible on every node p50 / p95 / p99 / max (ms) | Limit p99 | Pass |", "|---|---|---|---|---|---|---|---|---|"]
        for r in result["rows"]:
            lines.append("| %d | %s | %d | %d | %d | %s | %s | %d ms | %s |" % (r["nodes"], r["mode"], r["runs"], r["samples"], r["never_visible"], _fmt(r["per_node_ms"]), _fmt(r["everywhere_ms"]), r["limit_p99_ms"], "yes" if r["pass"] else "NO"))
    elif name in ("EXP-6", "EXP-7"):
        from .experiments_load import markdown_rows

        lines = markdown_rows(result)
    elif name == "EXP-3":
        lines = ["| Entries | Away | Reads | Runs | Never fresh | Restart to Fresh p50 / p95 / p99 / max (ms) | Limit p99 | Pass |", "|---|---|---|---|---|---|---|---|"]
        for r in result["rows"]:
            lines.append("| %d | %d s | %s | %d | %d | %s | %s | %s |" % (r["entries"], r["pause_s"], "a snapshot and the log after it" if r["path"] == "snapshot" else "the whole log", r["runs"], r["never_fresh"],
                                                                        _fmt(r["restart_to_fresh_ms"]), "%d ms" % r["limit_p99_ms"] if r["limit_p99_ms"] else "reported", "yes" if r["pass"] else "NO"))
    elif name == "EXP-4":
        lines = ["| Nodes | Runs | Kills of the leader | No leader again | Time without a Fresh leader p50 / p95 / p99 / max (ms) | Limit p99 | Pass |", "|---|---|---|---|---|---|---|"]
        for r in result["rows"]:
            lines.append("| %d | %d | %d | %d | %s | %d ms | %s |" % (r["nodes"], r["runs"], r["kills"], r["never_a_leader"], _fmt(r["leaderless_ms"]), r["limit_p99_ms"], "yes" if r["pass"] else "NO"))
    elif name == "EXP-2":
        lines = ["| Scenario | Runs | Answers by class (every node) | Authoritative or stale until W after the fault | Authoritative or stale on the majority side | Missing on the majority side | SERVFAIL before expiry | Pass |", "|---|---|---|---|---|---|---|---|"]
        for r in result["rows"]:
            lines.append("| %s | %d | %s | %.2f%% | %.2f%% | %d | %d | %s |" % (r["scenario"], r["runs"], ", ".join("%s %d" % kv for kv in sorted(r["answers"].items())), r["authoritative_or_stale_before_w"] * 100,
                                                                              r["majority_authoritative_or_stale"] * 100, r["majority_side_missing"], r["servfail_before_expiry"], "yes" if r["pass"] else "NO"))
    else:
        lines = ["| Scenario | Runs | Stale answers | Age of the data p50 / p95 / p99 / max (ms) | Limit | Pass |", "|---|---|---|---|---|---|"]
        for r in result["rows"]:
            lines.append("| %s | %d | %d | %s | %d ms | %s |" % (r["scenario"], r["runs"], r["stale_answers"], _fmt(r["age_ms"]), r["limit_ms"], "yes" if r["pass"] else "NO"))
    notes = [p for r in result["rows"] for p in r.get("problems", [])]
    tail = "\n\nQuestion: %s Commit `%s`, Python %s%s, %s, load average %s." % (
        result["question"], (conditions["commit"] or "unknown")[:10], conditions["python"], (", Ray %s" % conditions["ray"]) if conditions["level"] == 3 and conditions["ray"] else "",
        conditions["platform"], ", ".join("%.1f" % x for x in conditions["load_average"] or []))
    if "duration_s" in result:
        tail += " Each run lasts %d s." % result["duration_s"]
    if "write_rate" in result:
        tail += " Limit of the leader: %s." % ("none" if result["write_rate"] is None else "%s writes a second" % result["write_rate"] if isinstance(result["write_rate"], int) else result["write_rate"])
    if notes:
        tail += "\n\nProblems seen: " + "; ".join(notes)
    return head + "\n".join(lines) + tail + "\n"


def _load():
    from . import experiments_load

    return experiments_load


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("experiment", choices=("exp1", "exp2", "exp3", "exp4", "exp5", "exp6", "exp7"))
    parser.add_argument("--level", type=int, choices=(2, 3), default=2)
    parser.add_argument("--backend", choices=("process", "ray"), default="process", help="what level 3 runs on: the processes of the service (default) or Ray actors")
    parser.add_argument("--runs", type=int, default=5, help="runs per row: seeds on the simulator, repeats at level 3")
    parser.add_argument("--nodes", default="3,5", help="group sizes for exp1 and exp4")
    parser.add_argument("--duration", type=int, default=30, help="seconds of each run of exp1 (the plan says 120)")
    parser.add_argument("--entries", default="100,1000,10000", help="sizes of the log for exp3")
    parser.add_argument("--pauses", default="2,10", help="seconds the node is away in exp3")
    parser.add_argument("--kills", type=int, default=5, help="kills of the leader in each run of exp4")
    parser.add_argument("--writes", type=int, default=1000, help="writes of each run of exp6")
    parser.add_argument("--inflight", default="1,4,16", help="requests in flight in exp6")
    parser.add_argument("--write-rate", type=int, default=None, help="limit of the leader in exp6, in writes a second; 0 for none (the default is the limit of the node)")
    parser.add_argument("--rates", default="500,1000,2000,4000,8000,16000", help="queries per second asked of the node in exp7")
    parser.add_argument("--seconds", type=int, default=10, help="seconds at each rate in exp7 (the plan says 30)")
    parser.add_argument("--out", help="write result.json in this directory")
    parser.add_argument("--append", help="add the result to this results file")
    args = parser.parse_args(argv)
    global BACKEND
    BACKEND = args.backend
    if args.experiment in ("exp6", "exp7"):
        args.level = 3  # real sockets and real processes: there is nothing to measure on the simulator
    sizes = tuple(int(x) for x in args.nodes.split(","))
    started = time.time()
    result = {"exp1": lambda: exp1(args.level, args.runs, sizes, args.duration), "exp2": lambda: exp2(args.level, args.runs), "exp3": lambda: exp3(args.level, args.runs, tuple(int(x) for x in args.entries.split(",")), tuple(int(x) for x in args.pauses.split(","))),
              "exp4": lambda: exp4(args.level, args.runs, sizes, args.kills),
              "exp6": lambda: _load().exp6(args.runs, args.writes, tuple(int(x) for x in args.inflight.split(",")),
                                           write_rate=_load().DEFAULT_RATE if args.write_rate is None else (args.write_rate or None)),
              "exp7": lambda: _load().exp7(tuple(int(x) for x in args.rates.split(",")), args.seconds, args.runs),
              "exp5": lambda: exp5(args.level, args.runs)}[args.experiment]()
    result["seconds"] = round(time.time() - started)
    conditions = run_record.conditions(args.level)
    result["conditions"] = conditions
    text = markdown(result, conditions)
    print(text)
    if args.out:
        os.makedirs(args.out, exist_ok=True)
        with open(os.path.join(args.out, "result.json"), "w", encoding="utf-8") as out:
            json.dump(result, out, indent=2, sort_keys=True, default=str)
            out.write("\n")
    if args.append:
        with open(args.append, "a", encoding="utf-8") as out:
            out.write("\n" + text)
    return 0 if all(r["pass"] for r in result["rows"]) else 1


if __name__ == "__main__":
    sys.exit(main())
