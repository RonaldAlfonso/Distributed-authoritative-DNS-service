"""The directory a run leaves behind (docs/testing/test-plan.md section 9): the scenario, what was done, what was seen, and the verdict.

    runs/<id>/
        scenario.json        the scenario as it ran
        faults.jsonl         every command that was executed, with its time and, if it failed, the error
        history.jsonl        what an observer saw: ``q`` DNS answers, ``w`` replies to requests, ``p`` probes of a flooded node, ``s`` status samples of the nodes
        events-<node>.jsonl  what each node reported through its sink (roles, divergence, stops), with its clock in ``t``
        metrics.json         the numbers of section 8.1 read from the history
        verdict.json         each invariant and each check with pass or fail and the evidence, and the conditions of the run

Nothing is written outside ``run_dir`` and nothing is replaced: a run asks for a directory that is new, or empty. ``check_new`` raises ``FileExistsError`` for a
directory that already holds any file a run writes, and ``write_run`` calls it before it writes the first one, so the evidence of an earlier run is never
overwritten and two runs are never mixed in one directory. (The events of the nodes of a run on Ray are opened in append mode by the nodes themselves, so
that runner checks them at its start too, ``any_events``.)
"""
from __future__ import annotations

import dataclasses
import json
import os
import platform
import subprocess
import sys
import time

from p18.core.masterfile import format_rdata
from p18.core.scenario_judge import INVARIANTS
from p18.core.scenario_metrics import metrics


RUN_FILES = ("scenario.json", "faults.jsonl", "history.jsonl", "metrics.json", "verdict.json")


def check_new(run_dir: str, events=(), any_events: bool = False) -> None:
    """Raise ``FileExistsError`` if ``run_dir`` already holds a file that a run writes there: the files above, ``events-<node>.jsonl`` for each node in
    ``events``, and with ``any_events`` every ``events-*.jsonl``. A directory that does not exist, or is empty, is fine."""
    try:
        present = set(os.listdir(run_dir))
    except FileNotFoundError:
        return
    wanted = set(RUN_FILES) | {"events-%s.jsonl" % node for node in events}
    found = sorted(name for name in present if name in wanted or (any_events and name.startswith("events-") and name.endswith(".jsonl")))
    if found:
        raise FileExistsError("%s already holds %s: a run asks for a directory that is new, and does not replace what an earlier run left" % (run_dir, ", ".join(found)))


def _dump(path: str, obj) -> None:
    with open(path, "x", encoding="utf-8") as out:  # "x": never replace a file, even if one appeared since the check
        json.dump(obj, out, indent=2, sort_keys=True, default=str)
        out.write("\n")


def _lines(path: str, rows) -> None:
    with open(path, "x", encoding="utf-8") as out:
        for row in rows:
            out.write(json.dumps(row, sort_keys=True, default=str) + "\n")


def _answer(record) -> dict:
    return {"name": record.name.to_text(), "type": record.rtype, "ttl": record.ttl, "rdata": format_rdata(record.rtype, record.rdata)}


def _history_rows(h):
    for q in h.queries:
        yield {"kind": "q", **{k: v for k, v in q.items() if k != "answers"}, "answers": [_answer(r) for r in q["answers"]]}
    for op_id, replies in sorted(h.writes.items()):
        for t, node, o in replies:
            yield {"kind": "w", "t": t, "node": node, "id": op_id, **dataclasses.asdict(o)}
    for probe in h.probes:
        yield {"kind": "p", "probe": probe["kind"], **{k: v for k, v in probe.items() if k != "kind"}}  # "kind" of the row is p; the kind of probe is "probe"
    for row in h.samples:
        yield {"kind": "s", **row}


def conditions(level: int) -> dict:
    """What a result must say about where it came from: the commit, the versions, the load of the machine."""
    here = os.path.dirname(os.path.abspath(__file__))
    try:
        commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=here, capture_output=True, text=True, timeout=5).stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        commit = None
    ray_version = getattr(sys.modules.get("ray"), "__version__", None)  # the version of Ray if this run used it; the record never imports it
    return {"level": level, "commit": commit, "python": sys.version.split()[0], "ray": ray_version, "platform": platform.platform(),
            "load_average": list(os.getloadavg()) if hasattr(os, "getloadavg") else None, "when": time.strftime("%Y-%m-%dT%H:%M:%S%z")}


def verdict(history, report, level: int, extra: dict | None = None) -> dict:
    invariants = {inv: ("fail" if any(v.startswith(inv + " ") for v in report.violations) else "pass") for inv in INVARIANTS}
    return {
        "name": report.name, "passed": report.passed, "invariants": invariants, "violations": report.violations,
        "checks": [{"check": r.check, "ok": r.ok, "detail": r.detail} for r in report.results],
        "stats": report.stats, "conditions": {**conditions(level), **(extra or {})},
    }


def write_run(run_dir: str, scenario, history, report, level: int, events: dict | None = None, extra: dict | None = None) -> dict:
    """Write the files of a run into a new directory and return the verdict. ``events`` is ``{node: [record, ...]}`` for sinks
    that kept their events in memory; sinks that write files have already put them in ``run_dir``. Raises ``FileExistsError``, before it writes
    anything, if the directory already holds a file of a run."""
    check_new(run_dir, events or ())
    os.makedirs(run_dir, exist_ok=True)
    _dump(os.path.join(run_dir, "scenario.json"), dataclasses.asdict(scenario))
    _lines(os.path.join(run_dir, "faults.jsonl"), history.faults)
    _lines(os.path.join(run_dir, "history.jsonl"), _history_rows(history))
    for node, records in sorted((events or {}).items()):
        _lines(os.path.join(run_dir, "events-%s.jsonl" % node), records)
    _dump(os.path.join(run_dir, "metrics.json"), metrics(history))
    result = verdict(history, report, level, extra)
    result["fault_ids"] = list(getattr(scenario, "fault_ids", ()))  # which scenarios of the course's library this run exercised
    _dump(os.path.join(run_dir, "verdict.json"), result)
    return result
