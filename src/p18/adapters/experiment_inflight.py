"""The initial experiment of Phase 1: what happens to a call that is in flight when a Ray actor dies (docs/architecture/initial-experiment.md).

    PYTHONPATH=src python -m p18.adapters.experiment_inflight --trials 5 --out /tmp/inflight.json

A node-like actor takes 30 writes at once, ten of each kind:

- **control**: writes at once and returns, so it is finished before the kill;
- **before**: waits ``HOLD_S`` and then writes, so its effect has not happened when the process is killed;
- **after**: writes at once and then waits ``HOLD_S`` before it returns, so its effect has happened and its reply has not.

``KILL_AT`` seconds later the process is killed, either with ``ray.kill(no_restart=False)`` (what ``RayCluster.kill`` does) or with ``SIGKILL``
(a crash). For ``OBSERVE_S`` seconds the client then keeps calling the actor, and five more calls are sent with no ``ray.get``, like
``deliver.remote(frame)``. The effect of a write is a line, with the operation ID and the PID, appended to a file with ``fsync``: the file says what
was done, whatever the client was told. Each combination of kill method and ``max_task_retries`` (0, which is what the service sets, and -1) is a
new actor.

Nothing here is part of the service. It uses Ray, the standard library and ``run_record.conditions``.
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import signal
import statistics
import sys
import tempfile
import time

from . import run_record

NAMESPACE = "p18-exp"
ACTOR_OPTIONS = {"max_restarts": -1, "max_concurrency": 32, "num_cpus": 0.25}  # the options of NodeActor, but for the retries
KINDS = ("control", "before", "after")
PER_KIND = 10
HOLD_S = 1.5
KILL_AT = 0.5
OBSERVE_S = 8.0
PROBE_EVERY_S = 0.2
FIRE_AND_FORGET = 5
METHODS = ("ray_kill", "sigkill")
RETRIES = (0, -1)


def make_actor_class(ray, max_restarts: int = -1):
    """The actor class, made once Ray is known. It carries everything it needs, so it travels by value."""

    @ray.remote(**dict(ACTOR_OPTIONS, max_restarts=max_restarts))
    class Writer:
        def __init__(self, path: str, hold: float) -> None:
            self._path, self._hold = path, hold

        def pid(self) -> int:
            return os.getpid()

        def write(self, op_id: str, kind: str) -> int:
            if kind == "before":
                time.sleep(self._hold)
            with open(self._path, "a", encoding="utf-8") as out:
                out.write("%s\t%d\n" % (op_id, os.getpid()))
                out.flush()
                os.fsync(out.fileno())
            if kind == "after":
                time.sleep(self._hold)
            return os.getpid()

    return Writer


def read_effects(path: str) -> dict:
    """``{operation id: [pid, ...]}``, one pid for each time the write was done."""
    found: dict = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as src:
            for line in src:
                op_id, _, pid = line.rstrip("\n").partition("\t")
                if op_id:
                    found.setdefault(op_id, []).append(int(pid))
    return found


def _outcome(ray, ref):
    """``("value", pid)`` or ``(name of the exception, message)``."""
    try:
        return "value", ray.get(ref, timeout=5)
    except Exception as failure:  # noqa: BLE001 the experiment records whatever Ray raises
        return type(failure).__name__, str(failure).splitlines()[0][:120] if str(failure) else ""


def trial(ray, actor_class, method: str, retries: int, number: int, workdir: str, hold: float = HOLD_S, observe: float = OBSERVE_S) -> dict:
    """One actor, one kill. Returns what the client saw and what the file says."""
    name = "inflight-%s-%d-%d-%d" % (method, retries, number, os.getpid())
    path = os.path.join(workdir, name + ".log")
    actor = actor_class.options(name=name, namespace=NAMESPACE, max_task_retries=retries).remote(path, hold)
    pid_before = ray.get(actor.pid.remote(), timeout=60)
    start = time.monotonic()
    calls: dict = {}  # op id -> {"kind", "sent", "ref"} then the outcome
    for i in range(PER_KIND):
        for kind in KINDS:
            op_id = "%s-%d" % (kind, i)
            calls[op_id] = {"kind": kind, "sent": time.monotonic() - start, "ref": actor.write.remote(op_id, kind)}
    time.sleep(max(0.0, KILL_AT - (time.monotonic() - start)))
    killed = time.monotonic() - start
    if method == "ray_kill":
        ray.kill(actor, no_restart=False)
    else:
        os.kill(pid_before, signal.SIGKILL)
    forgotten, raised = [], 0
    for i in range(FIRE_AND_FORGET):
        op_id = "forget-%d" % i
        forgotten.append(op_id)
        try:
            actor.write.remote(op_id, "control")  # the reference is dropped, as ``deliver.remote`` does
        except Exception:  # noqa: BLE001
            raised += 1
    pending, probes, last_probe = {k: v for k, v in calls.items()}, 0, 0.0
    while time.monotonic() - start < killed + observe:
        now = time.monotonic() - start
        if now - last_probe >= PROBE_EVERY_S:
            probes += 1
            op_id = "probe-%d" % probes
            calls[op_id] = pending[op_id] = {"kind": "probe", "sent": now, "ref": actor.write.remote(op_id, "control")}
            last_probe = now
        refs = [c["ref"] for c in pending.values()]
        ready, _ = ray.wait(refs, num_returns=len(refs), timeout=0.05) if refs else ([], [])
        done_at = time.monotonic() - start
        for op_id in [k for k, c in pending.items() if c["ref"] in ready]:
            call = pending.pop(op_id)
            call["outcome"], call["detail"] = _outcome(ray, call["ref"])
            call["done"] = done_at
    for op_id, call in pending.items():
        call["outcome"], call["detail"], call["done"] = "pending", "", None
    effects = read_effects(path)
    rows = []
    for op_id, call in calls.items():
        rows.append({"op": op_id, "kind": call["kind"], "sent": round(call["sent"] - killed, 3), "outcome": call["outcome"],
                     "after_kill": None if call["done"] is None else round(call["done"] - killed, 3), "lines": effects.get(op_id, [])})
    first_ok = min((r["after_kill"] for r in rows if r["kind"] == "probe" and r["outcome"] == "value" and r["sent"] >= 0), default=None)
    pids_after = sorted({p for r in rows if r["kind"] == "probe" and r["outcome"] == "value" for p in r["lines"]})
    try:
        ray.kill(actor, no_restart=True)
    except Exception:  # noqa: BLE001
        pass
    return {"method": method, "retries": retries, "trial": number, "pid_before": pid_before, "pids_after": pids_after, "killed_at": round(killed, 3),
            "calls": rows, "first_success_after_kill": first_ok, "forget": {"sent": len(forgotten), "raised": raised, "effects": sum(len(effects.get(o, [])) for o in forgotten),
                                                                          "pids": sorted({p for o in forgotten for p in effects.get(o, [])})}}


def _stats(values) -> str:
    values = sorted(values)
    if not values:
        return "-"
    return "%.2f / %.2f / %.2f" % (values[0], statistics.median(values), values[-1])


def summarize(trials: list) -> list:
    """One row per kill method and value of ``max_task_retries``, with counts over every trial and every call."""
    rows = []
    for method in METHODS:
        for retries in RETRIES:
            mine = [t for t in trials if t["method"] == method and t["retries"] == retries]
            if not mine:
                continue
            row = {"method": method, "retries": retries, "trials": len(mine)}
            for kind in ("control", "before", "after"):
                calls = [c for t in mine for c in t["calls"] if c["kind"] == kind]
                outcomes: dict = {}
                for c in calls:
                    outcomes[c["outcome"]] = outcomes.get(c["outcome"], 0) + 1
                lines: dict = {}
                for c in calls:
                    lines[len(c["lines"])] = lines.get(len(c["lines"]), 0) + 1
                two_pids = sum(1 for c in calls if len(set(c["lines"])) > 1)
                row[kind] = {"calls": len(calls), "outcomes": outcomes, "lines": lines, "two_pids": two_pids,
                             "error_after_kill": [c["after_kill"] for c in calls if c["outcome"] not in ("value", "pending") and c["after_kill"] is not None],
                             "value_after_kill": [c["after_kill"] for c in calls if c["outcome"] == "value" and c["after_kill"] is not None]}
            probes = [c for t in mine for c in t["calls"] if c["kind"] == "probe" and c["sent"] >= 0]
            kinds: dict = {}
            for c in probes:
                kinds[c["outcome"]] = kinds.get(c["outcome"], 0) + 1
            row["probes"] = kinds
            row["first_success"] = [t["first_success_after_kill"] for t in mine if t["first_success_after_kill"] is not None]
            row["new_pid"] = sum(1 for t in mine if t["pids_after"] and all(p != t["pid_before"] for p in t["pids_after"]))
            row["forget"] = {"sent": sum(t["forget"]["sent"] for t in mine), "raised": sum(t["forget"]["raised"] for t in mine), "effects": sum(t["forget"]["effects"] for t in mine)}
            rows.append(row)
    return rows


def markdown(rows: list, conditions: dict) -> str:
    def counts(d: dict) -> str:
        return ", ".join("%s: %d" % (k, v) for k, v in sorted(d.items(), key=lambda kv: str(kv[0]))) or "-"

    out = ["| Kill | `max_task_retries` | Trials | Kind | Calls | What the client saw | Lines in the file (number of lines: calls) | Calls written by two PIDs | Time of the error after the kill, s (min / median / max) | Time of the value after the kill, s |",
           "|---|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        for kind in KINDS:
            k = r[kind]
            out.append("| %s | %d | %d | %s | %d | %s | %s | %d | %s | %s |" % (r["method"], r["retries"], r["trials"], kind, k["calls"], counts(k["outcomes"]), counts(k["lines"]), k["two_pids"],
                                                                         _stats(k["error_after_kill"]), _stats(k["value_after_kill"])))
    out += ["", "| Kill | `max_task_retries` | Calls after the kill (outcomes) | First success after the kill, s (min / median / max) | Trials where the PID changed | Calls with no `ray.get` (sent / raised at the caller / written) |", "|---|---|---|---|---|---|"]
    for r in rows:
        out.append("| %s | %d | %s | %s | %d of %d | %d / %d / %d |" % (r["method"], r["retries"], counts(r["probes"]), _stats(r["first_success"]), r["new_pid"], r["trials"], r["forget"]["sent"], r["forget"]["raised"], r["forget"]["effects"]))
    out.append("")
    out.append("Commit `%s`, Python %s, Ray %s, %s, load average %s." % ((conditions.get("commit") or "unknown")[:10], conditions["python"], conditions.get("ray"), conditions["platform"], ", ".join("%.1f" % x for x in conditions["load_average"] or [])))
    return "\n".join(out)


def run(trials: int, methods=METHODS, retries=RETRIES, progress=print, hold: float = HOLD_S, max_restarts: int = -1) -> dict:
    import ray

    os.environ.setdefault("RAY_TMPDIR", "/tmp/rt")
    os.makedirs(os.environ["RAY_TMPDIR"], exist_ok=True)
    src = str(pathlib.Path(__file__).resolve().parents[2])
    ray.init(num_cpus=8, include_dashboard=False, namespace=NAMESPACE, ignore_reinit_error=True, logging_level="WARNING", _temp_dir=os.environ["RAY_TMPDIR"], runtime_env={"env_vars": {"PYTHONPATH": src}})
    done = []
    try:
        actor_class = make_actor_class(ray, max_restarts)
        with tempfile.TemporaryDirectory(prefix="inflight-") as workdir:
            for method in methods:
                for value in retries:
                    for n in range(trials):
                        got = trial(ray, actor_class, method, value, n, workdir, hold=hold)
                        done.append(got)
                        progress("%s retries=%d trial %d/%d: first success %s s" % (method, value, n + 1, trials, got["first_success_after_kill"]))
    finally:
        ray.shutdown()
    return {"trials": done, "summary": summarize(done), "conditions": run_record.conditions(3)}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--trials", type=int, default=5, help="trials of each combination of kill method and retries")
    parser.add_argument("--methods", nargs="+", choices=METHODS, default=list(METHODS))
    parser.add_argument("--retries", nargs="+", type=int, default=list(RETRIES))
    parser.add_argument("--max-restarts", type=int, default=-1, help="restarts that Ray may do (-1 is what the service sets; 0 leaves the actor dead)")
    parser.add_argument("--hold", type=float, default=HOLD_S, help="seconds that a call of the kinds before and after waits")
    parser.add_argument("--out", help="write every trial and the summary here as JSON")
    args = parser.parse_args(argv)
    result = run(args.trials, tuple(args.methods), tuple(args.retries), hold=args.hold, max_restarts=args.max_restarts)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as out:
            json.dump(result, out, indent=1, sort_keys=True, default=str)
    print(markdown(result["summary"], result["conditions"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
