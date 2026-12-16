"""Run scenario files from the command line (docs/testing/test-plan.md sections 5 and 9).

    PYTHONPATH=src python3 -m p18.adapters.scenario_cli docs/testing/scenarios/sc-02-leader-crash.json
    PYTHONPATH=src ~/.venvs/p18-ray/bin/python -m p18.adapters.scenario_cli --level 3 --repeat 5 docs/testing/scenarios/sc-0*.json

``--level 2`` is the simulator and ``--level 3`` is Ray. ``--repeat N`` runs a scenario N times: on the simulator with the seeds
``seed`` to ``seed + N - 1``, on Ray with the same scenario each time. A scenario passes only if every run passes (5 of 5 for
acceptance, test-plan section 9). Every run writes a directory under ``--runs`` (default ``runs``, ignored by git).
The exit status is 0 when every scenario passed, 1 when one failed and 2 when a file could not be read.

At level 3 on processes, ``--node-command`` names the executable of a node, for example the Go node:

    PYTHONPATH=src python3 -m p18.adapters.scenario_cli --level 3 --node-command native/bin/p18-node docs/testing/scenarios/sc-02-leader-crash.json

    PYTHONPATH=src python3 -m p18.adapters.scenario_cli --chaos 0-199 --nodes 5 --keep docs/testing/scenarios

``--chaos A-B`` (or one seed) runs the random fault sequences of SC-90 for those seeds (``p18.adapters.chaos``). With ``--keep DIR`` the
scenario of every seed that fails is written there as ``sc-90-seed-<seed>-n<nodes>.json``, ready to be a fixed regression scenario.
"""
from __future__ import annotations

import argparse
import dataclasses
import json
import os
import shutil
import sys
import time

from p18.adapters import chaos
from p18.core.scenario import parse_scenario


def run_many(scenario, level: int, repeat: int, runs_root: str, stem: str, backend: str = "process") -> list:
    """Run a scenario ``repeat`` times. Returns ``[(passed, run_dir, report), ...]``. At level 3 ``backend`` is ``process`` (the processes of the
    service, standard library only) or ``ray`` (the older harness)."""
    if level == 3 and backend == "ray":
        from .scenario_ray import run_scenario_ray as runner
    elif level == 3:
        from .scenario_process import run_scenario_process as runner
    else:
        from .scenario_sim import run_scenario as runner
    stamp = time.strftime("%Y%m%d-%H%M%S")
    results = []
    for k in range(repeat):
        varied = dataclasses.replace(scenario, seed=scenario.seed + k) if level == 2 else scenario
        run_dir = os.path.join(runs_root, "%s-%s-L%d-%d" % (stamp, stem, level, k + 1))
        report = runner(varied, run_dir)
        results.append((report.passed, run_dir, report))
    return results


def _seeds(text: str) -> range:
    low, _, high = text.partition("-")
    return range(int(low), int(high or low) + 1)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("files", nargs="*", help="scenario files")
    parser.add_argument("--level", type=int, choices=(2, 3), default=2)
    parser.add_argument("--backend", choices=("process", "ray"), default="process", help="what level 3 runs on: the processes of the service (default) or Ray actors")
    parser.add_argument("--node-command", metavar="CMD", help="at level 3 on processes, the executable of a node, for example native/bin/p18-node (the Go node); "
                        "default: P18_NODE_COMMAND, else the Python node")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--runs", default="runs")
    parser.add_argument("--chaos", metavar="A-B", help="run the random scenarios of these seeds")
    parser.add_argument("--nodes", type=int, default=3, help="group size of the chaos scenarios (3 to 9)")
    parser.add_argument("--keep-passing", action="store_true", help="keep the directory of a chaos run that passed (it is deleted by default: a sweep writes many)")
    parser.add_argument("--keep", metavar="DIR", help="write the scenario of every failing chaos seed here")
    args = parser.parse_args(argv)
    if args.repeat < 1:
        parser.error("--repeat is at least 1")
    if not args.files and not args.chaos:
        parser.error("give scenario files or --chaos")
    if not 3 <= args.nodes <= 9:
        parser.error("--nodes is from 3 to 9")
    if args.node_command is not None:
        if args.level != 3 or args.backend != "process":
            parser.error("--node-command is for --level 3 on the processes (--backend process)")
        os.environ["P18_NODE_COMMAND"] = args.node_command  # read by ProcessCluster, so every run of this command starts that executable
    work = []  # (scenario, stem, object kept if it fails)
    for path in args.files:
        try:
            with open(path, encoding="utf-8") as handle:
                scenario, error = parse_scenario(json.load(handle))
        except (OSError, ValueError) as failure:
            print("%s: cannot read: %s" % (path, failure), file=sys.stderr)
            return 2
        if error:
            print("%s: %s" % (path, error), file=sys.stderr)
            return 2
        work.append((scenario, os.path.splitext(os.path.basename(path))[0], None))
    if args.chaos:
        try:
            seeds = _seeds(args.chaos)
        except ValueError:
            parser.error("--chaos is a seed or A-B")
        for seed in seeds:
            obj = chaos.generate(seed, args.nodes)
            scenario, error = parse_scenario(obj)
            assert error is None, error  # the generator makes valid files
            work.append((scenario, "sc-90-seed-%d-n%d" % (seed, args.nodes), obj))
    status = 0
    for scenario, stem, obj in work:
        if args.level not in scenario.levels:
            print("SKIP %s: it runs only at level %s" % (scenario.name, ", ".join(str(l) for l in scenario.levels)), flush=True)
            continue
        results = run_many(scenario, args.level, args.repeat, args.runs, stem, args.backend)
        passed = sum(1 for ok, _, _ in results if ok)
        print("%s %s: %d of %d runs passed" % ("PASS" if passed == len(results) else "FAIL", scenario.name, passed, len(results)), flush=True)
        if obj is not None and not args.keep_passing:
            for ok, run_dir, _ in results:
                if ok:
                    shutil.rmtree(run_dir, ignore_errors=True)
        for ok, run_dir, report in results:
            if not ok:
                print(str(report))
                print("  evidence: %s" % run_dir)
                if obj is not None and args.keep:
                    os.makedirs(args.keep, exist_ok=True)
                    kept = os.path.join(args.keep, stem + ".json")
                    with open(kept, "w", encoding="utf-8") as out:
                        json.dump(obj, out, indent=2)
                        out.write("\n")
                    print("  kept as a fixed scenario: %s" % kept)
                status = 1
                break
    return status


if __name__ == "__main__":
    sys.exit(main())
