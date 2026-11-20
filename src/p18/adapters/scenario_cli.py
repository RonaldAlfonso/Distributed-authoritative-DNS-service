"""Run scenario files from the command line (docs/testing/test-plan.md sections 5 and 9).

    PYTHONPATH=src python3 -m p18.adapters.scenario_cli docs/testing/scenarios/sc-02-leader-crash.json
    PYTHONPATH=src ~/.venvs/p18-ray/bin/python -m p18.adapters.scenario_cli --level 3 --repeat 5 docs/testing/scenarios/sc-0*.json

``--level 2`` is the simulator and ``--level 3`` is Ray. ``--repeat N`` runs a scenario N times: on the simulator with the seeds
``seed`` to ``seed + N - 1``, on Ray with the same scenario each time. A scenario passes only if every run passes (5 of 5 for
acceptance, test-plan section 9). Every run writes a directory under ``--runs`` (default ``runs``, ignored by git).
The exit status is 0 when every scenario passed, 1 when one failed and 2 when a file could not be read.
"""
from __future__ import annotations

import argparse
import dataclasses
import json
import os
import sys
import time

from p18.core.scenario import parse_scenario


def run_many(scenario, level: int, repeat: int, runs_root: str, stem: str) -> list:
    """Run a scenario ``repeat`` times. Returns ``[(passed, run_dir, report), ...]``."""
    if level == 3:
        from .scenario_ray import run_scenario_ray as runner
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


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("files", nargs="+", help="scenario files")
    parser.add_argument("--level", type=int, choices=(2, 3), default=2)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--runs", default="runs")
    args = parser.parse_args(argv)
    if args.repeat < 1:
        parser.error("--repeat is at least 1")
    status = 0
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
        stem = os.path.splitext(os.path.basename(path))[0]
        results = run_many(scenario, args.level, args.repeat, args.runs, stem)
        passed = sum(1 for ok, _, _ in results if ok)
        print("%s %s: %d of %d runs passed" % ("PASS" if passed == len(results) else "FAIL", scenario.name, passed, len(results)))
        for ok, run_dir, report in results:
            if not ok:
                print(str(report))
                print("  evidence: %s" % run_dir)
                status = 1
                break
    return status


if __name__ == "__main__":
    sys.exit(main())
