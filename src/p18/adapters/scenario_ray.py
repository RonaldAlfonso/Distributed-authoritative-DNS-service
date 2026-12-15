"""Runs a scenario on Ray actors: the older level-3 harness, kept while ``scenario_live`` and ``ProcessCluster`` take its place.

Ray is not part of the service (docs/operations.md). This module is the only place a scenario meets it, and it imports it only when a run starts.
"""
from __future__ import annotations

from p18.core import raft
from p18.core.scenario import NODE_PARAMS, Scenario
from p18.core.scenario_judge import Report

from .scenario_live import observer_result, run_scenario_live  # noqa: F401 observer_result: the verdict of a failed observer, shared with the processes


def _make_cluster(scenario: Scenario, data_dir: str, run_dir: str | None):
    from .cluster import RayCluster

    raft_params = {k: v for k, v in scenario.params.items() if k not in NODE_PARAMS}
    node_params = {k: v for k, v in scenario.params.items() if k in NODE_PARAMS}
    return RayCluster(scenario.nodes, cluster="scn", raft_config=raft.Config(**raft_params), node_options=node_params, data_dir=data_dir, faults=True,
                      fault_seed=scenario.seed, events_dir=run_dir, admin=any(a["do"] == "flood" and a["kind"] == "admin" for a in scenario.faults))


def run_scenario_ray(scenario: Scenario, run_dir: str | None = None) -> Report:
    return run_scenario_live(scenario, _make_cluster, run_dir)
