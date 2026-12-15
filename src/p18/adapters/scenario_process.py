"""Runs a scenario on the processes of the service (component T3, level 3): ``python -m p18.adapters.scenario_cli --level 3 FILE``.

Each node is ``python -m p18.adapters.server`` on this machine, as in the container, and the run drives it through ``ProcessCluster``: signed writes to
the administrative endpoint, DNS on the real port, faults on the control channel, kill and restart as SIGKILL and a new process on the same files.
The standard library only. See ``scenario_live`` for what a run records.
"""
from __future__ import annotations

from p18.core import raft
from p18.core.scenario import NODE_PARAMS, Scenario
from p18.core.scenario_judge import Report

from .livecluster import ProcessCluster
from .scenario_live import run_scenario_live


def _make_cluster(scenario: Scenario, data_dir: str, run_dir: str | None) -> ProcessCluster:
    raft_params = {k: v for k, v in scenario.params.items() if k not in NODE_PARAMS}
    node_params = {k: v for k, v in scenario.params.items() if k in NODE_PARAMS}
    return ProcessCluster(scenario.nodes, cluster="scn", raft_config=raft.Config(**raft_params), node_options=node_params, data_dir=data_dir, faults=True,
                          fault_seed=scenario.seed, events_dir=run_dir)


def run_scenario_process(scenario: Scenario, run_dir: str | None = None) -> Report:
    return run_scenario_live(scenario, _make_cluster, run_dir)
