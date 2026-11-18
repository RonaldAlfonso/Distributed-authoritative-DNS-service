"""The published view of a node and its regime (docs/architecture/architecture.md section 3.3).

A view is an immutable value. The node loop builds a new one when something
changes and publishes it by replacing one reference. Query threads read the
view and the clock and need no lock.

Times are monotonic milliseconds of the node's own process.
"""
from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Mapping

from .names import Name
from .zone import Zone


class Regime(enum.Enum):
    STARTING = "starting"  # recovery has not finished: the node knows nothing it can vouch for
    FRESH = "fresh"  # the node proves its data is current
    STALE = "stale"  # not proven, but the last proof is younger than the stale window
    EXPIRED = "expired"  # the last proof is older than the stale window


@dataclass(frozen=True, slots=True)
class View:
    zones: Mapping[Name, Zone]  # by apex
    fresh_until: int  # the node proves it is current while now < fresh_until
    last_current: int  # the last time it was fresh
    stale_window_ms: int  # W
    divergent: frozenset = field(default_factory=frozenset)  # apexes of zones that failed the hash check
    starting: bool = False


def regime(view: View, now_ms: int) -> Regime:
    if view.starting:
        return Regime.STARTING
    if now_ms < view.fresh_until:
        return Regime.FRESH
    if now_ms - view.last_current <= view.stale_window_ms:
        return Regime.STALE
    return Regime.EXPIRED
