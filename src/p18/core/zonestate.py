"""The state of each zone on a node, as the status view reports it (DS-02 4.5; R7.1, R10.3).

For each node and zone the view says one of four states, the reason, and the time the state began:

    current      the node is Fresh and the zone is not divergent. No reason. ``lease_left_ms`` says how long the proof lasts
    stale        the node is Stale (or Starting: it has recovered what it has and cannot yet vouch for it)
    unreachable  the node is Expired: it has been unable to prove it is current for more than W
    divergent    the zone's hash differs from the leader's at the same version. This wins over the node's regime

The reasons of ``stale`` and ``unreachable`` are the ones of DS-02 4.5, chosen in this order by what the node knows: it is the
leader and has no majority ("leader without a majority"); it knows no leader ("no leader known"); it knows a commit it has not applied
("catching up"); it has not been fresh since it started ("restarted"); else the leader's heartbeats stopped ("leader unreachable").

Pure: the node gathers the facts, this module decides. Times are the node's monotonic milliseconds; ``since_wall_ms`` is the same
instant on the wall clock when the node knows the wall clock, else None.
"""
from __future__ import annotations

from dataclasses import dataclass

from .view import Regime

CURRENT, STALE, UNREACHABLE, DIVERGENT = "current", "stale", "unreachable", "divergent"
STATES = (CURRENT, STALE, UNREACHABLE, DIVERGENT)
REASONS = ("no leader known", "leader unreachable", "leader without a majority", "catching up", "restarted", "content mismatch")


@dataclass(frozen=True)
class Facts:
    """What the node knows when the status is asked."""

    regime: Regime
    now: float
    role: str  # "leader", "follower" or "candidate"
    has_leader: bool
    commit_index: int
    last_applied: int
    fresh_until: float
    last_current: float
    stale_window_ms: float
    started_at: float
    fresh_since: float | None  # when the current run of being fresh began; None if the node has not been fresh since it started
    wall_offset: float | None  # wall clock minus the monotonic clock, in ms, or None


@dataclass(frozen=True)
class ZoneState:
    state: str
    reason: str | None
    since_ms: float
    since_wall_ms: int | None
    lag_entries: int
    lease_left_ms: int | None
    version: int | None = None

    def as_dict(self) -> dict:
        out = {"state": self.state, "reason": self.reason, "since_ms": int(self.since_ms), "since_wall_ms": self.since_wall_ms,
               "lag_entries": self.lag_entries, "lease_left_ms": self.lease_left_ms}
        if self.version is not None:
            out["version"] = self.version
        return out


def _reason(facts: Facts) -> str:
    if facts.role == "leader":
        return "leader without a majority"
    if not facts.has_leader:
        return "no leader known"
    if facts.last_applied < facts.commit_index:
        return "catching up"
    if facts.fresh_since is None:
        return "restarted"
    return "leader unreachable"


def node_state(facts: Facts) -> tuple:
    """``(state, reason, since)`` of the node's regime, before any zone being divergent is taken into account."""
    if facts.regime == Regime.FRESH:
        return CURRENT, None, facts.fresh_since if facts.fresh_since is not None else facts.started_at
    if facts.regime == Regime.STARTING:
        return STALE, _reason(facts), facts.started_at
    if facts.regime == Regime.STALE:
        return STALE, _reason(facts), max(facts.last_current, facts.started_at)
    return UNREACHABLE, _reason(facts), max(facts.last_current + facts.stale_window_ms, facts.started_at)


def describe(facts: Facts, zones, divergent_since: dict) -> dict:
    """``{zone text: ZoneState}`` for ``zones``, a list of ``(zone text, version)``. ``divergent_since`` maps the text of each divergent
    zone to the time the divergence was found."""
    state, reason, since = node_state(facts)
    lag = max(0, facts.commit_index - facts.last_applied)
    lease = max(0, int(facts.fresh_until - facts.now)) if state == CURRENT and facts.fresh_until != float("inf") else None
    out = {}
    for text, version in zones:
        if text in divergent_since:
            z_state, z_reason, z_since = DIVERGENT, "content mismatch", divergent_since[text]
            z_lease = None
        else:
            z_state, z_reason, z_since, z_lease = state, reason, since, lease
        wall = None if facts.wall_offset is None else int(z_since + facts.wall_offset)
        out[text] = ZoneState(z_state, z_reason, z_since, wall, lag, z_lease, version)
    return out
