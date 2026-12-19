package zone

// The state of each zone on a node, as the status view reports it (DS-02 4.5; R7.1, R10.3). Port of src/p18/core/zonestate.py.
//
// For each node and zone the view says one of four states, the reason, and the time the state began:
//
//	current      the node is Fresh and the zone is not divergent. No reason. LeaseLeftMs says how long the proof lasts
//	stale        the node is Stale (or Starting: it has recovered what it has and cannot yet vouch for it)
//	unreachable  the node is Expired: it has been unable to prove it is current for more than W
//	divergent    the zone's hash differs from the leader's at the same version. This wins over the node's regime
//
// The reasons of stale and unreachable are the ones of DS-02 4.5, chosen in this order by what the node knows: it is the leader and has
// no majority; it knows no leader; it knows a commit it has not applied; it has not been fresh since it started; else the leader's
// heartbeats stopped.
//
// Pure: the node gathers the facts, this file decides. Times are the node's monotonic milliseconds.

import "math"

const (
	StateCurrent     = "current"
	StateStale       = "stale"
	StateUnreachable = "unreachable"
	StateDivergent   = "divergent"

	// The regimes of a node (view.py), as the facts carry them.
	RegimeStarting = "starting"
	RegimeFresh    = "fresh"
	RegimeStale    = "stale"
	RegimeExpired  = "expired"
)

// Facts is what the node knows when the status is asked.
type Facts struct {
	Regime        string
	Now           float64
	Role          string // "leader", "follower" or "candidate"
	HasLeader     bool
	CommitIndex   uint64
	LastApplied   uint64
	FreshUntil    float64
	LastCurrent   float64
	StaleWindowMs float64
	StartedAt     float64
	FreshSince    float64 // when the current run of being fresh began, if HasFreshSince
	HasFreshSince bool
	WallOffset    float64 // wall clock minus the monotonic clock, in ms, if HasWallOffset
	HasWallOffset bool
}

// ZoneState is the state of one zone.
type ZoneState struct {
	State        string
	Reason       string // "" for none
	SinceMs      float64
	SinceWallMs  int64
	HasSinceWall bool
	LagEntries   uint64
	LeaseLeftMs  int64
	HasLeaseLeft bool
	Version      uint64
	HasVersion   bool
}

// AsMap is the state as the status view writes it.
func (z ZoneState) AsMap() map[string]any {
	out := map[string]any{"state": z.State, "reason": nil, "since_ms": int64(z.SinceMs), "since_wall_ms": nil, "lag_entries": z.LagEntries,
		"lease_left_ms": nil}
	if z.Reason != "" {
		out["reason"] = z.Reason
	}
	if z.HasSinceWall {
		out["since_wall_ms"] = z.SinceWallMs
	}
	if z.HasLeaseLeft {
		out["lease_left_ms"] = z.LeaseLeftMs
	}
	if z.HasVersion {
		out["version"] = z.Version
	}
	return out
}

func reason(f Facts) string {
	switch {
	case f.Role == "leader":
		return "leader without a majority"
	case !f.HasLeader:
		return "no leader known"
	case f.LastApplied < f.CommitIndex:
		return "catching up"
	case !f.HasFreshSince:
		return "restarted"
	}
	return "leader unreachable"
}

// NodeState is (state, reason, since) of the node's regime, before any zone being divergent is taken into account.
func NodeState(f Facts) (state, why string, since float64) {
	switch f.Regime {
	case RegimeFresh:
		if f.HasFreshSince {
			return StateCurrent, "", f.FreshSince
		}
		return StateCurrent, "", f.StartedAt
	case RegimeStarting:
		return StateStale, reason(f), f.StartedAt
	case RegimeStale:
		return StateStale, reason(f), max(f.LastCurrent, f.StartedAt)
	}
	return StateUnreachable, reason(f), max(f.LastCurrent+f.StaleWindowMs, f.StartedAt)
}

// ZoneVersion is one zone of the node: its text and version.
type ZoneVersion struct {
	Zone    string
	Version uint64
}

// Describe gives the state of each zone. divergentSince maps the text of each divergent zone to the time the divergence was found.
func Describe(f Facts, zones []ZoneVersion, divergentSince map[string]float64) map[string]ZoneState {
	state, why, since := NodeState(f)
	lag := uint64(0)
	if f.CommitIndex > f.LastApplied {
		lag = f.CommitIndex - f.LastApplied
	}
	var lease int64
	hasLease := false
	if state == StateCurrent && !math.IsInf(f.FreshUntil, 1) { // the node's own "never" is a large finite number, and gives a lease
		lease, hasLease = max(0, int64(f.FreshUntil-f.Now)), true
	}
	out := map[string]ZoneState{}
	for _, z := range zones {
		s := ZoneState{State: state, Reason: why, SinceMs: since, LagEntries: lag, LeaseLeftMs: lease, HasLeaseLeft: hasLease, Version: z.Version,
			HasVersion: true}
		if at, divergent := divergentSince[z.Zone]; divergent {
			s.State, s.Reason, s.SinceMs, s.LeaseLeftMs, s.HasLeaseLeft = StateDivergent, "content mismatch", at, 0, false
		}
		if f.HasWallOffset {
			s.SinceWallMs, s.HasSinceWall = int64(s.SinceMs+f.WallOffset), true
		}
		out[z.Zone] = s
	}
	return out
}
