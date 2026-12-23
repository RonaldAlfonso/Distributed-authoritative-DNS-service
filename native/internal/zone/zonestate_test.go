package zone

// The decision of tests/test_zonestate.py (DecisionTest).

import (
	"math"
	"testing"
)

const window = 30000

func facts(edit func(*Facts)) Facts {
	f := Facts{Regime: RegimeFresh, Now: 100_000, Role: "follower", HasLeader: true, CommitIndex: 10, LastApplied: 10, FreshUntil: 100_300,
		LastCurrent: 100_000, StaleWindowMs: window, StartedAt: 1_000, FreshSince: 50_000, HasFreshSince: true, WallOffset: 1_700_000_000_000,
		HasWallOffset: true}
	if edit != nil {
		edit(&f)
	}
	return f
}

var zones = []ZoneVersion{{"example.com.", 7}, {"example.org.", 3}}

func one(f Facts) ZoneState { return Describe(f, zones, nil)["example.com."] }

func TestAFreshNodeIsCurrentAndSaysHowLongTheProofLasts(t *testing.T) {
	s := one(facts(nil))
	if s.State != StateCurrent || s.Reason != "" || s.SinceMs != 50_000 || s.LagEntries != 0 || s.LeaseLeftMs != 300 || !s.HasLeaseLeft ||
		s.SinceWallMs != 50_000+1_700_000_000_000 || s.Version != 7 {
		t.Fatalf("%+v", s)
	}
	if s := one(facts(func(f *Facts) { f.FreshUntil = math.Inf(1) })); s.HasLeaseLeft {
		t.Fatal("a lease that never ends has no time left to say")
	}
}

func TestAStaleNodeIsStaleSinceItsLastProofAndTheReasonFollowsWhatItKnows(t *testing.T) {
	stale := func(f *Facts) { f.Regime, f.FreshUntil, f.LastCurrent = RegimeStale, 100_000, 99_000 }
	for _, c := range []struct {
		edit   func(*Facts)
		reason string
	}{
		{func(f *Facts) { f.Role = "leader" }, "leader without a majority"},
		{func(f *Facts) { f.HasLeader = false }, "no leader known"},
		{func(f *Facts) { f.CommitIndex = 12 }, "catching up"},
		{func(f *Facts) { f.HasFreshSince = false }, "restarted"},
		{func(*Facts) {}, "leader unreachable"},
	} {
		s := one(facts(func(f *Facts) { stale(f); c.edit(f) }))
		if s.State != StateStale || s.Reason != c.reason || s.SinceMs != 99_000 || s.HasLeaseLeft {
			t.Fatalf("%s: %+v", c.reason, s)
		}
	}
	// the order of the design
	all := func(f *Facts) { stale(f); f.CommitIndex, f.HasFreshSince = 12, false }
	if one(facts(func(f *Facts) { all(f); f.Role, f.HasLeader = "leader", false })).Reason != "leader without a majority" ||
		one(facts(func(f *Facts) { all(f); f.HasLeader = false })).Reason != "no leader known" || one(facts(all)).Reason != "catching up" {
		t.Fatal("the reasons are not in the order of the design")
	}
}

func TestExpiredStartingAndTheStartOfTheNode(t *testing.T) {
	s := one(facts(func(f *Facts) { f.Regime, f.Now, f.FreshUntil, f.LastCurrent = RegimeExpired, 140_000, 100_000, 99_000 }))
	if s.State != StateUnreachable || s.SinceMs != 99_000+window || s.Reason != "leader unreachable" {
		t.Fatalf("%+v", s)
	}
	s = one(facts(func(f *Facts) {
		f.Regime, f.FreshUntil, f.LastCurrent, f.HasFreshSince, f.StartedAt = RegimeStarting, 100_000, 0, false, 90_000
	}))
	if s.State != StateStale || s.Reason != "restarted" || s.SinceMs != 90_000 {
		t.Fatalf("%+v", s)
	}
	s = one(facts(func(f *Facts) { f.Regime, f.FreshUntil, f.LastCurrent, f.StartedAt = RegimeStale, 100_000, 0, 90_000 }))
	if s.SinceMs != 90_000 {
		t.Fatal("the state began before the node started")
	}
}

func TestADivergentZoneIsDivergentWhateverTheRegime(t *testing.T) {
	for _, regime := range []string{RegimeFresh, RegimeStale, RegimeExpired} {
		states := Describe(facts(func(f *Facts) {
			f.Regime = regime
			if regime != RegimeFresh {
				f.FreshUntil = 100_000
			}
		}), zones, map[string]float64{"example.com.": 77_000})
		d := states["example.com."]
		if d.State != StateDivergent || d.Reason != "content mismatch" || d.SinceMs != 77_000 || d.HasLeaseLeft ||
			states["example.org."].State == StateDivergent {
			t.Fatalf("%s: %+v", regime, states)
		}
	}
}

func TestWallTimeLagAndTheFieldsOfTheStatus(t *testing.T) {
	if one(facts(func(f *Facts) { f.HasWallOffset = false })).HasSinceWall {
		t.Fatal("a wall time without a wall clock")
	}
	if one(facts(func(f *Facts) { f.Regime, f.CommitIndex, f.FreshUntil = RegimeStale, 15, 100_000 })).LagEntries != 5 ||
		one(facts(func(f *Facts) { f.CommitIndex = 3 })).LagEntries != 0 {
		t.Fatal("lag")
	}
	m := one(facts(nil)).AsMap()
	for _, k := range []string{"state", "reason", "since_ms", "since_wall_ms", "lag_entries", "lease_left_ms", "version"} {
		if _, ok := m[k]; !ok {
			t.Fatal("missing", k)
		}
	}
	if len(m) != 7 {
		t.Fatal(m)
	}
}
