package node

// The published view of a node and its regime (docs/architecture/architecture.md section 3.3). Port of src/p18/core/view.py.
//
// A view is an immutable value. The node builds a new one when something changes and publishes it by replacing one reference. Query
// goroutines read the view and the clock and need no lock. Times are monotonic milliseconds of the node's own process.

import (
	"p18/internal/dns"
	"p18/internal/zone"
)

// Regime is what a node can say about its data (DS-02 5.1).
type Regime string

const (
	Starting Regime = zone.RegimeStarting // recovery has not finished: the node knows nothing it can vouch for
	Fresh    Regime = zone.RegimeFresh    // the node proves its data is current
	Stale    Regime = zone.RegimeStale    // not proven, but the last proof is younger than the stale window
	Expired  Regime = zone.RegimeExpired  // the last proof is older than the stale window
)

type View struct {
	Zones         map[string]*zone.Zone // by apex key; never changed after it is published
	FreshUntil    float64               // the node proves it is current while now < FreshUntil
	LastCurrent   float64               // the last time it was fresh
	StaleWindowMs float64               // W
	Divergent     map[string]dns.Name   // apexes of zones that failed the hash check, by key
	Starting      bool
}

// RegimeAt is the regime of the view at a time of the node's clock.
func (v *View) RegimeAt(now float64) Regime {
	switch {
	case v.Starting:
		return Starting
	case now < v.FreshUntil:
		return Fresh
	case now-v.LastCurrent <= v.StaleWindowMs:
		return Stale
	}
	return Expired
}
