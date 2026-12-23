package obs

// The hook that the catch-all handlers of the adapters call, so that a failure is counted and also seen. Port of
// src/p18/adapters/errorhook.py.
//
// A goroutine that recovers from a panic, or that meets an error it can do nothing about, does it so that one bad request cannot end it.
// Every such place calls OnError(where, failure) with a short where that names it ("transport.send", "dns.udp_worker"). Reporter is the
// hook of a node: it writes an error event to the node's sink, at most BudgetPerSecond a second, and the next line says how many were
// left out.

import (
	"fmt"
	"sync"
	"time"

	"p18/internal/ports"
)

const (
	MaxMessage      = 300
	BudgetPerSecond = 20
)

// OnError is the hook: where names the handler, failure is what it caught.
type OnError func(where string, failure error)

// Report calls the hook if there is one, and never panics: it runs inside the handling of another failure.
func Report(hook OnError, where string, failure error) {
	if hook == nil || failure == nil {
		return
	}
	defer func() { recover() }()
	hook(where, failure)
}

// Failure turns what recover() returned into an error.
func Failure(r any) error {
	if err, ok := r.(error); ok {
		return err
	}
	return fmt.Errorf("%v", r)
}

type Reporter struct {
	sink     ports.Sink
	node     string
	clock    func() time.Time
	budget   int
	mu       sync.Mutex
	second   int64
	written  int
	leftOut  int
	reported int64
	dropped  int64
}

func NewReporter(sink ports.Sink, node string) *Reporter {
	return &Reporter{sink: sink, node: node, clock: time.Now, budget: BudgetPerSecond}
}

func (r *Reporter) Report(where string, failure error) {
	r.mu.Lock()
	second := r.clock().Unix()
	if second != r.second {
		r.second, r.written = second, 0
	}
	if r.written >= r.budget {
		r.dropped++
		r.leftOut++
		r.mu.Unlock()
		return
	}
	r.written++
	r.reported++
	leftOut := r.leftOut
	r.leftOut = 0
	r.mu.Unlock()
	message := failure.Error()
	if len(message) > MaxMessage {
		message = message[:MaxMessage]
	}
	record := map[string]any{"event": "error", "node": r.node, "where": where, "error": fmt.Sprintf("%T", failure), "message": message}
	if leftOut > 0 {
		record["left_out"] = leftOut // errors since the last line that were not written
	}
	r.sink.Log(record)
}

// Counts is reported (errors written) and suppressed (left out for lack of budget).
func (r *Reporter) Counts() (reported, suppressed int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reported, r.dropped
}
