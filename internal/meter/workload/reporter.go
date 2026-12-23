// Package workload provides experiment-independent Meter request reporting/routing.
package workload

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// Sink is implemented by the Meter-only HTTP client.
type Sink interface {
	RegisterPlan(context.Context, contract.RequestPlan) (contract.Receipt, error)
	RecordRequests(context.Context, contract.RequestBatch) ([]contract.Receipt, error)
}

// Reporter retains identical events for explicit retry after ambiguous failures.
// Inference itself is never retried by this type.
type Reporter struct {
	plan     contract.RequestPlan
	sink     Sink
	mu       sync.Mutex
	started  map[string]contract.RequestEvent
	pending  map[string]contract.RequestEvent
	finished map[string]bool
	ids      map[string]bool
}

// NewReporter durably registers the frozen denominator before any inference.
func NewReporter(ctx context.Context, plan contract.RequestPlan, sink Sink) (*Reporter, error) {
	if sink == nil {
		return nil, fmt.Errorf("meter request sink required")
	}
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	if _, err := sink.RegisterPlan(ctx, plan); err != nil {
		return nil, err
	}
	plan.Requests = slices.Clone(plan.Requests)
	ids := map[string]bool{}
	for _, request := range plan.Requests {
		ids[request.ID] = true
	}
	return &Reporter{plan: plan, sink: sink, started: map[string]contract.RequestEvent{},
		pending: map[string]contract.RequestEvent{}, finished: map[string]bool{}, ids: ids}, nil
}

func (r *Reporter) deliver(ctx context.Context, event contract.RequestEvent) error {
	r.mu.Lock()
	r.pending[event.ID()] = event
	r.mu.Unlock()
	_, err := r.sink.RecordRequests(ctx, contract.RequestBatch{ScopeID: r.plan.ScopeID,
		RunID: r.plan.RunID, TraceID: r.plan.TraceID, Events: []contract.RequestEvent{event}})
	if err == nil {
		r.mu.Lock()
		delete(r.pending, event.ID())
		r.mu.Unlock()
	}
	return err
}

// Begin must succeed before a client/gateway forwards a request.
func (r *Reporter) Begin(ctx context.Context, id string, at time.Time) error {
	r.mu.Lock()
	if _, exists := r.started[id]; exists {
		r.mu.Unlock()
		return fmt.Errorf("request identity already attempted; inference retries are forbidden")
	}
	if !r.ids[id] || at.Before(r.plan.OriginAt) {
		r.mu.Unlock()
		return fmt.Errorf("unknown or premature frozen request")
	}
	event := contract.RequestEvent{Binding: r.plan.Binding, Source: r.plan.Source, TraceID: r.plan.TraceID,
		Kind: "arrival", RequestID: id, At: at, OfferedAtSeconds: at.Sub(r.plan.OriginAt).Seconds()}
	r.started[id] = event
	r.mu.Unlock()
	return r.deliver(ctx, event)
}

// Complete preserves the producer's timings; it does not calculate server tokens.
func (r *Reporter) Complete(ctx context.Context, id string, at time.Time, success bool,
	ttft, tpot *float64, outputTokens uint64) error {
	r.mu.Lock()
	arrival, exists := r.started[id]
	finished := r.finished[id]
	r.mu.Unlock()
	if !exists || finished {
		return fmt.Errorf("completion without an attempted arrival")
	}
	event := arrival
	event.Kind, event.At, event.Success = "result", at, success
	event.TTFTMS, event.TPOTMS, event.OutputTokens = ttft, tpot, outputTokens
	if _, err := contract.ReplayRequests(r.plan, []contract.RequestEvent{arrival, event}, at); err != nil {
		return err
	}
	r.mu.Lock()
	if r.finished[id] {
		r.mu.Unlock()
		return fmt.Errorf("completion already recorded")
	}
	r.finished[id] = true
	r.mu.Unlock()
	if ttft != nil {
		value := *ttft
		event.TTFTMS = &value
	}
	if tpot != nil {
		value := *tpot
		event.TPOTMS = &value
	}
	return r.deliver(ctx, event)
}

// Flush retries arrivals before results with identical IDs/timestamps.
func (r *Reporter) Flush(ctx context.Context) error {
	r.mu.Lock()
	var arrivals, results []contract.RequestEvent
	for _, event := range r.pending {
		if event.Kind == "arrival" {
			arrivals = append(arrivals, event)
		} else {
			results = append(results, event)
		}
	}
	r.mu.Unlock()
	var failures []error
	for _, event := range append(arrivals, results...) {
		failures = append(failures, r.deliver(ctx, event))
	}
	return errors.Join(failures...)
}
