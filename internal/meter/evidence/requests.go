package evidence

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// RegisterPlan persists the frozen denominator without storing prompt contents.
func (j *Journal) RegisterPlan(ctx context.Context, plan contract.RequestPlan) (Record, error) {
	if err := plan.Validate(); err != nil {
		return Record{}, err
	}
	return j.Put(ctx, "request-plan", plan.TraceID, plan.ScopeID, plan.RunID, plan.OriginAt, plan)
}

// RequestPlan reads the immutable plan for one trace.
func (j *Journal) RequestPlan(ctx context.Context, scope, run, trace string) (contract.RequestPlan, error) {
	var plan contract.RequestPlan
	record, err := j.Get(ctx, "request-plan", trace, scope, run)
	if err != nil {
		return plan, err
	}
	if err := json.Unmarshal(record.Body, &plan); err != nil {
		return plan, err
	}
	return plan, plan.Validate()
}

// RecordRequests validates and commits bounded batches. On failure, retry the same
// batch: earlier commits are immutable and idempotent, never silently rolled back.
func (j *Journal) RecordRequests(ctx context.Context, scope, run, trace string,
	events []contract.RequestEvent, now time.Time) ([]Record, error) {
	if len(events) == 0 || len(events) > 512 {
		return nil, fmt.Errorf("request event batch must contain 1..512 events")
	}
	plan, err := j.RequestPlan(ctx, scope, run, trace)
	if err != nil {
		return nil, err
	}
	scheduled := map[string]contract.ScheduledRequest{}
	for _, request := range plan.Requests {
		scheduled[request.ID] = request
	}
	var receipts []Record
	for _, event := range events {
		request, known := scheduled[event.RequestID]
		if !known {
			return nil, fmt.Errorf("request event is outside the frozen schedule")
		}
		var prior []contract.RequestEvent
		for _, kind := range []string{"arrival", "result"} {
			key := trace + "/" + event.RequestID + "/" + kind
			record, err := j.Get(ctx, "request-event", key, scope, run)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return nil, err
			}
			var previous contract.RequestEvent
			if err := json.Unmarshal(record.Body, &previous); err != nil {
				return nil, err
			}
			prior = append(prior, previous)
		}
		subset := plan
		subset.Requests = []contract.ScheduledRequest{request}
		if _, err := contract.ReplayRequests(subset, append(prior, event), now); err != nil {
			return nil, err
		}
		record, err := j.Put(ctx, "request-event", event.ID(), scope, run, event.At, event)
		if err != nil {
			return nil, err
		}
		receipts = append(receipts, record)
	}
	return receipts, nil
}

// Requests reconstructs one trace; client and gateway records are never mixed.
func (j *Journal) Requests(ctx context.Context, scope, run, trace string, now time.Time) (contract.RequestData, error) {
	plan, err := j.RequestPlan(ctx, scope, run, trace)
	if err != nil {
		return contract.RequestData{}, err
	}
	records, err := j.List(ctx, scope, run, "request-event")
	if err != nil {
		return contract.RequestData{}, err
	}
	var events []contract.RequestEvent
	for _, record := range records {
		var event contract.RequestEvent
		if err := json.Unmarshal(record.Body, &event); err != nil {
			return contract.RequestData{}, err
		}
		if event.TraceID == trace {
			events = append(events, event)
		}
	}
	return contract.ReplayRequests(plan, events, now)
}
