package evidence

import (
	"context"
	"encoding/json"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// RecordLifecycle checks the complete prior stream inside the commit transaction.
// The caller must be a Meter collector, not an unrestricted public upload route.
func (j *Journal) RecordLifecycle(ctx context.Context, event contract.LifecycleEvent,
	now time.Time, maxReadSkew time.Duration) (Record, error) {
	return j.put(ctx, "lifecycle", event.ID(), event.ScopeID, event.RunID, event.Point.At, event,
		func(records []Record) error {
			events, err := decodeLifecycles(records)
			if err != nil {
				return err
			}
			events = append(events, event)
			_, err = contract.ReplayLifecycles(events, event.Binding, now, maxReadSkew)
			return err
		})
}

func decodeLifecycles(records []Record) ([]contract.LifecycleEvent, error) {
	events := make([]contract.LifecycleEvent, 0, len(records))
	for _, record := range records {
		var event contract.LifecycleEvent
		if err := json.Unmarshal(record.Body, &event); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, nil
}

// Lifecycles replays persisted evidence after restart, retaining departed processes.
func (j *Journal) Lifecycles(ctx context.Context, binding contract.Binding, now time.Time,
	maxReadSkew time.Duration) (contract.LifecycleResult, error) {
	records, err := j.List(ctx, binding.ScopeID, binding.RunID, "lifecycle")
	if err != nil {
		return contract.LifecycleResult{}, err
	}
	events, err := decodeLifecycles(records)
	if err != nil {
		return contract.LifecycleResult{}, err
	}
	return contract.ReplayLifecycles(events, binding, now, maxReadSkew)
}
