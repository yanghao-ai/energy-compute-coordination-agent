package meter

import (
	"fmt"
	"math"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

type energyProgress struct {
	Value      float64
	ObservedAt time.Time
	Evidence   contract.CounterProgress
}

func cloneProgress(progress contract.CounterProgress) contract.CounterProgress {
	if progress.LastChangedAt != nil {
		changedAt := *progress.LastChangedAt
		progress.LastChangedAt = &changedAt
	}
	return progress
}

func (m *Meter) counterProgress(values map[string]float64, at time.Time) (map[string]energyProgress, error) {
	next := make(map[string]energyProgress, len(values))
	for gpu, value := range values {
		if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || at.IsZero() {
			return nil, fmt.Errorf("invalid energy counter for %s", gpu)
		}
		before, known := m.progress[gpu]
		state := energyProgress{Value: value, ObservedAt: at, Evidence: before.Evidence}
		if !known {
			state.Evidence.FirstObservedAt = at
		} else {
			if value < before.Value || !at.After(before.ObservedAt) {
				return nil, fmt.Errorf("energy counter reset or unordered acquisition for %s", gpu)
			}
			if value > before.Value {
				changedAt := at
				state.Evidence.LastChangedAt = &changedAt
			}
		}
		if state.Evidence.Observations == ^uint64(0) {
			return nil, fmt.Errorf("energy observation count overflow")
		}
		state.Evidence.Observations++
		reference := state.Evidence.FirstObservedAt
		if state.Evidence.LastChangedAt != nil {
			reference = *state.Evidence.LastChangedAt
		}
		if m.cfg.MaxCounterStall > 0 && at.Sub(reference) > m.cfg.MaxCounterStall {
			return nil, fmt.Errorf("energy counter stopped advancing for %s", gpu)
		}
		next[gpu] = state
	}
	return next, nil
}
