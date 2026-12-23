package contract

import (
	"fmt"
	"time"
)

// SteadyPolicy is explicit queue history policy, not counter CV or a capacity claim.
type SteadyPolicy struct {
	MinDuration time.Duration
	MaxGap      time.Duration
	MaxRunning  uint64
	MaxWaiting  uint64
}

type Steady struct {
	Since       time.Time `json:"since"`
	ConfirmedAt time.Time `json:"confirmedAt"`
	CycleIDs    []string  `json:"cycleIDs"`
}

// EvaluateSteady requires a bounded, unchanged, ready process census throughout.
// Queue nonaccumulation is deliberately conservative: no sampled queue may rise.
func EvaluateSteady(cycles []Cycle, now time.Time, limits Limits, policy SteadyPolicy) (Steady, error) {
	var out Steady
	if len(cycles) < 2 || policy.MinDuration <= 0 || policy.MaxGap <= 0 {
		return out, fmt.Errorf("steady state needs explicit bounded multi-cycle history")
	}
	first := cycles[0]
	if len(first.Readings) == 0 {
		return out, fmt.Errorf("steady history has no live inference processes")
	}
	previous := first
	for i, cycle := range cycles {
		if err := cycle.Validate(cycle.CompletedAt, limits); err != nil {
			return Steady{}, err
		}
		if !cycle.Complete || cycle.Binding != first.Binding || cycle.SessionID != first.SessionID ||
			len(cycle.Readings) != len(first.Readings) || len(cycle.Lifecycles.Processes) != len(first.Lifecycles.Processes) ||
			i > 0 && (!previous.CompletedAt.Before(cycle.StartedAt) ||
				cycle.CompletedAt.Sub(previous.CompletedAt) > policy.MaxGap) {
			return Steady{}, fmt.Errorf("steady history has a gap, restart, entry or incomplete exit")
		}
		points := map[string]LifecyclePoint{}
		for _, point := range previous.Readings {
			points[point.PodUID] = point
		}
		for _, point := range cycle.Readings {
			prior, ok := points[point.PodUID]
			if !ok || !point.Ready || !point.SameProcess(prior) || point.Tokens < prior.Tokens ||
				point.Running > policy.MaxRunning || point.Waiting > policy.MaxWaiting ||
				point.Running > prior.Running || point.Waiting > prior.Waiting {
				return Steady{}, fmt.Errorf("unready, changed or accumulating inference queues")
			}
		}
		out.CycleIDs = append(out.CycleIDs, cycle.ID)
		previous = cycle
	}
	out.Since, out.ConfirmedAt = first.StartedAt, previous.CompletedAt
	if out.ConfirmedAt.Sub(out.Since) < policy.MinDuration {
		return Steady{}, fmt.Errorf("insufficient queue history duration")
	}
	if err := previous.Validate(now, limits); err != nil {
		return Steady{}, err
	}
	return out, nil
}
