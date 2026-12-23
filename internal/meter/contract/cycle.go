package contract

import (
	"fmt"
	"time"
)

// Cycle is a durable Meter-only input to profiling, decisions and experiment adapters.
type Cycle struct {
	Binding
	Version     string           `json:"version"`
	ID          string           `json:"id"`
	MeterID     string           `json:"meterID"`
	SessionID   string           `json:"sessionID"`
	Node        string           `json:"node"`
	StartedAt   time.Time        `json:"startedAt"`
	CompletedAt time.Time        `json:"completedAt"`
	Readings    []LifecyclePoint `json:"readings"`
	Lifecycles  LifecycleResult  `json:"lifecycles"`
	Residency   ResidencySample  `json:"residency"`
	Complete    bool             `json:"complete"`
	Persisted   bool             `json:"persisted"`
	Digest      string           `json:"digest"`
}

// Seal hashes correlated observations without asserting source hardware timestamps.
func (c *Cycle) Seal() error {
	copy := *c
	copy.Digest = ""
	digest, err := hashJSON(copy)
	if err != nil {
		return err
	}
	c.Digest = digest
	return nil
}

// Validate rejects stale or inconsistent cycles, including silently omitted exits.
func (c Cycle) Validate(now time.Time, limits Limits) error {
	if c.Version != "cpca-meter-cycle-v1" || c.ID == "" || !c.Persisted ||
		c.Binding != c.Residency.Binding || c.MeterID != c.Residency.MeterID ||
		c.SessionID != c.Residency.SessionID || c.Node != c.Residency.Node ||
		c.StartedAt.IsZero() || c.CompletedAt.Before(c.StartedAt) || c.CompletedAt.After(now) ||
		limits.MaxAge <= 0 || limits.MaxReadSkew <= 0 || now.Sub(c.CompletedAt) > limits.MaxAge ||
		c.CompletedAt.Sub(c.StartedAt) > limits.MaxReadSkew ||
		c.Residency.StartedAt.Before(c.StartedAt) || c.Residency.CompletedAt.After(c.CompletedAt) {
		return fmt.Errorf("unbound, stale or non-durable Meter cycle")
	}
	if err := c.Residency.Validate(now, limits); err != nil {
		return err
	}
	var total uint64
	for uid, state := range c.Lifecycles.Processes {
		if uid == "" || uid != state.Baseline.PodUID || !state.Baseline.SameProcess(state.Last) ||
			state.Last.Tokens < state.Baseline.Tokens || state.Delta != state.Last.Tokens-state.Baseline.Tokens ||
			state.Last.At.Before(state.Baseline.At) || state.Last.At.After(c.CompletedAt) ||
			^uint64(0)-total < state.Delta {
			return fmt.Errorf("invalid token lifecycle census")
		}
		if state.Baseline.Namespace == "" || state.Baseline.Pod == "" ||
			state.Baseline.Container == "" || state.Baseline.ProcessID == "" || state.Baseline.Model == "" ||
			state.Baseline.EngineBootID == "" || state.Baseline.EnginePID <= 0 ||
			len(state.Baseline.GPUUUIDs) == 0 || state.Baseline.At.IsZero() {
			return fmt.Errorf("incomplete engine identity in lifecycle census")
		}
		for _, event := range []*LifecycleEvent{state.Final, state.Release} {
			if event != nil {
				if !event.Point.SameProcess(state.Baseline) || event.Point.Tokens != state.Last.Tokens ||
					event.Point.At.Before(state.Baseline.At) || event.Point.At.After(state.Last.At) {
					return fmt.Errorf("final/release proof does not match process census")
				}
				if err := event.Validate(c.Binding, c.CompletedAt, limits.MaxReadSkew); err != nil {
					return err
				}
			}
		}
		if state.Release != nil && (state.Final == nil || state.Release.Point.Tokens != state.Final.Point.Tokens) {
			return fmt.Errorf("release lost the final server counter")
		}
		total += state.Delta
	}
	if total != c.Lifecycles.OutputTokens {
		return fmt.Errorf("server token total does not match process lifetimes")
	}
	live := map[string]bool{}
	for _, point := range c.Readings {
		if point.At.Before(c.StartedAt) || point.At.After(c.CompletedAt) {
			return fmt.Errorf("active inference reading is not from this cycle")
		}
		state, ok := c.Lifecycles.Processes[point.PodUID]
		if !ok || live[point.PodUID] || !state.Last.SameProcess(point) ||
			state.Last.Tokens != point.Tokens || !state.Last.At.Equal(point.At) ||
			state.Last.Running != point.Running || state.Last.Waiting != point.Waiting || state.Last.Ready != point.Ready {
			return fmt.Errorf("active reading does not match the durable census")
		}
		live[point.PodUID] = true
	}
	if (c.Lifecycles.Complete(c.Readings) == nil) != c.Complete {
		return fmt.Errorf("cycle completeness does not match exit/release evidence")
	}
	copy := c
	if err := copy.Seal(); err != nil || copy.Digest != c.Digest {
		return fmt.Errorf("meter cycle digest mismatch")
	}
	return nil
}
