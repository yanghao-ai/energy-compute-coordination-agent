package contract

import (
	"fmt"
	"time"
)

// RouteTarget identifies a backend; it is configured by trusted discovery only.
type RouteTarget struct {
	Target
	URL string `json:"url"`
}

// RouteFence is a drained gateway route, not proof of engine or GPU termination.
type RouteFence struct {
	Binding
	PodUID    string    `json:"podUID"`
	ProcessID string    `json:"processID"`
	At        time.Time `json:"at"`
	Inflight  uint64    `json:"inflight"`
}

// Validate binds a routing observation without inventing a physical release.
func (f RouteFence) Validate(binding Binding, target Target, now time.Time, maxAge time.Duration) error {
	if f.Binding != binding || f.PodUID != target.PodUID || f.ProcessID != target.ProcessID ||
		f.At.IsZero() || f.At.After(now) || maxAge <= 0 || now.Sub(f.At) > maxAge || f.Inflight != 0 {
		return fmt.Errorf("unbound, stale or undrained routing fence")
	}
	return binding.Validate()
}
