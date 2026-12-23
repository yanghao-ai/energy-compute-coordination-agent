package contract

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
)

// Binding prevents evidence from one measurement run being reused in another.
type Binding struct {
	ScopeID   string `json:"scopeID"`
	RunID     string `json:"runID"`
	TargetUID string `json:"targetUID"`
	Nonce     string `json:"nonce"`
}

// Validate requires an explicit, immutable run owner.
func (b Binding) Validate() error {
	if b.ScopeID == "" || b.RunID == "" || b.TargetUID == "" || b.Nonce == "" {
		return fmt.Errorf("complete measurement run binding is required")
	}
	return nil
}

// LifecyclePoint binds a server token count to both container and engine lifetimes.
type LifecyclePoint struct {
	Target
	EngineBootID string    `json:"engineBootID"`
	EnginePID    int       `json:"enginePID"`
	At           time.Time `json:"at"`
	Tokens       uint64    `json:"tokens"`
	Running      uint64    `json:"running"`
	Waiting      uint64    `json:"waiting"`
}

// LifecycleEvent is collected by Meter; it is not an arbitrary controller upload.
// Supported kinds are baseline, entry, observation, final and release.
type LifecycleEvent struct {
	Binding
	Kind             string         `json:"kind"`
	Point            LifecyclePoint `json:"point"`
	SnapshotID       string         `json:"snapshotID"`
	SourceDigest     string         `json:"sourceDigest"`
	Source           string         `json:"source"`
	StartedAt        time.Time      `json:"startedAt"`
	RoutingFencedAt  time.Time      `json:"routingFencedAt,omitempty"`
	RoutingFenced    bool           `json:"routingFenced,omitempty"`
	AdmissionClosed  bool           `json:"admissionClosed,omitempty"`
	EnginePaused     bool           `json:"enginePaused,omitempty"`
	Inflight         uint64         `json:"inflight"`
	ScriptSHA256     string         `json:"scriptSHA256,omitempty"`
	ContainerState   string         `json:"containerState,omitempty"`
	KnownGPUPIDs     []string       `json:"knownGPUPIDs,omitempty"`
	ObservedGPUPIDs  []string       `json:"observedGPUPIDs"`
	GPUProcessesGone bool           `json:"gpuProcessesGone,omitempty"`
}

// ID is deterministic so replaying a final counter cannot count it twice.
func (e LifecycleEvent) ID() string {
	id := e.Kind + "/" + e.Point.PodUID + "/" + e.Point.EngineBootID
	if e.Kind == "observation" {
		id += "/" + e.SnapshotID
	}
	return id
}

func digestText(value string) bool {
	value = strings.TrimPrefix(value, "sha256:")
	if len(value) != 64 {
		return false
	}
	for _, c := range value {
		if !strings.ContainsRune("0123456789abcdef", c) {
			return false
		}
	}
	return true
}

// Validate checks source facts without confusing a routing fence with GPU release.
func (e LifecycleEvent) Validate(binding Binding, now time.Time, maxReadSkew time.Duration) error {
	if err := binding.Validate(); err != nil {
		return err
	}
	if e.Binding != binding || maxReadSkew <= 0 || e.SnapshotID == "" || !digestText(e.SourceDigest) {
		return fmt.Errorf("lifecycle binding, snapshot or source digest mismatch")
	}
	p := e.Point
	if p.Namespace == "" || p.Pod == "" || p.PodUID == "" || p.Container == "" ||
		p.ProcessID == "" || p.EngineBootID == "" || p.EnginePID <= 0 || p.Model == "" || len(p.GPUUUIDs) == 0 ||
		e.StartedAt.IsZero() || p.At.Before(e.StartedAt) || p.At.After(now) ||
		p.At.Sub(e.StartedAt) > maxReadSkew {
		return fmt.Errorf("incomplete or unbounded lifecycle point")
	}
	seen := map[string]bool{}
	for _, gpu := range p.GPUUUIDs {
		if gpu == "" || seen[gpu] {
			return fmt.Errorf("empty or duplicated lifecycle GPU")
		}
		seen[gpu] = true
	}
	switch e.Kind {
	case "baseline", "observation":
		if e.Source != "meter-vllm" {
			return fmt.Errorf("server token point must originate from the meter vLLM collector")
		}
	case "entry":
		if e.Source != "meter-vllm" || !e.RoutingFenced || e.RoutingFencedAt.IsZero() ||
			e.RoutingFencedAt.After(e.StartedAt) || p.Tokens != 0 || p.Running != 0 ||
			p.Waiting != 0 || e.Inflight != 0 {
			return fmt.Errorf("entry requires a zero-counter, pre-routing server observation")
		}
	case "final":
		if e.Source != "meter-vllm-final" || !e.RoutingFenced || !e.AdmissionClosed ||
			!e.EnginePaused || !digestText(e.ScriptSHA256) || e.RoutingFencedAt.IsZero() ||
			e.StartedAt.Before(e.RoutingFencedAt) || e.Inflight != 0 || p.Running != 0 || p.Waiting != 0 {
			return fmt.Errorf("final token point lacks a complete routing/admission/engine fence")
		}
	case "release":
		if e.Source != "meter-runtime" || !e.GPUProcessesGone ||
			!slices.Contains([]string{"exited", "dead", "absent"}, e.ContainerState) ||
			len(e.KnownGPUPIDs) == 0 || e.ObservedGPUPIDs == nil || len(e.ObservedGPUPIDs) != 0 {
			return fmt.Errorf("GPU release requires runtime state and observed process disappearance")
		}
		known := map[string]bool{}
		for _, pid := range e.KnownGPUPIDs {
			if pid == "" || known[pid] {
				return fmt.Errorf("release has invalid process identity")
			}
			known[pid] = true
		}
	default:
		return fmt.Errorf("unsupported lifecycle evidence kind %q", e.Kind)
	}
	return nil
}

// TokenLifecycle retains each initial/entered process once, including departed Pods.
type TokenLifecycle struct {
	Baseline LifecyclePoint  `json:"baseline"`
	Last     LifecyclePoint  `json:"last"`
	Final    *LifecycleEvent `json:"final,omitempty"`
	Release  *LifecycleEvent `json:"release,omitempty"`
	Delta    uint64          `json:"delta"`
}

// LifecycleResult is independent of strategy, replica count and experimental group.
type LifecycleResult struct {
	OutputTokens uint64                    `json:"outputTokens"`
	Processes    map[string]TokenLifecycle `json:"processes"`
}

func sameLifecycle(a, b LifecyclePoint) bool {
	return a.Namespace == b.Namespace && a.Pod == b.Pod && a.PodUID == b.PodUID &&
		a.Container == b.Container && a.ProcessID == b.ProcessID && a.Model == b.Model &&
		a.EngineBootID == b.EngineBootID && a.EnginePID == b.EnginePID && slices.Equal(a.GPUUUIDs, b.GPUUUIDs)
}

// SameProcess compares container, engine and exclusive GPU identities, not counters.
func (p LifecyclePoint) SameProcess(other LifecyclePoint) bool {
	return sameLifecycle(p, other)
}

// ReplayLifecycles validates ordered events, rejects resets, and never drops exits.
func ReplayLifecycles(events []LifecycleEvent, binding Binding, now time.Time, maxReadSkew time.Duration) (LifecycleResult, error) {
	out := LifecycleResult{Processes: map[string]TokenLifecycle{}}
	if err := binding.Validate(); err != nil {
		return out, err
	}
	owners := map[string]string{}
	releasedAt := map[string]time.Time{}
	seen := map[string]LifecycleEvent{}
	baselineClosed := false
	for _, event := range events {
		if err := event.Validate(binding, now, maxReadSkew); err != nil {
			return out, err
		}
		if previous, ok := seen[event.ID()]; ok {
			if !reflect.DeepEqual(previous, event) {
				return out, fmt.Errorf("lifecycle evidence changed after acknowledgement")
			}
			continue
		}
		seen[event.ID()] = event
		point := event.Point
		if event.Kind != "baseline" {
			baselineClosed = true
		} else if baselineClosed {
			return out, fmt.Errorf("a late baseline cannot replace a zero-counter process entry")
		}
		state, exists := out.Processes[point.PodUID]
		if event.Kind == "baseline" || event.Kind == "entry" {
			if exists {
				return out, fmt.Errorf("duplicate baseline or unapproved process restart")
			}
			for _, gpu := range point.GPUUUIDs {
				if owners[gpu] != "" || !releasedAt[gpu].IsZero() && event.StartedAt.Before(releasedAt[gpu]) {
					return out, fmt.Errorf("GPU allocation overlaps an unreleased lifecycle")
				}
				owners[gpu] = point.PodUID
			}
			out.Processes[point.PodUID] = TokenLifecycle{Baseline: point, Last: point}
			continue
		}
		if !exists || !sameLifecycle(state.Last, point) || point.At.Before(state.Last.At) ||
			point.Tokens < state.Last.Tokens {
			return out, fmt.Errorf("unknown, changed or reset process lifecycle")
		}
		if state.Release != nil {
			return out, fmt.Errorf("evidence appeared after GPU release")
		}
		switch event.Kind {
		case "observation":
			if state.Final != nil && point.Tokens != state.Final.Point.Tokens {
				return out, fmt.Errorf("token count changed after final engine fence")
			}
			state.Last = point
		case "final":
			if state.Final != nil {
				return out, fmt.Errorf("process final proof was replaced")
			}
			if event.StartedAt.Before(state.Baseline.At) {
				return out, fmt.Errorf("final point predates its baseline")
			}
			state.Last, state.Final = point, &event
		case "release":
			if state.Final == nil || point.Tokens != state.Final.Point.Tokens {
				return out, fmt.Errorf("GPU release has no acknowledged final token point")
			}
			for _, gpu := range point.GPUUUIDs {
				if owners[gpu] != point.PodUID {
					return out, fmt.Errorf("release does not own its GPU allocation")
				}
				delete(owners, gpu)
				releasedAt[gpu] = point.At
			}
			state.Last, state.Release = point, &event
		}
		state.Delta = state.Last.Tokens - state.Baseline.Tokens
		out.Processes[point.PodUID] = state
	}
	for _, state := range out.Processes {
		if ^uint64(0)-out.OutputTokens < state.Delta {
			return out, fmt.Errorf("server token total overflow")
		}
		out.OutputTokens += state.Delta
	}
	return out, nil
}

// Complete checks that no departed process was silently omitted from the final census.
func (r LifecycleResult) Complete(points []LifecyclePoint) error {
	live := map[string]bool{}
	for _, point := range points {
		uid := point.PodUID
		if uid == "" || live[uid] {
			return fmt.Errorf("invalid final process census")
		}
		state, exists := r.Processes[uid]
		if !exists || !sameLifecycle(state.Last, point) ||
			state.Last.Tokens != point.Tokens || !state.Last.At.Equal(point.At) {
			return fmt.Errorf("unmetered live process")
		}
		live[uid] = true
	}
	for uid, state := range r.Processes {
		if !live[uid] && (state.Final == nil || state.Release == nil) {
			return fmt.Errorf("departed process lacks final counter or GPU release proof")
		}
		if live[uid] && state.Release != nil {
			return fmt.Errorf("released process remains in the live census")
		}
	}
	return nil
}
