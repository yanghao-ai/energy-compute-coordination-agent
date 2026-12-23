package contract

import (
	"strings"
	"testing"
	"time"
)

func lifecycleEvent(kind, uid, gpu string, tokens uint64, at time.Time) LifecycleEvent {
	event := LifecycleEvent{
		Binding: Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"},
		Kind:    kind, SnapshotID: kind + "-" + uid, SourceDigest: strings.Repeat("a", 64),
		Source: "meter-vllm", StartedAt: at, Point: LifecyclePoint{
			Target: Target{Namespace: "ns", Pod: uid, PodUID: uid, Container: "vllm",
				ProcessID: "container-" + uid, Model: "model", GPUUUIDs: []string{gpu}},
			EngineBootID: "engine-" + uid, EnginePID: 123, At: at, Tokens: tokens,
		},
	}
	switch kind {
	case "entry":
		event.RoutingFenced, event.RoutingFencedAt = true, at
	case "final":
		event.Source = "meter-vllm-final"
		event.RoutingFenced, event.RoutingFencedAt = true, at
		event.AdmissionClosed, event.EnginePaused = true, true
		event.ScriptSHA256 = strings.Repeat("b", 64)
	case "release":
		event.Source, event.ContainerState = "meter-runtime", "exited"
		event.KnownGPUPIDs, event.ObservedGPUPIDs = []string{"123"}, []string{}
		event.GPUProcessesGone = true
	}
	return event
}

func TestDynamicLifecyclesRetainDepartedTokensAndGPUReuse(t *testing.T) {
	start := time.Now().UTC().Add(-time.Minute)
	at := func(seconds int) time.Time { return start.Add(time.Duration(seconds) * time.Second) }
	events := []LifecycleEvent{
		lifecycleEvent("baseline", "pod-a", "GPU-a", 100, at(0)),
		lifecycleEvent("entry", "pod-b", "GPU-b", 0, at(1)),
		lifecycleEvent("final", "pod-a", "GPU-a", 140, at(2)),
		lifecycleEvent("release", "pod-a", "GPU-a", 140, at(3)),
		lifecycleEvent("entry", "pod-c", "GPU-a", 0, at(4)),
		lifecycleEvent("observation", "pod-b", "GPU-b", 30, at(5)),
		lifecycleEvent("observation", "pod-c", "GPU-a", 20, at(5)),
	}
	// A repeated delivery of the identical final proof must not add its tokens twice.
	events = append(events, events[2])
	result, err := ReplayLifecycles(events, events[0].Binding, time.Now(), time.Second)
	if err != nil || result.OutputTokens != 90 || len(result.Processes) != 3 {
		t.Fatalf("departed tokens or reused GPU incorrectly counted: %+v %v", result, err)
	}
	if err := result.Complete([]LifecyclePoint{events[5].Point, events[6].Point}); err != nil {
		t.Fatal(err)
	}
	if err := result.Complete([]LifecyclePoint{events[5].Point}); err == nil {
		t.Fatal("missing departing process proof was ignored")
	}
}

func TestLifecycleFailuresAreNotZeroFilled(t *testing.T) {
	now := time.Now().UTC()
	base := lifecycleEvent("baseline", "pod-a", "GPU-a", 100, now.Add(-time.Second*5))
	for _, tt := range []struct {
		name   string
		events func() []LifecycleEvent
	}{
		{"nonzero entry", func() []LifecycleEvent {
			return []LifecycleEvent{lifecycleEvent("entry", "pod-a", "GPU-a", 1, now)}
		}},
		{"reset", func() []LifecycleEvent {
			return []LifecycleEvent{base, lifecycleEvent("observation", "pod-a", "GPU-a", 10, now)}
		}},
		{"engine restart", func() []LifecycleEvent {
			event := lifecycleEvent("observation", "pod-a", "GPU-a", 120, now)
			event.Point.EngineBootID = "another-engine"
			return []LifecycleEvent{base, event}
		}},
		{"cross run", func() []LifecycleEvent {
			event := lifecycleEvent("observation", "pod-a", "GPU-a", 120, now)
			event.Nonce = "other-owner"
			return []LifecycleEvent{base, event}
		}},
		{"release without final", func() []LifecycleEvent {
			return []LifecycleEvent{base, lifecycleEvent("release", "pod-a", "GPU-a", 100, now)}
		}},
		{"GPU reuse before release", func() []LifecycleEvent {
			return []LifecycleEvent{base, lifecycleEvent("final", "pod-a", "GPU-a", 120, now),
				lifecycleEvent("entry", "pod-b", "GPU-a", 0, now)}
		}},
		{"backdated GPU entry after release commit", func() []LifecycleEvent {
			return []LifecycleEvent{base,
				lifecycleEvent("final", "pod-a", "GPU-a", 120, now.Add(-time.Second)),
				lifecycleEvent("release", "pod-a", "GPU-a", 120, now),
				lifecycleEvent("entry", "pod-b", "GPU-a", 0, now.Add(-time.Second))}
		}},
		{"late nonzero baseline", func() []LifecycleEvent {
			return []LifecycleEvent{base,
				lifecycleEvent("observation", "pod-a", "GPU-a", 120, now),
				lifecycleEvent("baseline", "pod-b", "GPU-b", 50, now)}
		}},
		{"incomplete final fence", func() []LifecycleEvent {
			event := lifecycleEvent("final", "pod-a", "GPU-a", 120, now)
			event.EnginePaused = false
			return []LifecycleEvent{base, event}
		}},
		{"missing process observation", func() []LifecycleEvent {
			event := lifecycleEvent("release", "pod-a", "GPU-a", 120, now)
			event.ObservedGPUPIDs = nil
			return []LifecycleEvent{base, lifecycleEvent("final", "pod-a", "GPU-a", 120, now), event}
		}},
		{"changed final proof", func() []LifecycleEvent {
			first := lifecycleEvent("final", "pod-a", "GPU-a", 120, now)
			second := first
			second.Point.Tokens = 121
			return []LifecycleEvent{base, first, second}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := ReplayLifecycles(tt.events(), base.Binding, now, time.Second); err == nil {
				t.Fatal("invalid lifecycle was accepted")
			}
		})
	}
}
