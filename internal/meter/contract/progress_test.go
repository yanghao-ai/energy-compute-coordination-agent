package contract

import (
	"testing"
	"time"
)

func TestConsumerRequiresObservedProgressNotJustFreshHTTP(t *testing.T) {
	at := time.Now().UTC()
	for _, mode := range []string{"valid", "absent", "first-read", "stalled", "future-change", "missing-device"} {
		t.Run(mode, func(t *testing.T) {
			snapshot := fixture(at)
			changed := at.Add(-time.Second)
			snapshot.EnergyProgress = map[string]CounterProgress{}
			for gpu := range snapshot.EnergyJoules {
				snapshot.EnergyProgress[gpu] = CounterProgress{FirstObservedAt: at.Add(-time.Minute),
					LastChangedAt: &changed, Observations: 3}
			}
			switch mode {
			case "absent":
				snapshot.EnergyProgress = nil
			case "first-read":
				snapshot.EnergyProgress["GPU-a"] = CounterProgress{FirstObservedAt: at, Observations: 1}
			case "stalled":
				changed = at.Add(-time.Second * 10)
			case "future-change":
				changed = at.Add(time.Second)
			case "missing-device":
				delete(snapshot.EnergyProgress, "GPU-b")
			}
			if err := snapshot.Seal(); err != nil {
				t.Fatal(err)
			}
			limits := testLimits()
			limits.MaxCounterStall = 5 * time.Second
			err := snapshot.Validate(snapshot.CompletedAt, limits)
			if (err == nil) != (mode == "valid") {
				t.Fatalf("mode=%s err=%v", mode, err)
			}
		})
	}
}
