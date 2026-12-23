package meter

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/inference/vllm"
)

func TestCounterProgressDoesNotInventExporterTimestamps(t *testing.T) {
	start := time.Now().UTC()
	meter := &Meter{cfg: Config{MaxCounterStall: 5 * time.Second}, progress: map[string]energyProgress{}}
	observe := func(seconds int, value float64) (contract.CounterProgress, error) {
		t.Helper()
		next, err := meter.counterProgress(map[string]float64{"GPU-a": value}, start.Add(time.Duration(seconds)*time.Second))
		if err == nil {
			meter.progress = next
		}
		return next["GPU-a"].Evidence, err
	}
	first, err := observe(0, 100)
	if err != nil || first.LastChangedAt != nil || first.Observations != 1 {
		t.Fatalf("first read is not proof of a counter advance: %+v %v", first, err)
	}
	second, err := observe(3, 100)
	if err != nil || second.LastChangedAt != nil {
		t.Fatalf("unchanged counter invented an advance: %+v %v", second, err)
	}
	third, err := observe(4, 110)
	if err != nil || third.LastChangedAt == nil || !third.LastChangedAt.Equal(start.Add(4*time.Second)) {
		t.Fatalf("counter change not recorded: %+v %v", third, err)
	}
	if _, err := observe(10, 110); err == nil {
		t.Fatal("stalled counter accepted")
	}
	if _, err := observe(11, 109); err == nil {
		t.Fatal("decreasing energy counter accepted")
	}
	if _, err := observe(3, 120); err == nil {
		t.Fatal("unordered observation accepted")
	}
	if _, err := observe(12, 120); err != nil {
		t.Fatalf("actual progress should recover a stalled observation: %v", err)
	}
}

type energyFunc func(context.Context) (map[string]float64, error)

func (f energyFunc) StrictDeviceEnergyJoules(ctx context.Context) (map[string]float64, error) {
	return f(ctx)
}

func TestCaptureProgressRequiresSuccessfulArchiveAndDoesNotAliasResponse(t *testing.T) {
	for _, closed := range []bool{false, true} {
		t.Run(map[bool]string{false: "durable", true: "archive-failure"}[closed], func(t *testing.T) {
			journal, err := evidence.Open(filepath.Join(t.TempDir(), "evidence.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = journal.Close() }()
			if closed {
				if err := journal.Close(); err != nil {
					t.Fatal(err)
				}
			}
			cfg := configFor("single-endpoint")
			cfg.RunID, cfg.Journal = "run", journal
			cfg.GPUUUIDs = []string{"GPU-a"}
			value := 100.0
			service, err := New(cfg, discoveryFunc(func(context.Context) ([]Endpoint, error) {
				return []Endpoint{endpoint("uid", "GPU-a", "unused")}, nil
			}), energyFunc(func(context.Context) (map[string]float64, error) {
				value++
				return map[string]float64{"GPU-a": value}, nil
			}), func(context.Context, string) (vllm.Sample, error) {
				at := time.Now().UTC()
				return vllm.Sample{Model: "model", StartedAt: at, CompletedAt: at}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = service.Capture(context.Background())
			if closed {
				if err == nil || len(service.progress) != 0 {
					t.Fatal("failed archive advanced the committed counter history")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err := service.Capture(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			limits := contract.Limits{MeterID: "meter", ScopeID: "scope", Node: "node",
				MaxAge: time.Second, MaxReadSkew: time.Second, MaxCounterStall: time.Second, RequireDurable: true}
			if err := snapshot.Validate(time.Now(), limits); err != nil {
				t.Fatal(err)
			}
			original := *service.progress["GPU-a"].Evidence.LastChangedAt
			*snapshot.EnergyProgress["GPU-a"].LastChangedAt = time.Time{}
			if !service.progress["GPU-a"].Evidence.LastChangedAt.Equal(original) {
				t.Fatal("caller changed Meter counter state through response pointers")
			}
		})
	}
}
