package evidence

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func TestResidencyArchiveCanReopenAndRecomputeWithoutSensors(t *testing.T) {
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "evidence.db")
	journal, err := Open(file)
	if err != nil {
		t.Fatal(err)
	}
	binding := contract.Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"}
	if err := journal.BindRun(ctx, binding); err != nil {
		t.Fatal(err)
	}
	if err := journal.BindRun(ctx, binding); err != nil {
		t.Fatalf("run binding retry was not idempotent: %v", err)
	}
	start := time.Now().UTC().Add(-time.Minute)
	for i := range 5 {
		at := start.Add(time.Duration(i) * time.Second)
		owner := contract.ResidentOwner{Namespace: "ns", Pod: "pod", PodUID: "uid", Container: "vllm"}
		sample := contract.ResidencySample{Binding: binding, Version: "cpca-meter-residency-v1",
			ID: fmt.Sprint(i), MeterID: "meter", SessionID: "session", Node: "node",
			StartedAt: at, CompletedAt: at, EnergyStartedAt: at, EnergyCompletedAt: at,
			EnergyJoules: map[string]float64{"GPU-a": float64(i) * 10},
			Before:       map[string]contract.ResidentOwner{"GPU-a": owner},
			After:        map[string]contract.ResidentOwner{"GPU-a": owner},
			BeforeDigest: strings.Repeat("a", 64), AfterDigest: strings.Repeat("b", 64), Persisted: true}
		if err := sample.Seal(); err != nil {
			t.Fatal(err)
		}
		if _, err := journal.Put(ctx, "residency", sample.ID, "scope", "run", at, sample); err != nil {
			t.Fatal(err)
		}
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = journal.Close() }()
	limits := contract.Limits{MeterID: "meter", ScopeID: "scope", Node: "node", RunID: "run",
		MaxAge: time.Second, MaxReadSkew: time.Millisecond, RequireDurable: true}
	bounds := contract.ResidencyBounds{MaxSampleGap: 2 * time.Second,
		ExporterLagBound: time.Millisecond, LagBasis: "configured-upper-bound", LagEvidenceDigest: strings.Repeat("c", 64)}
	out, err := journal.MeasureResidency(ctx, binding, "1", "3", limits, bounds)
	if err != nil || out.LowerJ != 20 || out.UpperJ != 20 || out.SourcesDigest == "" {
		t.Fatalf("archived source-only replay failed: %+v %v", out, err)
	}
	binding.Nonce = "other"
	if err := journal.BindRun(ctx, binding); !errors.Is(err, ErrConflict) {
		t.Fatalf("run nonce changed after reopening: %v", err)
	}
	if _, err := journal.MeasureResidency(ctx, binding, "1", "3", limits, bounds); err == nil {
		t.Fatal("foreign run owner reused archived allocations")
	}
}
