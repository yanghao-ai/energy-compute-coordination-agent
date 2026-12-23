package meter

import (
	"context"
	"errors"
	"maps"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/inference/vllm"
)

type residencyDiscovery struct {
	discoveryFunc
	read func() map[string]contract.ResidentOwner
}

func (d residencyDiscovery) ResidentAllocations(context.Context, []string,
	map[string]contract.ResidentOwner) (AllocationObservation, error) {
	owners := maps.Clone(d.read())
	digest, err := residencyDigest(owners)
	return AllocationObservation{Owners: owners, Digest: digest}, err
}

func TestResidencyCaptureKeepsDepartedGPUUntilDurableRelease(t *testing.T) {
	ctx := context.Background()
	journal, err := evidence.Open(filepath.Join(t.TempDir(), "evidence.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = journal.Close() }()
	binding := contract.Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"}
	old := contract.ResidentOwner{Namespace: "ns", Pod: "old", PodUID: "old", Container: "vllm"}
	current := map[string]contract.ResidentOwner{"GPU-a": old}
	cfg := configFor("single-endpoint")
	cfg.RunID, cfg.Journal = "run", journal
	inferenceCalls := 0
	value := 100.0
	service, err := New(cfg, residencyDiscovery{discoveryFunc: func(context.Context) ([]Endpoint, error) {
		t.Fatal("residency acquisition must not require running inference endpoints")
		return nil, nil
	}, read: func() map[string]contract.ResidentOwner { return current }},
		energyFunc(func(context.Context) (map[string]float64, error) {
			value++
			return map[string]float64{"GPU-a": value, "GPU-b": value * 2}, nil
		}), func(context.Context, string) (vllm.Sample, error) {
			inferenceCalls++
			return vllm.Sample{}, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	first, err := service.CaptureResidency(ctx, binding)
	if err != nil || first.After["GPU-a"] != old {
		t.Fatalf("startup residency not observed: %+v %v", first, err)
	}
	delete(first.After, "GPU-a")
	current = map[string]contract.ResidentOwner{}
	second, err := service.CaptureResidency(ctx, binding)
	if err != nil || second.After["GPU-a"] != old || inferenceCalls != 0 {
		t.Fatalf("checkpoint disappearance incorrectly released residency: %+v %v", second, err)
	}
	next := contract.ResidentOwner{Namespace: "ns", Pod: "new", PodUID: "new", Container: "vllm"}
	current["GPU-a"] = next
	if _, err := service.CaptureResidency(ctx, binding); err == nil {
		t.Fatal("GPU reuse accepted before final/release proof")
	}
	at := time.Now().UTC()
	point := contract.LifecyclePoint{Target: contract.Target{Namespace: "ns", Pod: "old", PodUID: "old",
		Container: "vllm", ProcessID: "docker://old", Model: "model", GPUUUIDs: []string{"GPU-a"}},
		EngineBootID: "boot", EnginePID: 123, At: at, Tokens: 100}
	base := contract.LifecycleEvent{Binding: binding, Kind: "baseline", Point: point, StartedAt: at,
		Source: "meter-vllm", SourceDigest: strings.Repeat("a", 64), SnapshotID: "baseline"}
	final := base
	final.Kind, final.Source = "final", "meter-vllm-final"
	final.RoutingFenced, final.AdmissionClosed, final.EnginePaused = true, true, true
	final.RoutingFencedAt, final.ScriptSHA256 = at, strings.Repeat("b", 64)
	release := base
	release.Kind, release.Source, release.ContainerState = "release", "meter-runtime", "exited"
	release.KnownGPUPIDs, release.ObservedGPUPIDs, release.GPUProcessesGone = []string{"123"}, []string{}, true
	for _, event := range []contract.LifecycleEvent{base, final, release} {
		if _, err := journal.RecordLifecycle(ctx, event, time.Now(), time.Second); err != nil {
			t.Fatal(err)
		}
	}
	third, err := service.CaptureResidency(ctx, binding)
	if err != nil || third.After["GPU-a"] != next {
		t.Fatalf("proven release did not allow a new allocation: %+v %v", third, err)
	}
	wrong := binding
	wrong.Nonce = "other"
	if _, err := service.CaptureResidency(ctx, wrong); !errors.Is(err, evidence.ErrConflict) {
		t.Fatalf("run owner changed after acquisition: %v", err)
	}
}

func TestResidencyCaptureAllowsEmptyTargetAndRefusesArchiveFailure(t *testing.T) {
	ctx := context.Background()
	journal, err := evidence.Open(filepath.Join(t.TempDir(), "evidence.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = journal.Close() }()
	cfg := configFor("per-model")
	cfg.RunID, cfg.Journal = "run", journal
	calls := 0
	service, err := New(cfg, residencyDiscovery{read: func() map[string]contract.ResidentOwner {
		return map[string]contract.ResidentOwner{}
	}}, energyFunc(func(context.Context) (map[string]float64, error) {
		calls++
		return map[string]float64{"GPU-a": 100, "GPU-b": 200}, nil
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	binding := contract.Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"}
	snapshot, err := service.CaptureResidency(ctx, binding)
	if err != nil || len(snapshot.Before) != 0 || !snapshot.Persisted {
		t.Fatalf("zero-running-target energy acquisition failed: %+v %v", snapshot, err)
	}
	if _, err := journal.Get(ctx, "residency", snapshot.ID, "scope", "run"); err != nil {
		t.Fatal(err)
	}
	restarted, err := New(cfg, residencyDiscovery{read: func() map[string]contract.ResidentOwner {
		t.Fatal("restart cannot silently reuse the previous acquisition session")
		return nil
	}}, energyFunc(func(context.Context) (map[string]float64, error) {
		t.Fatal("restart must be rejected before sources")
		return nil, nil
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.CaptureResidency(ctx, binding); err == nil {
		t.Fatal("a new Meter session silently resumed the previous run")
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := service.CaptureResidency(ctx, binding); err == nil || calls != 1 {
		t.Fatal("archive outage did not refuse acquisition before sources")
	}
}
