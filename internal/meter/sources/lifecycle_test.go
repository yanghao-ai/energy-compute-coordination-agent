package sources

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
)

func lifecycleRuntime(terminal *bool) RuntimeReader {
	return RuntimeReader{MaxReadSkew: time.Second, Run: func(_ context.Context, name string, args ...string) ([]byte, error) {
		if name == "nvidia-smi" {
			if *terminal {
				return nil, nil
			}
			return []byte("GPU-a, 345\n"), nil
		}
		if args[0] == "top" {
			return []byte("PID\n345\n"), nil
		}
		status, running, pid := "running", true, 345
		if *terminal {
			status, running, pid = "exited", false, 0
		}
		return json.Marshal(map[string]any{"id": strings.Repeat("a", 64), "podUID": "uid",
			"state": map[string]any{"Status": status, "Running": running, "Pid": pid}})
	}}
}

func TestLifecycleCollectorClosesActualHelperAndRuntimeEvidenceChain(t *testing.T) {
	finals, binding, point, journal, dir := finalFixture(t)
	ctx := context.Background()
	terminal := false
	reader := lifecycleRuntime(&terminal)
	if _, err := reader.RecordOwnership(ctx, journal, binding, point); err != nil {
		t.Fatal(err)
	}
	// The final source must follow ownership observation, as in a real shutdown.
	var value map[string]json.RawMessage
	file := filepath.Join(dir, "uid/boot/final.json")
	raw, err := os.ReadFile(file)
	if err != nil || json.Unmarshal(raw, &value) != nil {
		t.Fatalf("read fixture: %v", err)
	}
	stamp, err := json.Marshal(time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	value["startedAt"], value["at"] = stamp, stamp
	raw, err = json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	collector := LifecycleCollector{Journal: journal, Binding: binding, Finals: finals, Runtime: reader,
		Limits: contract.Limits{RunID: "run", ScopeID: "scope", MaxReadSkew: time.Second}}
	out, err := collector.CollectExit(ctx, "uid")
	if err == nil || out.Final.Point.Tokens != 140 || out.Release != nil {
		t.Fatalf("final counter must precede physical release: %+v %v", out, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "uid/boot/receipt.json")); err != nil {
		t.Fatalf("durable final must unblock helper shutdown: %v", err)
	}
	terminal = true
	out, err = collector.CollectExit(ctx, "uid")
	if err != nil || out.Release == nil {
		t.Fatalf("terminated GPU processes were not finalized: %+v %v", out, err)
	}
	result, err := journal.Lifecycles(ctx, binding, time.Now(), time.Second)
	if err != nil || result.OutputTokens != 40 || result.Complete(nil) != nil {
		t.Fatalf("durable final/release chain cannot be replayed: %+v %v", result, err)
	}
}

func TestLifecycleCollectorArchivesOnlyDurableMeterSnapshots(t *testing.T) {
	_, binding, point, _, _ := finalFixture(t)
	ctx := context.Background()
	journal, err := evidence.Open(filepath.Join(t.TempDir(), "evidence.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = journal.Close() }()
	terminal := false
	collector := LifecycleCollector{Journal: journal, Binding: binding, Runtime: lifecycleRuntime(&terminal),
		Limits: contract.Limits{MeterID: "meter", SessionID: "session", Node: "node", RunID: "run",
			ScopeID: "scope", MaxReadSkew: time.Second, MaxAge: time.Second}}
	at := time.Now().UTC()
	snapshot := contract.Snapshot{Version: contract.Version, ID: "first", MeterID: "meter", SessionID: "session",
		RunID: "run", ScopeID: "scope", Node: "node", Mode: "single-endpoint",
		StartedAt: at, CompletedAt: at, EnergyStartedAt: at, EnergyCompletedAt: at,
		EnergyJoules: map[string]float64{"GPU-a": 100}, Persisted: true,
		Readings: []contract.Reading{{Target: point.Target, EngineBootID: point.EngineBootID,
			EnginePID: point.EnginePID, OutputTokens: 100, StartedAt: at, CompletedAt: at}}}
	if err := snapshot.Seal(); err != nil {
		t.Fatal(err)
	}
	if err := collector.RecordSnapshot(ctx, snapshot, true); err == nil {
		t.Fatal("snapshot persistence flag was trusted without an archive record")
	}
	if _, err := journal.Put(ctx, "snapshot", snapshot.ID, "scope", "run", at, snapshot); err != nil {
		t.Fatal(err)
	}
	if err := collector.RecordSnapshot(ctx, snapshot, true); err != nil {
		t.Fatal(err)
	}
	if err := collector.RecordSnapshot(ctx, snapshot, true); err != nil {
		t.Fatalf("retried baseline failed: %v", err)
	}
	snapshot.ID = "later"
	snapshot.Readings[0].PodUID = "unknown"
	if err := snapshot.Seal(); err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Put(ctx, "snapshot", snapshot.ID, "scope", "run", at, snapshot); err != nil {
		t.Fatal(err)
	}
	if err := collector.RecordSnapshot(ctx, snapshot, false); err == nil {
		t.Fatal("new Pod entered without a pre-routing zero-counter proof")
	}
}
