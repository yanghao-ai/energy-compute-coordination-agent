package meter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/client"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/sources"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/workload"
)

type autoInventory struct{ targets *[]Endpoint }

func (d autoInventory) Endpoints(context.Context) ([]Endpoint, error) {
	panic("legacy all-or-error discovery must not run in automatic collection")
}
func (d autoInventory) LifecycleEndpoints(context.Context) ([]Endpoint, error) {
	return *d.targets, nil
}
func (d autoInventory) ResidentAllocations(context.Context, []string, map[string]contract.ResidentOwner) (AllocationObservation, error) {
	owners := map[string]contract.ResidentOwner{}
	for _, endpoint := range *d.targets {
		for _, gpu := range endpoint.Target.GPUUUIDs {
			owners[gpu] = contract.ResidentOwner{Namespace: "ns", Pod: endpoint.Target.Pod, PodUID: endpoint.Target.PodUID, Container: "vllm"}
		}
	}
	digest, err := residencyDigest(owners)
	return AllocationObservation{Owners: owners, Digest: digest}, err
}

func TestAutomaticEntryMeterOnlyCycleAndSourceFailure(t *testing.T) {
	ctx := context.Background()
	journal, err := evidence.Open(filepath.Join(t.TempDir(), "evidence.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = journal.Close() }()
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	sha := strings.Repeat("b", 64)
	var tokensA, tokensB atomic.Uint64
	tokensA.Store(100)
	var unavailable atomic.Bool
	var bReleased atomic.Bool
	makeTarget := func(uid, gpu, id string, tokens *atomic.Uint64) Endpoint {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if unavailable.Load() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			if r.URL.Path == "/_energyops/state" {
				_ = json.NewEncoder(w).Encode(sources.EngineState{Version: "energyops-vllm-exit-v1",
					PodUID: uid, BootID: "boot-" + uid, PID: 123, ScriptSHA256: sha})
				return
			}
			fmt.Fprintf(w, "vllm:generation_tokens_total{model_name=\"model\"} %d\n"+
				"vllm:num_requests_running 0\nvllm:num_requests_waiting 0\n", tokens.Load())
		}))
		t.Cleanup(server.Close)
		value := endpoint(uid, gpu, server.URL+"/metrics")
		value.Target.ProcessID = "docker://" + strings.Repeat(id, 64)
		return value
	}
	a := makeTarget("a", "GPU-a", "a", &tokensA)
	b := makeTarget("b", "GPU-b", "b", &tokensB)
	targets := []Endpoint{a}
	binding := contract.Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"}
	gateway, err := workload.NewGateway(binding, "gateway-token", "", time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := configFor("per-model")
	cfg.RunID, cfg.Journal, cfg.EngineReader = "run", journal, &sources.EngineReader{ScriptSHA256: sha}
	energy := 100.0
	service, err := New(cfg, autoInventory{targets: &targets}, energyFunc(func(context.Context) (map[string]float64, error) {
		energy++
		return map[string]float64{"GPU-a": energy, "GPU-b": energy}, nil
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	runtime := sources.RuntimeReader{MaxReadSkew: time.Second, Run: func(_ context.Context, name string, args ...string) ([]byte, error) {
		if name == "nvidia-smi" {
			if bReleased.Load() {
				return []byte("GPU-a, 345\n"), nil
			}
			return []byte("GPU-a, 345\nGPU-b, 346\n"), nil
		}
		if args[0] == "top" {
			if args[1] == strings.Repeat("a", 64) {
				return []byte("PID\n345\n"), nil
			}
			return []byte("PID\n346\n"), nil
		}
		uid := "a"
		if args[3] == strings.Repeat("b", 64) {
			uid = "b"
		}
		if uid == "b" && bReleased.Load() {
			return json.Marshal(map[string]any{"id": args[3], "podUID": uid,
				"state": map[string]any{"Status": "exited", "Running": false, "Pid": 0}})
		}
		return json.Marshal(map[string]any{"id": args[3], "podUID": uid,
			"state": map[string]any{"Status": "running", "Running": true, "Pid": 345}})
	}}
	auto, err := NewAutomatic(service, AutomaticConfig{Binding: binding, Interval: 20 * time.Millisecond,
		ExitTimeout: time.Second, Router: gateway, Runtime: runtime,
		ResidencyBounds: &contract.ResidencyBounds{MaxSampleGap: time.Second,
			LagBasis: "configured-upper-bound", LagEvidenceDigest: strings.Repeat("c", 64)},
		Finals: sources.FinalFiles{Root: root, ScriptSHA256: sha, MaxReadSkew: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := Handler(service, "read-token", HandlerOptions{Automatic: auto, RequestToken: "write-token"})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	reader, err := client.New(client.Config{URL: server.URL, Token: "read-token", RequestToken: "write-token", Timeout: time.Second,
		Limits: contract.Limits{MeterID: "meter", ScopeID: "scope", RunID: "run", Node: "node",
			MaxAge: time.Second, MaxReadSkew: time.Second, RequireDurable: true, RequireEngineIdentity: true}})
	if err != nil {
		t.Fatal(err)
	}
	plan := contract.RequestPlan{Binding: binding, Source: "client", TraceID: strings.Repeat("a", 64),
		OriginAt: time.Now().UTC().Add(-time.Second), Requests: []contract.ScheduledRequest{{ID: "r", AtSeconds: 0}}}
	if _, err := reader.RegisterPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	first, err := auto.Step(ctx)
	if err != nil || !first.Complete || len(first.Readings) != 1 {
		t.Fatalf("initial baseline/cycle failed: %+v %v", first, err)
	}
	tokensA.Store(120)
	targets = append(targets, b)
	tokensB.Store(1)
	if _, err := auto.Step(ctx); err == nil {
		t.Fatal("new Pod entered with a nonzero pre-routing counter")
	}
	tokensB.Store(0)
	second, err := auto.Step(ctx)
	if err != nil || !second.Complete || second.Lifecycles.OutputTokens != 20 || len(second.Readings) != 2 {
		t.Fatalf("zero-token entry not joined: %+v %v", second, err)
	}
	cycle, err := reader.ObserveCycle(ctx)
	if err != nil || cycle.ID != second.ID {
		t.Fatalf("consumer did not read the actual durable Meter cycle: %+v %v", cycle, err)
	}
	tokensB.Store(10)
	third, err := auto.Step(ctx)
	if err != nil || third.Lifecycles.OutputTokens != 30 {
		t.Fatalf("server tokens lost across entry: %+v %v", third, err)
	}
	window, err := reader.CollectWindow(ctx, first, client.WindowOptions{Plan: plan, Model: "model",
		WorkloadDigest: strings.Repeat("e", 64), LoadWindow: .001, LoadMode: "arrival-count-v1",
		SLO: contract.SLO{TTFTP99MaxMS: 100, TPOTP99MaxMS: 100, MinCompletionRate: 1,
			MinGoodputRate: 1, MaxSendLagMS: 100, MinRequests: 1, WindowSeconds: .001, StepSeconds: 1}})
	if err != nil || window.ServerOutputTokens != 30 || window.Quality.Quality.TTFTP99MS != nil {
		t.Fatalf("Meter-only profiling/formal collector lost counters/null quality: %+v %v", window, err)
	}
	if window.JoulesPerTokenLow == nil || window.JoulesPerTokenHigh == nil {
		t.Fatal("conditional Meter energy interval not preserved")
	}
	writeHelper := func(name string, value any) {
		t.Helper()
		file := filepath.Join(root.Name(), "b", "boot-b", name)
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	requested := time.Now().UTC().Format("2006-01-02T15:04:05.000000+00:00")
	writeHelper("request.json", map[string]any{"runID": "run", "nonce": "nonce", "targetUID": "target",
		"podUID": "b", "bootID": "boot-b", "requestedAt": requested})
	pending, err := auto.Step(ctx)
	if err != nil || pending.Complete || pending.Lifecycles.OutputTokens != 30 {
		t.Fatalf("exit without final file was silently completed: complete=%v tokens=%d err=%v",
			pending.Complete, pending.Lifecycles.OutputTokens, err)
	}
	rawAck, err := os.ReadFile(filepath.Join(root.Name(), "b", "boot-b", "routing-ack.json"))
	if err != nil {
		t.Fatal(err)
	}
	var ack map[string]any
	if err := json.Unmarshal(rawAck, &ack); err != nil || ack["requestedAt"] != requested {
		t.Fatalf("automatic exit broke helper timestamp matching: %s %v", rawAck, err)
	}
	stamp := time.Now().UTC()
	writeHelper("final.json", map[string]any{"version": "energyops-vllm-exit-v1", "runID": "run",
		"nonce": "nonce", "targetUID": "target", "podUID": "b", "bootID": "boot-b",
		"scriptSHA256": sha, "pid": 123, "startedAt": stamp, "at": stamp,
		"tokens": json.Number("15.0"), "running": 0, "waiting": 0, "inflight": 0,
		"admissionClosed": true, "enginePaused": true, "tokenSource": "vllm:generation_tokens_total",
		"routingAck": ack})
	final, err := auto.Step(ctx)
	if err != nil || final.Complete || final.Lifecycles.OutputTokens != 35 {
		t.Fatalf("final counter not retained before physical release: complete=%v tokens=%d err=%v",
			final.Complete, final.Lifecycles.OutputTokens, err)
	}
	if _, err := os.Stat(filepath.Join(root.Name(), "b", "boot-b", "receipt.json")); err != nil {
		t.Fatalf("durable final did not produce helper receipt: %v", err)
	}
	bReleased.Store(true)
	targets = targets[:1]
	released, err := auto.Step(ctx)
	if err != nil || !released.Complete || released.Lifecycles.OutputTokens != 35 ||
		released.Lifecycles.Processes["b"].Release == nil {
		t.Fatalf("automatic release lost departed server tokens: complete=%v tokens=%d err=%v",
			released.Complete, released.Lifecycles.OutputTokens, err)
	}
	unavailable.Store(true)
	if _, err := auto.Step(ctx); err == nil {
		t.Fatal("broken helper/source did not invalidate collection")
	}
	if _, err := reader.ObserveCycle(ctx); err == nil {
		t.Fatal("failed collection was hidden by a last-good cache")
	}
	records, err := journal.List(ctx, "scope", "run", "cycle")
	if err != nil || len(records) != 6 {
		t.Fatalf("failed cycle was archived as valid: %d %v", len(records), err)
	}
}
