package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func TestCheckOnlyDoesNotReadCredentialsOrCheckpoint(t *testing.T) {
	cfg := config{MeterID: "meter", ScopeID: "scope", Node: "node", Mode: "per-model",
		GPUUUIDs: []string{"GPU-a"}, MaxReadSkewSeconds: 5,
		DCGMEndpoint: "http://127.0.0.1:1/metrics", Namespace: "ns", Selector: "app=inference",
		Container: "vllm", Checkpoint: "/nonexistent/checkpoint", InferencePort: 8000,
		Kubeconfig: "/nonexistent/kubeconfig"}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "meter.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"-config", path, "-check", "-listen", "invalid-address"}); err != nil {
		t.Fatalf("check-only must not touch the live environment: %v", err)
	}
	for _, mode := range []string{"single-endpoint", "unsupported"} {
		cfg.Mode = mode
		raw, _ := json.Marshal(cfg)
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		err := run(context.Background(), []string{"-config", path, "-check"})
		if (err == nil) != (mode == "single-endpoint") {
			t.Fatalf("unexpected mode validation %q: %v", mode, err)
		}
	}
	cfg.Mode = "per-model"
	for _, seconds := range []int{-1, 0, 10, 3601} {
		cfg.MaxCounterStallSeconds = seconds
		raw, _ := json.Marshal(cfg)
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		err := run(context.Background(), []string{"-config", path, "-check"})
		if (err == nil) != (seconds >= 0 && seconds <= 3600) {
			t.Fatalf("unexpected counter-stall limit validation %d: %v", seconds, err)
		}
		cfg.MaxCounterStallSeconds = 0
		cfg.RunID, cfg.EvidencePath, cfg.HelperSHA256 = "run", "/nonexistent/evidence.db",
			"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		cfg.Automatic = &automaticConfig{
			Binding:        contract.Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"},
			DrainDirectory: "/nonexistent/drain", GatewayListen: "127.0.0.1:0",
			PollMilliseconds: 1000, ExitTimeoutSeconds: 30, RequestTimeoutSeconds: 60}
		raw, _ = json.Marshal(cfg)
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		if err := run(context.Background(), []string{"-config", path, "-check", "-listen", "invalid-address"}); err != nil {
			t.Fatalf("automatic check opened an operational resource: %v", err)
		}
	}
}

func TestExampleConfigurationIsAccepted(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "energyops", "meter.json")
	if err := run(context.Background(), []string{"-config", path, "-check"}); err != nil {
		t.Fatal(err)
	}
}

func TestCheckAcceptsAggregatorAndPluggableProviders(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "meter-a1.json")
	raw := `{
		"meterID": "cpca-meter-a1",
		"scopeID": "energyops/qwen25-7b",
		"node": "h100-node-1",
		"mode": "per-model",
		"gpuUUIDs": ["GPU-0"],
		"maxReadSkewSeconds": 2,
		"dcgmEndpoint": "http://127.0.0.1:9400/metrics",
		"namespace": "energyops",
		"selector": "app=vllm",
		"container": "vllm",
		"checkpoint": "/var/lib/kubelet/device-plugins/kubelet_internal_checkpoint",
		"inferencePort": 8000,
		"energyProvider": "dcgm",
		"inferenceProvider": "generic-prometheus",
		"inferenceConfig": {"output_tokens_metric": "tgi_generated_tokens_total"},
		"aggregator": {"address": "aitra-meter-aggregation:9091", "windowSeconds": 30}
	}`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if err := run(context.Background(), []string{"-config", path, "-check"}); err != nil {
		t.Fatalf("expected valid A1 config with -check, got: %v", err)
	}
}
