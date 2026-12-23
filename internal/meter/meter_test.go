package meter

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/client"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/energy/dcgm"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/inference/vllm"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/sources"
)

type discoveryFunc func(context.Context) ([]Endpoint, error)

func (f discoveryFunc) Endpoints(ctx context.Context) ([]Endpoint, error) { return f(ctx) }

func endpoint(uid, gpu, url string) Endpoint {
	return Endpoint{URL: url, Target: contract.Target{Namespace: "ns", Pod: uid, PodUID: uid,
		Container: "vllm", ProcessID: "container-" + uid, GPUUUIDs: []string{gpu}, Ready: true}}
}

func TestCaptureRejectsEngineRestartAndExcludesFencedReadiness(t *testing.T) {
	for _, mode := range []string{"open", "admission-closed", "engine-paused", "engine-restarted"} {
		t.Run(mode, func(t *testing.T) {
			var boot atomic.Value
			boot.Store("boot")
			sha := strings.Repeat("b", 64)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(sources.EngineState{Version: "energyops-vllm-exit-v1",
					PodUID: "uid", BootID: boot.Load().(string), PID: 123, ScriptSHA256: sha,
					AdmissionClosed: mode == "admission-closed", EnginePaused: mode == "engine-paused"})
			}))
			defer server.Close()
			cfg := configFor("single-endpoint")
			cfg.EngineReader = &sources.EngineReader{ScriptSHA256: sha}
			service, err := New(cfg, discoveryFunc(func(context.Context) ([]Endpoint, error) {
				return []Endpoint{endpoint("uid", "GPU-a", server.URL+"/metrics")}, nil
			}), energyFunc(func(context.Context) (map[string]float64, error) {
				return map[string]float64{"GPU-a": 100, "GPU-b": 200}, nil
			}), func(context.Context, string) (vllm.Sample, error) {
				if mode == "engine-restarted" {
					boot.Store("another-boot")
				}
				at := time.Now().UTC()
				return vllm.Sample{Model: "model", StartedAt: at, CompletedAt: at}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err := service.Capture(context.Background())
			if mode == "engine-restarted" {
				if err == nil {
					t.Fatal("engine restart during scrape was accepted")
				}
				return
			}
			if err != nil || len(snapshot.Readings) != 1 || snapshot.Readings[0].Ready != (mode == "open") {
				t.Fatalf("fenced/paused engine readiness incorrect: %+v %v", snapshot, err)
			}
		})
	}
}

func TestCaptureReportsTheTemperatureOfConfiguredGPUs(t *testing.T) {
	exporter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Total energy consumption since boot (in mJ).
DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID="GPU-a"} 12500
DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID="GPU-b"} 500
DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID="GPU-foreign"} 700
DCGM_FI_DEV_GPU_TEMP{UUID="GPU-a"} 61
DCGM_FI_DEV_GPU_TEMP{UUID="GPU-foreign"} 90
`)
	}))
	defer exporter.Close()
	service, err := New(configFor("single-endpoint"), discoveryFunc(func(context.Context) ([]Endpoint, error) {
		return []Endpoint{endpoint("uid", "GPU-a", "unused")}, nil
	}), dcgm.New(map[string]string{"endpoint": exporter.URL}), func(context.Context, string) (vllm.Sample, error) {
		at := time.Now().UTC()
		return vllm.Sample{Model: "model", StartedAt: at, CompletedAt: at}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := service.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]float64{"GPU-a": 12.5, "GPU-b": 0.5}; !maps.Equal(snapshot.EnergyJoules, want) {
		t.Fatalf("energy = %v, want %v", snapshot.EnergyJoules, want)
	}
	if want := map[string]float64{"GPU-a": 61}; !maps.Equal(snapshot.TemperatureC, want) {
		t.Fatalf("temperature = %v, want %v", snapshot.TemperatureC, want)
	}
}

// generous is for limits that a test must not reach, however busy the machine is.
const generous = time.Minute

func configFor(mode string) Config {
	return Config{MeterID: "meter", ScopeID: "scope", Node: "node", Mode: mode,
		GPUUUIDs: []string{"GPU-a", "GPU-b"}, MaxReadSkew: generous}
}

func TestMeterOnlyEndToEndBothModesAndOutage(t *testing.T) {
	for _, mode := range []string{"single-endpoint", "per-model"} {
		t.Run(mode, func(t *testing.T) {
			var unavailable atomic.Bool
			var inferenceCalls atomic.Int32
			raw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if unavailable.Load() {
					http.Error(w, "down", http.StatusServiceUnavailable)
					return
				}
				if r.URL.Path == "/energy" {
					fmt.Fprint(w, "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (mJ)\n"+
						"DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\"} 10000\n"+
						"DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-b\"} 20000\n")
					return
				}
				inferenceCalls.Add(1)
				fmt.Fprint(w, "vllm:generation_tokens_total{model_name=\"same-model\"} 50\n"+
					"vllm:num_requests_running 1\nvllm:num_requests_waiting 0\n")
			}))
			defer raw.Close()
			discover := discoveryFunc(func(context.Context) ([]Endpoint, error) {
				if mode == "single-endpoint" {
					e := endpoint("pod-a", "GPU-a", raw.URL+"/inference")
					e.Target.GPUUUIDs = []string{"GPU-a", "GPU-b"}
					return []Endpoint{e}, nil
				}
				return []Endpoint{endpoint("pod-a", "GPU-a", raw.URL+"/inference"),
					endpoint("pod-b", "GPU-b", raw.URL+"/inference")}, nil
			})
			service, err := New(configFor(mode), discover, dcgm.New(map[string]string{
				"endpoint": raw.URL + "/energy"}), nil)
			if err != nil {
				t.Fatal(err)
			}
			handler, err := Handler(service, "test-token")
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(handler)
			defer server.Close()
			cfg := client.Config{URL: server.URL, Token: "test-token", Timeout: generous,
				Limits: contract.Limits{MeterID: "meter", ScopeID: "scope", Node: "node",
					MaxAge: generous, MaxReadSkew: generous}}
			reader, err := client.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err := reader.Observe(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			want := 1
			if mode == "per-model" {
				want = 2
			}
			if len(snapshot.Readings) != want || inferenceCalls.Load() != int32(want) ||
				snapshot.EnergyJoules["GPU-a"] != 10 || snapshot.Readings[0].OutputTokens != 50 {
				t.Fatalf("unexpected evidence: %+v", snapshot)
			}
			cfg.Token = "wrong-token"
			wrong, _ := client.New(cfg)
			if _, err := wrong.Observe(context.Background()); err == nil {
				t.Fatal("unauthenticated evidence accepted")
			}
			unavailable.Store(true)
			if _, err := reader.Observe(context.Background()); err == nil ||
				!strings.Contains(err.Error(), "Meter acquisition unavailable: meter energy") {
				t.Fatalf("outage returned cached or zero data, or hid its reason: %v", err)
			}
			server.Close()
			if _, err := reader.Observe(context.Background()); err == nil {
				t.Fatal("Meter outage did not refuse observation")
			}
		})
	}
}

func TestCaptureRejectsMidReadAllocationChange(t *testing.T) {
	calls := 0
	discover := discoveryFunc(func(context.Context) ([]Endpoint, error) {
		calls++
		gpu := "GPU-a"
		if calls > 1 {
			gpu = "GPU-b"
		}
		return []Endpoint{endpoint("pod-a", gpu, "unused")}, nil
	})
	raw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (mJ)\n"+
			"DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\"} 10000\n"+
			"DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-b\"} 20000\n")
	}))
	defer raw.Close()
	service, err := New(configFor("per-model"), discover, dcgm.New(map[string]string{"endpoint": raw.URL}),
		func(context.Context, string) (vllm.Sample, error) {
			now := time.Now().UTC()
			return vllm.Sample{Model: "model", StartedAt: now, CompletedAt: now}, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Capture(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "allocation changed") {
		t.Fatalf("allocation transition not refused: %v", err)
	}
}

func TestMeterClientRejectsForeignAndMalformedEvidence(t *testing.T) {
	for _, body := range []string{
		`{"version":"upstream-but-not-cpca"}`,
		`{"unexpected":"field"}`,
		`{} {}`,
	} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, body)
			}))
			defer server.Close()
			reader, err := client.New(client.Config{URL: server.URL, Token: "token", Timeout: generous,
				Limits: contract.Limits{MeterID: "meter", ScopeID: "scope", Node: "node",
					MaxAge: generous, MaxReadSkew: generous}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := reader.Observe(context.Background()); err == nil {
				t.Fatal("foreign or malformed evidence accepted")
			}
		})
	}
}

func TestClientRefusesStaleEvidenceAndRedirect(t *testing.T) {
	now := time.Now().UTC().Add(-time.Hour)
	snapshot := contract.Snapshot{Version: contract.Version, ID: "id", SessionID: "session",
		MeterID: "meter", ScopeID: "scope", Node: "node", Mode: "single-endpoint",
		StartedAt: now, CompletedAt: now, EnergyStartedAt: now, EnergyCompletedAt: now,
		EnergyJoules: map[string]float64{"GPU-a": 1},
		Readings: []contract.Reading{{Target: endpoint("pod-a", "GPU-a", "").Target,
			StartedAt: now, CompletedAt: now}}}
	snapshot.Readings[0].Model = "model"
	_ = snapshot.Seal()
	var redirect atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if redirect.Load() {
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
			return
		}
		_ = json.NewEncoder(w).Encode(snapshot)
	}))
	defer server.Close()
	reader, err := client.New(client.Config{URL: server.URL, Token: "token", Timeout: generous,
		Limits: contract.Limits{MeterID: "meter", ScopeID: "scope", Node: "node",
			MaxAge: generous, MaxReadSkew: generous}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Observe(context.Background()); err == nil {
		t.Fatal("stale evidence accepted")
	}
	redirect.Store(true)
	if _, err := reader.Observe(context.Background()); err == nil {
		t.Fatal("Meter redirect followed")
	}
}
