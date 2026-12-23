package aggregation

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	measurementv1 "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/proto/measurement/v1"
)

type staticResolver struct{ meta Metadata }

func (r staticResolver) Resolve(_ context.Context, _, _ string) Metadata { return r.meta }

func TestAggregationThreeTierWindowsMetricsAndSQLiteChargeback(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "agg.db")
	store, err := NewSQLiteStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteStore: %v", err)
	}
	defer store.Close()

	svc := NewService(Config{
		Cluster:               "h100-test",
		ElectricityCostPerKWh: 0.12,
		GridGCO2PerKWh:        400,
		Resolver: staticResolver{meta: Metadata{
			Namespace: "energyops", Workload: "qa", Precision: "bf16",
			Team: "ai-infra", CostCentre: "cc-01", Hardware: "h100",
		}},
		Store: store,
	})
	client := svc.InProcessClient()
	nowMs := time.Now().UTC().UnixMilli()

	// 1. Residual _idle window -> accepted=false, updates idle power.
	ack, err := client.ReportWindow(context.Background(), &measurementv1.WindowReport{
		WindowId: "w-idle", Node: "gpu-node", ModelName: measurementv1.ResidualModelName,
		EnergyJoules: 2100, OutputTokens: 0, PowerWatts: 70, TimestampUnixMs: nowMs,
	})
	if err != nil || ack.Accepted {
		t.Fatalf("_idle window should not be accepted: ack=%+v err=%v", ack, err)
	}

	// 2. Silent window (<30 tokens) -> accepted=false, efficiency zeroed, power preserved.
	ack, err = client.ReportWindow(context.Background(), &measurementv1.WindowReport{
		WindowId: "w-silent", Node: "gpu-node", ModelName: "qwen25-7b",
		EnergyJoules: 3600, OutputTokens: 10, PowerWatts: 120, TimestampUnixMs: nowMs,
	})
	if err != nil || ack.Accepted {
		t.Fatalf("silent window should not be accepted: ack=%+v err=%v", ack, err)
	}

	// 3. Serving window (>=30 tokens) -> accepted=true, J/token=0.5, stored in SQLite.
	ack, err = client.ReportWindow(context.Background(), &measurementv1.WindowReport{
		WindowId: "w-serve-1", Node: "gpu-node", ModelName: "qwen25-7b",
		EnergyJoules: 6000, OutputTokens: 12000, PowerWatts: 200, TimestampUnixMs: nowMs,
	})
	if err != nil || !ack.Accepted {
		t.Fatalf("serving window should be accepted: ack=%+v err=%v", ack, err)
	}

	// Check /metrics output
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status=%d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`aitra_j_per_token{attribution_method="direct",calibration_tier="uncalibrated",hardware="h100",model="qwen25-7b",namespace="energyops",precision="bf16",workload="qa"} 0.5`,
		`aitra_tokens_per_joule{hardware="h100",model="qwen25-7b",namespace="energyops",workload="qa"} 2`,
		`aitra_idle_power_watts{node="gpu-node"} 70`,
		`aitra_idle_time_ratio{node="gpu-node"} 0.5`,
		`aitra_cost_per_million_tokens_usd`,
		`aitra_co2_per_token_grams`,
		`aitra_measurement_window_stable{model_name="qwen25-7b",node="gpu-node"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected metric %q in:\n%s", want, body)
		}
	}

	// Check /api/v1/namespaces?pue=1.2
	rec2 := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/api/v1/namespaces?pue=1.2", nil))
	if rec2.Code != http.StatusOK {
		t.Fatalf("/api/v1/namespaces status=%d", rec2.Code)
	}
	var resp struct {
		Namespaces []NamespaceChargeback `json:"namespaces"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode namespaces: %v", err)
	}
	if len(resp.Namespaces) != 1 || resp.Namespaces[0].Namespace != "energyops" ||
		resp.Namespaces[0].OutputTokens != 12000 || resp.Namespaces[0].EnergyJoulesPUE != 7200 {
		t.Fatalf("unexpected chargeback response: %+v", resp.Namespaces)
	}
}
