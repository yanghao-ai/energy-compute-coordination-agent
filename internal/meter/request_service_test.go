package meter

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/client"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/energy/dcgm"
)

func TestRequestMeasurementServiceDurabilityRolesAndCohorts(t *testing.T) {
	journal, err := evidence.Open(filepath.Join(t.TempDir(), "evidence.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	cfg := configFor("per-model")
	cfg.RunID, cfg.Journal = "run", journal
	service, err := New(cfg, discoveryFunc(func(context.Context) ([]Endpoint, error) {
		t.Error("request measurement must not call resource discovery")
		return nil, nil
	}), dcgm.New(map[string]string{"endpoint": "http://127.0.0.1:1"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := Handler(service, "read-token", HandlerOptions{RequestToken: "request-token"})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	readerConfig := client.Config{URL: server.URL, Token: "read-token", RequestToken: "request-token",
		Timeout: time.Second, Limits: contract.Limits{MeterID: "meter", ScopeID: "scope", RunID: "run",
			Node: "node", MaxAge: time.Second, MaxReadSkew: time.Second}}
	reader, err := client.New(readerConfig)
	if err != nil {
		t.Fatal(err)
	}
	origin := time.Now().UTC().Add(-time.Second * 10)
	plan := contract.RequestPlan{Binding: contract.Binding{ScopeID: "scope", RunID: "run",
		TargetUID: "target", Nonce: "nonce"}, Source: "client", TraceID: strings.Repeat("a", 64),
		OriginAt: origin, Requests: []contract.ScheduledRequest{{ID: "one", AtSeconds: 0}}}
	ctx := context.Background()
	if _, err := reader.RegisterPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	arrival := contract.RequestEvent{Binding: plan.Binding, Source: "client", TraceID: plan.TraceID,
		Kind: "arrival", RequestID: "one", At: origin, OfferedAtSeconds: 0}
	result := arrival
	ttft := 20.0
	result.Kind, result.At, result.Success, result.OutputTokens, result.TTFTMS =
		"result", origin.Add(time.Second/2), true, 1, &ttft
	batch := contract.RequestBatch{ScopeID: "scope", RunID: "run", TraceID: plan.TraceID,
		Events: []contract.RequestEvent{arrival, result}}
	if _, err := reader.RecordRequests(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.RecordRequests(ctx, batch); err != nil {
		t.Fatalf("retry was not idempotent: %v", err)
	}
	query := contract.RequestQuery{ScopeID: "scope", RunID: "run", TraceID: plan.TraceID,
		BeginSeconds: 0, EndSeconds: 1, SLO: contract.SLO{TTFTP99MaxMS: 200, TPOTP99MaxMS: 100,
			MinCompletionRate: 1, MinGoodputRate: 1, MaxSendLagMS: 10, MinRequests: 1,
			WindowSeconds: 1, StepSeconds: 1}}
	measurement, err := reader.RequestMeasurement(ctx, query, "quality")
	if err != nil || !measurement.Quality.Pass || !measurement.Quality.RollingPass ||
		measurement.Quality.Source != "client" || !measurement.Persisted {
		t.Fatalf("request quality not preserved: %+v %v", measurement, err)
	}
	if _, err := journal.Get(ctx, "request-quality", measurement.ID, "scope", "run"); err != nil {
		t.Fatalf("quality result was not durable before acknowledgement: %v", err)
	}
	readerConfig.RequestToken = "read-token"
	readOnly, _ := client.New(readerConfig)
	if _, err := readOnly.RecordRequests(ctx, batch); err == nil {
		t.Fatal("read token was allowed to manufacture request evidence")
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.RecordRequests(ctx, batch); err == nil {
		t.Fatal("failed evidence commit acknowledged as successful")
	}
	if _, err := reader.RequestMeasurement(ctx, query, "quality"); err == nil {
		t.Fatal("journal failure was hidden by cached quality")
	}
}
