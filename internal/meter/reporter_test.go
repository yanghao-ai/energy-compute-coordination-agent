package meter

import (
	"context"
	"math"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	measurementv1 "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/proto/measurement/v1"
)

type captureAggregationServer struct {
	measurementv1.UnimplementedMeasurementServiceServer
	mu      sync.Mutex
	reports []*measurementv1.WindowReport
}

func (s *captureAggregationServer) ReportWindow(_ context.Context, req *measurementv1.WindowReport) (*measurementv1.WindowAck, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reports = append(s.reports, proto.Clone(req).(*measurementv1.WindowReport))
	return &measurementv1.WindowAck{Accepted: true}, nil
}

func TestWindowReporterDualFrequencyAndIdleResidual(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	srv := grpc.NewServer()
	agg := &captureAggregationServer{}
	measurementv1.RegisterMeasurementServiceServer(srv, agg)
	go srv.Serve(lis)
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc client: %v", err)
	}
	defer conn.Close()

	reporter, err := NewWindowReporter(WindowReporterConfig{
		Node:              "h100-node-01",
		GPUUUIDs:          []string{"GPU-0", "GPU-1", "GPU-2"},
		EnergyProvider:    "dcgm",
		InferenceProvider: "vllm",
		WindowDuration:    30 * time.Second,
		Client:            measurementv1.NewMeasurementServiceClient(conn),
	})
	if err != nil {
		t.Fatalf("NewWindowReporter: %v", err)
	}

	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	// Feed high-frequency (2s) snapshots spanning a 30s window.
	// GPU-0 + GPU-1 are allocated to model "qwen25-7b-tagged" (via Aitra label); GPU-2 is unallocated (_idle).
	reporter.Observe(contract.Snapshot{
		ID:                "snap-0",
		EnergyCompletedAt: t0,
		CompletedAt:       t0,
		EnergyJoules:      map[string]float64{"GPU-0": 1000, "GPU-1": 2000, "GPU-2": 500},
		Readings: []contract.Reading{
			{
				Target: contract.Target{
					PodUID:      "pod-a",
					Model:       "qwen25-7b",
					GPUUUIDs:    []string{"GPU-0", "GPU-1"},
					Attribution: &contract.Attribution{ModelName: "qwen25-7b-tagged"},
				},
				OutputTokens: 100,
			},
		},
	})
	reporter.Observe(contract.Snapshot{
		ID:                "snap-15",
		EnergyCompletedAt: t0.Add(30 * time.Second),
		CompletedAt:       t0.Add(30 * time.Second),
		EnergyJoules:      map[string]float64{"GPU-0": 4000, "GPU-1": 5000, "GPU-2": 2000},
		Readings: []contract.Reading{
			{
				Target: contract.Target{
					PodUID:      "pod-a",
					Model:       "qwen25-7b",
					GPUUUIDs:    []string{"GPU-0", "GPU-1"},
					Attribution: &contract.Attribution{ModelName: "qwen25-7b-tagged"},
				},
				OutputTokens: 700,
			},
		},
	})

	sent := reporter.Flush(context.Background())
	if sent != 2 {
		t.Fatalf("expected 2 reports (model + _idle), got %d", sent)
	}

	agg.mu.Lock()
	defer agg.mu.Unlock()
	if len(agg.reports) != 2 {
		t.Fatalf("expected 2 received reports, got %d", len(agg.reports))
	}

	modelRep := agg.reports[0]
	if modelRep.ModelName != "qwen25-7b-tagged" {
		t.Fatalf("expected attributed model name qwen25-7b-tagged, got %q", modelRep.ModelName)
	}
	// Multi-GPU sum (ADR-0007): (4000-1000) + (5000-2000) = 6000 J over 30s = 200 W.
	if math.Abs(modelRep.EnergyJoules-6000) > 1e-6 {
		t.Fatalf("expected 6000 J, got %v", modelRep.EnergyJoules)
	}
	if math.Abs(modelRep.PowerWatts-200) > 1e-6 {
		t.Fatalf("expected 200 W, got %v", modelRep.PowerWatts)
	}
	if modelRep.OutputTokens != 600 {
		t.Fatalf("expected window delta OutputTokens=600 (700-100), got %d", modelRep.OutputTokens)
	}

	idleRep := agg.reports[1]
	if idleRep.ModelName != measurementv1.ResidualModelName {
		t.Fatalf("expected residual model _idle, got %q", idleRep.ModelName)
	}
	// Unallocated GPU-2: 2000 - 500 = 1500 J over 30s = 50 W.
	if math.Abs(idleRep.EnergyJoules-1500) > 1e-6 || math.Abs(idleRep.PowerWatts-50) > 1e-6 {
		t.Fatalf("unexpected _idle report: %+v", idleRep)
	}
	if idleRep.OutputTokens != 0 {
		t.Fatalf("expected _idle OutputTokens=0, got %d", idleRep.OutputTokens)
	}
}

func TestBuildProvidersRegistry(t *testing.T) {
	if _, name, err := BuildEnergySource("dcgm", map[string]string{"endpoint": "http://127.0.0.1:9400/metrics"}); err != nil || name != "dcgm" {
		t.Fatalf("dcgm build failed: name=%q err=%v", name, err)
	}
	if _, name, err := BuildInferenceReader("vllm", nil); err != nil || name != "vllm" {
		t.Fatalf("vllm build failed: name=%q err=%v", name, err)
	}
	if _, name, err := BuildInferenceReader("generic-prometheus", map[string]string{
		"output_tokens_metric": "tgi_generated_tokens_total",
	}); err != nil || name != "generic-prometheus" {
		t.Fatalf("generic-prometheus build failed: name=%q err=%v", name, err)
	}
	if _, _, err := BuildEnergySource("unknown-energy", nil); err == nil {
		t.Fatalf("expected error for unknown energy provider")
	}
}
