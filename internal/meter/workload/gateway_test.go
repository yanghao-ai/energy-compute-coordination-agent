package workload

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

type memorySink struct {
	mu     sync.Mutex
	plan   contract.RequestPlan
	events []contract.RequestEvent
	fail   bool
}

func (s *memorySink) RegisterPlan(_ context.Context, p contract.RequestPlan) (contract.Receipt, error) {
	s.plan = p
	return contract.Receipt{}, nil
}
func (s *memorySink) RecordRequests(_ context.Context, b contract.RequestBatch) ([]contract.Receipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return nil, errors.New("Meter unavailable")
	}
	s.events = append(s.events, b.Events...)
	return nil, nil
}

func TestGatewayReportsRealStreamAndRequiresMeterAdmission(t *testing.T) {
	ctx := context.Background()
	plan := contract.RequestPlan{Binding: contract.Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"},
		Source: "gateway", TraceID: strings.Repeat("a", 64), OriginAt: time.Now().Add(-time.Second),
		Requests: []contract.ScheduledRequest{{ID: "r1"}, {ID: "r2", AtSeconds: .1}, {ID: "r3", AtSeconds: .2}}}
	sink := &memorySink{}
	reporter, err := NewReporter(ctx, plan, sink)
	if err != nil {
		t.Fatal(err)
	}
	var upstreamCalls atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamCalls.Add(1)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"text\":\"hello\"}]}\n\n"+
			"data: {\"usage\":{\"completion_tokens\":2},\"choices\":[]}\n\ndata: [DONE]\n\n")
	}))
	defer backend.Close()
	gateway, err := NewGateway(plan.Binding, "token", "", time.Second, reporter)
	if err != nil {
		t.Fatal(err)
	}
	target := contract.RouteTarget{Target: contract.Target{Namespace: "ns", Pod: "pod", PodUID: "uid",
		Container: "vllm", ProcessID: "container", GPUUUIDs: []string{"GPU-a"}}, URL: backend.URL}
	front := httptest.NewServer(gateway)
	defer front.Close()
	call := func(id string) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, front.URL+"/v1/completions", strings.NewReader(`{"stream":true}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer token")
		req.Header.Set("X-CPCA-Trace-ID", plan.TraceID)
		req.Header.Set("X-CPCA-Request-ID", id)
		res, err := front.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, res.Body)
		_ = res.Body.Close()
		return res.StatusCode
	}
	if call("r1") != http.StatusServiceUnavailable || upstreamCalls.Load() != 0 {
		t.Fatal("gateway forwarded to an unmetered backend")
	}
	if _, err := gateway.Fence(ctx, target); err != nil {
		t.Fatal(err)
	}
	if err := gateway.Admit(ctx, target); err != nil {
		t.Fatal(err)
	}
	if call("r2") != http.StatusOK || upstreamCalls.Load() != 1 {
		t.Fatal("admitted inference was not forwarded")
	}
	// Body EOF precedes the deferred evidence acknowledgement; synchronize via routing drain.
	if _, err := gateway.Fence(ctx, target); err != nil {
		t.Fatal(err)
	}
	if err := gateway.Admit(ctx, target); err != nil {
		t.Fatal(err)
	}
	sink.mu.Lock()
	sink.fail = true
	sink.mu.Unlock()
	if call("r3") != http.StatusServiceUnavailable || upstreamCalls.Load() != 1 {
		t.Fatal("Meter arrival failure was bypassed with inference")
	}
	sink.mu.Lock()
	sink.fail = false
	sink.mu.Unlock()
	if err := reporter.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	sink.mu.Lock()
	events := append([]contract.RequestEvent(nil), sink.events...)
	sink.mu.Unlock()
	data, err := contract.ReplayRequests(plan, events, time.Now())
	if err != nil || !data.Results["r2"].Success || data.Results["r2"].OutputTokens != 2 ||
		data.Results["r2"].TTFTMS == nil || data.Results["r2"].TPOTMS == nil || data.Results["r1"].Success {
		t.Fatalf("gateway evidence did not preserve actual outcomes/timings: %+v %v", data, err)
	}
}
