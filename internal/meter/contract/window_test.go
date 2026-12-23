package contract

import (
	"strings"
	"testing"
	"time"
)

func windowFixture(t *testing.T) (MeasuredWindow, Limits) {
	t.Helper()
	at := time.Now().UTC().Add(-4 * time.Second)
	limits := testLimits()
	limits.MaxAge, limits.RunID = 10*time.Second, "run"
	binding := Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"}
	baseline := LifecyclePoint{Target: Target{Namespace: "ns", Pod: "pod-a", PodUID: "pod-a",
		Container: "vllm", ProcessID: "container", Model: "model", GPUUUIDs: []string{"GPU-a"}, Ready: true},
		EngineBootID: "boot", EnginePID: 123, At: at.Add(-time.Second), Tokens: 100}
	cycle := func(start time.Time, index int, tokens uint64) Cycle {
		point := baseline
		point.At, point.Tokens = start.Add(time.Millisecond), tokens
		residency := residentFixture(start.Add(2*time.Millisecond), index, true)
		c := Cycle{Binding: binding, Version: "cpca-meter-cycle-v1", ID: residency.ID,
			MeterID: "meter", SessionID: "session", Node: "node", StartedAt: start,
			CompletedAt: start.Add(4 * time.Millisecond), Readings: []LifecyclePoint{point},
			Residency: residency, Persisted: true, Complete: true,
			Lifecycles: LifecycleResult{OutputTokens: tokens - 100, Processes: map[string]TokenLifecycle{
				"pod-a": {Baseline: baseline, Last: point, Delta: tokens - 100}}}}
		if err := c.Seal(); err != nil {
			t.Fatal(err)
		}
		return c
	}
	begin, end := cycle(at, 1, 120), cycle(at.Add(2*time.Second), 2, 150)
	plan := RequestPlan{Binding: binding, Source: "client", TraceID: strings.Repeat("a", 64),
		OriginAt: at.Add(-2 * time.Second), Requests: []ScheduledRequest{{ID: "r", AtSeconds: 3}}}
	query := RequestQuery{ScopeID: "scope", RunID: "run", TraceID: plan.TraceID,
		BeginSeconds: begin.CompletedAt.Sub(plan.OriginAt).Seconds(),
		EndSeconds:   end.StartedAt.Sub(plan.OriginAt).Seconds(),
		SLO: SLO{TTFTP99MaxMS: 100, TPOTP99MaxMS: 100, MinCompletionRate: 1,
			MinGoodputRate: 1, MinRequests: 1, MaxSendLagMS: 100, WindowSeconds: 1, StepSeconds: 1}}
	planDigest, _ := plan.DurableDigest()
	latency := 10.0
	quality := RequestMeasurement{Version: "cpca-meter-request-measurement-v1", ID: "quality",
		MeterID: "meter", SessionID: "session", Node: "node", Query: query,
		At: end.CompletedAt.Add(time.Millisecond), Kind: "quality", PlanDigest: planDigest,
		EventsDigest: strings.Repeat("c", 64), Persisted: true,
		Quality: &Quality{Source: "client", TraceID: plan.TraceID, BeginSeconds: query.BeginSeconds,
			EndSeconds: query.EndSeconds, Expected: 1, Completed: 1, SuccessRate: 1, GoodputRate: 1,
			TTFTP99MS: &latency, Pass: true, RollingPass: true, RollingChecked: 1, ClientOutputTokens: 1}}
	_ = quality.Seal()
	load := quality
	load.ID, load.Kind, load.Quality = "load", "load", nil
	load.At = end.CompletedAt.Add(2 * time.Millisecond)
	load.Query = RequestQuery{ScopeID: "scope", RunID: "run", TraceID: plan.TraceID,
		NowSeconds: query.EndSeconds, Window: 1, Mode: "arrival-count-v1"}
	load.Load = &LoadObservation{Source: "client", ObservedQPS: 1, LoadObservationValid: true}
	_ = load.Seal()
	energy := ResidentMeasurement{Version: "cpca-meter-resident-measurement-v1", ID: "energy",
		MeterID: "meter", SessionID: "session", Node: "node",
		Query: ResidencyQuery{ScopeID: "scope", RunID: "run", BeginID: begin.Residency.ID, EndID: end.Residency.ID},
		At:    end.CompletedAt.Add(3 * time.Millisecond), Persisted: true,
		Result: ResidentEnergy{BeginID: begin.Residency.ID, EndID: end.Residency.ID,
			Basis: "conditional-checkpoint-sampled-residency-v1", Bounds: residencyBounds(),
			MaxReadSkew: time.Second, SourcesDigest: strings.Repeat("d", 64),
			PerGPU: []ResidentGPUEnergy{{GPUUUID: "GPU-a", LowerJ: 10, UpperJ: 20}},
			LowerJ: 10, UpperJ: 20, PoolEnergyJ: 30}}
	_ = energy.Seal()
	low, high := 10.0/30, 20.0/30
	w := MeasuredWindow{Version: "cpca-meter-window-v1", Model: "model", WorkloadDigest: strings.Repeat("e", 64),
		CapturedAt: end.CompletedAt.Add(4 * time.Millisecond), Plan: plan, Begin: begin, End: end,
		Quality: quality, Load: load, Energy: energy, ServerOutputTokens: 30,
		JoulesPerTokenLow: &low, JoulesPerTokenHigh: &high}
	_ = w.Seal()
	return w, limits
}

func TestMeterWindowPreservesServerTokensAndConditionalProfile(t *testing.T) {
	w, limits := windowFixture(t)
	if err := w.Validate(time.Now(), limits); err != nil {
		t.Fatal(err)
	}
	if w.ServerOutputTokens == w.Quality.Quality.ClientOutputTokens || *w.JoulesPerTokenLow == *w.JoulesPerTokenHigh {
		t.Fatal("client usage or an exact estimate replaced the original evidence")
	}
	p, err := NewProfile([]ProfileRow{{ID: "measured", Window: w}}, limits)
	if err != nil || p.Validate(limits) != nil {
		t.Fatalf("profile cannot replay its sealed measured window: %v", err)
	}
	result, err := SummarizeFormal("experiment", w, time.Now(), limits)
	if err != nil || !result.ServicePass || result.ExecutionAuthorized {
		t.Fatalf("formal summary lost SLO or invented execution authority: %+v %v", result, err)
	}
	p.Rows[0].Window.ServerOutputTokens++
	if p.Validate(limits) == nil {
		t.Fatal("changed profile accepted")
	}
}

func TestMeterWindowRejectsMixedOrInventedEvidence(t *testing.T) {
	for _, mode := range []string{"client-token-denominator", "wrong-model", "lost-lifetime",
		"changed-events", "stale", "mixed-session", "different-cohort", "exact-estimate"} {
		t.Run(mode, func(t *testing.T) {
			w, limits := windowFixture(t)
			switch mode {
			case "client-token-denominator":
				w.ServerOutputTokens = 1
			case "wrong-model":
				w.Model = "other"
			case "lost-lifetime":
				delete(w.End.Lifecycles.Processes, "pod-a")
				_ = w.End.Seal()
			case "changed-events":
				w.Load.EventsDigest = strings.Repeat("f", 64)
				_ = w.Load.Seal()
			case "stale":
				limits.MaxAge = time.Millisecond
			case "mixed-session":
				w.Energy.SessionID = "other"
				_ = w.Energy.Seal()
			case "different-cohort":
				w.Quality.Query.EndSeconds--
				_ = w.Quality.Seal()
			case "exact-estimate":
				mid := 15.0 / 30
				w.JoulesPerTokenLow, w.JoulesPerTokenHigh = &mid, &mid
			}
			_ = w.Seal()
			if err := w.Validate(time.Now(), limits); err == nil {
				t.Fatal("invalid window accepted")
			}
		})
	}
}

func TestMeterWindowZeroTokensHaveNoEfficiency(t *testing.T) {
	w, limits := windowFixture(t)
	state := w.End.Lifecycles.Processes["pod-a"]
	state.Last.Tokens, state.Delta = 120, 20
	w.End.Lifecycles.Processes["pod-a"] = state
	w.End.Lifecycles.OutputTokens, w.End.Readings[0].Tokens = 20, 120
	_ = w.End.Seal()
	w.ServerOutputTokens, w.JoulesPerTokenLow, w.JoulesPerTokenHigh = 0, nil, nil
	_ = w.Seal()
	if err := w.Validate(time.Now(), limits); err != nil {
		t.Fatal(err)
	}
}

func TestMeterQueueHistoryIsNotSingleReadingOrCounterCV(t *testing.T) {
	w, limits := windowFixture(t)
	policy := SteadyPolicy{MinDuration: time.Second, MaxGap: 3 * time.Second}
	if _, err := EvaluateSteady([]Cycle{w.Begin, w.End}, time.Now(), limits, policy); err != nil {
		t.Fatal(err)
	}
	if _, err := EvaluateSteady([]Cycle{w.End}, time.Now(), limits, policy); err == nil {
		t.Fatal("single empty-queue reading certified steady state")
	}
	w.End.Readings[0].Waiting = 1
	state := w.End.Lifecycles.Processes["pod-a"]
	state.Last.Waiting = 1
	w.End.Lifecycles.Processes["pod-a"] = state
	_ = w.End.Seal()
	policy.MaxWaiting = 2
	if _, err := EvaluateSteady([]Cycle{w.Begin, w.End}, time.Now(), limits, policy); err == nil {
		t.Fatal("increasing queue certified steady state")
	}
}
