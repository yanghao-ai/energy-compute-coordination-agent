package energyops

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func meterDecisionFixture(t *testing.T) (FixedLoadProfile, FixedLoadRequest, MeterDecisionEvidence, time.Time) {
	t.Helper()
	profile, request, now := fixedLoadDecisionFixture()
	request.QPS = 20
	profile.Digest, _ = cycleDigest(profile)
	request.ProfileDigest = profile.Digest
	binding := contract.Binding{ScopeID: "scope", RunID: request.RunID, TargetUID: request.Target.UID, Nonce: "nonce"}
	hash := strings.Repeat("b", 64)
	cycle := func(index int, at time.Time) contract.Cycle {
		c := contract.Cycle{Binding: binding, Version: "cpca-meter-cycle-v1", ID: fmt.Sprint(index),
			MeterID: "meter", SessionID: "session", Node: "node", StartedAt: at,
			CompletedAt: at.Add(3 * time.Millisecond), Complete: true, Persisted: true,
			Lifecycles: contract.LifecycleResult{Processes: map[string]contract.TokenLifecycle{}}}
		owners := map[string]contract.ResidentOwner{}
		for i, gpu := range profile.GPUUUIDs {
			uid := fmt.Sprint(i)
			baseline := contract.LifecyclePoint{Target: contract.Target{Namespace: "test", Pod: uid, PodUID: uid,
				Container: "vllm", ProcessID: "container-" + uid, Model: "model", GPUUUIDs: []string{gpu}, Ready: true},
				EngineBootID: "boot-" + uid, EnginePID: 123, At: now.Add(-5 * time.Second), Tokens: 100}
			point := baseline
			point.At, point.Tokens = at, 100+uint64(index)*10
			c.Readings = append(c.Readings, point)
			c.Lifecycles.Processes[uid] = contract.TokenLifecycle{Baseline: baseline, Last: point, Delta: uint64(index) * 10}
			c.Lifecycles.OutputTokens += uint64(index) * 10
			owners[gpu] = contract.ResidentOwner{Namespace: "test", Pod: uid, PodUID: uid, Container: "vllm"}
		}
		c.Residency = contract.ResidencySample{Binding: binding, Version: "cpca-meter-residency-v1",
			ID: "r" + c.ID, MeterID: "meter", SessionID: "session", Node: "node",
			StartedAt: at.Add(time.Millisecond), CompletedAt: at.Add(2 * time.Millisecond),
			EnergyStartedAt: at.Add(time.Millisecond), EnergyCompletedAt: at.Add(2 * time.Millisecond),
			EnergyJoules: map[string]float64{"gpu-1": float64(100 + index), "gpu-2": float64(200 + index)},
			Before:       owners, After: owners, BeforeDigest: hash, AfterDigest: hash, Persisted: true}
		_ = c.Residency.Seal()
		_ = c.Seal()
		return c
	}
	history := []contract.Cycle{cycle(0, now.Add(-4*time.Second)), cycle(1, now.Add(-3*time.Second))}
	begin, end := cycle(2, now.Add(-2*time.Second)), cycle(3, now.Add(-100*time.Millisecond))
	plan := contract.RequestPlan{Binding: binding, Source: "client", TraceID: request.TraceID,
		OriginAt: request.Observation.T0, Requests: []contract.ScheduledRequest{{ID: "r", AtSeconds: .1}}}
	planDigest, _ := plan.DurableDigest()
	query := contract.RequestQuery{ScopeID: "scope", RunID: request.RunID, TraceID: plan.TraceID,
		EndSeconds: end.StartedAt.Sub(plan.OriginAt).Seconds()}
	latency := 5.0
	quality := contract.RequestMeasurement{Version: "cpca-meter-request-measurement-v1", ID: "q",
		MeterID: "meter", SessionID: "session", Node: "node", Query: query, Kind: "quality",
		At: now.Add(-90 * time.Millisecond), Persisted: true, PlanDigest: planDigest, EventsDigest: hash,
		Quality: &contract.Quality{Source: "client", TraceID: plan.TraceID, EndSeconds: query.EndSeconds,
			Expected: 1, Completed: 1, SuccessRate: 1, GoodputRate: 1, TTFTP99MS: &latency,
			Pass: true, RollingPass: true, ClientOutputTokens: 1}}
	_ = quality.Seal()
	load := quality
	load.ID, load.Kind, load.Quality = "l", "load", nil
	load.At = now.Add(-80 * time.Millisecond)
	load.Query = contract.RequestQuery{ScopeID: "scope", RunID: request.RunID, TraceID: plan.TraceID,
		NowSeconds: query.EndSeconds, Window: .5, Mode: "arrival-count-v1"}
	load.Load = &contract.LoadObservation{Source: "client", ObservedQPS: 20, LoadObservationValid: true}
	_ = load.Seal()
	energy := contract.ResidentMeasurement{Version: "cpca-meter-resident-measurement-v1", ID: "e",
		MeterID: "meter", SessionID: "session", Node: "node", At: now.Add(-70 * time.Millisecond), Persisted: true,
		Query: contract.ResidencyQuery{ScopeID: "scope", RunID: request.RunID, BeginID: begin.Residency.ID, EndID: end.Residency.ID},
		Result: contract.ResidentEnergy{BeginID: begin.Residency.ID, EndID: end.Residency.ID,
			Basis: "conditional-checkpoint-sampled-residency-v1", SourcesDigest: hash,
			Bounds: contract.ResidencyBounds{MaxSampleGap: 3 * time.Second,
				LagBasis: "configured-upper-bound", LagEvidenceDigest: hash},
			LowerJ: 10, UpperJ: 20, PoolEnergyJ: 30}}
	_ = energy.Seal()
	low, high := .5, 1.0
	window := contract.MeasuredWindow{Version: "cpca-meter-window-v1", Model: "model",
		WorkloadDigest: request.WorkloadDigest, CapturedAt: now.Add(-60 * time.Millisecond), Plan: plan,
		Begin: begin, End: end, Quality: quality, Load: load, Energy: energy,
		ServerOutputTokens: 20, JoulesPerTokenLow: &low, JoulesPerTokenHigh: &high}
	_ = window.Seal()
	evidence := MeterDecisionEvidence{Window: window, SteadyHistory: history,
		SteadyPolicy: contract.SteadyPolicy{MinDuration: time.Second, MaxGap: 2 * time.Second},
		Limits: contract.Limits{MeterID: "meter", ScopeID: "scope", Node: "node", RunID: request.RunID,
			MaxAge: 10 * time.Second, MaxReadSkew: time.Second},
		Deployment: MeterDeploymentObservation{TargetUID: request.Target.UID,
			ResourceVersion: "rv", ObservedAt: now.Add(-50 * time.Millisecond),
			Desired: 2, Actual: 2, Ready: 2, Available: 2, Endpoints: 2}}
	return profile, request, evidence, now
}

func TestMeterDecisionUsesExistingPolicyAndPreservesSeals(t *testing.T) {
	profile, request, evidence, now := meterDecisionFixture(t)
	decision, err := DecideFixedLoadWithMeter(profile, request, evidence, func() time.Time { return now })
	if err != nil || decision.Outcome != "scale-down" || decision.TargetReplicas != 1 {
		t.Fatalf("Meter observation did not reach the existing decision policy: %+v %v", decision, err)
	}
	profile.WorkloadDigest = strings.Repeat("c", 64)
	if _, err := DecideFixedLoadWithMeter(profile, request, evidence, func() time.Time { return now }); err == nil {
		t.Fatal("Meter path bypassed profile validation/seal")
	}
}

func TestMeterDecisionRefusesMissingHistoryActualLoadAndControlEvidence(t *testing.T) {
	for _, mode := range []string{"single-reading", "actual-load", "control-target", "control-stale", "nullable-quality"} {
		t.Run(mode, func(t *testing.T) {
			profile, request, evidence, now := meterDecisionFixture(t)
			switch mode {
			case "single-reading":
				evidence.SteadyHistory = evidence.SteadyHistory[:1]
			case "actual-load":
				evidence.Window.Load.Load.ObservedQPS = 1
				_ = evidence.Window.Load.Seal()
			case "control-target":
				evidence.Deployment.TargetUID = "other"
			case "control-stale":
				evidence.Deployment.ObservedAt = now.Add(-time.Hour)
			case "nullable-quality":
				evidence.Window.Quality.Quality.Pass = false
				evidence.Window.Quality.Quality.TTFTP99MS = nil
				_ = evidence.Window.Quality.Seal()
			}
			_ = evidence.Window.Seal()
			if _, err := DecideFixedLoadWithMeter(profile, request, evidence, func() time.Time { return now }); err == nil {
				t.Fatal("unestablished Meter observation reached decision")
			}
		})
	}
}
