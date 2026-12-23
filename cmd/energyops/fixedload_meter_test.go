package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/energyops"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func TestFixedLoadDecideMeterCLI(t *testing.T) {
	now := time.Date(2026, 12, 15, 6, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	hashA := strings.Repeat("a", 64)
	ref := energyops.CalibrationEvidenceRef{ID: "test-profile", SHA256: hashA}

	profile := energyops.FixedLoadProfile{
		Version:            "energyops-fixed-load-reference-v1",
		Scope:              "resident-active-fixed-pool",
		ResidentReplicas:   2,
		GPUUUIDs:           []string{"gpu-1", "gpu-2"},
		WorkloadDigest:     "sha256:" + hashA,
		RepeatsPerCell:     1,
		Inputs:             energyops.FixedLoadProfileInputs{Main: ref, Boundary: ref, MaxSupportedQPS: 50},
		CapacityReferences: map[int]float64{1: 25, 2: 50},
	}
	for _, pt := range []struct {
		qps      float64
		replicas int
		energy   float64
		pass     bool
	}{
		{25, 1, 200, true},
		{25, 2, 100, true},
		{50, 2, 100, true},
	} {
		profile.Cells = append(profile.Cells, energyops.FixedLoadCell{
			QPS: pt.qps, ActiveReplicas: pt.replicas, Status: "pass",
			MeasurementValid: true, ServicePass: pt.pass, NoAccumulationObserved: pt.pass,
			Profile: ref, Source: ref, TraceSHA256: hashA,
			Windows: []energyops.FixedLoadWindow{{
				Seconds: 180, OutputTokens: 100, JoulesPerToken: pt.energy / 100,
				Energy: energyops.FixedLoadEnergy{
					Joules: pt.energy, LowerJ: pt.energy, UpperJ: pt.energy, AverageWatts: pt.energy / 180,
				},
			}},
		})
	}
	rawProfile, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	profileDigest := sha256.Sum256(rawProfile)
	profile.Digest = "sha256:" + hex.EncodeToString(profileDigest[:])
	profileBytes, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	profileFileSum := sha256.Sum256(profileBytes)
	profilePath := filepath.Join(dir, "profile.json")
	if err := os.WriteFile(profilePath, profileBytes, 0600); err != nil {
		t.Fatal(err)
	}
	profileSHA := hex.EncodeToString(profileFileSum[:])

	request := energyops.FixedLoadRequest{
		ExperimentID:      "exp-cli-1",
		RunID:             "run-cli-1",
		TraceID:           hashA,
		Target:            energyops.FixedLoadTarget{ClusterID: "mock", Namespace: "test", Name: "qwen", UID: "deploy-uid-1"},
		WorkloadDigest:    profile.WorkloadDigest,
		ProfileDigest:     profile.Digest,
		QPS:               20,
		InitialReplicas:   2,
		AllowedReplicas:   []int{2, 1},
		TaskSeconds:       180,
		DrainSeconds:      30,
		WindowSeconds:     180,
		MaxObservationAge: energyops.Duration(5 * time.Second),
		ActionTimeout:     energyops.Duration(10 * time.Second),
		Observation:       energyops.FixedLoadObservation{T0: now.Add(-1 * time.Second)},
	}
	reqBytes, _ := json.Marshal(request)
	reqPath := filepath.Join(dir, "request.json")
	if err := os.WriteFile(reqPath, reqBytes, 0600); err != nil {
		t.Fatal(err)
	}

	binding := contract.Binding{ScopeID: "scope", RunID: request.RunID, TargetUID: request.Target.UID, Nonce: "nonce"}
	hashB := strings.Repeat("b", 64)
	mkCycle := func(idx int, at time.Time) contract.Cycle {
		c := contract.Cycle{
			Binding: binding, Version: "cpca-meter-cycle-v1", ID: fmt.Sprint(idx),
			MeterID: "meter", SessionID: "session", Node: "node",
			StartedAt: at, CompletedAt: at.Add(3 * time.Millisecond),
			Complete: true, Persisted: true,
			Lifecycles: contract.LifecycleResult{Processes: map[string]contract.TokenLifecycle{}},
		}
		owners := map[string]contract.ResidentOwner{}
		for i, gpu := range profile.GPUUUIDs {
			uid := fmt.Sprint(i)
			base := contract.LifecyclePoint{
				Target: contract.Target{
					Namespace: "test", Pod: uid, PodUID: uid, Container: "vllm",
					ProcessID: "container-" + uid, Model: "model", GPUUUIDs: []string{gpu}, Ready: true,
				},
				EngineBootID: "boot-" + uid, EnginePID: 123,
				At: now.Add(-5 * time.Second), Tokens: 100,
			}
			pt := base
			pt.At, pt.Tokens = at, 100+uint64(idx)*10
			c.Readings = append(c.Readings, pt)
			c.Lifecycles.Processes[uid] = contract.TokenLifecycle{Baseline: base, Last: pt, Delta: uint64(idx) * 10}
			c.Lifecycles.OutputTokens += uint64(idx) * 10
			owners[gpu] = contract.ResidentOwner{Namespace: "test", Pod: uid, PodUID: uid, Container: "vllm"}
		}
		c.Residency = contract.ResidencySample{
			Binding: binding, Version: "cpca-meter-residency-v1", ID: "r" + c.ID,
			MeterID: "meter", SessionID: "session", Node: "node",
			StartedAt: at.Add(time.Millisecond), CompletedAt: at.Add(2 * time.Millisecond),
			EnergyStartedAt: at.Add(time.Millisecond), EnergyCompletedAt: at.Add(2 * time.Millisecond),
			EnergyJoules: map[string]float64{"gpu-1": float64(100 + idx), "gpu-2": float64(200 + idx)},
			Before:       owners, After: owners, BeforeDigest: hashB, AfterDigest: hashB, Persisted: true,
		}
		_ = c.Residency.Seal()
		_ = c.Seal()
		return c
	}

	history := []contract.Cycle{mkCycle(0, now.Add(-4*time.Second)), mkCycle(1, now.Add(-3*time.Second))}
	begin, end := mkCycle(2, now.Add(-2*time.Second)), mkCycle(3, now.Add(-100*time.Millisecond))
	plan := contract.RequestPlan{
		Binding: binding, Source: "client", TraceID: request.TraceID,
		OriginAt: request.Observation.T0, Requests: []contract.ScheduledRequest{{ID: "r", AtSeconds: 0.1}},
	}
	planDigest, _ := plan.DurableDigest()
	query := contract.RequestQuery{
		ScopeID: "scope", RunID: request.RunID, TraceID: plan.TraceID,
		EndSeconds: end.StartedAt.Sub(plan.OriginAt).Seconds(),
	}
	lat := 5.0
	quality := contract.RequestMeasurement{
		Version: "cpca-meter-request-measurement-v1", ID: "q",
		MeterID: "meter", SessionID: "session", Node: "node",
		Query: query, Kind: "quality", At: now.Add(-90 * time.Millisecond),
		Persisted: true, PlanDigest: planDigest, EventsDigest: hashB,
		Quality: &contract.Quality{
			Source: "client", TraceID: plan.TraceID, EndSeconds: query.EndSeconds,
			Expected: 1, Completed: 1, SuccessRate: 1, GoodputRate: 1, TTFTP99MS: &lat,
			Pass: true, RollingPass: true, ClientOutputTokens: 1,
		},
	}
	_ = quality.Seal()
	load := quality
	load.ID, load.Kind, load.Quality = "l", "load", nil
	load.At = now.Add(-80 * time.Millisecond)
	load.Query = contract.RequestQuery{
		ScopeID: "scope", RunID: request.RunID, TraceID: plan.TraceID,
		NowSeconds: query.EndSeconds, Window: 0.5, Mode: "arrival-count-v1",
	}
	load.Load = &contract.LoadObservation{Source: "client", ObservedQPS: 20, LoadObservationValid: true}
	_ = load.Seal()
	energy := contract.ResidentMeasurement{
		Version: "cpca-meter-resident-measurement-v1", ID: "e",
		MeterID: "meter", SessionID: "session", Node: "node",
		At: now.Add(-70 * time.Millisecond), Persisted: true,
		Query: contract.ResidencyQuery{ScopeID: "scope", RunID: request.RunID, BeginID: begin.Residency.ID, EndID: end.Residency.ID},
		Result: contract.ResidentEnergy{
			BeginID: begin.Residency.ID, EndID: end.Residency.ID,
			Basis: "conditional-checkpoint-sampled-residency-v1", SourcesDigest: hashB,
			Bounds: contract.ResidencyBounds{MaxSampleGap: 3 * time.Second, LagBasis: "configured-upper-bound", LagEvidenceDigest: hashB},
			LowerJ: 10, UpperJ: 20, PoolEnergyJ: 30,
		},
	}
	_ = energy.Seal()
	low, high := 0.5, 1.0
	window := contract.MeasuredWindow{
		Version: "cpca-meter-window-v1", Model: "model", WorkloadDigest: request.WorkloadDigest,
		CapturedAt: now.Add(-60 * time.Millisecond), Plan: plan, Begin: begin, End: end,
		Quality: quality, Load: load, Energy: energy,
		ServerOutputTokens: 20, JoulesPerTokenLow: &low, JoulesPerTokenHigh: &high,
	}
	_ = window.Seal()
	evidence := energyops.MeterDecisionEvidence{
		Window:               window,
		SteadyHistory:        history,
		SteadyPolicy:         contract.SteadyPolicy{MinDuration: time.Second, MaxGap: 2 * time.Second},
		Limits:               contract.Limits{MeterID: "meter", ScopeID: "scope", Node: "node", RunID: request.RunID, MaxAge: 10 * time.Second, MaxReadSkew: time.Second},
		Deployment:           energyops.MeterDeploymentObservation{TargetUID: request.Target.UID, ResourceVersion: "rv", ObservedAt: now.Add(-50 * time.Millisecond), Desired: 2, Actual: 2, Ready: 2, Available: 2, Endpoints: 2},
		QPSRelativeTolerance: 0.05,
	}
	evBytes, _ := json.Marshal(evidence)
	evPath := filepath.Join(dir, "evidence.json")
	if err := os.WriteFile(evPath, evBytes, 0600); err != nil {
		t.Fatal(err)
	}

	// 1. Valid Meter evidence should produce a valid decision via CLI
	var out bytes.Buffer
	outPath := filepath.Join(dir, "decision.json")
	err = runFixedLoadDecideMeter([]string{
		"-profile", profilePath,
		"-sha256", profileSHA,
		"-request", reqPath,
		"-evidence", evPath,
		"-now", now.Format(time.RFC3339Nano),
		"-output", outPath,
	}, &out)
	if err != nil {
		t.Fatalf("expected valid meter decision, got error: %v", err)
	}
	if !strings.Contains(out.String(), "Meter-only observation:") {
		t.Fatalf("expected Meter-only observation limitation in output, got: %s", out.String())
	}
	written, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("expected output file written: %v", err)
	}

	// An existing result is never replaced.
	if err := runFixedLoadDecideMeter([]string{
		"-profile", profilePath,
		"-sha256", profileSHA,
		"-request", reqPath,
		"-evidence", evPath,
		"-now", now.Format(time.RFC3339Nano),
		"-output", outPath,
	}, &bytes.Buffer{}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected an existing output file to be refused, got: %v", err)
	}
	if kept, err := os.ReadFile(outPath); err != nil || !bytes.Equal(kept, written) {
		t.Fatalf("existing output file was changed: %v", err)
	}

	// 2. Tampered Meter evidence must fail closed
	evidence.Window.ServerOutputTokens = 999
	tamperedBytes, _ := json.Marshal(evidence)
	tamperedPath := filepath.Join(dir, "tampered.json")
	_ = os.WriteFile(tamperedPath, tamperedBytes, 0600)
	var badOut bytes.Buffer
	if err := runFixedLoadDecideMeter([]string{
		"-profile", profilePath,
		"-sha256", profileSHA,
		"-request", reqPath,
		"-evidence", tamperedPath,
		"-now", now.Format(time.RFC3339Nano),
	}, &badOut); err == nil {
		t.Fatal("expected tampered Meter evidence to fail closed")
	}
}
