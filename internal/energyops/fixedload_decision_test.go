package energyops

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestDecideFixedLoadSinglePolicy(t *testing.T) {
	for _, tc := range []struct {
		name      string
		qps       float64
		policy    string
		modify    func(*FixedLoadProfile, *FixedLoadRequest)
		outcome   string
		target    int
		reference float64
		reason    string
		wantErr   bool
	}{
		{
			name: "omitted policy uses capacity fallback", qps: 20,
			outcome: "scale-down", target: 1, reference: 25,
			reason: "smallest-capacity-covered-measured-reference",
		},
		{
			name: "explicit policy uses capacity fallback", qps: 20, policy: fixedLoadCapacityPolicy,
			outcome: "scale-down", target: 1, reference: 25,
			reason: "smallest-capacity-covered-measured-reference",
		},
		{
			name: "fractional load uses capacity not nearest measured row", qps: 25.7,
			outcome: "hold", target: 2, reference: 50,
			reason: "smallest-capacity-covered-measured-reference",
		},
		{
			name: "exact row selects lower energy despite more replicas", qps: 25,
			outcome: "hold", target: 2, reference: 25,
			reason: "exact-load-measured-j-per-token-reference",
		},
		{
			name: "exact energy tie prefers current replicas", qps: 25,
			modify: func(p *FixedLoadProfile, _ *FixedLoadRequest) {
				p.Cells[1].Windows = p.Cells[0].Windows
			},
			outcome: "hold", target: 2, reference: 25,
			reason: "exact-load-measured-j-per-token-reference",
		},
		{
			name: "exact row scales down when smaller replica has lower energy", qps: 25,
			modify: func(p *FixedLoadProfile, _ *FixedLoadRequest) {
				p.Cells[0].Windows, p.Cells[1].Windows = p.Cells[1].Windows, p.Cells[0].Windows
			},
			outcome: "scale-down", target: 1, reference: 25,
			reason: "exact-load-measured-j-per-token-reference",
		},
		{
			name: "exact row still requires passing queue evidence", qps: 25,
			modify: func(p *FixedLoadProfile, _ *FixedLoadRequest) {
				p.Cells[0].Status = "rejected"
				p.Cells[0].NoAccumulationObserved = false
			},
			outcome: "hold", target: 2, reference: 25,
			reason: "exact-load-measured-j-per-token-reference",
		},
		{
			name: "lower energy never overrides failed queue evidence", qps: 25,
			modify: func(p *FixedLoadProfile, _ *FixedLoadRequest) {
				p.Cells[1].Status = "rejected"
				p.Cells[1].NoAccumulationObserved = false
			},
			outcome: "scale-down", target: 1, reference: 25,
			reason: "exact-load-measured-j-per-token-reference",
		},
		{
			name: "failed exact row does not skip to successful capacity row", qps: 24,
			outcome: "refuse", target: 2, reference: 24,
			reason: "no-feasible-measured-reference;do-not-skip-to-farther-success",
		},
		{
			name: "fallback still filters unstable queue evidence", qps: 20,
			modify: func(p *FixedLoadProfile, _ *FixedLoadRequest) {
				p.Cells[0].Status = "rejected"
				p.Cells[0].NoAccumulationObserved = false
			},
			outcome: "hold", target: 2, reference: 25,
			reason: "smallest-capacity-covered-measured-reference",
		},
		{
			name: "steady gate still blocks selection", qps: 20,
			modify: func(_ *FixedLoadProfile, r *FixedLoadRequest) {
				r.Observation.QueuesStable = false
			},
			outcome: "refuse", target: 2,
			reason: "initial-identity-replicas-load-or-steady-gate-failed",
		},
		{
			name: "removed policy is rejected", qps: 25, policy: "measured-j-per-token",
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile, request, now := fixedLoadDecisionFixture()
			request.QPS, request.Observation.QPS, request.SelectionPolicy = tc.qps, tc.qps, tc.policy
			if tc.modify != nil {
				tc.modify(&profile, &request)
			}
			profile.Digest = ""
			var err error
			profile.Digest, err = cycleDigest(profile)
			if err != nil {
				t.Fatal(err)
			}
			request.ProfileDigest = profile.Digest
			decision, err := DecideFixedLoad(profile, request, func() time.Time { return now })
			if tc.wantErr {
				if err == nil {
					t.Fatal("removed policy must not silently select another strategy")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if decision.Outcome != tc.outcome || decision.TargetReplicas != tc.target ||
				decision.ReferenceQPS != tc.reference || decision.Reason != tc.reason {
				t.Fatalf("unexpected decision: %+v", decision)
			}
			if decision.SelectionPolicy != fixedLoadCapacityPolicy {
				t.Fatalf("decision did not record the sole policy: %q", decision.SelectionPolicy)
			}
		})
	}
}

func fixedLoadDecisionFixture() (FixedLoadProfile, FixedLoadRequest, time.Time) {
	hash := strings.Repeat("a", 64)
	ref := CalibrationEvidenceRef{ID: "test-profile", SHA256: hash}
	profile := FixedLoadProfile{
		Version: "energyops-fixed-load-reference-v1", Scope: "resident-active-fixed-pool",
		ResidentReplicas: 2, GPUUUIDs: []string{"gpu-1", "gpu-2"},
		WorkloadDigest: "sha256:" + hash, RepeatsPerCell: 1,
		Inputs:             FixedLoadProfileInputs{Main: ref, Boundary: ref, MaxSupportedQPS: 50},
		CapacityReferences: map[int]float64{1: 25, 2: 50},
	}
	for _, point := range []struct {
		qps      float64
		replicas int
		energy   float64
		pass     bool
	}{
		{25, 1, 200, true},
		{25, 2, 100, true},
		{26, 2, 100, true},
		{50, 2, 100, true},
		{24, 1, 100, false},
		{24, 2, 100, false},
	} {
		status := "rejected"
		if point.pass {
			status = "pass"
		}
		profile.Cells = append(profile.Cells, FixedLoadCell{
			QPS: point.qps, ActiveReplicas: point.replicas, Status: status,
			MeasurementValid: true, ServicePass: point.pass, NoAccumulationObserved: point.pass,
			Profile: ref, Source: ref, TraceSHA256: hash,
			Windows: []FixedLoadWindow{{
				Seconds: 180, OutputTokens: 100, JoulesPerToken: point.energy / 100,
				Energy: FixedLoadEnergy{
					Joules: point.energy, LowerJ: point.energy, UpperJ: point.energy,
					AverageWatts: point.energy / 180,
				},
			}},
		})
	}
	now := time.Date(2026, 11, 9, 2, 0, 1, 0, time.UTC)
	t0 := now.Add(-time.Second)
	request := FixedLoadRequest{
		ExperimentID: "test", RunID: "test-run", TraceID: hash,
		Target:         FixedLoadTarget{ClusterID: "mock", Namespace: "test", Name: "model", UID: "test-uid"},
		WorkloadDigest: profile.WorkloadDigest, InitialReplicas: 2, AllowedReplicas: []int{2, 1},
		TaskSeconds: 180, DrainSeconds: 30, WindowSeconds: 180,
		MaxObservationAge: Duration(5 * time.Second), ActionTimeout: Duration(10 * time.Second),
		Observation: FixedLoadObservation{
			SourceMode: "mock", T0: t0, StableSince: t0.Add(-3 * time.Minute),
			SteadyConfirmedAt: t0, ObservedAt: t0, TargetUID: "test-uid",
			WorkloadDigest: profile.WorkloadDigest, GPUUUIDs: profile.GPUUUIDs,
			Desired: 2, Actual: 2, Ready: 2, Available: 2, Endpoints: 2,
			SteadyPass: true, QueuesStable: true, CountersComplete: true, NoRestarts: true,
		},
	}
	return profile, request, now
}

func TestFixedLoadStartupCapacityAdmission(t *testing.T) {
	for _, tc := range []struct {
		name     string
		qps      float64
		replicas int
		modify   func(*FixedLoadProfile)
		outcome  string
		target   int
		reason   string
	}{
		{"lower is inclusive", 25, 1, nil, "admit", 1, "startup-capacity-covered"},
		{"inside bracket advances", 25.5, 1, nil, "admit", 2, "startup-next-capacity-covered-replicas"},
		{"at rejected upper advances", 26, 1, nil, "admit", 2, "startup-next-capacity-covered-replicas"},
		{"above rejected upper advances", 30, 1, nil, "admit", 2, "startup-next-capacity-covered-replicas"},
		{"max lower is inclusive", 50, 2, nil, "admit", 2, "startup-capacity-covered"},
		{"max bracket refuses", 50.5, 2, nil, "refuse", 2, "load-exceeds-max-replica-capacity"},
		{"max rejected upper refuses", 51, 2, nil, "refuse", 2, "load-exceeds-max-replica-capacity"},
		{"configured ceiling still applies", 101, 1, nil, "refuse", 1, "load-exceeds-profile-limit"},
		{"unconfirmed lower cannot admit", 20, 1, func(p *FixedLoadProfile) {
			p.Benchmark.Brackets[0].Status = "inconclusive"
			delete(p.CapacityReferences, 1)
		}, "admit", 2, "startup-next-capacity-covered-replicas"},
		{"missing max evidence is not proven overload", 50.5, 1, func(p *FixedLoadProfile) {
			p.Benchmark.Brackets[1].Status = "inconclusive"
			p.Benchmark.Brackets[1].LowerQPS = nil
			delete(p.CapacityReferences, 2)
		}, "refuse", 1, "max-replica-capacity-unconfirmed"},
		{"continue beyond insufficient next tier", 50.5, 1, func(p *FixedLoadProfile) {
			p.ResidentReplicas = 3
			layout := p.Benchmark.Layouts[1]
			layout.Name, layout.Replicas = "triple", 3
			layout.Endpoints = append(slices.Clone(layout.Endpoints),
				FixedLoadBenchmarkEndpoint{URL: "http://127.0.0.1:9/2", Identity: "endpoint-2"})
			p.Benchmark.Layouts = append(p.Benchmark.Layouts, layout)
			lower, upper := 75.0, 76.0
			p.Benchmark.Brackets = append(p.Benchmark.Brackets, FixedLoadBenchmarkBracket{
				Layout: "triple", Replicas: 3, Status: "bracket-confirmed", LowerQPS: &lower, UpperQPS: &upper})
			p.CapacityReferences[3] = lower
		}, "admit", 3, "startup-next-capacity-covered-replicas"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _, _ := benchmarkDecisionFixture(t)
			p.Inputs.MaxSupportedQPS = 100
			if tc.modify != nil {
				tc.modify(&p)
			}
			sealBenchmarkFixture(t, &p)
			out, err := AdmitFixedLoad(p, tc.qps, tc.replicas)
			if err != nil {
				t.Fatal(err)
			}
			if out.Outcome != tc.outcome || out.TargetReplicas != tc.target || out.Reason != tc.reason ||
				out.ProfileDigest != p.Digest || out.RequestedReplicas != tc.replicas {
				t.Fatalf("unexpected startup admission: %+v", out)
			}
			if tc.name == "max bracket refuses" && !strings.Contains(out.Message, "not proof of a physical limit") {
				t.Fatalf("uncertain bracket was presented as a proven physical overload: %+v", out)
			}
		})
	}
}

func TestFixedLoadDecisionCannotExpandInsideTask(t *testing.T) {
	for _, tc := range []struct {
		qps      float64
		replicas int
		reason   string
	}{
		{25.5, 1, "initial-capacity-not-covered:pre-t0-admission-required"},
		{50.5, 2, "load-exceeds-max-replica-capacity"},
	} {
		p, r, now := benchmarkDecisionFixture(t)
		p.Inputs.MaxSupportedQPS = 100
		sealBenchmarkFixture(t, &p)
		r.ProfileDigest, r.InitialReplicas, r.AllowedReplicas = p.Digest, tc.replicas, []int{tc.replicas}
		r.QPS, r.Observation.QPS = tc.qps, tc.qps
		o := &r.Observation
		o.Desired, o.Actual, o.Ready, o.Available, o.Endpoints = tc.replicas, tc.replicas, tc.replicas, tc.replicas, tc.replicas
		out, err := DecideFixedLoad(p, r, func() time.Time { return now })
		if err != nil || out.Outcome != "refuse" || out.Reason != tc.reason || out.TargetReplicas != tc.replicas {
			t.Fatalf("in-task capacity gap must never become an expansion: %+v %v", out, err)
		}
	}
}
