package contract

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func residentFixture(at time.Time, index int, owned bool) ResidencySample {
	owners := map[string]ResidentOwner{}
	if owned {
		owners["GPU-a"] = ResidentOwner{Namespace: "ns", Pod: "pod-a", PodUID: "pod-a", Container: "vllm"}
	}
	out := ResidencySample{Binding: Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"},
		Version: "cpca-meter-residency-v1", ID: fmt.Sprint(index), MeterID: "meter", SessionID: "session",
		Node: "node", StartedAt: at, CompletedAt: at.Add(time.Millisecond),
		EnergyStartedAt: at, EnergyCompletedAt: at, EnergyJoules: map[string]float64{
			"GPU-a": 100 + float64(index)*10, "GPU-b": 200 + float64(index)*20},
		Before: owners, After: owners, BeforeDigest: strings.Repeat("a", 64),
		AfterDigest: strings.Repeat("b", 64), Persisted: true}
	_ = out.Seal()
	return out
}

func residencyBounds() ResidencyBounds {
	return ResidencyBounds{MaxSampleGap: 11 * time.Second, ExporterLagBound: time.Second,
		LagBasis: "configured-upper-bound", LagEvidenceDigest: strings.Repeat("c", 64)}
}

func TestResidentEnergyUsesGuardSamplesAndExcludesUnusedGPU(t *testing.T) {
	start := time.Now().UTC().Add(-time.Minute)
	var samples []ResidencySample
	for i := range 5 {
		samples = append(samples, residentFixture(start.Add(time.Duration(i)*10*time.Second), i, true))
	}
	out, err := MeasureResidentEnergy(samples, nil, "1", "3", testLimits(), residencyBounds())
	if err != nil || out.LowerJ != 20 || out.UpperJ != 20 || out.PoolEnergyJ != 60 ||
		out.PerGPU[1].LowerJ != 0 || out.PerGPU[1].UpperJ != 0 {
		t.Fatalf("stable target/unused GPU incorrectly attributed: %+v %v", out, err)
	}
	out, err = MeasureResidentEnergy(samples, nil, "0", "4", testLimits(), residencyBounds())
	if err != nil || out.LowerJ >= out.UpperJ || out.UpperJ > out.PoolEnergyJ {
		t.Fatalf("missing outside-window history must retain uncertainty: %+v %v", out, err)
	}
}

func TestResidentEnergyRetainsReleaseBoundaryUncertainty(t *testing.T) {
	start := time.Now().UTC().Add(-time.Minute)
	var samples []ResidencySample
	for i := range 6 {
		samples = append(samples, residentFixture(start.Add(time.Duration(i)*10*time.Second), i, i < 3))
	}
	events := []LifecycleEvent{
		lifecycleEvent("baseline", "pod-a", "GPU-a", 100, start),
		lifecycleEvent("final", "pod-a", "GPU-a", 140, start.Add(24*time.Second)),
		lifecycleEvent("release", "pod-a", "GPU-a", 140, start.Add(25*time.Second)),
	}
	out, err := MeasureResidentEnergy(samples, events, "1", "4", testLimits(), residencyBounds())
	if err != nil || out.LowerJ != 10 || out.UpperJ != 20 {
		t.Fatalf("transition bracket was presented as exact energy: %+v %v", out, err)
	}
	if _, err := MeasureResidentEnergy(samples, events[:2], "1", "4", testLimits(), residencyBounds()); err == nil {
		t.Fatal("checkpoint disappearance was accepted as physical release")
	}
}

func TestResidentEnergyRejectsInvalidSourceAndBinding(t *testing.T) {
	for _, mode := range []string{"reset", "gap", "session", "run", "missing-counter",
		"missing-owners", "tamper", "lag-not-declared", "lag-no-evidence", "pod-binding-changed"} {
		t.Run(mode, func(t *testing.T) {
			at := time.Now().UTC().Add(-time.Minute)
			samples := []ResidencySample{residentFixture(at, 0, true), residentFixture(at.Add(time.Second), 1, true)}
			bounds := residencyBounds()
			switch mode {
			case "reset":
				samples[1].EnergyJoules["GPU-a"] = 0
			case "gap":
				bounds.MaxSampleGap = time.Millisecond
			case "session":
				samples[1].SessionID = "other"
			case "run":
				samples[1].Nonce = "other"
			case "missing-counter":
				delete(samples[1].EnergyJoules, "GPU-b")
			case "missing-owners":
				samples[1].After = nil
			case "tamper":
				samples[0].EnergyJoules["GPU-a"]++
			case "lag-not-declared":
				bounds.LagBasis = ""
			case "lag-no-evidence":
				bounds.LagEvidenceDigest = ""
			case "pod-binding-changed":
				owner := samples[1].After["GPU-a"]
				owner.Container = "another"
				samples[1].After["GPU-a"] = owner
			}
			if mode != "tamper" {
				if err := samples[1].Seal(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := MeasureResidentEnergy(samples, nil, "0", "1", testLimits(), bounds); err == nil {
				t.Fatal("invalid residency evidence accepted")
			}
		})
	}
}
