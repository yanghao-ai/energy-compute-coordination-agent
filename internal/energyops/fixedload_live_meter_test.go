package energyops

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func TestFixedLoadMeterConfigValidation(t *testing.T) {
	cfg := FixedLoadLiveConfig{}
	if err := cfg.validateMeter(); err == nil {
		t.Fatalf("nil meter must be rejected in Meter-only mode")
	}
	cfg.Meter = &FixedLoadMeterConfig{URL: "http://127.0.0.1:19410"}
	if err := cfg.validateMeter(); err == nil {
		t.Fatalf("expected error when meterID/scopeID missing")
	}
	cfg.Meter = &FixedLoadMeterConfig{
		URL: "http://127.0.0.1:19410", MeterID: "h100-meter", ScopeID: "qwen25-7b", Timeout: -1,
	}
	if err := cfg.validateMeter(); err == nil {
		t.Fatalf("expected error on negative timeout")
	}
	cfg.Meter.Timeout = 0
	if err := cfg.validateMeter(); err != nil {
		t.Fatalf("valid meter config rejected: %v", err)
	}
}

func TestApplyMeterSnapshotToSample(t *testing.T) {
	snap := contract.Snapshot{
		ID:           "snap-1",
		Digest:       "abc123",
		EnergyJoules: map[string]float64{"GPU-1": 1234.5},
		Readings: []contract.Reading{
			{
				Target:       contract.Target{PodUID: "pod-1", GPUUUIDs: []string{"GPU-1"}, Ready: true},
				Running:      2,
				Waiting:      1,
				OutputTokens: 987,
			},
		},
	}
	sample := FixedLoadLiveSample{
		EnergyJ: map[string]float64{"GPU-1": 0},
		Pods: []FixedLoadLivePod{
			{Name: "p1", UID: "pod-1", Ready: true, MetricError: "stale"},
			{Name: "p2", UID: "pod-2", Ready: false, Deleting: true},
		},
	}
	if err := applyMeterSnapshotToSample(&sample, snap); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if sample.EnergyJ["GPU-1"] != 1234.5 || sample.MeterSnapshotID != "snap-1" || sample.MeterSnapshotDigest != "abc123" {
		t.Fatalf("unexpected sample energy/metadata: %+v", sample)
	}
	if sample.Pods[0].Running != 2 || sample.Pods[0].Waiting != 1 || sample.Pods[0].Tokens != 987 ||
		sample.Pods[0].GPUUUID != "GPU-1" || sample.Pods[0].MetricError != "" {
		t.Fatalf("unexpected pod reading: %+v", sample.Pods[0])
	}

	missingSample := FixedLoadLiveSample{
		Pods: []FixedLoadLivePod{{Name: "p3", UID: "pod-missing", Ready: true}},
	}
	if err := applyMeterSnapshotToSample(&missingSample, snap); err == nil {
		t.Fatalf("expected error when ready Pod missing from meter snapshot")
	}
}

func TestApplyMeterSnapshotMarksAbsentTransitioningPod(t *testing.T) {
	sample := FixedLoadLiveSample{
		Pods: []FixedLoadLivePod{
			{UID: "pod-deleting", Ready: false, Deleting: true},
		},
	}
	snap := contract.Snapshot{
		ID:           "snap-2",
		Digest:       "sha256:def",
		EnergyJoules: map[string]float64{"GPU-1": 100.0},
	}
	if err := applyMeterSnapshotToSample(&sample, snap); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if sample.Pods[0].MetricError == "" {
		t.Fatal("expected MetricError to be set for absent transitioning Pod so zero tokens are not treated as counter regression")
	}
}

type snapshotSequence struct {
	snapshots []contract.Snapshot
	calls     int
}

func (s *snapshotSequence) Observe(context.Context) (contract.Snapshot, error) {
	s.calls++
	return s.snapshots[min(s.calls, len(s.snapshots))-1], nil
}

func TestSampleAsksAgainForPodThatJustBecameReady(t *testing.T) {
	snapshot := func(pods ...string) contract.Snapshot {
		s := contract.Snapshot{ID: "snap", Digest: "digest", EnergyJoules: map[string]float64{
			"GPU-one": 100, "GPU-two": 200, "GPU-three": 300}}
		for _, uid := range pods {
			s.Readings = append(s.Readings, contract.Reading{Target: contract.Target{PodUID: uid, Ready: true}, OutputTokens: 7})
		}
		return s
	}
	early, complete := snapshot("pod-0", "pod-1"), snapshot("pod-0", "pod-1", "pod-2")

	run, _, driver := preparationWaitFixture(t, "K")
	run.meter = &snapshotSequence{snapshots: []contract.Snapshot{early, complete}}
	s, ready, err := run.sample(context.Background())
	if err != nil || !ready || driver.calls != 2 || s.Pods[2].Tokens != 7 {
		t.Fatalf("a Pod that became ready between the two lists stopped the run: ready=%v calls=%d err=%v", ready, driver.calls, err)
	}

	run, _, driver = preparationWaitFixture(t, "K")
	run.meter = &snapshotSequence{snapshots: []contract.Snapshot{early}}
	if _, _, err := run.sample(context.Background()); !errors.Is(err, errFixedLoadReadingMissing) || driver.calls != 2 {
		t.Fatalf("a reading that stays missing must stop the run after two observations: calls=%d err=%v", driver.calls, err)
	}
}

func TestDeletingPodMetricErrorReconciliation(t *testing.T) {
	run := &fixedLoadLiveRun{
		result: &FixedLoadLiveResult{},
		exits: map[string]FixedLoadLiveExit{
			"pod-exited": {Pod: FixedLoadLivePod{UID: "pod-exited", Tokens: 100}},
		},
		deletingMetricMissing: map[string]bool{
			"pod-exited": true,
			"pod-lost":   true,
		},
	}
	run.reconcileDeletingMetricMissing()
	if slices.Contains(run.result.EnergyIssues, "missing Pod counters: pod-exited") {
		t.Fatalf("exited deleting Pod with proof should not be flagged: %v", run.result.EnergyIssues)
	}
	if !slices.Contains(run.result.EnergyIssues, "missing Pod counters: pod-lost") {
		t.Fatalf("deleting Pod without exit proof must still be flagged: %v", run.result.EnergyIssues)
	}
}
