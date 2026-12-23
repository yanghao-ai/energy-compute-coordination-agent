package energyops

import (
	"math"
	"testing"
	"time"
)

func TestFrequencyDecisionsPreservePredictionAndReplay(t *testing.T) {
	p, request, policy, now := dynamicDecisionFixture(t)
	f := FixedLoadFrequencyConfig{Rules: []FixedLoadFrequencyRule{
		{Replicas: 1, MHz: 1050, CoverageQPS: 18},
		{Replicas: 1, MHz: 1200, CoverageQPS: 24},
		{Replicas: 1, MHz: 0, CoverageQPS: 25},
		{Replicas: 2, MHz: 1050, CoverageQPS: 42},
	}}
	for _, tc := range []struct {
		current     int
		qps, slope  float64
		target, mhz int
		outcome     string
	}{
		{4, 12, 0, 1, 1050, "scale-down"},
		{4, 12, .01, 1, 1050, "scale-down"},
		{1, 17, 0, 1, 1050, "hold"},
		{1, 17.01, 0, 1, 1200, "hold"},
		{1, 23, 0, 1, 1200, "hold"},
		{1, 23.01, 0, 1, 0, "hold"},
		{1, 24, 0, 1, 0, "hold"},
		{1, 24.01, 0, 2, 1050, "scale-up"},
		{1, 12, .2, 2, 1050, "scale-up"},
		{2, 41, 0, 2, 1050, "hold"},
		{2, 41.01, 0, 2, 0, "refuse"},
		{2, 102, 0, 2, 0, "refuse"},
	} {
		s := FixedLoadLiveSample{At: now, DeploymentDesired: tc.current,
			ObservedQPS: tc.qps, ObservedQPSSlope: tc.slope, LoadObservationValid: true}
		d, err := decideDynamicFrequency(p, request, s, policy, f, func() time.Time { return now })
		if err != nil || d.Outcome != tc.outcome || d.TargetReplicas != tc.target || d.TargetSMMHz != tc.mhz {
			t.Fatalf("%+v: %+v, %v", tc, d, err)
		}
		replayed, err := decideDynamicFrequency(p, request, s, policy, f,
			fixedLoadReplayClock(d.DecisionStartedAt, d.DecisionCompletedAt))
		if err != nil || d.Digest != replayed.Digest {
			t.Fatalf("P-f replay changed: %+v %v", replayed, err)
		}
		if d.QPS != tc.qps+max(0, tc.slope)*80+1 {
			t.Fatal("P-f lost forecast or protection margin")
		}
	}
	for _, s := range []FixedLoadLiveSample{
		{At: now.Add(-time.Minute), DeploymentDesired: 1, ObservedQPS: 12, LoadObservationValid: true},
		{At: now, DeploymentDesired: 1, ObservedQPS: 12},
		{At: now, DeploymentDesired: 1, ObservedQPS: math.NaN(), LoadObservationValid: true},
	} {
		d, err := decideDynamicFrequency(p, request, s, policy, f, func() time.Time { return now })
		if err == nil && d.Outcome != "refuse" {
			t.Fatalf("invalid P-f observation accepted: %+v", d)
		}
	}
}

func TestFrequencyRecoveryAuditFencesInvalidState(t *testing.T) {
	c := FixedLoadLiveConfig{Request: FixedLoadRequest{RunID: "pf"}}
	now := time.Unix(100, 0)
	for _, audit := range []string{
		`{}`, `{"runID":"other","status":"active","heartbeat":100,"watchdogReady":true}`,
		`{"runID":"pf","status":"restored","heartbeat":100,"watchdogReady":true}`,
		`{"runID":"pf","status":"active","heartbeat":89,"watchdogReady":true}`,
		`{"runID":"pf","status":"active","heartbeat":100,"watchdogReady":false}`,
	} {
		if err := c.validateFrequencySample(FixedLoadLiveSample{FrequencyControl: []byte(audit)}, now); err == nil {
			t.Fatal("invalid recovery audit accepted")
		}
	}
	if err := c.validateFrequencySample(FixedLoadLiveSample{FrequencyControl: []byte(
		`{"runID":"pf","status":"active","heartbeat":100,"watchdogReady":true}`)}, now); err != nil {
		t.Fatal(err)
	}
}
