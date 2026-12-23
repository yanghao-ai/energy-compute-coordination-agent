package energyops

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
)

func dynamicDecisionFixture(t *testing.T) (FixedLoadProfile, FixedLoadRequest, FixedLoadDynamicPolicy, time.Time) {
	t.Helper()
	p, request, now := fixedLoadDecisionFixture()
	p.ResidentReplicas, p.GPUUUIDs = 4, []string{"gpu-1", "gpu-2", "gpu-3", "gpu-4"}
	p.CapacityReferences[3], p.CapacityReferences[4], p.Inputs.MaxSupportedQPS = 78, 104, 102
	p.Cells[0].Windows[0].Energy = FixedLoadEnergy{Joules: 50, LowerJ: 50, UpperJ: 50, AverageWatts: 50.0 / 180}
	p.Cells[0].Windows[0].JoulesPerToken = 0.5
	for _, point := range []struct {
		replicas int
		qps      float64
	}{{3, 78}, {4, 104}} {
		cell := p.Cells[1]
		cell.ActiveReplicas, cell.QPS = point.replicas, point.qps
		p.Cells = append(p.Cells, cell)
	}
	current := p.Cells[0]
	current.ActiveReplicas = 4
	p.Cells = append(p.Cells, current)
	p.Digest = ""
	var err error
	p.Digest, err = cycleDigest(p)
	if err != nil {
		t.Fatal(err)
	}
	request.ProfileDigest, request.InitialReplicas = p.Digest, 4
	request.QPS = 12
	request.Observation.GPUUUIDs = p.GPUUUIDs
	request.AllowedReplicas, request.TaskSeconds, request.WindowSeconds = []int{1, 2, 3, 4}, 360, 360
	policy := FixedLoadDynamicPolicy{ScaleUpLookahead: Duration(80 * time.Second),
		ReevalCooldown: Duration(30 * time.Second), ObservationWindow: Duration(20 * time.Second),
		ReferenceWindowSeconds: 180}
	return p, request, policy, now
}

func TestDynamicDecisionFourToOneToTwoAndFurtherExpansion(t *testing.T) {
	p, request, policy, now := dynamicDecisionFixture(t)
	for _, tc := range []struct {
		current    int
		qps, slope float64
		target     int
		outcome    string
	}{
		{4, 12, 0, 1, "scale-down"},
		{4, 12, 0.01, 4, "hold"},
		{4, 12, -0.1, 1, "scale-down"},
		{1, 12.5, 0.1, 1, "hold"},
		{1, 12, 0.15, 1, "hold"},
		{1, 12.01, 0.15, 2, "scale-up"},
		{1, 13, 0.15, 2, "scale-up"},
		{1, 14.5, 0.15, 2, "scale-up"},
		{2, 36, 0, 2, "hold"},
		{2, 49, 0, 2, "hold"},
		{2, 49.01, 0, 2, "refuse"},
		{2, 50.1, 0, 2, "refuse"},
		{2, 49.01, 0.01, 3, "scale-up"},
		{3, 77, 0, 3, "hold"},
		{3, 77.01, 0, 3, "refuse"},
		{3, 79, 0, 3, "refuse"},
		{3, 77.01, 0.01, 4, "scale-up"},
		{4, 101, 0, 4, "hold"},
		{2, 36, -0.15, 2, "hold"},
		{2, 30, -0.1, 2, "hold"},
		{1, 30, -0.1, 1, "refuse"},
	} {
		sample := FixedLoadLiveSample{At: now, DeploymentDesired: tc.current,
			ObservedQPS: tc.qps, ObservedQPSSlope: tc.slope, LoadObservationValid: true}
		out, err := DecideDynamicFixedLoad(p, request, sample, policy, func() time.Time { return now })
		if err != nil || out.TargetReplicas != tc.target || out.Outcome != tc.outcome {
			t.Fatalf("current=%d qps=%g slope=%g: %+v, %v", tc.current, tc.qps, tc.slope, out, err)
		}
		if out.InitialReplicas != tc.current || out.RequestDigest == "" || out.Digest == "" {
			t.Fatal("decision lost current-state or replay evidence")
		}
		predicted := tc.qps + max(0, tc.slope)*80
		if out.PredictedQPS != predicted || out.QPSProtectionMargin != 1 || out.QPS != predicted+1 {
			t.Fatalf("decision lost forecast or protected lookup load: %+v", out)
		}
		replayed, err := DecideDynamicFixedLoad(p, request, sample, policy,
			fixedLoadReplayClock(out.DecisionStartedAt, out.DecisionCompletedAt))
		if err != nil || replayed.Digest != out.Digest {
			t.Fatalf("protected decision did not replay: %+v, %v", replayed, err)
		}
	}
}

func TestDynamicDecisionRefusesInvalidObservationsAndCannotExceedGrant(t *testing.T) {
	for _, issue := range []string{"stale", "missing", "nan", "zero", "grant", "margin-grant", "profile-limit", "margin-profile-limit", "window"} {
		t.Run(issue, func(t *testing.T) {
			p, request, policy, now := dynamicDecisionFixture(t)
			s := FixedLoadLiveSample{At: now, DeploymentDesired: 1, ObservedQPS: 26.5, LoadObservationValid: true}
			switch issue {
			case "stale":
				s.At = now.Add(-time.Minute)
			case "missing":
				s.LoadObservationValid = false
			case "nan":
				s.ObservedQPSSlope = math.NaN()
			case "zero":
				s.ObservedQPS = 0
			case "grant":
				request.InitialReplicas, request.AllowedReplicas = 1, []int{1}
			case "margin-grant":
				request.InitialReplicas, request.AllowedReplicas = 1, []int{1}
				s.ObservedQPS = 24.5
			case "profile-limit":
				s.ObservedQPS = 103
			case "margin-profile-limit":
				s.ObservedQPS = 101.5
			case "window":
				policy.ReferenceWindowSeconds = 390
			}
			out, err := DecideDynamicFixedLoad(p, request, s, policy, func() time.Time { return now })
			if err == nil && out.Outcome != "refuse" {
				t.Fatalf("unsafe dynamic selection: %+v", out)
			}
		})
	}
}

func TestDynamicNonrisingLoadRanksMeasuredEfficiencyWithinShrinkDirection(t *testing.T) {
	p, request, policy, now := dynamicDecisionFixture(t)
	two := p.Cells[0]
	two.ActiveReplicas = 2
	two.Windows = slices.Clone(two.Windows)
	two.Windows[0].Energy = FixedLoadEnergy{Joules: 25, LowerJ: 25, UpperJ: 25, AverageWatts: 25.0 / 180}
	two.Windows[0].JoulesPerToken = 0.25
	p.Cells[1] = two
	p.Digest = ""
	var err error
	p.Digest, err = cycleDigest(p)
	if err != nil {
		t.Fatal(err)
	}
	request.ProfileDigest = p.Digest
	for _, tc := range []struct {
		name       string
		current    int
		qps, slope float64
		target     int
		outcome    string
	}{
		{"falling-exact-efficiency", 4, 24, -0.1, 2, "scale-down"},
		{"flat-exact-efficiency", 4, 24, 0, 2, "scale-down"},
		{"falling-unmeasured-capacity-fallback", 4, 12, -0.1, 1, "scale-down"},
		{"flat-unmeasured-capacity-fallback", 4, 12, 0, 1, "scale-down"},
		{"falling-cannot-expand-for-better-efficiency", 1, 24, -0.1, 1, "hold"},
		{"rising-cannot-shrink-for-better-efficiency", 4, 23.2, 0.01, 4, "hold"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := FixedLoadLiveSample{At: now, DeploymentDesired: tc.current,
				ObservedQPS: tc.qps, ObservedQPSSlope: tc.slope, LoadObservationValid: true}
			out, err := DecideDynamicFixedLoad(p, request, s, policy, func() time.Time { return now })
			if err != nil || out.Outcome != tc.outcome || out.TargetReplicas != tc.target {
				t.Fatalf("unexpected trend/efficiency selection: %+v, %v", out, err)
			}
			for _, candidate := range out.Candidates {
				wrongDirection := tc.slope > 0 && candidate.Replicas < tc.current ||
					tc.slope <= 0 && candidate.Replicas > tc.current
				if wrongDirection && candidate.Eligible {
					t.Fatalf("opposite-direction candidate remained eligible: %+v", candidate)
				}
			}
		})
	}
}

func TestDynamicStagesAndDefaultsAreOptIn(t *testing.T) {
	p, request, _, _ := dynamicDecisionFixture(t)
	c := FixedLoadLiveConfig{Request: request, ComparisonID: "dynamic",
		Dynamic: &FixedLoadDynamicConfig{QPSStages: []FixedLoadQPSStage{
			{Name: "valley", DurationSeconds: 100, StartQPS: 12, EndQPS: 12},
			{Name: "ramp", DurationSeconds: 160, StartQPS: 12, EndQPS: 36},
			{Name: "peak", DurationSeconds: 100, StartQPS: 36, EndQPS: 36}}}}
	c.Request.QPS = 12
	if err := c.validateDynamic(p); err == nil || !strings.Contains(err.Error(), "referenceWindowSeconds") {
		t.Fatalf("a missing reference window was not reported: %v", err)
	}
	c.Dynamic.ReferenceWindowSeconds = 180
	if err := c.validateDynamic(p); err != nil {
		t.Fatal(err)
	}
	if c.Dynamic.policy().ScaleUpLookahead != Duration(80*time.Second) || !c.allowsLiveEntries() {
		t.Fatal("dynamic defaults or P entry admission missing")
	}
	for _, mode := range []string{"poisson", "paced", "smoothed-poisson", "hybrid"} {
		c.Dynamic.ArrivalMode = mode
		if err := c.validateDynamic(p); err != nil {
			t.Fatalf("valid dynamic arrival mode %q rejected: %v", mode, err)
		}
	}
	c.Dynamic.ArrivalMode = "unknown"
	if err := c.validateDynamic(p); err == nil {
		t.Fatal("unsupported arrival mode admitted")
	}
	c.Dynamic.ArrivalMode = ""
	c.Dynamic.QPSStages[1].StartQPS = 13
	if err := c.validateDynamic(p); err == nil {
		t.Fatal("discontinuous stages admitted")
	}
	c.Dynamic = nil
	if err := c.validateDynamic(p); err != nil || c.allowsLiveEntries() {
		t.Fatal("legacy P behavior changed")
	}
}

func TestDynamicStagesReserveLookupMargin(t *testing.T) {
	for _, tc := range []struct {
		qps     float64
		allowed []int
		pass    bool
	}{
		{24, []int{1}, true},
		{24.5, []int{1}, false},
		{101, []int{1, 2, 3, 4}, true},
		{101.5, []int{1, 2, 3, 4}, false},
	} {
		p, request, policy, _ := dynamicDecisionFixture(t)
		request.QPS, request.AllowedReplicas = tc.qps, tc.allowed
		request.InitialReplicas = tc.allowed[len(tc.allowed)-1]
		c := FixedLoadLiveConfig{Request: request, ComparisonID: "dynamic",
			Dynamic: &FixedLoadDynamicConfig{FixedLoadDynamicPolicy: policy,
				QPSStages: []FixedLoadQPSStage{{Name: "hold", DurationSeconds: request.TaskSeconds,
					StartQPS: tc.qps, EndQPS: tc.qps}}}}
		if err := c.validateDynamic(p); (err == nil) != tc.pass {
			t.Fatalf("qps=%g allowed=%v: unexpected margin admission: %v", tc.qps, tc.allowed, err)
		}

	}
}

func TestDynamicSmoothedMeanAndSealedStepReplayAreExplicit(t *testing.T) {
	p, request, policy, _ := dynamicDecisionFixture(t)
	c := FixedLoadLiveConfig{Request: request, ComparisonID: "dynamic",
		FormalTrace: &CalibrationEvidenceRef{ID: "sealed-index", SHA256: strings.Repeat("a", 64)},
		Dynamic: &FixedLoadDynamicConfig{FixedLoadDynamicPolicy: policy,
			QPSStages: []FixedLoadQPSStage{
				{Name: "low", DurationSeconds: 180, StartQPS: 12, EndQPS: 12},
				{Name: "high", DurationSeconds: 180, StartQPS: 30, EndQPS: 30}}}}
	c.Dynamic.ObservationWindow = Duration(30 * time.Second)
	c.Dynamic.ObservationMode = "window-mean-smoothed-trend"
	if err := c.validateDynamic(p); err != nil {
		t.Fatal(err)
	}
	for _, issue := range []string{"unsealed", "mode", "window", "nonflat-jump", "first-stage"} {
		copy := c
		dynamic := *c.Dynamic
		copy.Dynamic = &dynamic
		dynamic.QPSStages = slices.Clone(dynamic.QPSStages)
		switch issue {
		case "unsealed":
			copy.FormalTrace = nil
		case "mode":
			dynamic.ObservationMode = "unknown"
		case "window":
			dynamic.ObservationWindow = Duration(31 * time.Second)
		case "nonflat-jump":
			dynamic.QPSStages[1].EndQPS = 31
		case "first-stage":
			copy.Request.QPS = 13
		}
		if err := copy.validateDynamic(p); err == nil {
			t.Fatalf("invalid %s configuration accepted", issue)
		}
	}
}

func TestDynamicReevaluationCrossingFormalEndAllowsNormalDrain(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("expired=%t", expired), func(t *testing.T) {
			run, client, _ := preparationWaitFixture(t, "P")
			p, request, policy, _ := dynamicDecisionFixture(t)
			request.Target = run.cfg.Request.Target
			run.cfg.Request, run.profile, run.gpuUUIDs = request, p, p.GPUUUIDs
			run.cfg.Dynamic = &FixedLoadDynamicConfig{FixedLoadDynamicPolicy: policy}
			t0 := time.Now().Add(-time.Second)
			if expired {
				t0 = t0.Add(-time.Duration(request.TaskSeconds) * time.Second)
			}
			run.result = &FixedLoadLiveResult{T0: t0}
			run.stop = t0.Add(time.Duration(request.TaskSeconds) * time.Second)
			s := FixedLoadLiveSample{At: time.Now(), DeploymentDesired: 2,
				TraceID: strings.Repeat("a", 64), ObservedQPS: 102, LoadObservationValid: true}
			err := run.dynamicReevaluate(context.Background(), s, true)
			if expired && err != nil {
				t.Fatalf("normal end-of-window observation aborted the drain: %v", err)
			}
			if !expired && err == nil {
				t.Fatal("in-window load-limit refusal was suppressed")
			}
			if len(run.result.Decisions) != 1 || len(run.result.Actions) != 0 || run.dynamicPending != nil {
				t.Fatal("refusal must stay audited and must not issue an action")
			}
			decision := run.result.Decisions[0]
			if expired && decision.Reason != "formal-task-window-expired" {
				t.Fatalf("unexpected expired decision: %+v", decision)
			}
			for _, action := range client.Actions() {
				if action.GetSubresource() == "scale" {
					t.Fatal("end-of-window observation issued a scale request")
				}
			}
		})
	}
}

func TestDynamicScaleUsesEachApprovedSourceAndCanExceedInitial(t *testing.T) {
	run, client, _ := preparationWaitFixture(t, "P")
	run.cfg.Dynamic = &FixedLoadDynamicConfig{}
	run.cfg.Request.InitialReplicas, run.cfg.Request.AllowedReplicas = 2, []int{1, 2, 3}
	run.result.T0, run.stop = time.Now().Add(-time.Second), time.Now().Add(time.Minute)
	run.cfg.ValidUntil = time.Now().Add(time.Hour)
	d, err := client.AppsV1().Deployments("test").Get(context.Background(), "model", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("four-to-one-to-two-waits-for-release-and-zero-entry", func(t *testing.T) {
		run, client, _ := preparationWaitFixture(t, "P")
		p, request, policy, _ := dynamicDecisionFixture(t)
		request.Target = run.cfg.Request.Target
		run.cfg.Request, run.profile, run.gpuUUIDs = request, p, p.GPUUUIDs
		run.cfg.Dynamic = &FixedLoadDynamicConfig{FixedLoadDynamicPolicy: policy}
		run.cfg.Protocol.ReadyTimeout = Duration(240 * time.Second)
		run.cfg.MaxReplicas, run.target = 4, 4
		run.cfg.ValidUntil, run.stop = time.Now().Add(time.Hour), time.Now().Add(360*time.Second)
		run.result = &FixedLoadLiveResult{T0: time.Now().Add(-time.Second)}
		current, writes := 4, []int{}
		client.PrependReactor("get", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() != "scale" {
				return false, nil, nil
			}
			return true, &autoscalingv1.Scale{ObjectMeta: metav1.ObjectMeta{
				UID: types.UID(run.cfg.Request.Target.UID), ResourceVersion: "1"},
				Spec: autoscalingv1.ScaleSpec{Replicas: int32(current)}}, nil
		})
		client.PrependReactor("update", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() != "scale" {
				return false, nil, nil
			}
			scale := a.(ktesting.UpdateAction).GetObject().(*autoscalingv1.Scale)
			current = int(scale.Spec.Replicas)
			writes = append(writes, current)
			return true, scale, nil
		})
		s := FixedLoadLiveSample{At: time.Now(), DeploymentDesired: 4, TraceID: strings.Repeat("a", 64),
			ObservedQPS: 12, LoadObservationValid: true, QueuesStable: true, Endpoints: 4,
			Quality: FixedLoadLiveQuality{Expected: run.cfg.SLO.MinRequests, Completed: run.cfg.SLO.MinRequests,
				SuccessRate: 1, GoodputRate: 1, RollingPass: true}}
		for i := range 4 {
			s.Pods = append(s.Pods, FixedLoadLivePod{UID: fmt.Sprintf("pod-%d", i),
				Container: fmt.Sprintf("container-%d", i), BootID: fmt.Sprintf("boot-%d", i), Ready: true})
		}
		ctx := context.Background()
		if err := run.dynamicReevaluate(ctx, s, true); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(writes, []int{1}) || run.dynamicPending == nil {
			t.Fatal("initial four replicas did not shrink to one")
		}
		s.DeploymentDesired, s.Endpoints, s.Pods, s.RoutedPodUIDs = 1, 1, s.Pods[:1], []string{"pod-0"}
		s.GPUAllocationsBefore, s.GPUAllocationsAfter = map[string]string{"gpu-1": "pod-0"}, map[string]string{"gpu-1": "pod-0"}
		s.At, s.ObservedQPS = time.Now(), 26
		if err := run.dynamicReevaluate(ctx, s, true); err != nil || run.dynamicPending == nil || len(writes) != 1 {
			t.Fatalf("rising load bypassed the unfinished shrink or missing release proof: %v", err)
		}
		run.exits = map[string]FixedLoadLiveExit{}
		for i := 1; i < 4; i++ {
			uid := fmt.Sprintf("pod-%d", i)
			run.exits[uid] = FixedLoadLiveExit{}
			s.GPUReleases = append(s.GPUReleases, FixedLoadGPURelease{UID: uid, RunID: request.RunID,
				GPUProcessesGone: true, SHA256: strings.Repeat("a", 64)})
		}
		s.At, s.ObservedQPS, s.ObservedQPSSlope = time.Now(), 12, 0.15
		if err := run.dynamicReevaluate(ctx, s, true); err != nil || run.dynamicPending != nil || len(writes) != 1 {
			t.Fatalf("24 QPS forecast plus 1 QPS margin must hold one replica after release: %v", err)
		}
		s.At, s.ObservedQPS = time.Now(), 12.1
		if err := run.dynamicReevaluate(ctx, s, true); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(writes, []int{1, 2}) || run.dynamicPending == nil {
			t.Fatal("observed ramp must expand immediately after completed shrink without a cooldown")
		}
		newPod := FixedLoadLivePod{UID: "new", Container: "new-container", BootID: "new-boot", Ready: true}
		s.DeploymentDesired, s.Endpoints, s.Pods = 2, 2, append(s.Pods, newPod)
		s.At = time.Now()
		if err := run.dynamicReevaluate(ctx, s, true); err != nil || run.dynamicPending == nil {
			t.Fatalf("Ready alone incorrectly completed expansion: %v", err)
		}
		run.entries = map[string]FixedLoadLiveEntry{"new": {At: s.At, Pod: newPod}}
		s.RoutedPodUIDs = []string{"pod-0", "new"}
		if err := run.dynamicReevaluate(ctx, s, true); err != nil || run.dynamicPending != nil {
			t.Fatalf("proven zero-entry and routing did not complete expansion: %v", err)
		}
		if len(run.result.Actions) != 2 || run.result.Actions[0].FromReplicas != 4 ||
			run.result.Actions[1].ToReplicas != 2 || run.result.Actions[1].EntryProvenAt.IsZero() ||
			run.result.Actions[1].RoutingAdmittedAt.IsZero() {
			t.Fatal("multi-action audit is incomplete")
		}
		s.At, s.ObservedQPS, s.ObservedQPSSlope, s.QueuesStable = time.Now(), 12, 0, false
		if err := run.dynamicReevaluate(ctx, s, true); err != nil || len(writes) != 2 {
			t.Fatalf("unstable queues allowed immediate shrink: %v", err)
		}
		s.QueuesStable, s.Quality.GoodputRate = true, 0
		if err := run.dynamicReevaluate(ctx, s, true); err != nil || len(writes) != 2 {
			t.Fatalf("failed service quality allowed immediate shrink: %v", err)
		}
		s.Quality.GoodputRate = 1
		if err := run.dynamicReevaluate(ctx, s, true); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(writes, []int{1, 2, 1}) || run.dynamicPending == nil {
			t.Fatal("healthy low load must shrink immediately after completed expansion without a cooldown")
		}
	})
	current, writes := 1, []int{}
	client.PrependReactor("get", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "scale" {
			return false, nil, nil
		}
		return true, &autoscalingv1.Scale{ObjectMeta: metav1.ObjectMeta{
			UID: d.UID, ResourceVersion: "1"}, Spec: autoscalingv1.ScaleSpec{Replicas: int32(current)}}, nil
	})
	client.PrependReactor("update", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "scale" {
			return false, nil, nil
		}
		scale := a.(ktesting.UpdateAction).GetObject().(*autoscalingv1.Scale)
		current = int(scale.Spec.Replicas)
		writes = append(writes, current)
		return true, scale, nil
	})
	for _, target := range []int{2, 3} {
		decision := FixedLoadDecision{TargetReplicas: target, Digest: strings.Repeat("a", 64)}
		run.result.Decision, run.result.ApprovedAt = &decision, time.Now()
		run.dynamicPending = &FixedLoadDynamicAction{FromReplicas: current, ToReplicas: target,
			ObservationAt: time.Now(), Decision: decision}
		if err := run.scale(context.Background(), "execute", target); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(writes, []int{2, 3}) {
		t.Fatalf("dynamic scale path did not expand beyond initial replicas: %v", writes)
	}
	run.cfg.Dynamic = nil
	if err := run.scale(context.Background(), "execute", 3); err == nil {
		t.Fatal("legacy path gained online expansion authority")
	}
}

func TestDynamicQPSProtectionMarginDefaultAndOverride(t *testing.T) {
	var def FixedLoadDynamicPolicy
	if got := def.qpsProtectionMargin(); got != 1.0 {
		t.Fatalf("expected default QPSProtectionMargin=1.0 when unset, got %v", got)
	}
	zero := 0.0
	def.QPSProtectionMargin = &zero
	if got := def.qpsProtectionMargin(); got != 0.0 {
		t.Fatalf("expected explicit QPSProtectionMargin=0.0, got %v", got)
	}
	custom := 2.5
	def.QPSProtectionMargin = &custom
	if got := def.qpsProtectionMargin(); got != 2.5 {
		t.Fatalf("expected explicit QPSProtectionMargin=2.5, got %v", got)
	}
	neg := -0.5
	_, err := DecideDynamicFixedLoad(FixedLoadProfile{}, FixedLoadRequest{}, FixedLoadLiveSample{}, FixedLoadDynamicPolicy{
		ScaleUpLookahead:       Duration(10 * time.Second),
		ReferenceWindowSeconds: 180,
		QPSProtectionMargin:    &neg,
	}, nil)
	if err == nil {
		t.Fatal("expected negative QPSProtectionMargin to fail validation")
	}
}
