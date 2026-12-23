package energyops

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
)

type aibrixTestDriver struct {
	calls  int
	mutate func(*fixedLoadAIBrixRecommendation)
}

func TestAIBrixProfileCellGrantCannotChangeFormalQA(t *testing.T) {
	raw := []byte(`{"version":"energyops-aibrix-profile-plan-v1","status":"planned-not-measured","executionEnabled":false,"secondsPerCell":60,"cells":[{"inputTokens":128,"outputTokens":256,"qps":10}]}`)
	path := filepath.Join(t.TempDir(), "plan.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := FixedLoadLiveConfig{
		Group: "F", MaxReplicas: 1,
		Request:  FixedLoadRequest{InitialReplicas: 1, AllowedReplicas: []int{1}, QPS: 10, TaskSeconds: 60},
		Protocol: CalibrationProtocol{Measurement: Duration(time.Minute)},
		Dynamic: &FixedLoadDynamicConfig{ArrivalMode: "paced",
			QPSStages: []FixedLoadQPSStage{{StartQPS: 10, EndQPS: 10}}},
		ProfileCell: &FixedLoadAIBrixProfileCell{
			Plan:        CalibrationEvidenceRef{ID: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(raw))},
			InputTokens: 128, OutputTokens: 256},
	}
	if err := cfg.validateProfileCell(); err != nil {
		t.Fatal(err)
	}
	for _, issue := range []string{"formal-group", "multiple-replicas", "unplanned-point", "unpaced", "replay"} {
		t.Run(issue, func(t *testing.T) {
			c := cfg
			point, dynamic := *cfg.ProfileCell, *cfg.Dynamic
			c.ProfileCell, c.Dynamic = &point, &dynamic
			switch issue {
			case "formal-group":
				c.Group = "A"
			case "multiple-replicas":
				c.MaxReplicas = 4
			case "unplanned-point":
				c.ProfileCell.InputTokens++
			case "unpaced":
				c.Dynamic.ArrivalMode = "poisson"
			case "replay":
				c.FormalTrace = &CalibrationEvidenceRef{}
			}
			if err := c.validateProfileCell(); err == nil {
				t.Fatal("unsafe characterization grant was accepted")
			}
		})
	}
}

func (d *aibrixTestDriver) Call(_ context.Context, op string, input, output any) error {
	if op != "aibrix-decide" {
		return fmt.Errorf("unexpected operation %s", op)
	}
	d.calls++
	in := input.(map[string]any)
	value := fixedLoadAIBrixRecommendation{
		TargetReplicas: 2, RawReplicas: 2, QPS: in["qps"].(float64),
		ProfileSHA256: strings.Repeat("a", 64), Objective: "gpu-cost",
		ObservationAt: in["at"].(time.Time), Evidence: json.RawMessage(`{"targetReplicas":2}`)}
	if d.mutate != nil {
		d.mutate(&value)
	}
	*output.(*fixedLoadAIBrixRecommendation) = value
	return nil
}

func (*aibrixTestDriver) Close() error { return nil }

func TestAIBrixGroupRequiresOwnMeasuredProfileAndNeverBecomesNative(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aibrix.json")
	raw := []byte(`{"version":"energyops-aibrix-performance-v1","status":"measured","objective":"gpu-cost"}`)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	c := FixedLoadLiveConfig{Group: "A", ComparisonID: "a-only", Dynamic: &FixedLoadDynamicConfig{},
		AIBrix: &FixedLoadAIBrixConfig{Strategy: fixedLoadAIBrixStrategy,
			Profile:         CalibrationEvidenceRef{ID: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(raw))},
			IntervalSeconds: 15, SliceFactor: 4, LengthPolicy: "completed-upper-bin-v1"}}
	if err := c.validateGroup(); err != nil {
		t.Fatal(err)
	}
	if c.nativeGroup() || !c.adaptiveGroup() || !c.allowsLiveEntries() {
		t.Fatal("A must use the scoped coordinator, not KEDA or P decision selection")
	}
	c.AIBrix.RateObservation, c.AIBrix.RateWindowSeconds, c.AIBrix.LengthWindowSeconds = "arrival-count-v1", 10, 20
	if err := c.validateGroup(); err != nil {
		t.Fatal(err)
	}
	for _, issue := range []string{"missing-policy", "legacy", "changed-profile", "no-observation", "wrong-group", "wrong-objective", "native-policy", "rate-mode", "rate-window", "length-window"} {
		t.Run(issue, func(t *testing.T) {
			cfg := c
			policy := *c.AIBrix
			cfg.AIBrix = &policy
			switch issue {
			case "missing-policy":
				cfg.AIBrix = nil
			case "legacy":
				cfg.AIBrix.Strategy = "capacity-min-replicas"
			case "changed-profile":
				cfg.AIBrix.Profile.SHA256 = strings.Repeat("b", 64)
			case "no-observation":
				cfg.Dynamic = nil
			case "wrong-group":
				cfg.Group = "P"
			case "native-policy":
				cfg.NativeKeda = &FixedLoadNativeKedaConfig{}
			case "rate-mode":
				cfg.AIBrix.RateObservation = "unknown"
			case "rate-window":
				cfg.AIBrix.RateWindowSeconds = 0
			case "length-window":
				cfg.AIBrix.LengthWindowSeconds = 0
			case "wrong-objective":
				path := filepath.Join(dir, "energy.json")
				b := []byte(`{"version":"energyops-aibrix-performance-v1","status":"measured","objective":"energy"}`)
				if err := os.WriteFile(path, b, 0600); err != nil {
					t.Fatal(err)
				}

				cfg.AIBrix.Profile = CalibrationEvidenceRef{ID: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(b))}
			}
			if err := cfg.validateGroup(); err == nil {
				t.Fatal("invalid AIBrix configuration was accepted")
			}
		})
	}
}

func TestAIBrixScaleCannotBypassApprovalSourceFreshnessOrLease(t *testing.T) {
	for _, group := range []string{"A", "P-f"} {
		for _, issue := range []string{"valid", "no-approval", "stale", "source-changed", "lease-lost"} {
			t.Run(group+"/"+issue, func(t *testing.T) {
				run, client, _ := preparationWaitFixture(t, group)
				if group == "P-f" {
					run.cfg.Dynamic = &FixedLoadDynamicConfig{}
				}
				run.cfg.ValidUntil = time.Now().Add(time.Hour)
				run.cfg.Request.MaxObservationAge = Duration(10 * time.Second)
				run.result.T0, run.stop = time.Now().Add(-time.Second), time.Now().Add(time.Minute)
				decision := FixedLoadDecision{TargetReplicas: 2, Digest: strings.Repeat("a", 64)}
				run.result.Decision, run.result.ApprovedAt = &decision, time.Now()
				run.dynamicPending = &FixedLoadDynamicAction{FromReplicas: 3, ToReplicas: 2,
					ObservationAt: time.Now(), Decision: decision}
				switch issue {
				case "no-approval":
					run.result.ApprovedAt = time.Time{}
				case "stale":
					run.dynamicPending.ObservationAt = time.Now().Add(-time.Minute)
				case "source-changed":
					run.dynamicPending.FromReplicas = 4
				case "lease-lost":
					lease, err := client.CoordinationV1().Leases("test").Get(
						context.Background(), run.cfg.LeaseName, metav1.GetOptions{})
					if err != nil {
						t.Fatal(err)
					}
					holder := "other-experiment"
					lease.Spec.HolderIdentity = &holder
					if _, err := client.CoordinationV1().Leases("test").Update(
						context.Background(), lease, metav1.UpdateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				writes, current := 0, 3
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
					writes++
					scale := a.(ktesting.UpdateAction).GetObject().(*autoscalingv1.Scale)
					current = int(scale.Spec.Replicas)
					return true, scale, nil
				})
				err := run.scale(context.Background(), "execute", 2)
				if issue == "valid" && (err != nil || writes != 1) ||
					issue != "valid" && (err == nil || writes != 0) {
					t.Fatalf("approval/grant/Lease boundary failed: issue=%s writes=%d err=%v", issue, writes, err)
				}
			})
		}
	}
}

func TestAIBrixDecisionDoesNotUsePReferencesForecastOrEnergyRanking(t *testing.T) {
	now := time.Now().UTC()
	driver := &aibrixTestDriver{}
	run := &fixedLoadLiveRun{
		cfg: FixedLoadLiveConfig{Group: "A",
			Request: FixedLoadRequest{AllowedReplicas: []int{1, 2, 3, 4}, MaxObservationAge: Duration(10 * time.Second)},
			AIBrix:  &FixedLoadAIBrixConfig{Profile: CalibrationEvidenceRef{SHA256: strings.Repeat("a", 64)}}},
		driver: driver, result: &FixedLoadLiveResult{T0: now.Add(-time.Second)}, stop: now.Add(time.Minute)}
	s := FixedLoadLiveSample{At: now, DeploymentDesired: 4, ObservedQPS: 30,
		ObservedQPSSlope: 100, LoadObservationValid: true, AIBrixObservation: json.RawMessage(`{"records":[]}`)}
	out, err := run.aibrixDecision(context.Background(), s)
	if err != nil || out.Outcome != "scale-down" || out.TargetReplicas != 2 || out.QPS != 30 ||
		out.PredictedQPS != 0 || out.QPSProtectionMargin != 0 || len(out.Candidates) != 0 ||
		out.SelectionPolicy != fixedLoadAIBrixStrategy || len(out.OptimizerEvidence) == 0 {
		t.Fatalf("AIBrix leaked a P policy or lost upstream evidence: %+v %v", out, err)
	}
	sealed := out
	sealed.Digest = ""
	digest, err := cycleDigest(sealed)
	if err != nil || out.Digest != digest || driver.calls != 1 {
		t.Fatal("AIBrix decision is not replayable from its immutable solver evidence")
	}
	for _, mutate := range []func(*fixedLoadAIBrixRecommendation){
		func(p *fixedLoadAIBrixRecommendation) { p.TargetReplicas, p.RawReplicas = 5, 5 },
		func(p *fixedLoadAIBrixRecommendation) { p.TargetReplicas, p.RawReplicas = 4, 5 },
		func(p *fixedLoadAIBrixRecommendation) { p.ProfileSHA256 = strings.Repeat("b", 64) },
		func(p *fixedLoadAIBrixRecommendation) { p.QPS = 50 },
		func(p *fixedLoadAIBrixRecommendation) { p.Objective = "energy" },
		func(p *fixedLoadAIBrixRecommendation) { p.ObservationAt = now.Add(-time.Minute) },
	} {
		driver.mutate = mutate
		if _, err := run.aibrixDecision(context.Background(), s); err == nil {
			t.Fatal("out-of-grant, stale, clipped or mismatched recommendation was accepted")
		}
	}
	driver.mutate = nil
	driver.calls = 0
	s.At = now.Add(-time.Minute)
	out, err = run.aibrixDecision(context.Background(), s)
	if err != nil || out.Outcome != "refuse" || driver.calls != 0 {
		t.Fatal("stale observations must not call the optimizer")
	}
}
