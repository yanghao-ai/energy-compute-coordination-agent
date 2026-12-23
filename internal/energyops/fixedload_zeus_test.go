package energyops

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

type zeusPreparationDriver struct {
	base *preparationSampleDriver
	ops  []string
	arm  func() error
}

func (d *zeusPreparationDriver) Call(ctx context.Context, op string, input, output any) error {
	d.ops = append(d.ops, op)
	if op == "zeus-arm" {
		return d.arm()
	}
	if op == "warmup" {
		return errors.New("test stopping before any load")
	}
	return d.base.Call(ctx, op, input, output)
}

func (*zeusPreparationDriver) Close() error { return nil }

func TestZeusPreparesInitialReplicasBeforeArmingPowerAndForbidsFormalScale(t *testing.T) {
	for _, initial := range []int{2, 3} {
		t.Run(string(rune('0'+initial)), func(t *testing.T) {
			run, client, base := preparationWaitFixture(t, "Z")
			from := 5 - initial
			run.cfg.Request.InitialReplicas = initial
			run.cfg.Request.AllowedReplicas = []int{initial}
			// Never reached; a busy machine can need more than a second for these steps.
			run.cfg.Protocol.PreparationTimeout = Duration(time.Minute)
			run.cfg.Protocol.ReadyTimeout = Duration(time.Minute)
			run.cfg.Protocol.WarmupTimeout = Duration(time.Minute)
			run.result.InitialReplicasSeen, run.target = from, from
			ctx := context.Background()
			deployment, _ := client.AppsV1().Deployments("test").Get(ctx, "model", metav1.GetOptions{})
			current, writes := from, 0
			client.PrependReactor("get", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "scale" {
					return true, &autoscalingv1.Scale{ObjectMeta: metav1.ObjectMeta{
						UID: deployment.UID, ResourceVersion: "1"},
						Spec: autoscalingv1.ScaleSpec{Replicas: int32(current)}}, nil
				}
				d := deployment.DeepCopy()
				*d.Spec.Replicas = int32(current)
				d.Status.Replicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas =
					int32(current), int32(current), int32(current)
				return true, d, nil
			})
			client.PrependReactor("update", "deployments", func(a ktesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "scale" {
					return false, nil, nil
				}
				scale := a.(ktesting.UpdateAction).GetObject().(*autoscalingv1.Scale)
				current, writes = int(scale.Spec.Replicas), writes+1
				return true, scale, nil
			})
			sample := base.sample
			base.sample = func(call int) (FixedLoadLiveSample, error) {
				if run.zeusArmed {
					t.Fatal("power armed before readiness sampling")
				}
				s, err := sample(call)
				s.Pods, s.Endpoints = s.Pods[:initial], initial
				return s, err
			}
			driver := &zeusPreparationDriver{base: base, arm: func() error {
				if current != initial || writes != 1 || base.calls < 1 || run.last == nil {
					t.Fatal("power arming preceded the reconciled Scale and readiness gates")
				}
				return nil
			}}
			run.driver = driver
			if err := run.run(ctx); err == nil || !strings.Contains(err.Error(), "test stopping") {
				t.Fatalf("unexpected preparation result: %v", err)
			}
			if current != initial || !run.zeusArmed || !run.result.T0.IsZero() ||
				driver.ops[len(driver.ops)-2] != "zeus-arm" || driver.ops[len(driver.ops)-1] != "warmup" {
				t.Fatalf("invalid replica/power/load order: %v", driver.ops)
			}
			run.result.T0 = time.Now()
			if err := run.scale(ctx, "prepare", initial); err == nil {
				t.Fatal("Z allowed preparation scaling after t0")
			}
			if err := run.scale(ctx, "execute", initial-1); err == nil || writes != 1 {
				t.Fatal("Z acquired formal replica scaling authority")
			}
		})
	}
}

func TestZeusArmingRequiresReadyPreparationAndSuccessfulDriverHandshake(t *testing.T) {
	run, _, base := preparationWaitFixture(t, "Z")
	driver := &zeusPreparationDriver{base: base, arm: func() error {
		return errors.New("watchdog readiness failed")
	}}
	run.driver = driver
	if err := run.armZeus(context.Background()); err == nil || len(driver.ops) != 0 {
		t.Fatal("power armed without initial readiness")
	}

	run.last = &FixedLoadLiveSample{DeploymentDesired: run.cfg.Request.InitialReplicas}
	if err := run.armZeus(context.Background()); err == nil || run.zeusArmed {
		t.Fatal("failed power recovery handshake was accepted")
	}
}

func TestZeusPreparationFailureCannotArmPowerOrStartLoad(t *testing.T) {
	run, _, base := preparationWaitFixture(t, "Z")
	run.cfg.ValidUntil = time.Now().Add(-time.Second)
	run.cfg.Protocol.PreparationTimeout = Duration(time.Second)
	driver := &zeusPreparationDriver{base: base, arm: func() error {
		t.Fatal("failed replica preparation armed power")
		return nil
	}}
	run.driver = driver
	if err := run.run(context.Background()); err == nil || len(driver.ops) != 0 || run.zeusArmed {
		t.Fatal("failed preparation reached power arming or load")
	}
}

func zeusFixture(t *testing.T) FixedLoadLiveConfig {
	t.Helper()
	root := t.TempDir()
	ref := func(name string, value any) CalibrationEvidenceRef {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		return fixedLoadRawRef(path, raw)
	}
	_, request, _, _ := dynamicDecisionFixture(t)
	request.InitialReplicas, request.AllowedReplicas = 2, []int{2}
	c := FixedLoadLiveConfig{Group: "Z", ComparisonID: "zeus-pair", MaxReplicas: 2,
		Request: request, RuntimeImage: "vllm@sha256:pinned",
		Manifest: CalibrationEvidenceRef{SHA256: strings.Repeat("a", 64)},
		Dynamic: &FixedLoadDynamicConfig{QPSStages: []FixedLoadQPSStage{
			{StartQPS: 12, EndQPS: 30, DurationSeconds: 720}}},
		ZeusPower: &FixedLoadZeusConfig{SourceContract: "zeus-max-slowdown-power-v1",
			SlowdownFactor: 1.10, IntervalSeconds: 2, ObservationSeconds: 20, WatchdogSeconds: 10}}
	formal := ref("formal.jsonl", map[string]any{"requestID": "formal", "atSeconds": 0})
	c.FormalTrace = &formal
	trace := ref("trace.jsonl", map[string]any{"requestID": "calibration", "atSeconds": 0})
	profile := map[string]any{
		"version": "zeus-inference-power-measurements-v1", "zeusVersion": "0.17.0",
		"independent": true, "replicas": 2, "targetUID": request.Target.UID,
		"runtimeImage": c.RuntimeImage, "manifestSHA256": c.Manifest.SHA256,
		"workloadSHA256": strings.Repeat("b", 64), "selectionTraceSHA256": trace.SHA256,
		"referenceWatts": 400,
		"gpuClass":       []string{"A100", "400"}, "engineTemplateSHA256": strings.Repeat("c", 64),
		"protocolSHA256": strings.Repeat("d", 64), "sloSHA256": strings.Repeat("e", 64)}
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	runs := []CalibrationEvidenceRef{}
	for _, watts := range []int{300, 400} {
		name := strings.Repeat("x", watts/100)
		run := map[string]any{}
		for k, v := range profile {
			run[k] = v
		}
		seconds := 10.0
		requests := ref(name+"requests.jsonl", map[string]any{
			"requestID": "calibration", "success": true, "finishedAt": t0.Add(10 * time.Second)})
		energy := ref(name+"energy.json", map[string]any{
			"beginAt": t0, "endAt": t0.Add(10 * time.Second),
			"beginJ": map[string]float64{"GPU-1": 10, "GPU-2": 10},
			"endJ":   map[string]float64{"GPU-1": 100, "GPU-2": 100}})
		run["version"] = "zeus-independent-power-run-v1"
		for _, field := range []string{"chainPass", "cleanupComplete", "liveSLOPass",
			"powerReadbackPass", "identityPass", "energyValid", "timeIncludesQueueAndDrain"} {
			run[field] = true
		}
		run["powerWatts"], run["timeSeconds"], run["energyJ"] = watts, seconds, 180
		run["expectedRequests"], run["completedRequests"], run["successfulRequests"] = 1, 1, 1
		run["failedRequests"], run["cancelledRequests"], run["qpsMax"] = 0, 0, 40
		run["traceSHA256"], run["t0"], run["gpuUUIDs"] = trace.SHA256, t0, []string{"GPU-1", "GPU-2"}
		run["requests"], run["energy"] = requests, energy
		runs = append(runs, ref(name+"run.json", run))
	}
	profile["cells"] = []map[string]any{{"qpsMax": 40, "trace": trace, "runs": runs}}
	c.ZeusPower.Measurements = ref("profile.json", profile)
	return c
}

func TestZeusGroupRequiresQualifiedIndependentFixedReplicaEvidence(t *testing.T) {
	cfg := zeusFixture(t)
	if err := cfg.validateGroup(); err != nil {
		t.Fatal(err)
	}
	if cfg.nativeGroup() || cfg.adaptiveGroup() {
		t.Fatal("Zeus must not acquire native HPA or adaptive replica authority")
	}
	cfg.MaxReplicas = 3
	if err := cfg.validateGroup(); err != nil {
		t.Fatalf("higher preparation-only replica grant was rejected: %v", err)
	}
	for _, mutate := range []func(*FixedLoadLiveConfig){
		func(c *FixedLoadLiveConfig) { c.Group = "P" },
		func(c *FixedLoadLiveConfig) { c.Request.AllowedReplicas = []int{1, 2} },
		func(c *FixedLoadLiveConfig) { c.NativePower = &FixedLoadNativeKedaConfig{} },
		func(c *FixedLoadLiveConfig) { c.ZeusPower.SlowdownFactor = 1.2 },
		func(c *FixedLoadLiveConfig) { c.ZeusPower.Measurements.ID = "missing" },
	} {
		current := zeusFixture(t)
		mutate(&current)
		if err := current.validateGroup(); err == nil {
			t.Fatal("unqualified Zeus configuration admitted")
		}
	}
}

func TestZeusRawWorkEvidenceRejectsFalseCompletionAndMissingRecords(t *testing.T) {
	for _, field := range []string{"completedRequests", "timeSeconds", "requests"} {
		c := zeusFixture(t)
		var profile map[string]json.RawMessage
		if _, err := readFixedLoadEvidence(c.ZeusPower.Measurements, &profile); err != nil {
			t.Fatal(err)
		}
		var cells []struct {
			Runs []CalibrationEvidenceRef `json:"runs"`
		}
		if err := json.Unmarshal(profile["cells"], &cells); err != nil {
			t.Fatal(err)
		}
		ref := cells[0].Runs[0]
		var run map[string]any
		if _, err := readFixedLoadEvidence(ref, &run); err != nil {
			t.Fatal(err)
		}
		if field == "requests" {
			run[field] = CalibrationEvidenceRef{ID: "missing", SHA256: strings.Repeat("a", 64)}
		} else {
			run[field] = 0
		}
		raw, _ := json.Marshal(run)
		if err := os.WriteFile(ref.ID, raw, 0600); err != nil {
			t.Fatal(err)
		}
		// Refresh the summary checksum too: rejection must not rely only on tamper detection.
		cells[0].Runs[0] = fixedLoadRawRef(ref.ID, raw)
		cellMap := []map[string]any{}
		if err := json.Unmarshal(profile["cells"], &cellMap); err != nil {
			t.Fatal(err)
		}
		cellMap[0]["runs"] = cells[0].Runs
		profile["cells"], _ = json.Marshal(cellMap)
		raw, _ = json.Marshal(profile)
		if err := os.WriteFile(c.ZeusPower.Measurements.ID, raw, 0600); err != nil {
			t.Fatal(err)
		}
		c.ZeusPower.Measurements = fixedLoadRawRef(c.ZeusPower.Measurements.ID, raw)
		if err := c.validateGroup(); err == nil {
			t.Fatalf("invalid raw Zeus evidence %s admitted", field)
		}
	}
}

func TestZeusLiveAuditRequiresOwnedGPUsAndRecoveryWatchdog(t *testing.T) {
	c := zeusFixture(t)
	now := time.Now()
	state := map[string]any{"runID": c.Request.RunID, "status": "active", "watchdogReady": true,
		"heartbeat": float64(now.UnixNano()) / 1e9,
		"original":  map[string]int{"GPU-1": 400000, "GPU-2": 400000},
		"expected":  map[string]int{"GPU-1": 300000, "GPU-2": 300000}}
	sample := FixedLoadLiveSample{Pods: []FixedLoadLivePod{{GPUUUID: "GPU-1"}, {GPUUUID: "GPU-2"}}}
	sample.ZeusPower, _ = json.Marshal(state)
	if err := c.validateZeusSample(sample, now); err != nil {
		t.Fatal(err)
	}
	state["watchdogReady"] = false
	sample.ZeusPower, _ = json.Marshal(state)
	if err := c.validateZeusSample(sample, now); err == nil {
		t.Fatal("missing recovery watchdog admitted")
	}
}

func TestZeusCalibrationIsExplicitFixedPowerAndCannotReplaceFormalPolicy(t *testing.T) {
	c := zeusFixture(t)
	trace := c.ZeusPower.Measurements
	c.ZeusPower = nil
	c.Request.QPS, c.Request.TaskSeconds = 16, 180
	c.Dynamic.QPSStages = []FixedLoadQPSStage{{StartQPS: 16, EndQPS: 16, DurationSeconds: 180}}
	c.ZeusCalibration = &FixedLoadZeusCalibration{
		SourceContract: "zeus-independent-calibration-v1", PowerWatts: 220, ReferenceWatts: 400,
		QPSMax: 16, DurationSeconds: 180, EvaluationTrace: trace, WorkloadSHA256: strings.Repeat("a", 64)}
	if err := c.validateGroup(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*FixedLoadLiveConfig){
		func(c *FixedLoadLiveConfig) { c.Group = "F" },
		func(c *FixedLoadLiveConfig) { c.ZeusPower = &FixedLoadZeusConfig{} },
		func(c *FixedLoadLiveConfig) { c.ZeusCalibration.PowerWatts = 500 },
		func(c *FixedLoadLiveConfig) { c.ZeusCalibration.EvaluationTrace = *c.FormalTrace },
		func(c *FixedLoadLiveConfig) {
			c.ZeusCalibration.SMClocks = &FixedLoadSMClocks{
				Mode: "locked", MHz: 1200, RestoreMode: "auto", SampleSeconds: 5}
		},
	} {
		current := c
		z := *c.ZeusCalibration
		current.ZeusCalibration = &z
		mutate(&current)
		if err := current.validateGroup(); err == nil {
			t.Fatal("unsafe calibration policy admitted")
		}
	}
	c.ZeusCalibration.PowerWatts = 400
	c.ZeusCalibration.SMClocks = &FixedLoadSMClocks{
		Mode: "locked", MHz: 1200, OriginalAutoConfirmed: true, RestoreMode: "auto", SampleSeconds: 5}
	if err := c.validateGroup(); err != nil {
		t.Fatal(err)
	}
	c.ZeusCalibration.SMClocks.Mode = "auto"
	c.ZeusCalibration.SMClocks.MHz = 0
	if err := c.validateGroup(); err != nil {
		t.Fatal(err)
	}
}

func TestZeusBoundaryExplorationRequiresExactIsolatedGrant(t *testing.T) {
	c := zeusFixture(t)
	trace := c.ZeusPower.Measurements
	c.ZeusPower = nil
	c.Request.InitialReplicas, c.Request.AllowedReplicas = 1, []int{1}
	c.Request.QPS, c.Request.TaskSeconds = 25, 180
	c.Dynamic.QPSStages = []FixedLoadQPSStage{{Name: "boundary", StartQPS: 25, EndQPS: 25, DurationSeconds: 180}}
	c.Dynamic.ReferenceWindowSeconds = 210
	c.ZeusCalibration = &FixedLoadZeusCalibration{
		SourceContract: "zeus-independent-calibration-v1", PowerWatts: 400, ReferenceWatts: 400,
		QPSMax: 25, DurationSeconds: 180, EvaluationTrace: trace, WorkloadSHA256: strings.Repeat("a", 64),
		SMClocks: &FixedLoadSMClocks{Mode: "locked", MHz: 1050, OriginalAutoConfirmed: true,
			RestoreMode: "auto", SampleSeconds: 5}}
	p := FixedLoadProfile{CapacityReferences: map[int]float64{1: 25},
		Cells: []FixedLoadCell{{ActiveReplicas: 1, Windows: []FixedLoadWindow{{Seconds: 210}}}}}
	p.Inputs.MaxSupportedQPS = 102
	if err := c.validateDynamic(p); err == nil {
		t.Fatal("ordinary calibration bypassed the existing capacity margin")
	}
	c.ZeusCalibration.BoundaryExplorationQPS = 25
	if err := c.validateDynamic(p); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*FixedLoadLiveConfig){
		func(c *FixedLoadLiveConfig) { c.Group = "P" },
		func(c *FixedLoadLiveConfig) { c.ZeusCalibration.BoundaryExplorationQPS = 26 },
		func(c *FixedLoadLiveConfig) { c.ZeusCalibration.SMClocks = nil },
		func(c *FixedLoadLiveConfig) { c.Request.AllowedReplicas = []int{1, 2} },
		func(c *FixedLoadLiveConfig) { c.Dynamic.QPSStages[0].EndQPS = 26 },
		func(c *FixedLoadLiveConfig) { c.ZeusCalibration.EvaluationTrace = *c.FormalTrace },
	} {
		current := c
		z := *c.ZeusCalibration
		d := *c.Dynamic
		d.QPSStages = append([]FixedLoadQPSStage(nil), c.Dynamic.QPSStages...)
		current.ZeusCalibration, current.Dynamic = &z, &d
		mutate(&current)
		if err := current.validateDynamic(p); err == nil {
			t.Fatal("unsafe or out-of-grant boundary exploration admitted")
		}
	}
	p.Inputs.MaxSupportedQPS = 25
	if err := c.validateDynamic(p); err == nil {
		t.Fatal("boundary exploration bypassed the global calibration load limit")
	}
}

func TestZeusRecoveryProbeRequiresExplicitCapBelowReference(t *testing.T) {
	c := zeusFixture(t)
	trace := c.ZeusPower.Measurements
	c.ZeusPower = nil
	c.Request.QPS, c.Request.TaskSeconds = 16, 180
	c.Dynamic.QPSStages = []FixedLoadQPSStage{{StartQPS: 16, EndQPS: 16, DurationSeconds: 180}}
	for _, tc := range []struct {
		probe bool
		watts int
		valid bool
	}{{false, 0, true}, {true, 150, true}, {true, 0, false}, {false, 150, false}, {true, 300, false}, {true, -1, false}} {
		c.ZeusCalibration = &FixedLoadZeusCalibration{
			SourceContract: "zeus-independent-calibration-v1", PowerWatts: 300, ReferenceWatts: 300,
			QPSMax: 16, DurationSeconds: 180, EvaluationTrace: trace, WorkloadSHA256: strings.Repeat("a", 64),
			RecoveryProbe: tc.probe, RecoveryProbeWatts: tc.watts}
		if err := c.validateZeusCalibration(); (err == nil) != tc.valid {
			t.Fatalf("%+v: %v", tc, err)
		}
	}
}

func TestZeusShortCalibrationReservesCompleteRunBudget(t *testing.T) {
	c := zeusFixture(t)
	trace := c.ZeusPower.Measurements
	c.ZeusPower = nil
	c.Request.QPS, c.Request.TaskSeconds = 16, 40
	c.Request.ActionTimeout = Duration(10 * time.Second)
	c.Dynamic.QPSStages = []FixedLoadQPSStage{{StartQPS: 16, EndQPS: 16, DurationSeconds: 40}}
	c.Protocol.PreparationTimeout = Duration(45 * time.Second)
	c.Protocol.Drain, c.Protocol.ResultTimeout = Duration(10*time.Second), Duration(10*time.Second)
	c.ZeusCalibration = &FixedLoadZeusCalibration{
		SourceContract: "zeus-independent-calibration-v1", PowerWatts: 400, ReferenceWatts: 400,
		QPSMax: 16, DurationSeconds: 40, EvaluationTrace: trace, WorkloadSHA256: strings.Repeat("a", 64),
		SMClocks: &FixedLoadSMClocks{Mode: "locked", MHz: 810, OriginalAutoConfirmed: true,
			RestoreMode: "auto", SampleSeconds: 5}}
	if err := c.validateZeusCalibration(); err == nil {
		t.Fatal("ordinary calibration admitted a sub-60s measurement")
	}
	c.ZeusCalibration.ShortRunBudgetSeconds = 120
	if err := c.validateZeusCalibration(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*FixedLoadLiveConfig){
		func(c *FixedLoadLiveConfig) { c.Protocol.PreparationTimeout = Duration(60 * time.Second) },
		func(c *FixedLoadLiveConfig) { c.Protocol.ResultTimeout = 0 },
		func(c *FixedLoadLiveConfig) { c.Request.ActionTimeout = 0 },
		func(c *FixedLoadLiveConfig) { c.ZeusCalibration.ShortRunBudgetSeconds = 110 },
		func(c *FixedLoadLiveConfig) { c.ZeusCalibration.SMClocks = nil },
		func(c *FixedLoadLiveConfig) { c.ZeusCalibration.RecoveryProbe = true },
	} {
		current := c
		z := *c.ZeusCalibration
		current.ZeusCalibration = &z
		mutate(&current)
		if err := current.validateZeusCalibration(); err == nil {
			t.Fatal("short calibration admitted an unsafe or incomplete budget")
		}
	}
}
