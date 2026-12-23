package energyops

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func rebindingFixture(t *testing.T) (FixedLoadProfile, FixedLoadLiveConfig, *fake.Clientset, FixedLoadBindingInspection) {
	t.Helper()
	p, c, client := liveBenchmarkBindingFixture(t)
	useConservativeBenchmark(t, &p)
	c.Request.ProfileDigest = p.Digest
	c.ExitTimeout = Duration(120 * time.Second)
	c.LifecycleScript.SHA256 = strings.Repeat("a", 64)
	var identity fixedLoadBenchmarkIdentity
	_ = json.Unmarshal(p.Benchmark.Identity, &identity)
	i := FixedLoadBindingInspection{At: time.Now().UTC(), DeploymentResourceVersion: "1",
		NodeIdentity: "same-machine", RuntimeVersion: identity.Engine.Version,
		LifecycleSHA256: c.LifecycleScript.SHA256, Hardware: map[string][]string{
			"GPU-one": {"A100", "0000:01:00.0", "81920", "driver", "300", "N/A", "N/A"},
			"GPU-two": {"A100", "0000:02:00.0", "81920", "driver", "300", "N/A", "N/A"}},
		Resources: map[string]string{"configmap/lifecycle": strings.Repeat("b", 64)},
		Pods: []FixedLoadBindingPod{
			{UID: "pod-0", URL: "http://10.1.0.1:8000", GPUUUID: "GPU-one", Container: "container-0", BootID: "boot-0"},
			{UID: "pod-1", URL: "http://10.1.0.2:8000", GPUUUID: "GPU-two", Container: "container-1", BootID: "boot-1"}}}
	ctx := context.Background()
	d, _ := client.AppsV1().Deployments("test").Get(ctx, "model", metav1.GetOptions{})
	grace := int64(180)
	d.ResourceVersion = "1"
	d.Spec.Template.Spec.TerminationGracePeriodSeconds = &grace
	d.Spec.Template.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "ENERGYOPS_EXIT_TIMEOUT_SECONDS", Value: "120"}}
	_, _ = client.AppsV1().Deployments("test").Update(ctx, d, metav1.UpdateOptions{})
	for n, name := range []string{"pod-0", "pod-1"} {
		pod, _ := client.CoreV1().Pods("test").Get(ctx, name, metav1.GetOptions{})
		pod.Spec = *d.Spec.Template.Spec.DeepCopy()
		pod.Spec.NodeName = "local"
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "vllm", Ready: true,
			ContainerID: "docker://" + i.Pods[n].Container}}
		_, _ = client.CoreV1().Pods("test").Update(ctx, pod, metav1.UpdateOptions{})
	}
	client.ClearActions()
	return p, c, client, i
}

func writeRebindingRef(t *testing.T, name string, value any) CalibrationEvidenceRef {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return fixedLoadRawRef(path, raw)
}

// nextTick waits until the system clock shows a later time and returns it. A coarse clock, such as the one of Windows,
// can return the same time twice.
func nextTick() time.Time {
	start := time.Now().Round(0)
	for {
		if now := time.Now().Round(0); now.After(start) {
			return now.UTC()
		}
		time.Sleep(time.Microsecond)
	}
}

func rollRebindingFixture(t *testing.T, c *FixedLoadLiveConfig, client *fake.Clientset, i *FixedLoadBindingInspection) {
	t.Helper()
	nextTick() // the new binding must be later than the baseline
	ctx := context.Background()
	d, _ := client.AppsV1().Deployments("test").Get(ctx, "model", metav1.GetOptions{})
	grace := int64(240)
	d.ResourceVersion = "2"
	d.Spec.Template.Spec.TerminationGracePeriodSeconds = &grace
	d.Spec.Template.Spec.Containers[0].Env[0].Value = "180"
	_, _ = client.AppsV1().Deployments("test").Update(ctx, d, metav1.UpdateOptions{})
	for n, name := range []string{"pod-0", "pod-1"} {
		pod, _ := client.CoreV1().Pods("test").Get(ctx, name, metav1.GetOptions{})
		pod.UID = types.UID(name + "-new")
		pod.Status.PodIP = strings.Replace(pod.Status.PodIP, "10.1.", "10.2.", 1)
		pod.Spec.Containers = d.Spec.Template.Spec.Containers
		_, _ = client.CoreV1().Pods("test").Update(ctx, pod, metav1.UpdateOptions{})
		i.Pods[n].UID, i.Pods[n].URL = string(pod.UID), "http://"+pod.Status.PodIP+":8000"
		i.Pods[n].BootID += "-new"
	}
	c.ExitTimeout = Duration(180 * time.Second)
	i.At, i.DeploymentResourceVersion = time.Now().UTC(), "2"
	client.ClearActions()
}

func TestExitBudgetRebindingPreservesProfileAndUsesFreshPodEvidence(t *testing.T) {
	p, c, client, i := rebindingFixture(t)
	i.Pods[0].Name, i.Pods[1].Name = "pod-0", "pod-1"
	ctx := context.Background()
	baseline, err := BindFixedLoadDeploymentInspected(ctx, p, c, client, &i, true)
	if err != nil {
		t.Fatal(err)
	}
	original, _ := json.Marshal(p)
	baselineRef := writeRebindingRef(t, "baseline.json", baseline)
	c.RebindingBaseline = baselineRef
	rollRebindingFixture(t, &c, client, &i)
	if _, err := BindFixedLoadDeployment(ctx, p, c, client); err == nil {
		t.Fatal("rebinding silently bypassed independent inspection")
	}
	strict := c
	strict.RebindingBaseline = CalibrationEvidenceRef{}
	if _, err := BindFixedLoadDeployment(ctx, p, strict, client); err == nil {
		t.Fatal("default strict endpoint binding accepted replacement Pods")
	}
	binding, err := BindFixedLoadDeploymentInspected(ctx, p, c, client, &i, false)
	if err != nil {
		t.Fatal(err)
	}
	c.Binding = writeRebindingRef(t, "rebound.json", binding)
	if _, err := c.benchmarkBinding(p); err != nil {
		t.Fatal(err)
	}
	after, _ := json.Marshal(p)
	if string(original) != string(after) || binding.ProfileDigest != baseline.ProfileDigest ||
		binding.CalibrationPodUIDs[0] != "pod-0-new" {
		t.Fatal("rebinding changed measurements or retained obsolete current Pod identities")
	}
	for _, action := range client.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" {
			t.Fatalf("rebinding wrote cluster resources: %v", action)
		}
	}
	run := fixedLoadLiveRun{cfg: c, profile: p, client: client}
	if _, err := run.deployment(ctx); err != nil {
		t.Fatal(err)
	}
	c.RebindingBaseline.SHA256 = strings.Repeat("f", 64)
	if _, err := c.benchmarkBinding(p); err == nil {
		t.Fatal("changed baseline grant was accepted")
	}
}

func TestNativePriorityRebindingAdmitsOnlyRExactSchedulerChange(t *testing.T) {
	for _, change := range []string{"native-only", "other-group", "extra-arg", "other-image", "extra-policy", "no-policy"} {
		t.Run(change, func(t *testing.T) {
			p, c, client, i := rebindingFixture(t)
			ctx := context.Background()
			baseline, err := BindFixedLoadDeploymentInspected(ctx, p, c, client, &i, true)
			if err != nil {
				t.Fatal(err)
			}
			c.RebindingBaseline = writeRebindingRef(t, "baseline.json", baseline)
			rollRebindingFixture(t, &c, client, &i)
			priority := priorityFixture(t)
			c.Group, c.Priority, c.FormalTrace, c.Dynamic = "R", priority.Priority, priority.FormalTrace, priority.Dynamic
			c.MaxReplicas = priority.MaxReplicas
			c.Request.AllowedReplicas = []int{c.Request.InitialReplicas}
			d, _ := client.AppsV1().Deployments("test").Get(ctx, "model", metav1.GetOptions{})
			model := &d.Spec.Template.Spec.Containers[0]
			model.Args = append(model.Args, "--scheduling-policy", "priority")
			switch change {
			case "other-group":
				c.Group, c.Priority = "P", nil
			case "extra-arg":
				model.Args = append(model.Args, "--max-num-seqs", "99")
			case "other-image":
				model.Image = "other-image"
			case "extra-policy":
				model.Args = append(model.Args, "--scheduling-policy", "priority")
			case "no-policy":
				model.Args = model.Args[:len(model.Args)-2]
			}
			_, _ = client.AppsV1().Deployments("test").Update(ctx, d, metav1.UpdateOptions{})
			for _, name := range []string{"pod-0", "pod-1"} {
				pod, _ := client.CoreV1().Pods("test").Get(ctx, name, metav1.GetOptions{})
				pod.Spec.Containers = d.Spec.Template.Spec.Containers
				_, _ = client.CoreV1().Pods("test").Update(ctx, pod, metav1.UpdateOptions{})
			}
			client.ClearActions()
			binding, err := BindFixedLoadDeploymentInspected(ctx, p, c, client, &i, false)
			if change != "native-only" {
				if err == nil {
					t.Fatal("non-native-only change bypassed the original template binding")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			c.Binding = writeRebindingRef(t, "priority-binding.json", binding)
			if _, err := c.benchmarkBinding(p); err != nil {
				t.Fatal(err)
			}
			for _, action := range client.Actions() {
				if action.GetVerb() != "get" && action.GetVerb() != "list" {
					t.Fatalf("binding wrote cluster resources: %v", action)
				}
			}
		})
	}
}

func TestExitBudgetRebindingRejectsNonEquivalentChanges(t *testing.T) {
	for _, change := range []string{"hardware", "resources", "node", "runtime", "stale", "gpu", "pod-name", "template", "grace", "deadline"} {
		t.Run(change, func(t *testing.T) {
			p, c, client, i := rebindingFixture(t)
			ctx := context.Background()
			baseline, err := BindFixedLoadDeploymentInspected(ctx, p, c, client, &i, true)
			if err != nil {
				t.Fatal(err)
			}
			c.RebindingBaseline = writeRebindingRef(t, "baseline.json", baseline)
			rollRebindingFixture(t, &c, client, &i)
			d, _ := client.AppsV1().Deployments("test").Get(ctx, "model", metav1.GetOptions{})
			switch change {
			case "hardware":
				i.Hardware["GPU-one"][4] = "250"
			case "resources":
				i.Resources["configmap/lifecycle"] = strings.Repeat("c", 64)
			case "node":
				i.NodeIdentity = "other-machine"
			case "runtime":
				i.RuntimeVersion = "different"
			case "stale":
				i.At = time.Now().Add(-time.Minute)
			case "gpu":
				i.Pods[0].GPUUUID = "GPU-two"
			case "pod-name":
				i.Pods[0].Name = "another-workload"
			case "template":
				d.Spec.Template.Spec.Containers[0].Args = append(d.Spec.Template.Spec.Containers[0].Args, "--max-model-len", "4096")
			case "grace":
				*d.Spec.Template.Spec.TerminationGracePeriodSeconds = 179
			case "deadline":
				c.ExitTimeout = Duration(time.Minute)
				d.Spec.Template.Spec.Containers[0].Env[0].Value = "60"
			}
			_, _ = client.AppsV1().Deployments("test").Update(ctx, d, metav1.UpdateOptions{})
			if _, err := BindFixedLoadDeploymentInspected(ctx, p, c, client, &i, false); err == nil {
				t.Fatal("non-equivalent deployment admitted")
			}
		})
	}
}

func TestRebindingBaselineCannotBeCapturedAfterRolloutOrChained(t *testing.T) {
	p, c, client, i := rebindingFixture(t)
	ctx := context.Background()
	rollRebindingFixture(t, &c, client, &i)
	if _, err := BindFixedLoadDeploymentInspected(ctx, p, c, client, &i, true); err == nil {
		t.Fatal("new Pods were presented as original calibration endpoints")
	}

	c.RebindingBaseline = CalibrationEvidenceRef{ID: "/not-a-baseline", SHA256: strings.Repeat("a", 64)}
	if _, err := BindFixedLoadDeploymentInspected(ctx, p, c, client, &i, true); err == nil {
		t.Fatal("recursive baseline capture was accepted")
	}
}

func TestRebindingPodTemplateOnlyIgnoresInjectedServiceAccountMount(t *testing.T) {
	template := corev1.PodSpec{Containers: []corev1.Container{{Name: "vllm", Image: "pinned"}}}
	pod := *template.DeepCopy()
	pod.Volumes = []corev1.Volume{{Name: "kube-api-access-test", VolumeSource: corev1.VolumeSource{
		Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{{
			ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}}}}}}}
	pod.Containers[0].VolumeMounts = []corev1.VolumeMount{{
		Name: "kube-api-access-test", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true}}
	if !fixedLoadPodTemplateMatches(pod, template) {
		t.Fatal("normal Kubernetes service-account injection was rejected")
	}
	pod.Containers[0].VolumeMounts[0].MountPath = "/models"
	if fixedLoadPodTemplateMatches(pod, template) {
		t.Fatal("unexpected model mount was ignored")
	}
}

func gpuClassRebindingFixture(t *testing.T) (FixedLoadProfile, FixedLoadLiveConfig, *fake.Clientset, FixedLoadBindingInspection) {
	t.Helper()
	p, c, client, i := rebindingFixture(t)
	for _, fields := range i.Hardware {
		fields[5], fields[6] = "1155", "1593"
	}
	baseline, err := BindFixedLoadDeploymentInspected(context.Background(), p, c, client, &i, true)
	if err != nil {
		t.Fatal(err)
	}
	c.RebindingBaseline = writeRebindingRef(t, "baseline.json", baseline)
	c.RebindingPolicy = fixedLoadGPUClassPolicy
	rollRebindingFixture(t, &c, client, &i)
	hardware := map[string][]string{}
	for n, uuid := range []string{"GPU-replacement-a", "GPU-replacement-b", "GPU-idle-c"} {
		fields := slices.Clone(i.Hardware["GPU-one"])
		fields[1] = "different-pci-location"
		hardware[uuid] = fields
		if n < len(i.Pods) {
			i.Pods[n].GPUUUID = uuid
		}
	}
	i.Hardware = hardware
	c.GPUCandidateCount = 3
	proposal, err := PreviewFixedLoadGPUCandidates(context.Background(), p, c, client, &i)
	if err != nil {
		t.Fatal(err)
	}
	confirmation := FixedLoadGPUCandidateConfirmation{Version: "energyops-gpu-candidate-confirmation-v1",
		Proposal: writeRebindingRef(t, "proposal.json", proposal), CandidateCount: 3,
		GPUUUIDs: proposal.GPUUUIDs, Confirmed: true, ConfirmedAt: nextTick()}
	reference := writeRebindingRef(t, "confirmation.json", confirmation)
	c.GPUCandidateConfirmation = &reference
	return p, c, client, i
}

func TestGPUCountAuthorizationAllowsNewDevicesAndReplaysTheSameDecision(t *testing.T) {
	p, c, client, i := gpuClassRebindingFixture(t)
	c.GPUCandidateAuthorization = fixedLoadGPUCountAuthorization
	c.GPUCandidateConfirmation = nil
	proposal, err := PreviewFixedLoadGPUCandidates(context.Background(), p, c, client, &i)
	if err != nil {
		t.Fatal(err)
	}
	class, err := fixedLoadGPUClass(i.Hardware["GPU-replacement-a"])
	if err != nil {
		t.Fatal(err)
	}
	confirmed := FixedLoadGPUCandidateConfirmation{
		Version: "energyops-gpu-candidate-confirmation-v2", Authorization: fixedLoadGPUCountAuthorization,
		Proposal: writeRebindingRef(t, "count-proposal.json", proposal), CandidateCount: c.GPUCandidateCount,
		GPUUUIDs: slices.Clone(proposal.GPUUUIDs), GPUClass: class, Confirmed: true, ConfirmedAt: nextTick(),
	}
	ref := writeRebindingRef(t, "count-confirmation.json", confirmed)
	c.GPUCandidateConfirmation = &ref
	fields := slices.Clone(i.Hardware["GPU-replacement-a"])
	fields[1] = "new-pci"
	delete(i.Hardware, "GPU-replacement-a")
	i.Hardware["GPU-new-target"] = fields
	i.Hardware["GPU-new-idle"] = slices.Clone(fields)
	i.Pods[0].GPUUUID = "GPU-new-target"
	b, err := BindFixedLoadDeploymentInspected(context.Background(), p, c, client, &i, false)
	if err != nil {
		t.Fatal(err)
	}
	c.Binding = writeRebindingRef(t, "count-binding.json", b)
	inventory, err := c.liveGPUInventory(p)
	if err != nil || !slices.Contains(inventory, "GPU-new-target") || len(inventory) <= c.GPUCandidateCount {
		t.Fatalf("new class-matched devices were not discovered independently of the count: %v %v", inventory, err)
	}
	run := fixedLoadLiveRun{cfg: c, profile: p, client: client, gpuUUIDs: inventory}
	if _, err := run.deployment(context.Background()); err != nil {
		t.Fatal(err)
	}
	r := c.Request
	now := time.Now().UTC()
	r.DeploymentBinding = &c.Binding
	r.Observation.SourceMode = "live"
	r.Observation.T0, r.Observation.ObservedAt = now.Add(-time.Second), now.Add(-time.Second)
	r.Observation.SteadyConfirmedAt = r.Observation.T0
	r.Observation.StableSince = r.Observation.T0.Add(-3 * time.Minute)
	r.Observation.QPS, r.Observation.GPUUUIDs = r.QPS, inventory
	first, err := DecideFixedLoad(p, r, func() time.Time { return now })
	if err != nil || first.Outcome == "refuse" {
		t.Fatalf("new device rejected by the decision chain: %+v %v", first, err)
	}
	second, err := DecideFixedLoad(p, r, func() time.Time { return now })
	if err != nil || first.Digest != second.Digest {
		t.Fatal("count/class decision replay changed")
	}
	i.Hardware["GPU-new-target"][4] = "250"
	if _, err := BindFixedLoadDeploymentInspected(context.Background(), p, c, client, &i, false); err == nil {
		t.Fatal("different power class was authorized")
	}
	i.Hardware["GPU-new-target"][4] = i.Hardware["GPU-idle-c"][4]
	c.GPUCandidateCount++
	if _, err := BindFixedLoadDeploymentInspected(context.Background(), p, c, client, &i, false); err == nil {
		t.Fatal("changed user count was authorized without confirmation")
	}
}

func TestGPUClassRebindingPreservesReferencesAndDecisionAcrossNewUUIDs(t *testing.T) {
	p, c, client, i := gpuClassRebindingFixture(t)
	before, _ := json.Marshal(p)
	strict := c
	strict.RebindingPolicy = ""
	strict.GPUCandidateCount, strict.GPUCandidateConfirmation = 0, nil
	if _, err := BindFixedLoadDeploymentInspected(context.Background(), p, strict, client, &i, false); err == nil {
		t.Fatal("default original-card policy accepted replacement hardware")
	}
	b, err := BindFixedLoadDeploymentInspected(context.Background(), p, c, client, &i, false)
	if err != nil {
		t.Fatal(err)
	}
	c.Binding = writeRebindingRef(t, "portable-binding.json", b)
	inventory, err := c.liveGPUInventory(p)
	if err != nil || len(inventory) != 3 || sameFixedLoadPool(inventory, p.GPUUUIDs) {
		t.Fatalf("current inventory was not independently bound: %v %v", inventory, err)
	}
	run := fixedLoadLiveRun{cfg: c, profile: p, client: client, gpuUUIDs: inventory}
	if _, err := run.deployment(context.Background()); err != nil {
		t.Fatal(err)
	}
	r := c.Request
	now := time.Now().UTC()
	r.Observation.SourceMode = "live"
	r.Observation.T0, r.Observation.ObservedAt = now.Add(-time.Second), now.Add(-time.Second)
	r.Observation.SteadyConfirmedAt = r.Observation.T0
	r.Observation.StableSince = r.Observation.T0.Add(-3 * time.Minute)
	r.Observation.QPS, r.Observation.GPUUUIDs = r.QPS, p.GPUUUIDs
	expected, err := DecideFixedLoad(p, r, func() time.Time { return now })
	if err != nil || expected.Outcome == "refuse" {
		t.Fatalf("invalid reference fixture: %+v %v", expected, err)
	}
	r.DeploymentBinding, r.Observation.GPUUUIDs = &c.Binding, inventory
	actual, err := DecideFixedLoad(p, r, func() time.Time { return now })
	if err != nil || actual.Outcome != expected.Outcome || actual.TargetReplicas != expected.TargetReplicas ||
		actual.ReferenceQPS != expected.ReferenceQPS {
		t.Fatalf("hardware transfer changed reference selection: %+v %v", actual, err)
	}
	replayed, err := DecideFixedLoad(p, r, func() time.Time { return now })
	if err != nil || replayed.Digest != actual.Digest {
		t.Fatal("sealed decision replay changed")
	}
	r.Observation.GPUUUIDs = p.GPUUUIDs
	rejected, err := DecideFixedLoad(p, r, func() time.Time { return now })
	if err != nil || rejected.Reason != "observation-gpu-pool-mismatch" {
		t.Fatal("historical counters substituted for current inventory")
	}
	r.Observation.GPUUUIDs, r.Observation.SourceMode = inventory, "mock"
	if _, err := DecideFixedLoad(p, r, func() time.Time { return now }); err == nil {
		t.Fatal("portable live evidence granted mock authority")
	}
	r.Observation.SourceMode = "live"
	b.ValidUntil = now.Add(-time.Second)
	r.DeploymentBinding = new(CalibrationEvidenceRef)
	*r.DeploymentBinding = writeRebindingRef(t, "expired.json", b)
	rejected, err = DecideFixedLoad(p, r, func() time.Time { return now })
	if err != nil || rejected.Reason != "invalid-hardware-class-deployment-binding" {
		t.Fatal("expired hardware transfer evidence was accepted")
	}
	after, _ := json.Marshal(p)
	if string(before) != string(after) {
		t.Fatal("portable reuse rewrote the historical profile")
	}
	for _, action := range client.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" {
			t.Fatalf("portable binding wrote cluster resources: %v", action)
		}
	}
}

func TestGPUClassRebindingRejectsNonEquivalentOrUnapprovedInventory(t *testing.T) {
	for _, change := range []string{"model", "memory", "driver", "power", "clock", "unknown-clock", "duplicate", "missing", "source-heterogeneous"} {
		t.Run(change, func(t *testing.T) {
			p, c, client, i := gpuClassRebindingFixture(t)
			fields := i.Hardware["GPU-replacement-a"]
			switch change {
			case "model":
				fields[0] = "different-model"
			case "memory":
				fields[2] = "40960"
			case "driver":
				fields[3] = "different-driver"
			case "power":
				fields[4] = "250"
			case "clock":
				fields[5] = "1410"
			case "unknown-clock":
				fields[6] = "N/A"
			case "duplicate":
				i.Pods[1].GPUUUID = i.Pods[0].GPUUUID
			case "missing":
				delete(i.Hardware, i.Pods[0].GPUUUID)
			case "source-heterogeneous":
				var baseline FixedLoadDeploymentBinding
				if _, err := readFixedLoadEvidence(c.RebindingBaseline, &baseline); err != nil {
					t.Fatal(err)
				}
				baseline.Rebinding.Inspection.Hardware["GPU-two"][4] = "250"
				c.RebindingBaseline = writeRebindingRef(t, "heterogeneous.json", baseline)
			}
			if _, err := BindFixedLoadDeploymentInspected(context.Background(), p, c, client, &i, false); err == nil {
				t.Fatal("non-equivalent or unapproved class inventory was accepted")
			}
		})
	}
	p, c, _, i := gpuClassRebindingFixture(t)
	template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: c.Container, Env: []corev1.EnvVar{{Name: "ENERGYOPS_ALLOWED_GPU_UUIDS", Value: "GPU-one,GPU-two"}},
	}}}}
	reference := map[string][]string{p.GPUUUIDs[0]: i.Hardware["GPU-replacement-a"]}
	if err := verifyFixedLoadGPUClassInventory(reference, i.Hardware, template, c.Container); err == nil {
		t.Fatal("equivalent hardware escaped the startup authorization pool")
	}
}

func TestGPUClassRuntimeEnergyUsesCurrentResidentGPUOnly(t *testing.T) {
	p, c, _, i := gpuClassRebindingFixture(t)
	run := fixedLoadLiveRun{cfg: c, profile: p, gpuUUIDs: fixedLoadInspectionGPUInventory(i)}
	at := time.Now().UTC()
	var samples []FixedLoadLiveSample
	for n := 0; n < 2; n++ {
		samples = append(samples, FixedLoadLiveSample{
			StartedAt: at.Add(time.Duration(n) * time.Second), At: at.Add(time.Duration(n) * time.Second),
			Pods: []FixedLoadLivePod{{UID: "target", GPUUUID: "GPU-replacement-a", Container: "container"}},
			EnergyJ: map[string]float64{"GPU-replacement-a": 100 + 20*float64(n),
				"GPU-replacement-b": 100 + 1000*float64(n), "GPU-idle-c": 100 + 2000*float64(n)},
			GPUAllocationsBefore: map[string]string{"GPU-replacement-a": "target"},
			GPUAllocationsAfter:  map[string]string{"GPU-replacement-a": "target"},
		})
	}
	measured, err := MeasureFixedLoadResidentEnergy(samples, run.gpuInventory(),
		CalibrationProtocol{MaxSourceAge: Duration(10 * time.Second), MaxReadSkew: Duration(2 * time.Second)})
	if err != nil || len(measured) != 1 || measured[0].GPUUUID != "GPU-replacement-a" ||
		measured[0].LowerJ != 20 || measured[0].UpperJ != 20 {
		t.Fatalf("current residency metering required old UUIDs or charged idle cards: %+v %v", measured, err)
	}
}

func TestGPUCandidateConfirmationIsMandatoryAndCannotChangeTheApprovedPool(t *testing.T) {
	for _, change := range []string{"missing", "not-accepted", "count", "devices", "checksum", "proposal"} {
		t.Run(change, func(t *testing.T) {
			p, c, client, i := gpuClassRebindingFixture(t)
			var confirmed FixedLoadGPUCandidateConfirmation
			if _, err := readFixedLoadEvidence(*c.GPUCandidateConfirmation, &confirmed); err != nil {
				t.Fatal(err)
			}
			switch change {
			case "missing":
				c.GPUCandidateConfirmation = nil
			case "not-accepted":
				confirmed.Confirmed = false
			case "count":
				confirmed.CandidateCount++
			case "devices":
				confirmed.GPUUUIDs[0] = "GPU-other"
			case "checksum":
				c.GPUCandidateConfirmation.SHA256 = strings.Repeat("f", 64)
			case "proposal":
				var proposal FixedLoadGPUCandidateProposal
				if _, err := readFixedLoadEvidence(confirmed.Proposal, &proposal); err != nil {
					t.Fatal(err)
				}
				proposal.Binding.TemplateDigest = "sha256:" + strings.Repeat("f", 64)
				confirmed.Proposal = writeRebindingRef(t, "changed-proposal.json", proposal)
			}
			if change != "missing" && change != "checksum" {
				reference := writeRebindingRef(t, "changed-confirmation.json", confirmed)
				c.GPUCandidateConfirmation = &reference
			}
			if _, err := BindFixedLoadDeploymentInspected(context.Background(), p, c, client, &i, false); err == nil {
				t.Fatal("unconfirmed or changed user inventory was bound")
			}
		})
	}
}

func TestGPUCandidatePreviewUsesRequestedCountButCannotAuthorizeExecution(t *testing.T) {
	p, c, client, i := gpuClassRebindingFixture(t)
	c.GPUCandidateCount, c.GPUCandidateConfirmation = 2, nil
	delete(i.Hardware, "GPU-idle-c")
	proposal, err := PreviewFixedLoadGPUCandidates(context.Background(), p, c, client, &i)
	if err != nil || proposal.CandidateCount != 2 || len(proposal.GPUUUIDs) != 2 {
		t.Fatalf("preview ignored the user count: %+v %v", proposal, err)
	}
	c.Binding = writeRebindingRef(t, "unconfirmed-binding.json", proposal.Binding)
	if _, err := c.benchmarkBinding(p); err == nil {
		t.Fatal("preview evidence became a live binding without user acceptance")
	}
	c.GPUCandidateCount = 1
	if _, err := PreviewFixedLoadGPUCandidates(context.Background(), p, c, client, &i); err == nil {
		t.Fatal("candidate count smaller than target residency was accepted")
	}
}
