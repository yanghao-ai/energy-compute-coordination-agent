package energyops

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func liveBenchmarkBindingFixture(t *testing.T) (FixedLoadProfile, FixedLoadLiveConfig, *fake.Clientset) {
	t.Helper()
	p, request, _ := benchmarkDecisionFixture(t)
	var identity map[string]any
	if err := json.Unmarshal(p.Benchmark.Identity, &identity); err != nil {
		t.Fatal(err)
	}
	image, revision := "vllm@sha256:"+strings.Repeat("b", 64), strings.Repeat("c", 40)
	identity["model"] = map[string]any{"name": "alternative", "revision": revision, "runtime": "vllm", "runtimeImage": image}
	identity["request"].(map[string]any)["api"] = "completions"
	identity["protocol"] = map[string]any{"measurementSeconds": 180, "repeats": 2, "drainSeconds": 30,
		"requestTimeoutSeconds": 60, "sampleSeconds": 2, "maxReadSkewSeconds": 2,
		"maxSendLagMs": 1000, "maxInflight": 1024, "maxTemperatureC": 80}
	identity["slo"] = map[string]any{"ttftP99MaxMs": 2000, "tpotP99MaxMs": 100,
		"minCompletionRate": 0.99, "minGoodputRate": 0.95, "windowSeconds": 60, "stepSeconds": 30, "minRequests": 10}
	p.Benchmark.Identity, _ = json.Marshal(identity)
	for i := range p.Benchmark.Layouts {
		p.Benchmark.Layouts[i].DeploymentIdentity = request.Target.UID
		for j := range p.Benchmark.Layouts[i].Endpoints {
			p.Benchmark.Layouts[i].Endpoints[j].Identity = fmt.Sprintf("pod-%d", j)
			p.Benchmark.Layouts[i].Endpoints[j].URL = fmt.Sprintf("http://10.1.0.%d:8000", j+1)
		}
	}
	sealBenchmarkFixture(t, &p)
	request.ProfileDigest, request.QPS = p.Digest, 25
	c := FixedLoadLiveConfig{Request: request, Context: "explicit", Service: "model", Node: "local",
		Container: "vllm", ServedModel: "alternative", RuntimeImage: image, ValidUntil: time.Now().Add(time.Hour)}
	c.Protocol.RequestTimeout, c.Protocol.SampleInterval = Duration(time.Minute), Duration(2*time.Second)
	c.Protocol.MaxReadSkew, c.Protocol.MaxSendLag = Duration(2*time.Second), Duration(time.Second)
	c.Protocol.MaxInflight, c.Protocol.MaxTemperatureC = 1024, 80
	raw, _ := json.Marshal(identity["manifest"])
	path := filepath.Join(t.TempDir(), "manifest.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	c.Manifest = fixedLoadRawRef(path, raw)
	_ = json.Unmarshal([]byte(`{"ttftP99MaxMs":2000,"tpotP99MaxMs":100,"minCompletionRate":0.99,
		"minGoodputRate":0.95,"window":60000000000,"step":30000000000,"minRequests":10}`), &c.SLO)
	n := int32(2)
	labels := map[string]string{"app": "model"}
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "model", Namespace: "test", UID: types.UID(request.Target.UID)},
		Spec: appsv1.DeploymentSpec{Replicas: &n, Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "vllm", Image: image,
					Args: []string{"--revision", revision}}}}}}}
	s := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "model", Namespace: "test", UID: "service-uid"},
		Spec: corev1.ServiceSpec{Selector: labels}}
	controller := true
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "model-rs", Namespace: "test",
		UID: "rs", Labels: labels, OwnerReferences: []metav1.OwnerReference{
			{Kind: "Deployment", UID: d.UID, Controller: &controller}}}}
	pod := func(i int) *corev1.Pod {
		spec := d.Spec.Template.Spec.DeepCopy()
		spec.NodeName = "local"
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%d", i), Namespace: "test",
			UID: types.UID(fmt.Sprintf("pod-%d", i)), Labels: labels,
			OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", UID: "rs", Controller: &controller}}},
			Spec: *spec, Status: corev1.PodStatus{PodIP: fmt.Sprintf("10.1.0.%d", i+1)}}
	}
	return p, c, fake.NewClientset(d, s, rs, pod(0), pod(1))
}

func TestBenchmarkBindingReadsAPIAndFencesTemplateAndServiceChanges(t *testing.T) {
	p, c, client := liveBenchmarkBindingFixture(t)
	ctx := context.Background()
	b, err := BindFixedLoadDeployment(ctx, p, c, client)
	if err != nil {
		t.Fatal(err)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" {
			t.Fatalf("read-only binding wrote resources: %v", action)
		}
	}
	raw, _ := json.Marshal(b)
	path := filepath.Join(t.TempDir(), "binding.json")
	_ = os.WriteFile(path, raw, 0600)
	c.Binding = fixedLoadRawRef(path, raw)
	if _, err := c.benchmarkBinding(p); err != nil {
		t.Fatal(err)
	}
	run := fixedLoadLiveRun{cfg: c, profile: p, client: client}
	if _, err := run.deployment(ctx); err != nil {
		t.Fatal(err)
	}
	d, _ := client.AppsV1().Deployments("test").Get(ctx, "model", metav1.GetOptions{})
	d.Spec.Template.Spec.Containers[0].Args = []string{"--revision", strings.Repeat("d", 40)}
	_, _ = client.AppsV1().Deployments("test").Update(ctx, d, metav1.UpdateOptions{})
	if _, err := run.deployment(ctx); err == nil {
		t.Fatal("changed model template was not fenced")
	}
	d.Spec.Template.Spec.Containers[0].Args = []string{"--revision", strings.Repeat("c", 40)}
	_, _ = client.AppsV1().Deployments("test").Update(ctx, d, metav1.UpdateOptions{})
	s, _ := client.CoreV1().Services("test").Get(ctx, "model", metav1.GetOptions{})
	s.UID = "replacement-service"
	_, _ = client.CoreV1().Services("test").Update(ctx, s, metav1.UpdateOptions{})
	if _, err := run.deployment(ctx); err == nil {
		t.Fatal("replaced Service was not fenced")
	}
	c.ValidUntil = b.ValidUntil.Add(time.Second)
	if _, err := c.benchmarkBinding(p); err == nil {
		t.Fatal("grant outlived its binding")
	}
}

func TestOnlyAShortClockScreeningMayShortenTheBenchmarkProtocol(t *testing.T) {
	p, c, _ := liveBenchmarkBindingFixture(t)
	c.Group = "Z"
	c.Request.DrainSeconds, c.Protocol.RequestTimeout = 10, Duration(10*time.Second)
	c.SLO.Window, c.SLO.Step, c.SLO.MinRequests = Duration(10*time.Second), Duration(5*time.Second), 5
	if _, err := benchmarkLiveIdentity(p, c); err == nil {
		t.Fatal("a normal run shortened the protocol of its benchmark")
	}
	c.ZeusCalibration = &FixedLoadZeusCalibration{ShortRunBudgetSeconds: 120}
	if _, err := benchmarkLiveIdentity(p, c); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*FixedLoadLiveConfig){
		"sampling":      func(c *FixedLoadLiveConfig) { c.Protocol.SampleInterval = Duration(5 * time.Second) },
		"temperature":   func(c *FixedLoadLiveConfig) { c.Protocol.MaxTemperatureC = 95 },
		"latency limit": func(c *FixedLoadLiveConfig) { c.SLO.TTFTP99MaxMS = 9000 },
	} {
		changed := c
		mutate(&changed)
		if _, err := benchmarkLiveIdentity(p, changed); err == nil {
			t.Fatalf("a screening changed the %s of its benchmark", name)
		}
	}
}

func TestBenchmarkLiveRefusesUnmeasuredQPSAndMismatchedModelOrSLO(t *testing.T) {
	p, c, client := liveBenchmarkBindingFixture(t)
	c.Request.QPS = 20
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err == nil ||
		!strings.Contains(err.Error(), "qualified reference") {
		t.Fatalf("offline capacity fallback entered real execution: %v", err)
	}

	c.Request.QPS, c.SLO.MinGoodputRate = 25, 0.9
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err == nil {
		t.Fatal("different SLO admitted")
	}
	c.SLO.MinGoodputRate, c.ServedModel = 0.95, "different-model"
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err == nil {
		t.Fatal("different model admitted")
	}
	c.ServedModel, c.Request.DrainSeconds = "alternative", 60
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err == nil {
		t.Fatal("different acquisition protocol admitted")
	}
}

func TestBaselineBindingDoesNotUsePProfileEligibility(t *testing.T) {
	p, c, _ := liveBenchmarkBindingFixture(t)
	c.Request.QPS = 20
	if _, err := benchmarkLiveIdentity(p, c); err == nil {
		t.Fatal("P accepted a missing qualified reference")
	}
	for _, group := range []string{"F", "K", "G"} {
		t.Run(group, func(t *testing.T) {
			p, baseline, client := liveBenchmarkBindingFixture(t)
			baseline.Group, baseline.ComparisonID = group, "baseline-test"
			baseline.Request.QPS = 20
			baseline.Request.AllowedReplicas = []int{1, 2}
			if _, err := BindFixedLoadDeployment(context.Background(), p, baseline, client); err != nil {
				t.Fatalf("P reference requirements leaked into baseline binding: %v", err)
			}
			conservative := p
			useConservativeBenchmark(t, &conservative)
			baseline.Request.ProfileDigest = conservative.Digest
			baseline.Request.QPS = conservative.Inputs.MaxSupportedQPS + 1
			if _, err := benchmarkLiveIdentity(conservative, baseline); err != nil {
				t.Fatalf("P capacity admission leaked into baseline identity: %v", err)
			}
			baseline.SLO.MinGoodputRate = 0.9
			if _, err := benchmarkLiveIdentity(conservative, baseline); err == nil {
				t.Fatal("baseline bypassed common SLO identity checks")
			}
		})
	}
}

func TestBenchmarkBindingRejectsForeignEndpointsAndDifferentPodModel(t *testing.T) {
	p, c, client := liveBenchmarkBindingFixture(t)
	p.Benchmark.Layouts[0].Endpoints[0].URL = "http://10.9.9.9:8000"
	sealBenchmarkFixture(t, &p)
	c.Request.ProfileDigest = p.Digest
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err == nil {
		t.Fatal("declaring the target UID authenticated an unrelated calibration endpoint")
	}

	p.Benchmark.Layouts[0].Endpoints[0].URL = "http://10.1.0.1:8000"
	sealBenchmarkFixture(t, &p)
	c.Request.ProfileDigest = p.Digest
	pod, _ := client.CoreV1().Pods("test").Get(context.Background(), "pod-0", metav1.GetOptions{})
	pod.Spec.Containers[0].Args = []string{"--revision", strings.Repeat("c", 40), "--revision", "main"}
	_, _ = client.CoreV1().Pods("test").Update(context.Background(), pod, metav1.UpdateOptions{})
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err == nil {
		t.Fatal("a Pod with a different effective model revision was bound")
	}
}

func TestConservativeLayoutBindingAllowsMissingQPSCapacityFallback(t *testing.T) {
	p, c, client := liveBenchmarkBindingFixture(t)
	useConservativeBenchmark(t, &p)
	c.Request.ProfileDigest = p.Digest
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err != nil {
		t.Fatal(err)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" {
			t.Fatalf("v3 binding wrote resources: %v", action)
		}
	}

	c.Request.QPS = 20
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err != nil {
		t.Fatalf("v3 binding rejected measured passing capacity bounds: %v", err)
	}
	c.Request.DrainSeconds, c.Protocol.Drain = 60, Duration(60*time.Second)
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err != nil {
		t.Fatalf("v3 binding rejected independently sealed live drain: %v", err)
	}
	c.Protocol.RequestTimeout = Duration(30 * time.Second)
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err == nil {
		t.Fatal("live drain override changed the calibrated request timeout")
	}
	c.Protocol.RequestTimeout = Duration(time.Minute)
	c.SLO.MinGoodputRate = 0.9
	if _, err := BindFixedLoadDeployment(context.Background(), p, c, client); err == nil {
		t.Fatal("capacity fallback bypassed the frozen SLO")
	}
}

func TestBenchmarkBindingRecognizesPinnedPositionalVLLMModel(t *testing.T) {
	p, c, client := liveBenchmarkBindingFixture(t)
	model := "/models/snapshots/" + strings.Repeat("c", 40)
	ctx := context.Background()
	d, _ := client.AppsV1().Deployments("test").Get(ctx, "model", metav1.GetOptions{})
	d.Spec.Template.Spec.Containers[0].Command = []string{"python3", "/opt/energyops/energyops-vllm-lifecycle.py", "serve"}
	d.Spec.Template.Spec.Containers[0].Args = []string{model, "--served-model-name", "alternative"}
	_, _ = client.AppsV1().Deployments("test").Update(ctx, d, metav1.UpdateOptions{})
	for _, name := range []string{"pod-0", "pod-1"} {
		pod, _ := client.CoreV1().Pods("test").Get(ctx, name, metav1.GetOptions{})
		pod.Spec.Containers[0] = d.Spec.Template.Spec.Containers[0]
		_, _ = client.CoreV1().Pods("test").Update(ctx, pod, metav1.UpdateOptions{})
	}
	if _, err := BindFixedLoadDeployment(ctx, p, c, client); err != nil {
		t.Fatal(err)
	}
	d.Spec.Template.Spec.Containers[0].Args = append(d.Spec.Template.Spec.Containers[0].Args, "--revision", "main")
	if benchmarkModelRevision(d, c, strings.Repeat("c", 40)) {
		t.Fatal("positional snapshot bypassed an explicit mutable revision")
	}
}
