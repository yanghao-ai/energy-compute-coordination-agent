package energyops

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
)

const (
	deployDirectory  = "../../deploy/energyops"
	exampleDirectory = "../../examples/energyops"
	exampleTargetUID = "replace-with-deployment-uid"
)

// deploySettings returns the values that deploy/energyops/README.md puts into the placeholders.
func deploySettings(t *testing.T) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(deployDirectory, "vllm.env.example"))
	if err != nil {
		t.Fatal(err)
	}
	settings := map[string]string{
		"REPLICAS": "2", "TARGET_UID": exampleTargetUID, "LIFECYCLE_CONFIGMAP": "lifecycle"}
	for line := range strings.Lines(string(raw)) {
		key, value, found := strings.Cut(strings.TrimSpace(line), "=")
		if found && !strings.HasPrefix(key, "#") {
			settings[key] = value
		}
	}
	return settings
}

func deployObjects(t *testing.T) []runtime.Object {
	t.Helper()
	settings := deploySettings(t)
	decoder := serializer.NewCodecFactory(scheme.Scheme, serializer.EnableStrict).UniversalDeserializer()
	var objects []runtime.Object
	err := filepath.WalkDir(deployDirectory, func(path string, _ fs.DirEntry, err error) error {
		if err != nil || filepath.Ext(path) != ".yaml" {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		filled := os.Expand(string(raw), func(name string) string {
			value, ok := settings[name]
			if !ok {
				t.Errorf("%s: nothing sets ${%s}", path, name)
			}
			return value
		})
		documents := yaml.NewYAMLReader(bufio.NewReader(strings.NewReader(filled)))
		for {
			document, err := documents.Read()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			object, _, err := decoder.Decode(document, nil, nil)
			if err != nil {
				t.Errorf("%s: %v", path, err)
				continue
			}
			objects = append(objects, object)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return objects
}

func deployObject[T runtime.Object](t *testing.T, objects []runtime.Object, name string) T {
	t.Helper()
	for _, object := range objects {
		if typed, ok := object.(T); ok && any(object).(metav1.Object).GetName() == name {
			return typed
		}
	}
	t.Fatalf("no %T named %q in %s", *new(T), name, deployDirectory)
	return *new(T)
}

func readExample(t *testing.T, name string, value any) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(exampleDirectory, name))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, value); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
}

func TestDeployManifestsAreValidAndConnected(t *testing.T) {
	objects := deployObjects(t)
	podLabels := map[string]labels.Set{}
	for _, object := range objects {
		var selector *metav1.LabelSelector
		var template corev1.PodTemplateSpec
		switch workload := object.(type) {
		case *appsv1.Deployment:
			selector, template = workload.Spec.Selector, workload.Spec.Template
		case *appsv1.DaemonSet:
			selector, template = workload.Spec.Selector, workload.Spec.Template
		default:
			continue
		}
		name := object.(metav1.Object).GetName()
		podLabels[name] = template.Labels
		if matcher, err := metav1.LabelSelectorAsSelector(selector); err != nil || !matcher.Matches(podLabels[name]) {
			t.Errorf("%s does not select its own Pods", name)
		}
	}
	for _, object := range objects {
		accessor, err := meta.Accessor(object)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := object.(*corev1.Namespace); ok {
			if accessor.GetName() != "energyops" {
				t.Errorf("unexpected Namespace %q", accessor.GetName())
			}
		} else if accessor.GetNamespace() != "energyops" {
			t.Errorf("%T %s is outside the energyops namespace", object, accessor.GetName())
		}
		if service, ok := object.(*corev1.Service); ok {
			matcher := labels.SelectorFromSet(service.Spec.Selector)
			matches := 0
			for _, set := range podLabels {
				if matcher.Matches(set) {
					matches++
				}
			}
			if matches != 1 {
				t.Errorf("Service %s selects the Pods of %d workloads, want 1", service.Name, matches)
			}
		}
	}
}

// The example project must be able to reach a binding with the example Deployment.
func TestExampleProjectMatchesTheModelManifest(t *testing.T) {
	settings := deploySettings(t)
	objects := deployObjects(t)
	var project struct {
		Environment struct {
			Target             FixedLoadTarget
			Service            string
			Container          string
			DrainDirectory     string
			ExitTimeoutSeconds int
			Meter              FixedLoadMeterConfig
		}
	}
	var benchmark struct {
		Model    struct{ Name, Revision, RuntimeImage string }
		Workload struct{ ContextLength int }
		Layouts  []struct{ DeploymentIdentity string }
		Protocol struct{ RequestTimeoutSeconds, MaxReadSkewSeconds int }
	}
	var meter struct {
		MeterID, ScopeID, Namespace, Selector, Container string
		InferencePort                                    int32
		MaxReadSkewSeconds                               int
	}
	readExample(t, "project.json", &project)
	readExample(t, "benchmark.json", &benchmark)
	readExample(t, "meter.json", &meter)

	env := project.Environment
	deployment := deployObject[*appsv1.Deployment](t, objects, env.Target.Name)
	service := deployObject[*corev1.Service](t, objects, env.Service)
	if env.Target.Namespace != deployment.Namespace || env.Target.UID != settings["TARGET_UID"] ||
		!labels.Equals(service.Spec.Selector, deployment.Spec.Selector.MatchLabels) {
		t.Errorf("project target or Service differs from the manifest: %+v", env.Target)
	}
	for _, layout := range benchmark.Layouts {
		if layout.DeploymentIdentity != env.Target.UID {
			t.Errorf("benchmark layout names Deployment %q, project %q", layout.DeploymentIdentity, env.Target.UID)
		}
	}

	config := FixedLoadLiveConfig{Container: env.Container, RuntimeImage: benchmark.Model.RuntimeImage,
		ExitTimeout: Duration(time.Duration(env.ExitTimeoutSeconds) * time.Second),
		Protocol: CalibrationProtocol{
			RequestTimeout: Duration(time.Duration(benchmark.Protocol.RequestTimeoutSeconds) * time.Second)}}
	if !benchmarkModelRevision(deployment, config, benchmark.Model.Revision) {
		t.Error("the model path does not end with the benchmark's revision, or the image differs")
	}
	if err := fixedLoadExitBudget(deployment.Spec.Template, config); err != nil {
		t.Error(err)
	}

	index := slices.IndexFunc(deployment.Spec.Template.Spec.Containers,
		func(c corev1.Container) bool { return c.Name == env.Container })
	if index < 0 {
		t.Fatalf("no container %q", env.Container)
	}
	container := deployment.Spec.Template.Spec.Containers[index]
	argument := func(name string) string {
		i := slices.Index(container.Args, name)
		if i < 0 || i+1 == len(container.Args) {
			t.Fatalf("vLLM argument %s is missing", name)
		}
		return container.Args[i+1]
	}
	if argument("--served-model-name") != benchmark.Model.Name {
		t.Errorf("served model %q, benchmark model %q", argument("--served-model-name"), benchmark.Model.Name)
	}
	if limit, err := strconv.Atoi(argument("--max-model-len")); err != nil || benchmark.Workload.ContextLength > limit {
		t.Errorf("benchmark contextLength %d exceeds --max-model-len %d", benchmark.Workload.ContextLength, limit)
	}
	for _, variable := range container.Env {
		if variable.Name == "ENERGYOPS_EXIT_DIRECTORY" && variable.Value != env.DrainDirectory {
			t.Errorf("exit directory %q, project drainDirectory %q", variable.Value, env.DrainDirectory)
		}
	}

	selector, err := labels.Parse(meter.Selector)
	if err != nil || !selector.Matches(labels.Set(deployment.Spec.Template.Labels)) ||
		meter.Namespace != deployment.Namespace || meter.Container != container.Name ||
		meter.InferencePort != container.Ports[0].ContainerPort {
		t.Errorf("meter.json does not select the model Pods: %+v", meter)
	}
	if meter.MeterID != env.Meter.MeterID || meter.ScopeID != env.Meter.ScopeID ||
		meter.MaxReadSkewSeconds > benchmark.Protocol.MaxReadSkewSeconds {
		t.Errorf("meter.json identity or read skew differs from the project: %+v", meter)
	}
}

func TestExampleKEDAPoliciesUseTheMetricsManifest(t *testing.T) {
	var project struct {
		Environment struct{ NativeKeda *FixedLoadNativeKedaConfig }
	}
	readExample(t, "project.json", &project)
	queue := project.Environment.NativeKeda
	objects := deployObjects(t)
	metrics := deployObject[*corev1.ConfigMap](t, objects, "energyops-fixed-load-keda-metrics")
	jobs := metrics.Data["prometheus.yml"]
	for _, name := range []string{"gpu-scrape.json", "identity-scrape.json"} {
		raw, err := os.ReadFile(filepath.Join(deployDirectory, "observability", name))
		if err != nil {
			t.Fatal(err)
		}
		jobs += string(raw)
	}
	for _, example := range []struct{ group, file string }{
		{"K", "fixed-load-queue-policy-down30.json"}, {"G", "native-gpu-policy.json"},
		{"V", "fixed-load-kv-policy.json"}, {"W", "fixed-load-power-policy.json"},
	} {
		t.Run(example.group, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(exampleDirectory, example.file))
			if err != nil {
				t.Fatal(err)
			}
			policy := new(FixedLoadNativeKedaConfig)
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(policy); err != nil {
				t.Fatal(err)
			}
			config := FixedLoadLiveConfig{Group: example.group, ComparisonID: "example", NativeKeda: queue,
				Request: FixedLoadRequest{AllowedReplicas: []int{1, 2}}}
			switch example.group {
			case "K":
				config.NativeKeda = policy
			case "G":
				config.NativeGPU = policy
			case "V":
				config.NativeKV = policy
			case "W":
				config.NativePower = policy
			}
			if err := config.validateGroup(); err != nil {
				t.Error(err)
			}
			host, _, _ := strings.Cut(strings.TrimPrefix(policy.ServerAddress, "http://"), ".")
			deployObject[*corev1.Service](t, objects, host)
			for _, job := range []string{policy.MetricJob, policy.IdentityJob} {
				if !strings.Contains(jobs, job) {
					t.Errorf("no scrape job %q", job)
				}
			}
		})
	}
}
