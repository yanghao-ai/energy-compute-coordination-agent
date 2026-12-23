package meter

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func checkpointFile(t *testing.T, data string, encoded bool) string {
	t.Helper()
	value := any(json.RawMessage(data))
	if encoded {
		value = data
	}
	raw, err := json.Marshal(map[string]any{"Data": value})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "checkpoint.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDiscoveryCheckpointFormatsAndContainerIdentity(t *testing.T) {
	for _, tt := range []struct {
		name    string
		devices string
		encoded bool
	}{
		{"flat", `["GPU-a"]`, false},
		{"NUMA", `{"0":["GPU-a"]}`, false},
		{"encoded data", `["GPU-a"]`, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := `{"PodDeviceEntries":[{"PodUID":"uid","ContainerName":"vllm","ResourceName":"nvidia.com/gpu","DeviceIDs":` + tt.devices + `}]}`
			path := checkpointFile(t, data, tt.encoded)
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "ns",
				UID: "uid", Labels: map[string]string{"app": "inference"}},
				Spec: corev1.PodSpec{NodeName: "node", Containers: []corev1.Container{{
					Name: "vllm", Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
					}},
				}}},
				Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "2001:db8::1",
					ContainerStatuses: []corev1.ContainerStatus{{Name: "vllm", ContainerID: "containerd://id",
						State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}}
			discovery := KubernetesDiscovery{Client: fake.NewClientset(pod), Node: "node", Namespace: "ns",
				Selector: "app=inference", Container: "vllm", Checkpoint: path, InferencePort: 8000}
			endpoints, err := discovery.Endpoints(context.Background())
			if err != nil || len(endpoints) != 1 || endpoints[0].Target.ProcessID != "containerd://id" ||
				endpoints[0].Target.GPUUUIDs[0] != "GPU-a" ||
				endpoints[0].URL != "http://[2001:db8::1]:8000/metrics" {
				t.Fatalf("bad identity or endpoint: %+v %v", endpoints, err)
			}
			discovery.Container = "wrong-container"
			endpoints, err = discovery.Endpoints(context.Background())
			if err != nil || len(endpoints) != 0 {
				t.Fatalf("wrong container must not inherit GPU allocation: %+v %v", endpoints, err)
			}
		})
	}
}

func TestCheckpointRefusesMalformedAllocation(t *testing.T) {
	for _, devices := range []string{`["GPU-a","GPU-a"]`, `null`, `17`, `[""]`} {
		data := `{"PodDeviceEntries":[{"PodUID":"uid","ContainerName":"vllm","ResourceName":"nvidia.com/gpu","DeviceIDs":` + devices + `}]}`
		if _, err := readAllocations(checkpointFile(t, data, false)); err == nil {
			t.Fatalf("invalid allocation accepted: %s", devices)
		}
	}
	data := `{"PodDeviceEntries":[{"PodUID":"uid","ContainerName":"vllm","ResourceName":"nvidia.com/gpu","DeviceIDs":["GPU-a"]}]}`
	data = strings.ReplaceAll(data, `"vllm"`, `""`)
	if _, err := readAllocations(checkpointFile(t, data, false)); err == nil {
		t.Fatal("missing container identity accepted")
	}
}

func TestDiscoverySkipTransitioning(t *testing.T) {
	data := `{"PodDeviceEntries":[{"PodUID":"uid-ready","ContainerName":"vllm","ResourceName":"nvidia.com/gpu","DeviceIDs":["GPU-a"]},{"PodUID":"uid-term","ContainerName":"vllm","ResourceName":"nvidia.com/gpu","DeviceIDs":["GPU-b"]}]}`
	path := checkpointFile(t, data, false)
	now := metav1.Now()
	gpuSpec := corev1.PodSpec{NodeName: "node", Containers: []corev1.Container{{
		Name: "vllm", Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
		}},
	}}}
	readyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-ready", Namespace: "ns", UID: "uid-ready", Labels: map[string]string{"app": "inference"}},
		Spec:       gpuSpec,
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: "10.0.0.1",
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "vllm", ContainerID: "containerd://ready", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		},
	}
	termPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-term", Namespace: "ns", UID: "uid-term", DeletionTimestamp: &now, Labels: map[string]string{"app": "inference"}},
		Spec:       gpuSpec,
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.2"},
	}
	startingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-start", Namespace: "ns", UID: "uid-start", Labels: map[string]string{"app": "inference"}},
		Spec:       gpuSpec,
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	discovery := KubernetesDiscovery{
		Client: fake.NewClientset(readyPod, termPod, startingPod),
		Node:   "node", Namespace: "ns", Selector: "app=inference", Container: "vllm",
		Checkpoint: path, InferencePort: 8000, SkipTransitioning: true,
	}
	endpoints, err := discovery.Endpoints(context.Background())
	if err != nil || len(endpoints) != 1 || endpoints[0].Target.PodUID != "uid-ready" {
		t.Fatalf("expected only ready pod, got %+v err=%v", endpoints, err)
	}
}
