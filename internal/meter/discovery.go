package meter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// KubernetesDiscovery extends upstream Meter's checkpoint/Pod join with container identity.
// Checkpoint parsing follows official internal/agent/multiloop.go at the pinned revision.
type KubernetesDiscovery struct {
	Client            kubernetes.Interface
	Node              string
	Namespace         string
	Selector          string
	Container         string
	Checkpoint        string
	InferencePort     int
	SkipTransitioning bool
}

type checkpointEntry struct {
	PodUID        string          `json:"PodUID"`
	ContainerName string          `json:"ContainerName"`
	ResourceName  string          `json:"ResourceName"`
	DeviceIDs     json.RawMessage `json:"DeviceIDs"`
}

func readAllocations(path string) (map[string]map[string][]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close() //nolint:errcheck
	raw, err := io.ReadAll(io.LimitReader(file, (16<<20)+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > 16<<20 {
		return nil, fmt.Errorf("device allocation checkpoint exceeds size limit")
	}
	var envelope struct {
		Data json.RawMessage `json:"Data"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, err
	}
	data := envelope.Data
	if len(data) > 0 && data[0] == '"' {
		var encoded string
		if err := json.Unmarshal(data, &encoded); err != nil {
			return nil, err
		}
		data = []byte(encoded)
	}
	var payload struct {
		PodDeviceEntries []checkpointEntry `json:"PodDeviceEntries"`
	}
	if err := json.Unmarshal(data, &payload); err != nil || payload.PodDeviceEntries == nil {
		return nil, fmt.Errorf("invalid kubelet device allocation checkpoint")
	}
	allocations := map[string]map[string][]string{}
	for _, entry := range payload.PodDeviceEntries {
		if entry.ResourceName != "nvidia.com/gpu" {
			continue
		}
		var ids []string
		if err := json.Unmarshal(entry.DeviceIDs, &ids); err != nil {
			var byNUMA map[string][]string
			if err := json.Unmarshal(entry.DeviceIDs, &byNUMA); err != nil {
				return nil, fmt.Errorf("invalid GPU DeviceIDs")
			}
			for _, values := range byNUMA {
				ids = append(ids, values...)
			}
		}
		if entry.PodUID == "" || entry.ContainerName == "" || len(ids) == 0 {
			return nil, fmt.Errorf("missing GPU allocation identity")
		}
		if allocations[entry.PodUID] == nil {
			allocations[entry.PodUID] = map[string][]string{}
		}
		if _, exists := allocations[entry.PodUID][entry.ContainerName]; exists {
			return nil, fmt.Errorf("duplicate GPU container allocation")
		}
		slices.Sort(ids)
		for i, id := range ids {
			if id == "" || i > 0 && id == ids[i-1] {
				return nil, fmt.Errorf("empty or duplicate GPU device identity")
			}
		}
		allocations[entry.PodUID][entry.ContainerName] = ids
	}
	return allocations, nil
}

// Endpoints discovers only the explicitly scoped node/namespace/selector/container.
func (d KubernetesDiscovery) Endpoints(ctx context.Context) ([]Endpoint, error) {
	if d.Client == nil || d.Node == "" || d.Namespace == "" || d.Selector == "" ||
		d.Container == "" || d.Checkpoint == "" || d.InferencePort < 1 || d.InferencePort > 65535 {
		return nil, fmt.Errorf("bounded Kubernetes discovery configuration is required")
	}
	selector, err := labels.Parse(d.Selector)
	if err != nil {
		return nil, err
	}
	allocations, err := readAllocations(d.Checkpoint)
	if err != nil {
		return nil, err
	}
	pods, err := d.Client.CoreV1().Pods(d.Namespace).List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + d.Node, LabelSelector: d.Selector,
	})
	if err != nil {
		return nil, err
	}
	var out []Endpoint
	for _, pod := range pods.Items {
		if pod.Spec.NodeName != d.Node || !selector.Matches(labels.Set(pod.Labels)) {
			continue
		}
		gpuContainer := false
		for _, container := range pod.Spec.Containers {
			if container.Name == d.Container {
				request := container.Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]
				limit := container.Resources.Limits[corev1.ResourceName("nvidia.com/gpu")]
				gpuContainer = request.Sign() > 0 || limit.Sign() > 0
			}
		}
		if !gpuContainer {
			continue
		}
		if d.SkipTransitioning && pod.DeletionTimestamp != nil {
			continue
		}
		devices := allocations[string(pod.UID)][d.Container]
		if len(devices) == 0 || pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" {
			if d.SkipTransitioning {
				continue
			}
			return nil, fmt.Errorf("GPU target %s has no measurable runtime/allocation", pod.Name)
		}
		processID := ""
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == d.Container && status.State.Running != nil {
				processID = status.ContainerID
			}
		}
		if processID == "" {
			if d.SkipTransitioning {
				continue
			}
			return nil, fmt.Errorf("GPU target %s has no running container identity", pod.Name)
		}
		ready := false
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady {
				ready = condition.Status == corev1.ConditionTrue
			}
		}
		if d.SkipTransitioning && !ready {
			continue
		}
		endpoint := url.URL{Scheme: "http", Host: net.JoinHostPort(
			pod.Status.PodIP, strconv.Itoa(d.InferencePort)), Path: "/metrics"}
		attr := podAttribution(pod)
		out = append(out, Endpoint{URL: endpoint.String(), Target: contract.Target{
			Namespace: pod.Namespace, Pod: pod.Name, PodUID: string(pod.UID), Container: d.Container,
			ProcessID: processID, GPUUUIDs: devices, Ready: ready, Attribution: attr,
		}})
	}
	return out, nil
}

func podAttribution(pod corev1.Pod) *contract.Attribution {
	attr := &contract.Attribution{
		ModelName:  pod.Labels["aitra-ai.github.io/model-name"],
		Workload:   pod.Annotations["aitra-ai.github.io/workload"],
		Precision:  pod.Annotations["aitra-ai.github.io/precision"],
		Team:       pod.Annotations["aitra-ai.github.io/team"],
		CostCentre: pod.Annotations["aitra-ai.github.io/cost-centre"],
	}
	if attr.ModelName == "" && attr.Workload == "" && attr.Precision == "" &&
		attr.Team == "" && attr.CostCentre == "" {
		return nil
	}
	return attr
}
