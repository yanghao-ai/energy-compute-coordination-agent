package meter

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// LifecycleInventory does not mistake a departed/unstarted endpoint for zero tokens.
type LifecycleInventory interface {
	LifecycleEndpoints(context.Context) ([]Endpoint, error)
}

// LifecycleEndpoints omits unmeasurable runtimes only from the live census.
// The automatic collector separately retains all known lifetimes until release.
func (d KubernetesDiscovery) LifecycleEndpoints(ctx context.Context) ([]Endpoint, error) {
	if d.Client == nil || d.Namespace == "" || d.Node == "" || d.Selector == "" ||
		d.Container == "" || d.Checkpoint == "" || d.InferencePort < 1 || d.InferencePort > 65535 {
		return nil, fmt.Errorf("bounded lifecycle discovery required")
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
		FieldSelector: "spec.nodeName=" + d.Node, LabelSelector: d.Selector})
	if err != nil {
		return nil, err
	}
	var out []Endpoint
	for _, pod := range pods.Items {
		if pod.Spec.NodeName != d.Node || !selector.Matches(labels.Set(pod.Labels)) ||
			pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" {
			continue
		}
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name != d.Container || status.State.Running == nil || status.ContainerID == "" {
				continue
			}
			devices := allocations[string(pod.UID)][d.Container]
			if len(devices) == 0 {
				return nil, fmt.Errorf("running target lost GPU allocation evidence")
			}
			ready := false
			for _, condition := range pod.Status.Conditions {
				ready = ready || condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue
			}
			address := url.URL{Scheme: "http", Host: net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(d.InferencePort)), Path: "/metrics"}
			out = append(out, Endpoint{Target: contract.Target{Namespace: pod.Namespace, Pod: pod.Name,
				PodUID: string(pod.UID), Container: d.Container, ProcessID: status.ContainerID,
				GPUUUIDs: devices, Ready: ready}, URL: address.String(), Deleting: pod.DeletionTimestamp != nil})
		}
	}
	return out, nil
}
