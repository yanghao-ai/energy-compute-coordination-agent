package meter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// AllocationObservation is collected on the Meter side, not uploaded by clients.
type AllocationObservation struct {
	Owners map[string]contract.ResidentOwner `json:"owners"`
	Digest string                            `json:"digest"`
}

func (o AllocationObservation) validate(scope []string) error {
	digest, err := hex.DecodeString(strings.TrimPrefix(o.Digest, "sha256:"))
	if err != nil || len(digest) != sha256.Size || o.Owners == nil {
		return fmt.Errorf("missing allocation source identity or digest")
	}
	for gpu, owner := range o.Owners {
		if !slices.Contains(scope, gpu) || owner.Namespace == "" || owner.Pod == "" ||
			owner.PodUID == "" || owner.Container == "" {
			return fmt.Errorf("unscoped or unidentified allocation source")
		}
	}
	return nil
}

// ResidencyDiscovery also sees allocated startup/terminating Pods without metrics.
type ResidencyDiscovery interface {
	ResidentAllocations(context.Context, []string, map[string]contract.ResidentOwner) (AllocationObservation, error)
}

func residencyDigest(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// ResidentAllocations joins checkpoint allocations with current or archived
// target identities. Foreign/shared allocations in the authorized pool fail.
func (d KubernetesDiscovery) ResidentAllocations(ctx context.Context, scope []string,
	known map[string]contract.ResidentOwner) (AllocationObservation, error) {
	var out AllocationObservation
	if d.Client == nil || d.Node == "" || d.Namespace == "" || d.Selector == "" ||
		d.Container == "" || d.Checkpoint == "" || len(scope) == 0 {
		return out, fmt.Errorf("bounded residency discovery is required")
	}
	selector, err := labels.Parse(d.Selector)
	if err != nil {
		return out, err
	}
	allocations, err := readAllocations(d.Checkpoint)
	if err != nil {
		return out, err
	}
	pods, err := d.Client.CoreV1().Pods(d.Namespace).List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + d.Node, LabelSelector: d.Selector,
	})
	if err != nil {
		return out, err
	}
	targets := map[string]contract.ResidentOwner{}
	for uid, owner := range known {
		if uid == "" || owner.PodUID != uid || owner.Namespace != d.Namespace ||
			owner.Container != d.Container || owner.Pod == "" {
			return out, fmt.Errorf("archived residency target is outside discovery scope")
		}
		targets[uid] = owner
	}
	for _, pod := range pods.Items {
		if pod.Spec.NodeName != d.Node || !selector.Matches(labels.Set(pod.Labels)) {
			continue
		}
		for _, container := range pod.Spec.Containers {
			request := container.Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]
			limit := container.Resources.Limits[corev1.ResourceName("nvidia.com/gpu")]
			if container.Name == d.Container && (request.Sign() > 0 || limit.Sign() > 0) {
				owner := contract.ResidentOwner{Namespace: pod.Namespace, Pod: pod.Name,
					PodUID: string(pod.UID), Container: container.Name}
				if prior, ok := targets[owner.PodUID]; ok && prior != owner {
					return out, fmt.Errorf("live residency target differs from archived identity")
				}
				targets[owner.PodUID] = owner
			}
		}
	}
	out.Owners = map[string]contract.ResidentOwner{}
	for uid, containers := range allocations {
		for container, devices := range containers {
			for _, gpu := range devices {
				if !slices.Contains(scope, gpu) {
					continue
				}
				owner, target := targets[uid]
				if !target || container != d.Container || owner.PodUID == "" {
					return out, fmt.Errorf("foreign checkpoint allocation occupies scoped GPU %s", gpu)
				}
				if _, exists := out.Owners[gpu]; exists {
					return out, fmt.Errorf("shared scoped GPU allocation")
				}
				out.Owners[gpu] = owner
			}
		}
	}
	out.Digest, err = residencyDigest(struct {
		Node            string
		ResourceVersion string
		Allocations     map[string]map[string][]string
		Owners          map[string]contract.ResidentOwner
	}{d.Node, pods.ResourceVersion, allocations, out.Owners})
	return out, err
}
