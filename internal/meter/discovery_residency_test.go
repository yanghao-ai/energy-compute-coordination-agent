package meter

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func TestResidencyDiscoverySeesPendingAndArchivedPodsButRejectsForeignGPU(t *testing.T) {
	for _, mode := range []string{"pending", "archived", "foreign", "shared", "empty"} {
		t.Run(mode, func(t *testing.T) {
			data := `{"PodDeviceEntries":[{"PodUID":"uid","ContainerName":"vllm","ResourceName":"nvidia.com/gpu","DeviceIDs":["GPU-a"]}]}`
			if mode == "shared" {
				data = `{"PodDeviceEntries":[{"PodUID":"uid","ContainerName":"vllm","ResourceName":"nvidia.com/gpu","DeviceIDs":["GPU-a"]},{"PodUID":"other","ContainerName":"vllm","ResourceName":"nvidia.com/gpu","DeviceIDs":["GPU-a"]}]}`
			}
			if mode == "empty" {
				data = `{"PodDeviceEntries":[]}`
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "ns", UID: "uid",
				Labels: map[string]string{"app": "inference"}},
				Spec: corev1.PodSpec{NodeName: "node", Containers: []corev1.Container{{Name: "vllm",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}}}}},
				Status: corev1.PodStatus{Phase: corev1.PodPending}}
			kube := fake.NewClientset()
			known := map[string]contract.ResidentOwner{}
			if mode == "pending" || mode == "shared" {
				if _, err := kube.CoreV1().Pods("ns").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "archived" || mode == "shared" {
				known["uid"] = contract.ResidentOwner{Namespace: "ns", Pod: "pod", PodUID: "uid", Container: "vllm"}
			}
			if mode == "shared" {
				known["other"] = contract.ResidentOwner{Namespace: "ns", Pod: "other", PodUID: "other", Container: "vllm"}
			}
			discovery := KubernetesDiscovery{Client: kube, Node: "node", Namespace: "ns", Selector: "app=inference",
				Container: "vllm", Checkpoint: checkpointFile(t, data, false)}
			out, err := discovery.ResidentAllocations(context.Background(), []string{"GPU-a"}, known)
			valid := mode == "pending" || mode == "archived" || mode == "empty"
			if (err == nil) != valid {
				t.Fatalf("mode=%s allocation=%+v err=%v", mode, out, err)
			}
			if valid && mode != "empty" && out.Owners["GPU-a"].PodUID != "uid" {
				t.Fatal("startup/terminating GPU attribution was lost")
			}
		})
	}
}
