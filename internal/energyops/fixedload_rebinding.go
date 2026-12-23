package energyops

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const fixedLoadRebindingPolicy = "exit-budget-only-same-hardware-v1"

type FixedLoadBindingPod struct {
	Name      string `json:"name,omitempty"`
	UID       string `json:"uid"`
	URL       string `json:"url"`
	GPUUUID   string `json:"gpuUUID"`
	Container string `json:"container"`
	BootID    string `json:"bootID"`
}

type FixedLoadBindingInspection struct {
	At                        time.Time             `json:"at"`
	DeploymentResourceVersion string                `json:"deploymentResourceVersion"`
	NodeIdentity              string                `json:"nodeIdentity"`
	RuntimeVersion            string                `json:"runtimeVersion"`
	LifecycleSHA256           string                `json:"lifecycleSHA256"`
	Hardware                  map[string][]string   `json:"hardware"`
	Resources                 map[string]string     `json:"resources"`
	Pods                      []FixedLoadBindingPod `json:"pods"`
}

type FixedLoadRebindingEvidence struct {
	Policy                    string                     `json:"policy"`
	Baseline                  CalibrationEvidenceRef     `json:"baseline,omitempty"`
	Template                  corev1.PodTemplateSpec     `json:"template"`
	Inspection                FixedLoadBindingInspection `json:"inspection"`
	ExitTimeout               Duration                   `json:"exitTimeout"`
	Container                 string                     `json:"container,omitempty"`
	GPUCandidateCount         int                        `json:"gpuCandidateCount,omitempty"`
	GPUCandidateAuthorization string                     `json:"gpuCandidateAuthorization,omitempty"`
	GPUCandidateConfirmation  *CalibrationEvidenceRef    `json:"gpuCandidateConfirmation,omitempty"`
}

// Only the exit deadline and Kubernetes termination budget may change.
func fixedLoadEquivalentTemplate(template corev1.PodTemplateSpec, container string) corev1.PodTemplateSpec {
	out := template.DeepCopy()
	out.Spec.TerminationGracePeriodSeconds = nil
	for i := range out.Spec.Containers {
		if out.Spec.Containers[i].Name == container {
			for j := range out.Spec.Containers[i].Env {
				if out.Spec.Containers[i].Env[j].Name == "ENERGYOPS_EXIT_TIMEOUT_SECONDS" &&
					out.Spec.Containers[i].Env[j].ValueFrom == nil {
					out.Spec.Containers[i].Env[j].Value = ""
				}
			}
		}
	}
	return *out
}

func fixedLoadExitBudget(template corev1.PodTemplateSpec, c FixedLoadLiveConfig) error {
	var values []string
	for _, container := range template.Spec.Containers {
		if container.Name == c.Container {
			for _, env := range container.Env {
				if env.Name == "ENERGYOPS_EXIT_TIMEOUT_SECONDS" && env.ValueFrom == nil {
					values = append(values, env.Value)
				}

			}
		}
	}
	if len(values) != 1 {
		return fmt.Errorf("rebinding requires one literal lifecycle exit deadline")
	}
	timeout, err := strconv.ParseFloat(values[0], 64)
	if err != nil || !finite(timeout) || timeout <= 0 ||
		Duration(time.Duration(timeout*float64(time.Second))) != c.ExitTimeout ||
		template.Spec.TerminationGracePeriodSeconds == nil ||
		float64(*template.Spec.TerminationGracePeriodSeconds) < timeout+time.Duration(c.Protocol.RequestTimeout).Seconds() {
		return fmt.Errorf("rebinding exit deadline/grace differs from the proposed grant")
	}
	return nil
}

func fixedLoadPodTemplateMatches(pod corev1.PodSpec, template corev1.PodSpec) bool {
	actual := pod.DeepCopy()
	injected := map[string]bool{}
	var volumes []corev1.Volume
	for _, volume := range actual.Volumes {
		declared := false
		for _, expected := range template.Volumes {
			declared = declared || expected.Name == volume.Name
		}
		token := false
		if volume.Projected != nil {
			for _, source := range volume.Projected.Sources {
				token = token || source.ServiceAccountToken != nil
			}
		}
		if !declared && strings.HasPrefix(volume.Name, "kube-api-access-") && token {
			injected[volume.Name] = true
		} else {
			volumes = append(volumes, volume)
		}
	}
	for _, containers := range [][]corev1.Container{actual.Containers, actual.InitContainers} {
		for i := range containers {
			var mounts []corev1.VolumeMount
			for _, mount := range containers[i].VolumeMounts {
				if !injected[mount.Name] || mount.MountPath != "/var/run/secrets/kubernetes.io/serviceaccount" ||
					!mount.ReadOnly || mount.SubPath != "" || mount.SubPathExpr != "" {
					mounts = append(mounts, mount)
				}
			}
			containers[i].VolumeMounts = mounts
		}
	}
	return reflect.DeepEqual(actual.Containers, template.Containers) &&
		reflect.DeepEqual(actual.InitContainers, template.InitContainers) &&
		reflect.DeepEqual(volumes, template.Volumes)
}

func validateFixedLoadInspection(p FixedLoadProfile, c FixedLoadLiveConfig, e FixedLoadRebindingEvidence) error {
	var identity fixedLoadBenchmarkIdentity
	if json.Unmarshal(p.Benchmark.Identity, &identity) != nil {
		return fmt.Errorf("invalid benchmark identity")
	}
	i := e.Inspection
	policy, err := fixedLoadConfiguredRebindingPolicy(c)
	if err != nil {
		return err
	}
	class := policy == fixedLoadGPUClassPolicy
	if class && (p.Version != fixedLoadConservativeBenchmarkVersion || p.Scope != "layout-gpus") {
		return fmt.Errorf("hardware-class transfer requires a v3 per-layout GPU profile")
	}
	if e.Policy != policy || i.At.IsZero() || i.NodeIdentity == "" ||
		i.DeploymentResourceVersion == "" || i.RuntimeVersion != identity.Engine.Version ||
		i.LifecycleSHA256 != c.LifecycleScript.SHA256 || !validSHA256(i.LifecycleSHA256) ||
		len(i.Pods) == 0 || (!class && len(i.Hardware) != len(p.GPUUUIDs)) ||
		(class && (e.Container != c.Container || c.GPUCandidateCount < c.Request.InitialReplicas ||
			e.GPUCandidateCount != c.GPUCandidateCount || e.GPUCandidateAuthorization != c.GPUCandidateAuthorization ||
			len(i.Pods) > c.GPUCandidateCount ||
			(c.GPUCandidateAuthorization == "" && len(i.Hardware) != c.GPUCandidateCount) ||
			(c.GPUCandidateAuthorization == fixedLoadGPUCountAuthorization && len(i.Hardware) < c.GPUCandidateCount))) {
		return fmt.Errorf("missing independent hardware/runtime/lifecycle inspection")
	}
	for _, gpu := range p.GPUUUIDs {
		if !class && len(i.Hardware[gpu]) == 0 {
			return fmt.Errorf("inspection is missing a measured physical GPU")
		}
	}
	for _, digest := range i.Resources {
		if !validSHA256(digest) {
			return fmt.Errorf("invalid mounted resource digest")
		}
	}
	uids, gpus := map[string]bool{}, map[string]bool{}
	for _, pod := range i.Pods {
		if pod.UID == "" || pod.URL == "" || pod.Container == "" || pod.BootID == "" ||
			uids[pod.UID] || gpus[pod.GPUUUID] ||
			(!class && !slices.Contains(p.GPUUUIDs, pod.GPUUUID)) ||
			(class && len(i.Hardware[pod.GPUUUID]) == 0) {
			return fmt.Errorf("inspection Pod/GPU assignment is missing, duplicate or outside the measured pool")
		}
		uids[pod.UID], gpus[pod.GPUUUID] = true, true
	}
	return fixedLoadExitBudget(e.Template, FixedLoadLiveConfig{
		Container: c.Container, ExitTimeout: e.ExitTimeout, Protocol: c.Protocol})
}

func validateFixedLoadRebindingEvidence(p FixedLoadProfile, c FixedLoadLiveConfig, b FixedLoadDeploymentBinding) error {
	e := b.Rebinding
	if e == nil || e.Baseline != c.RebindingBaseline || e.ExitTimeout != c.ExitTimeout {
		return fmt.Errorf("rebinding evidence differs from the explicit baseline or exit grant")
	}
	if err := validateFixedLoadInspection(p, c, *e); err != nil {
		return err
	}
	digest, err := cycleDigest(e.Template)
	if err != nil || digest != b.TemplateDigest || e.Inspection.At.After(b.VerifiedAt) ||
		b.VerifiedAt.Sub(e.Inspection.At) > 30*time.Second {
		return fmt.Errorf("rebinding inspection is stale or not bound to the exact template")
	}
	var podUIDs []string
	for _, pod := range e.Inspection.Pods {
		podUIDs = append(podUIDs, pod.UID)
	}
	slices.Sort(podUIDs)
	if !slices.Equal(podUIDs, b.CalibrationPodUIDs) {
		return fmt.Errorf("binding current Pod identities differ from inspection")
	}
	if e.Baseline.ID == "" {
		if e.Policy != fixedLoadRebindingPolicy {
			return fmt.Errorf("hardware-class reuse requires the original strict calibration baseline")
		}
		for _, layout := range p.Benchmark.Layouts {
			var gpus []string
			for _, endpoint := range layout.Endpoints {
				found := false
				for _, pod := range e.Inspection.Pods {
					if pod.UID == endpoint.Identity && pod.URL == endpoint.URL {
						gpus = append(gpus, pod.GPUUUID)
						found = true
					}
				}
				if !found {
					return fmt.Errorf("baseline must independently verify every original calibration endpoint")
				}
			}
			if p.Scope == "layout-gpus" && !sameFixedLoadPool(gpus, layout.GPUUUIDs) {
				return fmt.Errorf("baseline layout does not use its measured physical GPUs")
			}
		}
		return nil
	}
	var baseline FixedLoadDeploymentBinding
	if _, err := readFixedLoadEvidence(e.Baseline, &baseline); err != nil {
		return err
	}
	if baseline.Version != "energyops-deployment-binding-v2" || baseline.Rebinding == nil ||
		baseline.Rebinding.Baseline.ID != "" || baseline.ProfileDigest != p.Digest ||
		baseline.WorkloadDigest != p.WorkloadDigest || baseline.Target != b.Target || baseline.Context != b.Context ||
		baseline.ServiceUID != b.ServiceUID || baseline.ServiceDigest != b.ServiceDigest ||
		baseline.VerifiedAt.IsZero() || !baseline.VerifiedAt.Before(baseline.ValidUntil) ||
		!baseline.VerifiedAt.Before(b.VerifiedAt) {
		return fmt.Errorf("rebinding requires the original strict baseline, same Deployment and Service")
	}
	baselineConfig := c
	baselineConfig.RebindingBaseline = CalibrationEvidenceRef{}
	baselineConfig.RebindingPolicy = ""
	baselineConfig.GPUCandidateCount = 0
	baselineConfig.GPUCandidateAuthorization = ""
	baselineConfig.GPUCandidateConfirmation = nil
	baselineConfig.ExitTimeout = baseline.Rebinding.ExitTimeout
	if err := validateFixedLoadRebindingEvidence(p, baselineConfig, baseline); err != nil {
		return fmt.Errorf("invalid strict baseline: %w", err)
	}
	old := baseline.Rebinding
	if e.ExitTimeout < old.ExitTimeout ||
		*e.Template.Spec.TerminationGracePeriodSeconds < *old.Template.Spec.TerminationGracePeriodSeconds ||
		!fixedLoadPriorityRebindingTemplate(fixedLoadEquivalentTemplate(old.Template, c.Container),
			fixedLoadEquivalentTemplate(e.Template, c.Container), c) ||
		old.Inspection.NodeIdentity != e.Inspection.NodeIdentity ||
		(e.Policy == fixedLoadRebindingPolicy && !reflect.DeepEqual(old.Inspection.Hardware, e.Inspection.Hardware)) ||
		!reflect.DeepEqual(old.Inspection.Resources, e.Inspection.Resources) {
		return fmt.Errorf("deployment is not equivalent: only increased exit budget, new Pod lifecycles and group R native priority arguments are allowed")
	}
	if e.Policy == fixedLoadGPUClassPolicy {
		return verifyFixedLoadGPUClassInventory(old.Inspection.Hardware, e.Inspection.Hardware, e.Template, c.Container)
	}
	return nil
}

func verifyFixedLoadRebinding(ctx context.Context, p FixedLoadProfile, c FixedLoadLiveConfig,
	d *appsv1.Deployment, service *corev1.Service, client kubernetes.Interface,
	i *FixedLoadBindingInspection, capture bool) (*FixedLoadRebindingEvidence, []string, error) {
	if p.Version != fixedLoadConservativeBenchmarkVersion || i == nil || capture == (c.RebindingBaseline.ID != "") {
		return nil, nil, fmt.Errorf("v3 rebinding requires explicit original-baseline capture or a pinned baseline and fresh inspection")
	}
	policy, err := fixedLoadConfiguredRebindingPolicy(c)
	if err != nil || capture && policy != fixedLoadRebindingPolicy {
		return nil, nil, fmt.Errorf("invalid reuse policy or non-strict original baseline capture")
	}
	if i.At.After(time.Now()) || time.Since(i.At) > 30*time.Second ||
		i.DeploymentResourceVersion != d.ResourceVersion || d.Spec.Replicas == nil {
		return nil, nil, fmt.Errorf("deployment changed or inspection is stale")
	}
	identity, err := benchmarkLiveIdentity(p, c)
	if err != nil {
		return nil, nil, err
	}
	sets, err := client.AppsV1().ReplicaSets(d.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: metav1.FormatLabelSelector(d.Spec.Selector)})
	if err != nil {
		return nil, nil, err
	}
	owners := map[string]bool{}
	for _, set := range sets.Items {
		if owner := metav1.GetControllerOf(&set); owner != nil && owner.Kind == "Deployment" && owner.UID == d.UID {
			owners[string(set.UID)] = true
		}
	}
	pods, err := client.CoreV1().Pods(d.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: metav1.FormatLabelSelector(d.Spec.Selector)})
	if err != nil {
		return nil, nil, err
	}
	if len(pods.Items) != len(i.Pods) || len(pods.Items) != int(*d.Spec.Replicas) {
		return nil, nil, fmt.Errorf("rollout/replica membership has not converged")
	}
	var uids []string
	for _, pod := range pods.Items {
		owner := metav1.GetControllerOf(&pod)
		ready := false
		for _, condition := range pod.Status.Conditions {
			ready = ready || condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue
		}
		if owner == nil || !owners[string(owner.UID)] || pod.Spec.NodeName != c.Node ||
			pod.DeletionTimestamp != nil || !ready ||
			!benchmarkModelRevision(&appsv1.Deployment{Spec: appsv1.DeploymentSpec{
				Template: corev1.PodTemplateSpec{Spec: pod.Spec}}}, c, identity.Model.Revision) ||
			!fixedLoadPodTemplateMatches(pod.Spec, d.Spec.Template.Spec) {
			return nil, nil, fmt.Errorf("current Pod ownership/readiness/template differs")
		}
		found := false
		for _, row := range i.Pods {
			if row.UID == string(pod.UID) && (row.Name == "" || row.Name == pod.Name) &&
				row.URL == "http://"+net.JoinHostPort(pod.Status.PodIP, "8000") {
				for _, status := range pod.Status.ContainerStatuses {
					found = found || status.Name == c.Container && status.RestartCount == 0 &&
						status.Ready && (status.ContainerID == "docker://"+row.Container || status.ContainerID == "containerd://"+row.Container)
				}
			}
		}
		if !found {
			return nil, nil, fmt.Errorf("independent assignment differs from live Pod process")
		}
		uids = append(uids, string(pod.UID))
	}
	slices.Sort(uids)
	e := &FixedLoadRebindingEvidence{Policy: policy, Baseline: c.RebindingBaseline,
		Template: d.Spec.Template, Inspection: *i, ExitTimeout: c.ExitTimeout}
	if policy == fixedLoadGPUClassPolicy {
		e.Container = c.Container
		e.GPUCandidateCount = c.GPUCandidateCount
		e.GPUCandidateAuthorization = c.GPUCandidateAuthorization
		e.GPUCandidateConfirmation = c.GPUCandidateConfirmation
	}
	templateDigest, _ := cycleDigest(d.Spec.Template)
	serviceDigest, _ := cycleDigest(service.Spec)
	b := FixedLoadDeploymentBinding{Version: "energyops-deployment-binding-v2", ProfileDigest: p.Digest,
		WorkloadDigest: p.WorkloadDigest, Target: c.Request.Target, Context: c.Context,
		TemplateDigest: templateDigest, ServiceUID: string(service.UID), ServiceDigest: serviceDigest,
		CalibrationPodUIDs: uids, VerifiedAt: time.Now().UTC(), ValidUntil: c.ValidUntil, Rebinding: e}
	if err := validateFixedLoadRebindingEvidence(p, c, b); err != nil {
		return nil, nil, err
	}
	return e, uids, nil
}
