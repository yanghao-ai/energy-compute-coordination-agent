package energyops

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

type FixedLoadDeploymentBinding struct {
	Version            string                      `json:"version"`
	ProfileDigest      string                      `json:"profileDigest"`
	WorkloadDigest     string                      `json:"workloadDigest"`
	Target             FixedLoadTarget             `json:"target"`
	Context            string                      `json:"context"`
	TemplateDigest     string                      `json:"templateDigest"`
	ServiceUID         string                      `json:"serviceUID"`
	ServiceDigest      string                      `json:"serviceDigest"`
	CalibrationPodUIDs []string                    `json:"calibrationPodUIDs"`
	VerifiedAt         time.Time                   `json:"verifiedAt"`
	ValidUntil         time.Time                   `json:"validUntil"`
	Rebinding          *FixedLoadRebindingEvidence `json:"rebinding,omitempty"`
}

type fixedLoadBenchmarkIdentity struct {
	Engine struct {
		Type, Version string
	}
	Model struct {
		Name, Revision, Runtime, RuntimeImage string
	}
	Request struct {
		API, Task                      string
		MinInputTokens, MaxInputTokens int
		MinOutputTokens, MaxTokens     int
		ContextLength                  int
		Temperature                    float64
		IgnoreEos, AllowReuse          bool
	}
	Protocol struct {
		DrainSeconds                         int
		RequestTimeoutSeconds, SampleSeconds float64
		MaxReadSkewSeconds, MaxSendLagMs     float64
		MaxInflight                          int
		MaxTemperatureC                      float64
	}
	SLO struct {
		TTFTP99MaxMS      float64 `json:"ttftP99MaxMs"`
		TPOTP99MaxMS      float64 `json:"tpotP99MaxMs"`
		MinCompletionRate float64
		MinGoodputRate    float64
		WindowSeconds     int
		StepSeconds       int
		MinRequests       int
	}
	Manifest json.RawMessage
}

func benchmarkLiveIdentity(p FixedLoadProfile, c FixedLoadLiveConfig) (fixedLoadBenchmarkIdentity, error) {
	var identity fixedLoadBenchmarkIdentity
	if p.Benchmark == nil || json.Unmarshal(p.Benchmark.Identity, &identity) != nil ||
		identity.Model.Runtime != "vllm" || identity.Engine.Type != "vllm" || identity.Engine.Version == "" ||
		identity.Model.Name != c.ServedModel ||
		identity.Model.RuntimeImage != c.RuntimeImage || c.RuntimeImage == "" ||
		identity.Model.Revision == "" ||
		(identity.Request.API != "completions" && identity.Request.API != "chat") ||
		identity.Request.AllowReuse != c.AllowQuestionReuse ||
		((c.Dynamic == nil || c.Dynamic.ReferenceWindowSeconds <= 0) && p.Benchmark.MeasurementSeconds != c.Request.TaskSeconds) ||
		(c.Dynamic != nil && c.Dynamic.ReferenceWindowSeconds > 0 && p.Benchmark.MeasurementSeconds != c.Dynamic.ReferenceWindowSeconds) {
		return identity, fmt.Errorf("benchmark model, request policy or formal window differs from the live grant")
	}
	if _, err := hex.DecodeString(identity.Model.Revision); err != nil ||
		(len(identity.Model.Revision) != 40 && len(identity.Model.Revision) != 64) {
		return identity, fmt.Errorf("live benchmark requires an immutable full model commit/snapshot hash")
	}
	v := identity.Protocol
	ns := func(seconds float64) Duration { return Duration(time.Duration(seconds * float64(time.Second))) }
	// A short clock screening shortens the drain, the request timeout and the latency window on purpose. It confirms
	// no capacity, and group P-f accepts it as a reference only with mixedDurationAuthorized.
	screening := c.ZeusCalibration != nil && c.ZeusCalibration.ShortRunBudgetSeconds != 0
	if !screening && (p.Version != fixedLoadConservativeBenchmarkVersion && c.Request.DrainSeconds != v.DrainSeconds ||
		c.Protocol.RequestTimeout != ns(v.RequestTimeoutSeconds)) ||
		c.Protocol.SampleInterval != ns(v.SampleSeconds) || c.Protocol.MaxReadSkew != ns(v.MaxReadSkewSeconds) ||
		c.Protocol.MaxSendLag != ns(v.MaxSendLagMs/1000) || c.Protocol.MaxInflight != v.MaxInflight ||
		c.Protocol.MaxTemperatureC > v.MaxTemperatureC {
		return identity, fmt.Errorf("benchmark and live acquisition/request protocol differ")
	}
	s := identity.SLO
	if c.SLO.TTFTP99MaxMS != s.TTFTP99MaxMS || c.SLO.TPOTP99MaxMS != s.TPOTP99MaxMS ||
		c.SLO.MinCompletionRate != s.MinCompletionRate || c.SLO.MinGoodputRate != s.MinGoodputRate ||
		!screening && (c.SLO.Window != Duration(time.Duration(s.WindowSeconds)*time.Second) ||
			c.SLO.Step != Duration(time.Duration(s.StepSeconds)*time.Second) || c.SLO.MinRequests != s.MinRequests) {
		return identity, fmt.Errorf("benchmark and live SLO differ")
	}
	for _, layout := range p.Benchmark.Layouts {
		if layout.DeploymentIdentity != c.Request.Target.UID {
			return identity, fmt.Errorf("benchmark layout must name the independently bound Deployment UID")
		}
	}
	if c.group() != "P" {
		return identity, nil
	}
	if p.Version == fixedLoadConservativeBenchmarkVersion {
		admission := fixedLoadAdmission(p, c.Request.QPS, c.Request.InitialReplicas)
		if admission.Outcome != "admit" || admission.TargetReplicas != c.Request.InitialReplicas {
			return identity, fmt.Errorf("startup capacity/reference admission required before binding: %s", admission.Message)
		}
	}
	for _, n := range c.Request.AllowedReplicas {
		if n > c.Request.InitialReplicas || p.CapacityReferences[n] < c.Request.QPS {
			continue
		}
		found := false
		referenceQPS := c.Request.QPS
		if p.Version == fixedLoadConservativeBenchmarkVersion {
			referenceQPS = fixedLoadReferenceQPS(p, c.Request.QPS, n)
		}
		for _, cell := range p.Cells {
			found = found || cell.ActiveReplicas == n && cell.QPS == referenceQPS &&
				cell.MeasurementValid && cell.ServicePass && cell.NoAccumulationObserved && cell.Status == "pass"
		}
		if !found {
			return identity, fmt.Errorf("benchmark is missing a qualified reference at %g QPS for %d replicas; calibrate first", referenceQPS, n)
		}
	}
	return identity, nil
}

func benchmarkModelRevision(d *appsv1.Deployment, c FixedLoadLiveConfig, revision string) bool {
	for _, container := range d.Spec.Template.Spec.Containers {
		if container.Name != c.Container || container.Image != c.RuntimeImage {
			continue
		}
		args := append(slices.Clone(container.Command), container.Args...)
		var revisions, models []string
		for i, arg := range args {
			if strings.HasPrefix(arg, "--revision=") {
				revisions = append(revisions, strings.TrimPrefix(arg, "--revision="))
			}
			if arg == "--revision" && i+1 < len(args) {
				revisions = append(revisions, args[i+1])
			}
			if arg == "--model" && i+1 < len(args) {
				models = append(models, args[i+1])
			}
			if strings.HasPrefix(arg, "--model=") {
				models = append(models, strings.TrimPrefix(arg, "--model="))
			}
		}
		positional := ""
		if len(container.Args) > 0 && strings.HasPrefix(container.Args[0], "/") {
			positional = container.Args[0]
		} else {
			for i, arg := range args {
				if arg == "serve" && i+1 < len(args) && strings.HasPrefix(args[i+1], "/") {
					positional = args[i+1]
					break
				}
			}
		}
		if positional != "" {
			models = append(models, positional)
		}
		if len(revisions) > 0 {
			return len(revisions) == 1 && revisions[0] == revision
		}
		return len(models) == 1 && strings.HasSuffix(strings.TrimRight(models[0], "/"), "/"+revision)
	}
	return false
}

func verifyBenchmarkEndpoints(ctx context.Context, p FixedLoadProfile, c FixedLoadLiveConfig,
	d *appsv1.Deployment, client kubernetes.Interface, revision string) ([]string, error) {
	selector := metav1.FormatLabelSelector(d.Spec.Selector)
	sets, err := client.AppsV1().ReplicaSets(d.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	owners := map[string]bool{}
	for _, set := range sets.Items {
		owner := metav1.GetControllerOf(&set)
		if owner != nil && owner.Kind == "Deployment" && owner.UID == d.UID {
			owners[string(set.UID)] = true
		}
	}
	pods, err := client.CoreV1().Pods(d.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, err
	}
	addresses := map[string]string{}
	for _, pod := range pods.Items {
		owner := metav1.GetControllerOf(&pod)
		if owner == nil || owner.Kind != "ReplicaSet" || !owners[string(owner.UID)] ||
			pod.DeletionTimestamp != nil || pod.Spec.NodeName != c.Node || pod.Status.PodIP == "" ||
			!benchmarkModelRevision(&appsv1.Deployment{Spec: appsv1.DeploymentSpec{
				Template: corev1.PodTemplateSpec{Spec: pod.Spec}}}, c, revision) {
			return nil, fmt.Errorf("selected Pod ownership, node or model differs from the benchmark target")
		}
		addresses[string(pod.UID)] = net.JoinHostPort(pod.Status.PodIP, "8000")
	}
	used := map[string]bool{}
	for _, layout := range p.Benchmark.Layouts {
		for _, endpoint := range layout.Endpoints {
			u, err := url.Parse(endpoint.URL)
			if err != nil || u.Scheme != "http" || u.User != nil || u.RawQuery != "" ||
				u.Fragment != "" || (u.Path != "" && u.Path != "/") ||
				addresses[endpoint.Identity] == "" || u.Host != addresses[endpoint.Identity] {
				return nil, fmt.Errorf("calibration endpoint must be the bound Pod UID and its direct PodIP:8000; recalibrate changed Pods")
			}
			used[endpoint.Identity] = true
		}
	}
	result := make([]string, 0, len(used))
	for uid := range used {
		result = append(result, uid)
	}
	slices.Sort(result)
	return result, nil
}

// BindFixedLoadDeployment reads API evidence; it never creates resources or scales.
func BindFixedLoadDeployment(ctx context.Context, p FixedLoadProfile, c FixedLoadLiveConfig, client kubernetes.Interface) (FixedLoadDeploymentBinding, error) {
	return BindFixedLoadDeploymentInspected(ctx, p, c, client, nil, false)
}

func BindFixedLoadDeploymentInspected(ctx context.Context, p FixedLoadProfile, c FixedLoadLiveConfig,
	client kubernetes.Interface, inspection *FixedLoadBindingInspection, captureBaseline bool) (FixedLoadDeploymentBinding, error) {
	return bindFixedLoadDeploymentInspected(ctx, p, c, client, inspection, captureBaseline, false)
}

func bindFixedLoadDeploymentInspected(ctx context.Context, p FixedLoadProfile, c FixedLoadLiveConfig,
	client kubernetes.Interface, inspection *FixedLoadBindingInspection, captureBaseline, preview bool) (FixedLoadDeploymentBinding, error) {
	var b FixedLoadDeploymentBinding
	if err := p.Validate(); err != nil {
		return b, err
	}
	if _, err := fixedLoadConfiguredRebindingPolicy(c); err != nil {
		return b, err
	}
	if c.RebindingPolicy != "" && c.RebindingBaseline.ID == "" {
		return b, fmt.Errorf("explicit GPU reuse policy requires a pinned original baseline")
	}
	if c.RebindingPolicy == fixedLoadGPUClassPolicy && !preview && c.GPUCandidateConfirmation == nil {
		return b, fmt.Errorf("GPU candidates require an explicit user count, preview and confirmation before binding")
	}
	if !isFixedLoadBenchmarkVersion(p.Version) || c.Request.ProfileDigest != p.Digest ||
		c.Request.WorkloadDigest != p.WorkloadDigest || client == nil ||
		c.Context == "" || c.Service == "" || !c.ValidUntil.After(time.Now()) {
		return b, fmt.Errorf("binding requires a pinned benchmark profile, explicit context and unexpired grant")
	}
	d, err := client.AppsV1().Deployments(c.Request.Target.Namespace).Get(ctx, c.Request.Target.Name, metav1.GetOptions{})
	if err != nil {
		return b, err
	}
	if c.Request.Target.UID != "" && c.Request.Target.UID != string(d.UID) {
		return b, fmt.Errorf("binding Deployment UID differs")
	}
	c.Request.Target.UID = string(d.UID)
	identity, err := benchmarkLiveIdentity(p, c)
	if err != nil {
		return b, err
	}
	if !benchmarkModelRevision(d, c, identity.Model.Revision) {
		return b, fmt.Errorf("immutable runtime image/model revision is not present in the Deployment command")
	}
	service, err := client.CoreV1().Services(c.Request.Target.Namespace).Get(ctx, c.Service, metav1.GetOptions{})
	if err != nil {
		return b, err
	}
	if d.Spec.Selector == nil || len(d.Spec.Selector.MatchExpressions) != 0 || len(service.Spec.Selector) == 0 ||
		!reflect.DeepEqual(service.Spec.Selector, d.Spec.Selector.MatchLabels) {
		return b, fmt.Errorf("binding Service does not exclusively select this Deployment")
	}
	var podUIDs []string
	var rebinding *FixedLoadRebindingEvidence
	if c.RebindingBaseline.ID != "" || captureBaseline {
		rebinding, podUIDs, err = verifyFixedLoadRebinding(ctx, p, c, d, service, client, inspection, captureBaseline)
	} else {
		if inspection != nil {
			return b, fmt.Errorf("inspection requires explicit baseline capture or rebinding")
		}
		podUIDs, err = verifyBenchmarkEndpoints(ctx, p, c, d, client, identity.Model.Revision)
	}
	if err != nil {
		return b, err
	}
	template, err := cycleDigest(d.Spec.Template)
	if err != nil {
		return b, err
	}
	serviceDigest, err := cycleDigest(service.Spec)
	if err != nil {
		return b, err
	}
	version := "energyops-deployment-binding-v1"
	if rebinding != nil {
		version = "energyops-deployment-binding-v2"
		if rebinding.Policy == fixedLoadGPUClassPolicy {
			version = "energyops-deployment-binding-v3"
		}
	}
	b = FixedLoadDeploymentBinding{Version: version, Rebinding: rebinding,
		ProfileDigest: p.Digest, WorkloadDigest: p.WorkloadDigest, Target: c.Request.Target,
		Context: c.Context, TemplateDigest: template, ServiceUID: string(service.UID),
		ServiceDigest: serviceDigest, CalibrationPodUIDs: podUIDs, VerifiedAt: time.Now().UTC(), ValidUntil: c.ValidUntil}
	if !preview {
		if err := validateFixedLoadGPUConfirmation(p, c, b); err != nil {
			return b, err
		}
	}
	return b, nil
}

func (c FixedLoadLiveConfig) benchmarkBinding(p FixedLoadProfile) (FixedLoadDeploymentBinding, error) {
	var b FixedLoadDeploymentBinding
	if c.Binding.ID == "" {
		return b, fmt.Errorf("benchmark reference is offline-only without an independently verified deployment binding")
	}
	if _, err := readFixedLoadEvidence(c.Binding, &b); err != nil {
		return b, err
	}
	if (b.Version != "energyops-deployment-binding-v1" && b.Version != "energyops-deployment-binding-v2" &&
		b.Version != "energyops-deployment-binding-v3") || b.ProfileDigest != p.Digest ||
		b.WorkloadDigest != p.WorkloadDigest || b.Target != c.Request.Target || b.Context != c.Context ||
		!calibrationDigest(b.TemplateDigest) || !calibrationDigest(b.ServiceDigest) || b.ServiceUID == "" ||
		len(b.CalibrationPodUIDs) == 0 ||
		b.VerifiedAt.IsZero() || b.VerifiedAt.After(time.Now()) || !b.VerifiedAt.Before(b.ValidUntil) ||
		b.ValidUntil.Before(c.ValidUntil) {
		return b, fmt.Errorf("deployment binding is expired or differs from the live grant")
	}
	if b.Version == "energyops-deployment-binding-v2" || b.Version == "energyops-deployment-binding-v3" {
		if (b.Version == "energyops-deployment-binding-v3") != (c.RebindingPolicy == fixedLoadGPUClassPolicy) {
			return b, fmt.Errorf("binding version does not match the explicit GPU reuse policy")
		}
		if err := validateFixedLoadRebindingEvidence(p, c, b); err != nil {
			return b, err
		}
		if err := validateFixedLoadGPUConfirmation(p, c, b); err != nil {
			return b, err
		}
	} else {
		if c.RebindingBaseline.ID != "" || c.RebindingPolicy != "" || b.Rebinding != nil {
			return b, fmt.Errorf("explicit rebinding requires v2 binding evidence")
		}
		for _, layout := range p.Benchmark.Layouts {
			for _, endpoint := range layout.Endpoints {
				if !slices.Contains(b.CalibrationPodUIDs, endpoint.Identity) {
					return b, fmt.Errorf("binding is missing the independently verified calibration Pod identity")
				}
			}
		}
	}
	identity, err := benchmarkLiveIdentity(p, c)
	if err != nil {
		return b, err
	}
	raw, err := readFixedLoadEvidence(c.Manifest, nil)
	if err != nil {
		return b, err
	}
	var actual, expected any
	if json.Unmarshal(raw, &actual) != nil || json.Unmarshal(identity.Manifest, &expected) != nil ||
		!reflect.DeepEqual(actual, expected) {
		return b, fmt.Errorf("live manifest differs from the benchmark's frozen manifest")
	}
	return b, nil
}
