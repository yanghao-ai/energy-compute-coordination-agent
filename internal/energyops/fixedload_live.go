package energyops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// FixedLoadLiveConfig is an explicit, one-run experimental grant, not an autoscaler policy.
type FixedLoadLiveConfig struct {
	Version                   string                      `json:"version"`
	Dynamic                   *FixedLoadDynamicConfig     `json:"dynamic,omitempty"`
	Group                     string                      `json:"group,omitempty"`
	ComparisonID              string                      `json:"comparisonID,omitempty"`
	NativeKeda                *FixedLoadNativeKedaConfig  `json:"nativeKeda,omitempty"`
	NativeGPU                 *FixedLoadNativeKedaConfig  `json:"nativeGPU,omitempty"`
	NativeKV                  *FixedLoadNativeKedaConfig  `json:"nativeKV,omitempty"`
	NativePower               *FixedLoadNativeKedaConfig  `json:"nativePower,omitempty"`
	ZeusPower                 *FixedLoadZeusConfig        `json:"zeusPower,omitempty"`
	ZeusCalibration           *FixedLoadZeusCalibration   `json:"zeusCalibration,omitempty"`
	Priority                  *FixedLoadPriorityConfig    `json:"priority,omitempty"`
	AIBrix                    *FixedLoadAIBrixConfig      `json:"aibrix,omitempty"`
	ProfileCell               *FixedLoadAIBrixProfileCell `json:"profileCell,omitempty"`
	FormalTrace               *CalibrationEvidenceRef     `json:"formalTrace,omitempty"`
	FrequencyControl          *FixedLoadFrequencyConfig   `json:"frequencyControl,omitempty"`
	Meter                     *FixedLoadMeterConfig       `json:"meter,omitempty"`
	Context                   string                      `json:"context"`
	Kubeconfig                string                      `json:"kubeconfig"`
	Profile                   CalibrationEvidenceRef      `json:"profile"`
	Binding                   CalibrationEvidenceRef      `json:"binding,omitempty"`
	RebindingBaseline         CalibrationEvidenceRef      `json:"rebindingBaseline,omitempty"`
	RebindingPolicy           string                      `json:"rebindingPolicy,omitempty"`
	GPUCandidateCount         int                         `json:"gpuCandidateCount,omitempty"`
	GPUCandidateAuthorization string                      `json:"gpuCandidateAuthorization,omitempty"`
	GPUCandidateConfirmation  *CalibrationEvidenceRef     `json:"gpuCandidateConfirmation,omitempty"`
	Manifest                  CalibrationEvidenceRef      `json:"manifest"`
	Request                   FixedLoadRequest            `json:"request"`
	Protocol                  CalibrationProtocol         `json:"protocol"`
	SLO                       CalibrationSLO              `json:"slo"`
	ExecutionEnabled          bool                        `json:"executionEnabled"`
	ReferenceExperiment       bool                        `json:"referenceExperiment"`
	MaxReplicas               int                         `json:"maxReplicas"`
	ValidUntil                time.Time                   `json:"validUntil"`
	LeaseName                 string                      `json:"leaseName"`
	LeaseSeconds              int32                       `json:"leaseSeconds"`
	Service                   string                      `json:"service"`
	Node                      string                      `json:"node"`
	Container                 string                      `json:"container"`
	ServedModel               string                      `json:"servedModel"`
	RuntimeImage              string                      `json:"runtimeImage"`
	Checkpoint                string                      `json:"checkpoint"`
	DCGMURL                   string                      `json:"dcgmURL"`
	Driver                    string                      `json:"driver"`
	LifecycleScript           CalibrationEvidenceRef      `json:"lifecycleScript"`
	DrainDirectory            string                      `json:"drainDirectory"`
	ExitTimeout               Duration                    `json:"exitTimeout"`
	Seed                      int64                       `json:"seed"`
	AllowQuestionReuse        bool                        `json:"allowQuestionReuse"`
	ConflictRetries           int                         `json:"conflictRetries"`
}

// FixedLoadLiveQuality reports a scheduled-arrival cohort, including failed and pending work.
type FixedLoadLiveQuality struct {
	BeginAt            time.Time `json:"beginAt"`
	EndAt              time.Time `json:"endAt"`
	Expected           int       `json:"expected"`
	Completed          int       `json:"completed"`
	Pending            int       `json:"pending"`
	SuccessRate        float64   `json:"successRate"`
	GoodputRate        float64   `json:"goodputRate"`
	TTFTP99MS          float64   `json:"ttftP99Ms"`
	TPOTP99MS          float64   `json:"tpotP99Ms"`
	MaxSendLagMS       float64   `json:"maxSendLagMs"`
	ClientOutputTokens int64     `json:"clientOutputTokens"`
	RollingPass        bool      `json:"rollingPass"`
}

// FixedLoadLivePod binds counters to a particular process lifecycle.
type FixedLoadLivePod struct {
	Name        string  `json:"name"`
	UID         string  `json:"uid"`
	GPUUUID     string  `json:"gpuUUID"`
	Ready       bool    `json:"ready"`
	Deleting    bool    `json:"deleting"`
	Restarts    int     `json:"restarts"`
	Running     float64 `json:"running"`
	Waiting     float64 `json:"waiting"`
	Tokens      float64 `json:"tokens"`
	Container   string  `json:"container"`
	BootID      string  `json:"bootID"`
	MetricError string  `json:"metricError,omitempty"`
}

// FixedLoadLiveExit is a durable final counter behind both routing and engine fences.
type FixedLoadLiveExit struct {
	Version         string           `json:"version"`
	RunID           string           `json:"runID"`
	ScriptSHA256    string           `json:"scriptSHA256"`
	SnapshotSHA256  string           `json:"snapshotSHA256"`
	StartedAt       time.Time        `json:"startedAt"`
	At              time.Time        `json:"at"`
	RoutingFencedAt time.Time        `json:"routingFencedAt"`
	AdmissionClosed bool             `json:"admissionClosed"`
	EnginePaused    bool             `json:"enginePaused"`
	Inflight        int              `json:"inflight"`
	Pod             FixedLoadLivePod `json:"pod"`
}

// FixedLoadLiveTokenDelta retains each lifecycle exactly once, including departed Pods.
type FixedLoadLiveTokenDelta struct {
	UID            string  `json:"uid"`
	Container      string  `json:"container"`
	BootID         string  `json:"bootID"`
	Baseline       float64 `json:"baseline"`
	Final          float64 `json:"final"`
	Delta          float64 `json:"delta"`
	Exited         bool    `json:"exited"`
	SnapshotSHA256 string  `json:"snapshotSHA256,omitempty"`
	EntrySHA256    string  `json:"entrySHA256,omitempty"`
}

// FixedLoadLiveEntry proves a new process was metered before its first routed request.
type FixedLoadLiveEntry struct {
	Version        string           `json:"version"`
	RunID          string           `json:"runID"`
	At             time.Time        `json:"at"`
	RoutingFenced  bool             `json:"routingFenced"`
	SnapshotSHA256 string           `json:"snapshotSHA256"`
	Pod            FixedLoadLivePod `json:"pod"`
}

// FixedLoadLiveSample retains acquisition boundaries rather than inventing source timestamps.
type FixedLoadLiveSample struct {
	StartedAt                 time.Time             `json:"startedAt"`
	At                        time.Time             `json:"at"`
	LoadStartedAt             time.Time             `json:"loadStartedAt"`
	TraceID                   string                `json:"traceID"`
	Pods                      []FixedLoadLivePod    `json:"pods"`
	Exits                     []FixedLoadLiveExit   `json:"exits,omitempty"`
	Entries                   []FixedLoadLiveEntry  `json:"entries,omitempty"`
	NativeKeda                *FixedLoadNativeState `json:"nativeKeda,omitempty"`
	EnergyJ                   map[string]float64    `json:"energyJ"`
	GPUAllocationsBefore      map[string]string     `json:"gpuAllocationsBefore"`
	GPUAllocationsAfter       map[string]string     `json:"gpuAllocationsAfter"`
	GPUReleases               []FixedLoadGPURelease `json:"gpuReleases,omitempty"`
	Quality                   FixedLoadLiveQuality  `json:"quality"`
	TaskQuality               *FixedLoadLiveQuality `json:"taskQuality,omitempty"`
	QueuesStable              bool                  `json:"queuesStable"`
	Inflight                  int                   `json:"inflight"`
	Endpoints                 int                   `json:"endpoints"`
	DeploymentDesired         int                   `json:"deploymentDesired"`
	DeploymentObservedAt      time.Time             `json:"deploymentObservedAt"`
	DeploymentResourceVersion string                `json:"deploymentResourceVersion"`
	ObservedQPS               float64               `json:"observedQps,omitempty"`
	ObservedQPSSlope          float64               `json:"observedQpsSlope,omitempty"`
	LoadObservationValid      bool                  `json:"loadObservationValid,omitempty"`
	RoutedPodUIDs             []string              `json:"routedPodUIDs,omitempty"`
	AIBrixObservation         json.RawMessage       `json:"aibrixObservation,omitempty"`
	ZeusPower                 json.RawMessage       `json:"zeusPower,omitempty"`
	FrequencyControl          json.RawMessage       `json:"frequencyControl,omitempty"`
	MeterSnapshotID           string                `json:"meterSnapshotID,omitempty"`
	MeterSnapshotDigest       string                `json:"meterSnapshotDigest,omitempty"`
}

// FixedLoadLiveDriver supplies real load and sensor I/O; it has no scaling authority.
type FixedLoadLiveDriver interface {
	Call(context.Context, string, any, any) error
	Close() error
}

// FixedLoadWindowBoundary distinguishes sensor reads from the fixed load/drain protocol.
type FixedLoadWindowBoundary struct {
	Version              string    `json:"version"`
	BaselineCompletedAt  time.Time `json:"baselineCompletedAt"`
	FinalSampleStartedAt time.Time `json:"finalSampleStartedAt"`
}

// FixedLoadLiveResult separates chain execution, service quality, measurement and cleanup.
type FixedLoadLiveResult struct {
	SourceMode          string                    `json:"sourceMode"`
	MeterSource         string                    `json:"meterSource,omitempty"`
	Group               string                    `json:"group"`
	ComparisonID        string                    `json:"comparisonID,omitempty"`
	ComparisonDigest    string                    `json:"comparisonDigest,omitempty"`
	FormalTraceID       string                    `json:"formalTraceID,omitempty"`
	FormalRequests      int                       `json:"formalRequests,omitempty"`
	GPUUUIDs            []string                  `json:"gpuUUIDs"`
	ReferenceGPUUUIDs   []string                  `json:"referenceGPUUUIDs,omitempty"`
	GPUReusePolicy      string                    `json:"gpuReusePolicy,omitempty"`
	TemplateDigest      string                    `json:"templateDigest"`
	NativeReleasedAt    time.Time                 `json:"nativeReleasedAt,omitempty"`
	NativeFrozenAt      time.Time                 `json:"nativeFrozenAt,omitempty"`
	Phase               string                    `json:"phase"`
	Error               string                    `json:"error,omitempty"`
	ChainPass           bool                      `json:"chainPass"`
	SLOPass             bool                      `json:"sloPass"`
	EnergyValid         bool                      `json:"energyValid"`
	EnergyIssues        []string                  `json:"energyIssues"`
	EnergyJ             float64                   `json:"energyJ"`
	EnergyScope         string                    `json:"energyScope"`
	EnergyLowerJ        float64                   `json:"energyLowerJ"`
	EnergyUpperJ        float64                   `json:"energyUpperJ"`
	FixedPoolEnergyJ    float64                   `json:"fixedPoolEnergyJ"`
	ReplicaGPUEnergy    []FixedLoadResidentGPU    `json:"replicaGPUEnergy,omitempty"`
	ServerTokens        float64                   `json:"serverOutputTokens"`
	TokenLifecycles     []FixedLoadLiveTokenDelta `json:"tokenLifecycles"`
	JoulesPerToken      *float64                  `json:"joulesPerOutputToken"`
	WindowStartedAt     time.Time                 `json:"windowStartedAt"`
	WindowEndedAt       time.Time                 `json:"windowEndedAt"`
	AcquisitionBoundary *FixedLoadWindowBoundary  `json:"acquisitionBoundary,omitempty"`
	T0                  time.Time                 `json:"t0"`
	ApprovedAt          time.Time                 `json:"approvedAt"`
	ScaleRequestedAt    time.Time                 `json:"scaleRequestedAt"`
	ConvergedAt         time.Time                 `json:"convergedAt"`
	InitialReplicasSeen int                       `json:"initialReplicasSeen"`
	FinalReplicas       int                       `json:"finalReplicas"`
	FinalReadyReplicas  int                       `json:"finalReadyReplicas"`
	CleanupComplete     bool                      `json:"cleanupComplete"`
	Decision            *FixedLoadDecision        `json:"decision,omitempty"`
	Decisions           []FixedLoadDecision       `json:"decisions,omitempty"`
	Actions             []FixedLoadDynamicAction  `json:"actions,omitempty"`
	Quality             FixedLoadLiveQuality      `json:"quality"`
	Output              string                    `json:"output"`
	Limitations         []string                  `json:"limitations"`
}

// Validate checks the single profile and grant without contacting a cluster or model.
func (c FixedLoadLiveConfig) Validate() (FixedLoadProfile, error) {
	p, err := LoadFixedLoadProfile(c.Profile)
	if err != nil {
		return p, err
	}
	if isFixedLoadBenchmarkVersion(p.Version) {
		if _, err := c.benchmarkBinding(p); err != nil {
			return p, err
		}
	}
	r := c.Request
	r.Observation.SourceMode = "live"
	r.TraceID = fmt.Sprintf("%064x", 0)
	if err := validateFixedLoadRequest(p, r); err != nil {
		return p, err
	}
	if err := c.validateGroup(); err != nil {
		return p, err
	}
	if err := c.validateMeter(); err != nil {
		return p, err
	}
	if err := c.validateProfileCell(); err != nil {
		return p, err
	}
	if err := c.validateDynamic(p); err != nil {
		return p, err
	}
	if c.group() == "P" {
		if err := CheckCalibrationLoadLimit(r.QPS, p.Inputs.MaxSupportedQPS); err != nil {
			return p, err
		}
		admission := fixedLoadAdmission(p, r.QPS, r.InitialReplicas)
		if admission.Outcome != "admit" {
			return p, fmt.Errorf("%s: %s", admission.Reason, admission.Message)
		}
		if admission.TargetReplicas != r.InitialReplicas {
			return p, fmt.Errorf("initial replicas cannot admit the load; select %d replicas before binding a new round", admission.TargetReplicas)
		}
	}
	v := c.Protocol
	if c.Version != "energyops-fixed-load-live-v3" || !c.ExecutionEnabled || !c.ReferenceExperiment ||
		c.Context == "" || c.Kubeconfig == "" || c.Service == "" || c.Node == "" || c.Container == "" ||
		c.ServedModel == "" || c.RuntimeImage == "" || c.Checkpoint == "" || c.DCGMURL == "" || c.Driver == "" ||
		c.LeaseName == "" || c.LeaseSeconds < 3 || c.ConflictRetries < 0 || c.MaxReplicas < r.InitialReplicas ||
		c.MaxReplicas > p.ResidentReplicas ||
		!filepath.IsAbs(c.DrainDirectory) || filepath.Clean(c.DrainDirectory) == "/" ||
		c.ExitTimeout < v.RequestTimeout ||
		v.PreparationTimeout <= 0 || v.ReadyTimeout <= 0 || v.WarmupTimeout <= 0 ||
		v.WarmupRequests < 1 || v.WarmupConcurrency < 1 || v.SteadyWindow <= 0 ||
		v.QueueBlocks < 2 || !finite(v.MaxQueueGrowth) || v.MaxQueueGrowth < 0 ||
		v.ResultTimeout <= 0 || v.SampleInterval <= 0 || v.MaxSourceAge <= 0 || v.MaxReadSkew <= 0 ||
		v.RequestTimeout <= 0 || v.MaxInflight < 1 || v.MaxSendLag <= 0 || v.Repeats != 1 ||
		!finite(v.MaxTemperatureC) || v.MaxTemperatureC <= 0 ||
		v.Measurement != Duration(time.Duration(r.TaskSeconds)*time.Second) ||
		v.Drain != Duration(time.Duration(r.DrainSeconds)*time.Second) {
		return p, fmt.Errorf("invalid or unapproved live experiment configuration")
	}
	for _, n := range r.AllowedReplicas {
		if n > c.MaxReplicas {
			return p, fmt.Errorf("replica candidate exceeds the live grant")
		}
	}
	s := c.SLO
	if !finite(s.TTFTP99MaxMS) || s.TTFTP99MaxMS <= 0 || !finite(s.TPOTP99MaxMS) || s.TPOTP99MaxMS <= 0 ||
		!finite(s.MinCompletionRate) || s.MinCompletionRate <= 0 || s.MinCompletionRate > 1 ||
		!finite(s.MinGoodputRate) || s.MinGoodputRate <= 0 || s.MinGoodputRate > 1 ||
		s.Window <= 0 || s.Step <= 0 || s.MinRequests < 1 ||
		time.Duration(s.Window) > time.Duration(r.TaskSeconds)*time.Second {
		return p, fmt.Errorf("invalid live SLO configuration")
	}
	var budget time.Duration
	durations := []Duration{v.PreparationTimeout, v.Measurement, v.Drain, v.ResultTimeout, r.ActionTimeout}
	for _, d := range durations {
		if time.Duration(d) > time.Duration(1<<63-1)-budget {
			return p, fmt.Errorf("live run budget overflows duration")
		}
		budget += time.Duration(d)
	}
	if c.ValidUntil.Before(time.Now().Add(budget)) {
		return p, fmt.Errorf("grant does not cover preparation, formal measurement, drain and cleanup")
	}
	if _, err := readFixedLoadEvidence(c.LifecycleScript, nil); err != nil {
		return p, fmt.Errorf("live exit lifecycle: %w", err)
	}
	raw, err := readFixedLoadEvidence(c.Manifest, new(json.RawMessage))
	if err != nil {
		return p, err
	}
	if !isFixedLoadBenchmarkVersion(p.Version) {
		workload, err := fixedLoadWorkloadDigest(raw)
		if err != nil || workload != p.WorkloadDigest {
			return p, fmt.Errorf("live workload manifest does not match the reference profile")
		}
	}
	return p, nil
}

type fixedLoadLiveRun struct {
	frequencyArmed              bool
	frequencyMHz                int
	cfg                         FixedLoadLiveConfig
	profile                     FixedLoadProfile
	gpuUUIDs                    []string
	client                      kubernetes.Interface
	driver                      FixedLoadLiveDriver
	meter                       fixedLoadMeterObserver
	ledger                      *Ledger
	lease                       *fixedLoadLiveLease
	template                    string
	result                      *FixedLoadLiveResult
	last                        *FixedLoadLiveSample
	formal                      *FixedLoadLiveSample
	residentSamples             []FixedLoadLiveSample
	target                      int
	stop                        time.Time
	writeUnknown                bool
	energyAdvanced              map[string]time.Time
	exits                       map[string]FixedLoadLiveExit
	validPods                   map[string]FixedLoadLivePod
	deletingMetricMissing       map[string]bool
	entries                     map[string]FixedLoadLiveEntry
	nativeStarted               bool
	nativeFrozen                bool
	preparationSampleRejectedAt time.Time
	dynamicPending              *FixedLoadDynamicAction
	aibrixLastDecisionAt        time.Time
	zeusArmed                   bool
}

var errFixedLoadScaleConflict = errors.New("conditional scale write rejected; state must be revalidated")
var errFixedLoadAcquisitionNotReady = errors.New("incomplete or stale live sensor acquisition")
var errFixedLoadReadingMissing = errors.New("meter snapshot missing reading for ready Pod")

func (r *fixedLoadLiveRun) record(kind string, value any) error {
	return r.ledger.LogEvent(context.Background(), r.cfg.Request.ExperimentID, r.cfg.Request.RunID,
		"fixed-load-live/"+kind, value)
}

func (r *fixedLoadLiveRun) event(phase string, value any) error {
	r.result.Phase = phase
	if err := r.record(phase, value); err != nil {
		return err
	}
	raw, err := json.Marshal(map[string]any{"phase": phase, "at": time.Now().UTC(), "detail": value})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(os.Stderr, string(raw))
	return err
}

func (r *fixedLoadLiveRun) deployment(ctx context.Context) (*appsv1.Deployment, error) {
	t := r.cfg.Request.Target
	d, err := r.client.AppsV1().Deployments(t.Namespace).Get(ctx, t.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if string(d.UID) != t.UID || d.Spec.Replicas == nil {
		return nil, fmt.Errorf("target Deployment identity changed")
	}
	digest, err := cycleDigest(d.Spec.Template)
	if err != nil {
		return nil, err
	}
	if r.template != "" && digest != r.template {
		return nil, fmt.Errorf("target template changed during experiment")
	}
	r.template = digest
	if isFixedLoadBenchmarkVersion(r.profile.Version) {
		binding, err := r.cfg.benchmarkBinding(r.profile)
		if err != nil {
			return nil, err
		}
		service, err := r.client.CoreV1().Services(t.Namespace).Get(ctx, r.cfg.Service, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		serviceDigest, err := cycleDigest(service.Spec)
		if err != nil || digest != binding.TemplateDigest || string(service.UID) != binding.ServiceUID ||
			serviceDigest != binding.ServiceDigest {
			return nil, fmt.Errorf("bound Deployment template or Service changed; writes fenced")
		}
	}
	found := false
	for _, c := range d.Spec.Template.Spec.Containers {
		if c.Name == r.cfg.Container {
			found = c.Image == r.cfg.RuntimeImage
		}
	}
	if !found {
		return nil, fmt.Errorf("runtime container/image does not match the grant")
	}
	return d, nil
}

func (r *fixedLoadLiveRun) scale(ctx context.Context, phase string, n int) error {
	executionLimit, expectedFrom := r.cfg.Request.InitialReplicas, r.cfg.Request.InitialReplicas
	if r.cfg.adaptiveGroup() {
		executionLimit = r.cfg.MaxReplicas
		if r.dynamicPending != nil {
			expectedFrom = r.dynamicPending.FromReplicas
		}
	}
	allowed := (phase == "prepare" && n == r.cfg.Request.InitialReplicas && r.result.T0.IsZero()) ||
		(phase == "execute" && (r.cfg.group() == "P" || r.cfg.group() == "P-f" || r.cfg.group() == "A") && r.result.Decision != nil && !r.result.ApprovedAt.IsZero() &&
			n == r.result.Decision.TargetReplicas && n >= 1 && n <= executionLimit &&
			(!r.cfg.adaptiveGroup() || r.dynamicPending != nil && r.dynamicPending.ToReplicas == n &&
				r.dynamicPending.Decision.Digest == r.result.Decision.Digest &&
				time.Since(r.dynamicPending.ObservationAt) <= time.Duration(r.cfg.Request.MaxObservationAge)) &&
			slices.Contains(r.cfg.Request.AllowedReplicas, n) &&
			time.Now().Before(r.stop))
	if time.Now().After(r.cfg.ValidUntil) || !allowed {
		return fmt.Errorf("scale action is outside the one-run grant")
	}
	if err := r.lease.check(ctx); err != nil {
		return err
	}
	if _, err := r.deployment(ctx); err != nil {
		return err
	}
	t := r.cfg.Request.Target
	api := r.client.AppsV1().Deployments(t.Namespace)
	current, err := api.GetScale(ctx, t.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if string(current.UID) != t.UID || current.ResourceVersion == "" || current.Spec.Replicas < 1 ||
		int(current.Spec.Replicas) > r.cfg.MaxReplicas {
		return fmt.Errorf("scale identity/version/boundary mismatch")
	}
	if phase == "prepare" && int(current.Spec.Replicas) != r.result.InitialReplicasSeen ||
		phase == "execute" && int(current.Spec.Replicas) != expectedFrom {
		return fmt.Errorf("initial replicas changed outside the approved action")
	}
	if int(current.Spec.Replicas) == n {
		return r.record(phase+"-reconciled", current)
	}
	intent := map[string]any{"actor": "execution-agent", "phase": phase, "targetUID": t.UID, "desiredReplicas": n,
		"resourceVersion": current.ResourceVersion, "at": time.Now().UTC()}
	if err := r.record(phase+"-intent", intent); err != nil {
		return err
	}
	if phase == "execute" {
		r.result.ScaleRequestedAt = time.Now().UTC()
		if r.cfg.adaptiveGroup() && r.dynamicPending != nil {
			r.dynamicPending.ScaleRequestedAt = r.result.ScaleRequestedAt
		}
	}
	current.Spec.Replicas = int32(n)
	_, writeErr := api.UpdateScale(ctx, t.Name, current, metav1.UpdateOptions{})
	readCtx, cancel := context.WithTimeout(context.Background(), time.Duration(r.cfg.Request.ActionTimeout))
	defer cancel()
	observed, readErr := api.GetScale(readCtx, t.Name, metav1.GetOptions{})
	status := "reconciled"
	if readErr != nil || string(observed.UID) != t.UID || int(observed.Spec.Replicas) != n {
		status = "unknown"
		if apierrors.IsConflict(writeErr) {
			status = "rejected-conflict"
		}
	}
	if err := r.record(phase+"-"+status, map[string]any{"intent": intent, "writeError": errorText(writeErr),
		"readError": errorText(readErr), "readback": observed}); err != nil {
		return err
	}
	if status == "rejected-conflict" {
		return errFixedLoadScaleConflict
	}
	if status == "unknown" {
		r.writeUnknown = true
		return fmt.Errorf("scale result unknown; no blind retry: write=%v read=%v", writeErr, readErr)
	}

	return nil
}

// errorText is the message of err. Without an error it is empty, where fmt.Sprint would record "<nil>".
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (r *fixedLoadLiveRun) prepare(ctx context.Context) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := r.scale(ctx, "prepare", r.cfg.Request.InitialReplicas)
		if !errors.Is(err, errFixedLoadScaleConflict) || attempt >= r.cfg.ConflictRetries {
			return err
		}
		if err := fixedLoadLivePause(ctx, r.cfg.Protocol.SampleInterval); err != nil {
			return err
		}
	}
}

// sample takes one observation. A Pod can become ready after the meter listed the Pods and before the driver did.
// The next meter snapshot contains it, so a reading counts as missing only if a second observation lacks it too.
func (r *fixedLoadLiveRun) sample(ctx context.Context) (FixedLoadLiveSample, bool, error) {
	s, ready, err := r.observe(ctx)
	if errors.Is(err, errFixedLoadReadingMissing) {
		return r.observe(ctx)
	}
	return s, ready, err
}

func (r *fixedLoadLiveRun) observe(ctx context.Context) (FixedLoadLiveSample, bool, error) {
	var s FixedLoadLiveSample
	if err := r.lease.check(ctx); err != nil {
		return s, false, err
	}
	d, err := r.deployment(ctx)
	if err != nil {
		return s, false, err
	}
	observedAt := time.Now().UTC()
	if r.meter != nil {
		snap, err := r.meter.Observe(ctx)
		if err != nil {
			return s, false, err
		}
		if err := r.driver.Call(ctx, "sample", map[string]any{"meterSnapshot": snap}, &s); err != nil {
			return s, false, err
		}
		if err := applyMeterSnapshotToSample(&s, snap); err != nil {
			return s, false, err
		}
	} else {
		if err := r.driver.Call(ctx, "sample", nil, &s); err != nil {
			return s, false, err
		}
	}
	s.DeploymentDesired = int(*d.Spec.Replicas)
	s.DeploymentObservedAt = observedAt
	s.DeploymentResourceVersion = d.ResourceVersion
	if r.cfg.adaptiveGroup() && r.formal != nil && s.DeploymentDesired != r.target {
		return s, false, fmt.Errorf("dynamic desired replicas changed outside the approved action")
	}
	if (r.cfg.group() == "F" || r.cfg.group() == "Z" || r.cfg.group() == "R") && !r.result.T0.IsZero() && int(*d.Spec.Replicas) != r.cfg.Request.InitialReplicas {
		return s, false, fmt.Errorf("fixed group replicas changed during its formal window")
	}
	if r.cfg.group() == "Z" {
		if r.zeusArmed {
			if err := r.cfg.validateZeusSample(s, time.Now()); err != nil {
				return s, false, err
			}
		} else if !r.result.T0.IsZero() || len(s.ZeusPower) != 0 {
			return s, false, fmt.Errorf("group Z power control must arm after preparation readiness and before t0")
		}
	}
	if r.cfg.group() == "P-f" && r.frequencyArmed {
		if err := r.cfg.validateFrequencySample(s, time.Now()); err != nil {
			return s, false, err
		}
	}
	if r.cfg.nativeGroup() && r.nativeStarted {
		if s.NativeKeda == nil || !r.nativeFrozen && s.NativeKeda.Gone {
			return s, false, fmt.Errorf("KEDA authority evidence disappeared")
		}
		if r.result.NativeReleasedAt.IsZero() && !r.nativeFrozen {
			if int(*d.Spec.Replicas) != r.cfg.Request.InitialReplicas {
				return s, false, fmt.Errorf("KEDA changed replicas before t0 release")
			}
		} else {
			if !slices.Contains(r.cfg.Request.AllowedReplicas, int(*d.Spec.Replicas)) {
				return s, false, fmt.Errorf("KEDA desired replicas outside the frozen range")
			}
			r.target = int(*d.Spec.Replicas)
		}
	}
	now := time.Now().UTC()
	if s.StartedAt.IsZero() || s.At.Before(s.StartedAt) || s.At.After(now) ||
		now.Sub(s.At) > time.Duration(r.cfg.Protocol.MaxSourceAge) ||
		s.At.Sub(s.StartedAt) > time.Duration(r.cfg.Protocol.MaxReadSkew) || !validSHA256(s.TraceID) ||
		len(s.EnergyJ) != len(r.gpuInventory()) {
		return s, false, r.preparationAcquisitionError(s, now)
	}
	if r.cfg.GPUCandidateAuthorization == fixedLoadGPUCountAuthorization {
		for _, allocations := range []map[string]string{s.GPUAllocationsBefore, s.GPUAllocationsAfter} {
			if len(allocations) > r.cfg.GPUCandidateCount {
				return s, false, fmt.Errorf("target GPU residency exceeds the user-approved count")
			}
		}
		if len(s.Pods) > r.cfg.GPUCandidateCount {
			return s, false, fmt.Errorf("target Pods exceed the user-approved GPU count")
		}
	}
	for _, uuid := range r.gpuInventory() {
		v, ok := s.EnergyJ[uuid]
		if !ok || !finite(v) || v < 0 {
			return s, false, fmt.Errorf("missing/invalid fixed-pool energy: %s", uuid)
		}
		if r.last != nil && v < r.last.EnergyJ[uuid] {
			return s, false, fmt.Errorf("energy counter decreased: %s", uuid)
		}
		if r.energyAdvanced == nil {
			r.energyAdvanced = make(map[string]time.Time)
		}
		if r.last == nil || v > r.last.EnergyJ[uuid] {
			r.energyAdvanced[uuid] = s.At
		} else if s.At.Sub(r.energyAdvanced[uuid]) > time.Duration(r.cfg.Protocol.MaxSourceAge) {
			return s, false, fmt.Errorf("energy counter stopped refreshing: %s", uuid)
		}
	}
	if r.last != nil && (s.TraceID != r.last.TraceID ||
		!r.last.LoadStartedAt.IsZero() && !s.LoadStartedAt.Equal(r.last.LoadStartedAt)) {
		return s, false, fmt.Errorf("frozen trace or continuous load origin changed")
	}
	ready := int(*d.Spec.Replicas) == r.target && int(d.Status.Replicas) == r.target &&
		int(d.Status.ReadyReplicas) == r.target && int(d.Status.AvailableReplicas) == r.target &&
		len(s.Pods) == r.target && s.Endpoints == r.target
	if r.nativeStarted && !r.nativeFrozen {
		ready = ready && s.NativeKeda.Ready
	}
	if r.entries == nil {
		r.entries = make(map[string]FixedLoadLiveEntry)
	}
	for _, entry := range s.Entries {
		p := entry.Pod
		if !r.cfg.allowsLiveEntries() || r.formal == nil || entry.Version != "energyops-vllm-entry-v1" ||
			entry.RunID != r.cfg.Request.RunID || !entry.RoutingFenced || !validSHA256(entry.SnapshotSHA256) ||
			entry.At.Before(r.result.T0) || entry.At.After(s.At) ||
			p.UID == "" || p.BootID == "" || p.Container == "" || p.Restarts != 0 ||
			!p.Ready || p.Deleting || p.MetricError != "" || p.Tokens != 0 || p.Running != 0 || p.Waiting != 0 ||
			!slices.Contains(r.gpuInventory(), p.GPUUUID) ||
			slices.ContainsFunc(r.formal.Pods, func(v FixedLoadLivePod) bool { return v.UID == p.UID }) {
			return s, false, fmt.Errorf("new Pod lacks a zero-counter, pre-routing entry proof")
		}
		if previous, ok := r.entries[p.UID]; ok && previous != entry {
			return s, false, fmt.Errorf("new Pod entry proof changed")
		}
		if _, known := r.entries[p.UID]; !known && r.cfg.adaptiveGroup() &&
			(r.dynamicPending == nil || r.dynamicPending.ToReplicas <= r.dynamicPending.FromReplicas) {
			return s, false, fmt.Errorf("new P Pod has no approved expansion action")
		}
		r.entries[p.UID] = entry
	}
	newExits := []FixedLoadLiveExit{}
	if r.exits == nil {
		r.exits = make(map[string]FixedLoadLiveExit)
	}
	for _, e := range s.Exits {
		p := e.Pod
		if e.Version != "energyops-vllm-exit-v1" || e.RunID != r.cfg.Request.RunID ||
			e.ScriptSHA256 != r.cfg.LifecycleScript.SHA256 || !validSHA256(e.SnapshotSHA256) ||
			!e.AdmissionClosed || !e.EnginePaused || e.Inflight != 0 ||
			p.UID == "" || p.Container == "" || p.BootID == "" || !p.Deleting || p.Ready ||
			p.Restarts != 0 || p.MetricError != "" || !finite(p.Tokens) || p.Tokens < 0 ||
			p.Running != 0 || p.Waiting != 0 || !slices.Contains(r.gpuInventory(), p.GPUUUID) ||
			e.RoutingFencedAt.IsZero() || e.StartedAt.Before(e.RoutingFencedAt) ||
			e.At.Before(e.StartedAt) || e.At.After(s.At) ||
			e.At.Sub(e.StartedAt) > time.Duration(r.cfg.Protocol.MaxReadSkew) {
			return s, false, fmt.Errorf("invalid terminating-Pod final proof: %s", p.UID)
		}
		if previous, ok := r.exits[p.UID]; ok {
			if previous != e {
				return s, false, fmt.Errorf("terminating-Pod final proof changed: %s", p.UID)
			}
			continue
		}
		if previous, ok := r.validPods[p.UID]; ok && (previous.Container != p.Container ||
			previous.BootID != p.BootID || previous.GPUUUID != p.GPUUUID || p.Tokens < previous.Tokens) {
			return s, false, fmt.Errorf("terminating-Pod lifecycle/reset mismatch: %s", p.UID)
		}
		if r.formal != nil {
			_, admitted := r.entries[p.UID]
			baseline := slices.ContainsFunc(r.formal.Pods, func(v FixedLoadLivePod) bool { return v.UID == p.UID })
			if !baseline && !admitted && p.Tokens != 0 {
				return s, false, fmt.Errorf("unmetered terminating Pod lifecycle: %s", p.UID)
			}
		}
		if r.formal != nil && e.At.Before(r.formal.StartedAt) &&
			slices.ContainsFunc(r.formal.Pods, func(v FixedLoadLivePod) bool { return v.UID == p.UID }) {
			return s, false, fmt.Errorf("terminating-Pod proof predates its baseline: %s", p.UID)
		}
		r.exits[p.UID] = e
		newExits = append(newExits, e)
	}
	for _, p := range s.Pods {
		if final, ok := r.exits[p.UID]; ok {
			if p.Container != final.Pod.Container ||
				p.BootID != "" && p.BootID != final.Pod.BootID ||
				p.MetricError == "" && (p.Tokens > final.Pod.Tokens ||
					s.StartedAt.After(final.At) && p.Tokens != final.Pod.Tokens) {
				return s, false, fmt.Errorf("counter/lifecycle changed after final fence: %s", p.UID)
			}
			ready = false
			continue
		}
		if p.MetricError != "" {
			ready = false
			_, admitted := r.entries[p.UID]
			baseline := r.formal != nil && slices.ContainsFunc(r.formal.Pods, func(v FixedLoadLivePod) bool { return v.UID == p.UID })
			if r.formal != nil && (!r.cfg.allowsLiveEntries() || admitted || baseline) {
				if p.Deleting {
					if r.deletingMetricMissing == nil {
						r.deletingMetricMissing = make(map[string]bool)
					}
					r.deletingMetricMissing[p.UID] = true
				} else {
					r.result.EnergyIssues = append(r.result.EnergyIssues, "missing Pod counters: "+p.UID)
				}
			}
			continue
		}
		if r.formal != nil && !slices.ContainsFunc(r.formal.Pods, func(v FixedLoadLivePod) bool { return v.UID == p.UID }) {
			entry, admitted := r.entries[p.UID]
			if !r.cfg.allowsLiveEntries() || !admitted && p.Tokens != 0 ||
				admitted && (p.Container != entry.Pod.Container || p.BootID != entry.Pod.BootID || p.GPUUUID != entry.Pod.GPUUUID) {
				return s, false, fmt.Errorf("unmetered new Pod lifecycle")
			}
		}
		if !slices.Contains(r.gpuInventory(), p.GPUUUID) || p.Restarts != 0 || p.BootID == "" ||
			!finite(p.Tokens) || p.Tokens < 0 || !finite(p.Waiting) || p.Waiting < 0 ||
			!finite(p.Running) || p.Running < 0 {
			return s, false, fmt.Errorf("pod GPU/counter/lifecycle gate failed")
		}
		if previous, ok := r.validPods[p.UID]; ok && (previous.Container != p.Container ||
			previous.BootID != p.BootID || previous.GPUUUID != p.GPUUUID || p.Tokens < previous.Tokens) {
			return s, false, fmt.Errorf("pod token counter/lifecycle changed")
		}
		if r.validPods == nil {
			r.validPods = make(map[string]FixedLoadLivePod)
		}
		r.validPods[p.UID] = p
		ready = ready && p.Ready && !p.Deleting
	}
	if err := r.record("observation", s); err != nil {
		return s, false, err
	}
	if len(newExits) > 0 {
		if err := r.driver.Call(ctx, "confirm-exits", newExits, nil); err != nil {
			return s, false, err
		}
	}
	if r.formal != nil {
		r.residentSamples = append(r.residentSamples, s)
		for _, release := range s.GPUReleases {
			if release.RunID != r.cfg.Request.RunID {
				return s, false, fmt.Errorf("GPU release proof belongs to another run")
			}
		}
		if r.last != nil && s.At.Sub(r.last.At) > time.Duration(r.cfg.Protocol.MaxSourceAge) {
			r.result.EnergyIssues = append(r.result.EnergyIssues, "sample gap exceeded")
		}
		for _, baseline := range r.formal.Pods {
			if _, proven := r.exits[baseline.UID]; !proven &&
				!slices.ContainsFunc(s.Pods, func(p FixedLoadLivePod) bool { return p.UID == baseline.UID && p.Container == baseline.Container }) {
				r.result.EnergyIssues = append(r.result.EnergyIssues, "terminating Pod final token counter cannot be proven: "+baseline.UID)
			}
		}
		for uid, entry := range r.entries {
			if _, proven := r.exits[uid]; !proven &&
				!slices.ContainsFunc(s.Pods, func(p FixedLoadLivePod) bool {
					return p.UID == uid && p.Container == entry.Pod.Container && p.BootID == entry.Pod.BootID
				}) {
				r.result.EnergyIssues = append(r.result.EnergyIssues, "new Pod final token counter cannot be proven: "+uid)
			}
		}
	}
	r.last = &s
	return s, ready, nil
}

func fixedLoadLivePause(ctx context.Context, interval Duration) error {
	timer := time.NewTimer(time.Duration(interval))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (r *fixedLoadLiveRun) waitReady(ctx context.Context) error {
	previous := [4]int32{-1, -1, -1, -1}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.lease.check(ctx); err != nil {
			return err
		}
		d, err := r.deployment(ctx)
		if err != nil {
			return err
		}
		if int(*d.Spec.Replicas) != r.target {
			return fmt.Errorf("preparation desired replicas changed outside the authorized target")
		}
		status := [4]int32{*d.Spec.Replicas, d.Status.Replicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas}
		if status == [4]int32{int32(r.target), int32(r.target), int32(r.target), int32(r.target)} {
			_, ready, err := r.preparationSample(ctx, "readiness")
			if err != nil {
				return err
			}
			if ready {
				return nil
			}
		} else if status != previous {
			deadline, _ := ctx.Deadline()
			if err := r.event("ready-gating", map[string]any{"replicas": r.target,
				"observedReplicas": d.Status.Replicas, "readyReplicas": d.Status.ReadyReplicas,
				"availableReplicas": d.Status.AvailableReplicas, "qps": r.cfg.Request.QPS,
				"deadline": deadline}); err != nil {
				return err
			}
		}
		previous = status
		if err := fixedLoadLivePause(ctx, r.cfg.Protocol.SampleInterval); err != nil {
			return err
		}
	}
}

func (r *fixedLoadLiveRun) preparationAcquisitionError(s FixedLoadLiveSample, now time.Time) error {
	fatal := fmt.Errorf("incomplete or stale live sensor acquisition")
	if !r.result.T0.IsZero() || r.formal != nil ||
		s.StartedAt.IsZero() || s.At.Before(s.StartedAt) || s.At.After(now) || !validSHA256(s.TraceID) ||
		len(s.Exits)+len(s.Entries)+len(s.GPUReleases) != 0 {
		return fatal
	}
	if r.last != nil && (s.TraceID != r.last.TraceID ||
		!r.last.LoadStartedAt.IsZero() && !s.LoadStartedAt.Equal(r.last.LoadStartedAt)) {
		return fmt.Errorf("frozen trace or continuous load origin changed")
	}
	if r.cfg.GPUCandidateAuthorization == fixedLoadGPUCountAuthorization &&
		(len(s.Pods) > r.cfg.GPUCandidateCount || len(s.GPUAllocationsBefore) > r.cfg.GPUCandidateCount ||
			len(s.GPUAllocationsAfter) > r.cfg.GPUCandidateCount) {
		return fmt.Errorf("target residency exceeds the user-approved GPU count")
	}
	for uuid, v := range s.EnergyJ {
		if !slices.Contains(r.gpuInventory(), uuid) || !finite(v) || v < 0 {
			return fmt.Errorf("invalid fixed-pool energy: %s", uuid)
		}
		if r.last != nil && v < r.last.EnergyJ[uuid] {
			return fmt.Errorf("energy counter decreased: %s", uuid)
		}
	}
	for _, p := range s.Pods {
		if p.MetricError != "" {
			continue
		}
		if !slices.Contains(r.gpuInventory(), p.GPUUUID) || p.Restarts != 0 || p.BootID == "" ||
			!finite(p.Tokens) || p.Tokens < 0 || !finite(p.Waiting) || p.Waiting < 0 ||
			!finite(p.Running) || p.Running < 0 {
			return fmt.Errorf("pod GPU/counter/lifecycle gate failed")
		}
		if previous, ok := r.validPods[p.UID]; ok && (previous.Container != p.Container ||
			previous.BootID != p.BootID || previous.GPUUUID != p.GPUUUID || p.Tokens < previous.Tokens) {
			return fmt.Errorf("pod token counter/lifecycle changed")
		}
	}
	return fmt.Errorf("%w: readSkew=%s limit=%s sourceAge=%s limit=%s energyMetrics=%d/%d",
		errFixedLoadAcquisitionNotReady, s.At.Sub(s.StartedAt), time.Duration(r.cfg.Protocol.MaxReadSkew),
		now.Sub(s.At), time.Duration(r.cfg.Protocol.MaxSourceAge), len(s.EnergyJ), len(r.gpuInventory()))
}

func (r *fixedLoadLiveRun) preparationSample(ctx context.Context, stage string) (FixedLoadLiveSample, bool, error) {
	s, ready, err := r.sample(ctx)
	if err == nil || !r.result.T0.IsZero() || r.formal != nil ||
		len(s.Exits)+len(s.Entries)+len(s.GPUReleases) != 0 || !errors.Is(err, errFixedLoadAcquisitionNotReady) {
		return s, ready, err
	}
	r.preparationSampleRejectedAt = time.Now().UTC()
	deadline, _ := ctx.Deadline()
	if recordErr := r.event("preparation-sample-rejected", map[string]any{
		"stage": stage, "reason": err.Error(), "discarded": true, "deadline": deadline,
		"sampleSpanSeconds":  s.At.Sub(s.StartedAt).Seconds(),
		"maxReadSkewSeconds": time.Duration(r.cfg.Protocol.MaxReadSkew).Seconds(), "sample": s,
	}); recordErr != nil {
		return s, false, recordErr
	}
	return FixedLoadLiveSample{}, false, nil
}

func (r *fixedLoadLiveRun) qualityPass(q FixedLoadLiveQuality) bool {
	s := r.cfg.SLO
	return q.Expected >= s.MinRequests && q.Completed == q.Expected && q.Pending == 0 &&
		finite(q.SuccessRate) && q.SuccessRate >= s.MinCompletionRate && q.SuccessRate <= 1 &&
		finite(q.GoodputRate) && q.GoodputRate >= s.MinGoodputRate && q.GoodputRate <= 1 &&
		finite(q.TTFTP99MS) && q.TTFTP99MS >= 0 && q.TTFTP99MS <= s.TTFTP99MaxMS &&
		finite(q.TPOTP99MS) && q.TPOTP99MS >= 0 && q.TPOTP99MS <= s.TPOTP99MaxMS &&
		finite(q.MaxSendLagMS) && q.MaxSendLagMS >= 0 && q.MaxSendLagMS <= time.Duration(r.cfg.Protocol.MaxSendLag).Seconds()*1000 &&
		q.RollingPass
}

func (r *fixedLoadLiveRun) run(ctx context.Context) error {
	prep, cancel := context.WithTimeout(ctx, time.Duration(r.cfg.Protocol.PreparationTimeout))
	defer cancel()
	if err := r.event("preparing", map[string]any{"actor": "execution-agent",
		"observedReplicas": r.result.InitialReplicasSeen, "replicas": r.cfg.Request.InitialReplicas,
		"qps": r.cfg.Request.QPS, "purpose": "user-requested-preparation"}); err != nil {
		return err
	}
	if err := r.prepare(prep); err != nil {
		return err
	}
	r.target = r.cfg.Request.InitialReplicas
	readyCtx, readyCancel := context.WithTimeout(prep, time.Duration(r.cfg.Protocol.ReadyTimeout))
	err := r.waitReady(readyCtx)
	readyCancel()
	if err != nil {
		return fmt.Errorf("preparation readiness failed: %w", err)
	}
	if err := r.armZeus(prep); err != nil {
		return err
	}
	if r.cfg.group() == "P-f" {
		if err := r.driver.Call(prep, "frequency-arm", nil, nil); err != nil {
			return err
		}
		r.frequencyArmed = true
	}
	if r.cfg.nativeGroup() {
		if err := r.nativeControl(prep, "hold"); err != nil {
			return err
		}
		nativeCtx, nativeCancel := context.WithTimeout(prep, time.Duration(r.cfg.Protocol.ReadyTimeout))
		err := r.waitReady(nativeCtx)
		nativeCancel()
		if err != nil {
			return fmt.Errorf("KEDA held-range readiness failed: %w", err)
		}
	}
	warmCtx, warmCancel := context.WithTimeout(prep, time.Duration(r.cfg.Protocol.WarmupTimeout))
	var warmPayload any
	if r.meter != nil {
		snap, snapErr := r.meter.Observe(warmCtx)
		if snapErr != nil {
			warmCancel()
			return fmt.Errorf("warmup meter observe failed: %w", snapErr)
		}
		warmPayload = map[string]any{"meterSnapshot": snap}
	}
	err = r.driver.Call(warmCtx, "warmup", warmPayload, nil)
	warmCancel()
	if err != nil {
		return fmt.Errorf("warmup failed: %w", err)
	}
	if err := r.driver.Call(prep, "start", nil, nil); err != nil {
		return err
	}
	if err := r.event("steady-gating", map[string]any{"qpsUnchanged": r.cfg.Request.QPS,
		"windowSeconds": time.Duration(r.cfg.Protocol.SteadyWindow).Seconds()}); err != nil {
		return err
	}
	var baseline FixedLoadLiveSample
	for {
		s, ready, err := r.preparationSample(prep, "steady-gating")
		if err != nil {
			return err
		}
		if ready && !s.LoadStartedAt.IsZero() && s.Quality.BeginAt.After(s.LoadStartedAt) &&
			s.Quality.EndAt.Sub(s.Quality.BeginAt) >= time.Duration(r.cfg.Protocol.SteadyWindow) &&
			(r.preparationSampleRejectedAt.IsZero() ||
				s.StartedAt.Sub(r.preparationSampleRejectedAt) >= time.Duration(r.cfg.Protocol.SteadyWindow)) &&
			s.QueuesStable && r.qualityPass(s.Quality) {
			baseline = s
			break
		}
		if err := fixedLoadLivePause(prep, r.cfg.Protocol.SampleInterval); err != nil {
			return fmt.Errorf("steady gate failed; t0 not established, QPS not lowered: %w", err)
		}
	}
	if r.cfg.ZeusCalibration != nil {
		if err := r.driver.Call(prep, "zeus-calibration-boundary", nil, nil); err != nil {
			return fmt.Errorf("independent calibration preparation drain failed: %w", err)
		}
	}
	formalStart := time.Now()
	r.result.T0 = formalStart.UTC()
	r.formal = &baseline
	r.residentSamples = []FixedLoadLiveSample{baseline}
	stop := formalStart.Add(time.Duration(r.cfg.Request.TaskSeconds) * time.Second)
	r.stop = stop
	if r.cfg.ComparisonID != "" {
		var boundary struct {
			T0             time.Time `json:"t0"`
			StopAt         time.Time `json:"stopAt"`
			FormalTraceID  string    `json:"formalTraceID"`
			FormalRequests int       `json:"formalRequests"`
		}
		if err := r.driver.Call(ctx, "formal", map[string]any{"durationSeconds": r.cfg.Request.TaskSeconds}, &boundary); err != nil {
			return err
		}
		if boundary.T0.Before(baseline.At) || boundary.T0.After(time.Now()) ||
			boundary.StopAt.Sub(boundary.T0) != time.Duration(r.cfg.Request.TaskSeconds)*time.Second ||
			!validSHA256(boundary.FormalTraceID) || boundary.FormalRequests < r.cfg.SLO.MinRequests {
			return fmt.Errorf("invalid sealed formal-trace boundary")
		}
		r.result.T0, stop = boundary.T0, boundary.StopAt
		r.result.FormalTraceID, r.result.FormalRequests = boundary.FormalTraceID, boundary.FormalRequests
		r.stop = stop
	} else {
		if err := r.driver.Call(ctx, "formal", map[string]any{"t0": r.result.T0, "stopAt": stop}, nil); err != nil {
			return err
		}
	}
	if err := r.event("t0", map[string]any{"t0": r.result.T0, "steadyEvidenceAt": baseline.At}); err != nil {
		return err
	}
	switch r.cfg.group() {
	case "P", "P-f", "A":
		if r.cfg.adaptiveGroup() {
			if err := r.dynamicReevaluate(ctx, baseline, true); err != nil {
				return err
			}
		} else {
			if err := r.decideAndExecute(ctx, baseline, stop); err != nil {
				return err
			}
		}
	case "F", "Z", "R":
		if err := r.event("fixed-hold", map[string]any{"replicas": r.target, "normalScaling": false}); err != nil {
			return err
		}
	case "K", "G", "V", "W":
		if err := r.nativeControl(ctx, "release"); err != nil {
			return err
		}
	}
	for time.Now().Before(stop) {
		s, ready, err := r.sample(ctx)
		if err != nil {
			return err
		}
		if r.cfg.adaptiveGroup() {
			if err := r.dynamicReevaluate(ctx, s, ready); err != nil {
				return err
			}
		}
		if ready && r.result.ConvergedAt.IsZero() {
			r.result.ConvergedAt = time.Now().UTC()
			if err := r.event("converged", map[string]any{"replicas": r.target}); err != nil {
				return err
			}
		}
		if err := fixedLoadLivePause(ctx, r.cfg.Protocol.SampleInterval); err != nil {
			return err
		}
	}
	if err := r.driver.Call(ctx, "stop", nil, nil); err != nil {
		return err
	}
	if err := r.freezeNative(ctx); err != nil {
		return err
	}
	end := stop.Add(time.Duration(r.cfg.Protocol.Drain))
	for time.Now().Before(end) {
		if _, _, err := r.sample(ctx); err != nil {
			return err
		}
		if err := fixedLoadLivePause(ctx, Duration(min(time.Duration(r.cfg.Protocol.SampleInterval), max(0, time.Until(end))))); err != nil {
			return err
		}
	}
	last, ready, err := r.sample(ctx)
	if err != nil {
		return err
	}
	if r.cfg.adaptiveGroup() {
		if err := r.finishDynamicAction(last, ready); err != nil {
			return err
		}
	}
	if last.TaskQuality == nil {
		return fmt.Errorf("formal scheduled-arrival cohort is missing")
	}
	r.result.Quality = *last.TaskQuality
	if r.cfg.ComparisonID != "" && last.TaskQuality.Expected != r.result.FormalRequests {
		return fmt.Errorf("formal request cohort differs from the sealed trace")
	}
	r.result.WindowStartedAt, r.result.WindowEndedAt = baseline.StartedAt, last.At
	r.result.AcquisitionBoundary = &FixedLoadWindowBoundary{
		Version: "fixed-load-acquisition-boundary-v1", BaselineCompletedAt: baseline.At,
		FinalSampleStartedAt: last.StartedAt,
	}
	r.result.SLOPass = r.qualityPass(*last.TaskQuality)
	r.result.ChainPass = ready && !r.result.ConvergedAt.IsZero()
	if r.cfg.adaptiveGroup() {
		r.result.ChainPass = r.result.ChainPass && r.dynamicPending == nil &&
			!slices.ContainsFunc(r.result.Actions, func(a FixedLoadDynamicAction) bool { return a.Status != "completed" })
	}
	if last.TaskQuality.Pending != 0 || last.Inflight != 0 {
		r.result.EnergyIssues = append(r.result.EnergyIssues, "requests remain after fixed drain window")
	}
	for _, uuid := range r.gpuInventory() {
		r.result.FixedPoolEnergyJ += last.EnergyJ[uuid] - baseline.EnergyJ[uuid]
	}
	resident, energyErr := MeasureFixedLoadResidentEnergy(r.residentSamples, r.gpuInventory(), r.cfg.Protocol)
	if energyErr != nil {
		r.result.EnergyIssues = append(r.result.EnergyIssues, energyErr.Error())
	} else {
		r.result.ReplicaGPUEnergy = resident
		for _, gpu := range resident {
			r.result.EnergyLowerJ += gpu.LowerJ
			r.result.EnergyUpperJ += gpu.UpperJ
		}
		r.result.EnergyJ = (r.result.EnergyLowerJ + r.result.EnergyUpperJ) / 2
	}
	baselines := slices.Clone(baseline.Pods)
	for _, entry := range r.entries {
		baselines = append(baselines, entry.Pod)
	}
	slices.SortFunc(baselines, func(a, b FixedLoadLivePod) int { return strings.Compare(a.UID, b.UID) })
	for _, p := range baselines {
		final, exited := r.exits[p.UID]
		end := final.Pod
		if !exited {
			index := slices.IndexFunc(last.Pods, func(v FixedLoadLivePod) bool {
				return v.UID == p.UID && v.Container == p.Container && v.BootID == p.BootID
			})
			if index < 0 || last.Pods[index].MetricError != "" {
				r.result.EnergyIssues = append(r.result.EnergyIssues, "missing final lifecycle: "+p.UID)
				continue
			}
			end = last.Pods[index]
		}
		delta := end.Tokens - p.Tokens
		if delta < 0 || end.Container != p.Container || end.BootID != p.BootID {
			r.result.EnergyIssues = append(r.result.EnergyIssues, "token counter reset: "+p.UID)
			continue
		}
		r.result.ServerTokens += delta
		r.result.TokenLifecycles = append(r.result.TokenLifecycles, FixedLoadLiveTokenDelta{
			UID: p.UID, Container: p.Container, BootID: p.BootID, Baseline: p.Tokens, Final: end.Tokens,
			Delta: delta, Exited: exited, SnapshotSHA256: final.SnapshotSHA256, EntrySHA256: r.entries[p.UID].SnapshotSHA256})
	}
	r.reconcileDeletingMetricMissing()
	slices.Sort(r.result.EnergyIssues)
	r.result.EnergyIssues = slices.Compact(r.result.EnergyIssues)
	r.result.EnergyValid = len(r.result.EnergyIssues) == 0 && r.result.ServerTokens > 0 &&
		finite(r.result.EnergyJ) && r.result.EnergyJ > 0
	if r.result.EnergyValid {
		ratio := r.result.EnergyJ / r.result.ServerTokens
		r.result.JoulesPerToken = &ratio
	}
	return r.event("verified", r.result)
}

func (r *fixedLoadLiveRun) decideAndExecute(ctx context.Context, baseline FixedLoadLiveSample, stop time.Time) error {
	request := r.cfg.Request
	request.TraceID = baseline.TraceID
	if r.cfg.RebindingPolicy == fixedLoadGPUClassPolicy {
		request.DeploymentBinding = &r.cfg.Binding
	}
	request.Observation = FixedLoadObservation{SourceMode: "live", T0: r.result.T0,
		StableSince: baseline.Quality.BeginAt, SteadyConfirmedAt: baseline.At, ObservedAt: time.Now().UTC(),
		TargetUID: request.Target.UID, WorkloadDigest: r.profile.WorkloadDigest, GPUUUIDs: r.gpuInventory(),
		QPS: request.QPS, Desired: r.target, Actual: r.target, Ready: r.target, Available: r.target,
		Endpoints: r.target, SteadyPass: true, QueuesStable: true, CountersComplete: true, NoRestarts: true}
	if r.cfg.RebindingPolicy == fixedLoadGPUClassPolicy {
		if err := r.event("decision-input", request); err != nil {
			return err
		}
	}
	decision, err := DecideFixedLoad(r.profile, request, time.Now)
	if err != nil {
		return err
	}
	r.result.Decision = &decision
	if err := r.event("decision", decision); err != nil {
		return err
	}
	if decision.Outcome != "hold" && decision.Outcome != "scale-down" {
		return fmt.Errorf("live decision refused: %s", decision.Reason)
	}
	replayed, err := DecideFixedLoad(r.profile, request, fixedLoadReplayClock(decision.DecisionStartedAt, decision.DecisionCompletedAt))
	if err != nil || replayed.Digest != decision.Digest || time.Now().After(stop) {
		return fmt.Errorf("immutable proposal/decision timing approval gate failed")
	}
	fresh, ready, err := r.sample(ctx)
	if err != nil || !ready || !fresh.QueuesStable || !r.qualityPass(fresh.Quality) ||
		time.Since(request.Observation.ObservedAt) > time.Duration(request.MaxObservationAge) {
		return fmt.Errorf("fresh automatic approval gate failed: %v", err)
	}
	r.result.ApprovedAt = time.Now().UTC()
	if err := r.event("approved", map[string]any{"decisionDigest": decision.Digest, "requestDigest": decision.RequestDigest,
		"targetUID": request.Target.UID, "templateDigest": r.template, "profileDigest": r.profile.Digest,
		"approvedAt": r.result.ApprovedAt, "expiresAt": stop, "purpose": "authorized-reference-experiment-only"}); err != nil {
		return err
	}
	if err := r.scale(ctx, "execute", decision.TargetReplicas); err != nil {
		return err
	}
	r.target = decision.TargetReplicas
	return nil
}

// RunFixedLoadLive coordinates P/F/native-K. Go Scale writes prepare the target or execute P.
func RunFixedLoadLive(ctx context.Context, cfg FixedLoadLiveConfig, output string, client kubernetes.Interface, driver FixedLoadLiveDriver) (result FixedLoadLiveResult, runErr error) {
	result = FixedLoadLiveResult{SourceMode: "live", Phase: "preflight", Output: output,
		EnergyScope: FixedLoadResidentEnergyScope,
		Group:       cfg.group(), ComparisonID: cfg.ComparisonID,
		Limitations: []string{"resident-active profile is an experimental reference, not a confirmed release/transition model",
			"no paired baseline: energy savings cannot be concluded",
			"acquisition-time bounds only; exporter source timestamps are unavailable",
			"target GPU residency is checkpoint-sampled; energy is a midpoint estimate with conditional allocation/source-age bounds, not exact event-time attribution",
			"forced termination, missing final proof or lost exit acknowledgement invalidate the run; client usage is not substituted"}}
	p, err := cfg.Validate()
	if err != nil {
		return result, err
	}
	if client == nil || driver == nil {
		return result, fmt.Errorf("live Kubernetes client and sensor/load driver are required")
	}
	inventory, err := cfg.liveGPUInventory(p)
	if err != nil {
		return result, err
	}
	result.GPUUUIDs = slices.Clone(inventory)
	if cfg.RebindingPolicy == fixedLoadGPUClassPolicy {
		result.ReferenceGPUUUIDs = slices.Clone(p.GPUUUIDs)
		result.GPUReusePolicy = cfg.RebindingPolicy
		result.Limitations = append(result.Limitations, "historical UUIDs identify calibration evidence only; equivalent-class replacement GPUs use fresh live metering, not identical-energy or universal-capacity claims")
	}
	if cfg.ComparisonID != "" {
		common := cfg
		common.Group, common.ValidUntil = "", time.Time{}
		common.Request.RunID, common.Request.TraceID = "", ""
		common.Request.Observation = FixedLoadObservation{}
		result.ComparisonDigest, err = cycleDigest(common)
		if err != nil {
			return result, err
		}
		result.Limitations[1] = "one sealed formal trace; pre-t0 in-flight requests and non-atomic acquisition boundaries remain"
	}
	if err := os.Mkdir(output, 0700); err != nil {
		return result, err
	}
	if err := writeOfflineAgentJSON(filepath.Join(output, "input.json"), cfg); err != nil {
		return result, err
	}
	ledger, err := OpenLedger(filepath.Join(output, "ledger.db"))
	if err != nil {
		return result, err
	}
	defer ledger.Close()
	meterObs, err := cfg.newMeterObserver()
	if err != nil {
		return result, err
	}
	if meterObs != nil {
		result.MeterSource = "cpca-meter:" + cfg.Meter.MeterID + "/" + cfg.Meter.ScopeID
	}
	run := &fixedLoadLiveRun{cfg: cfg, profile: p, gpuUUIDs: inventory, client: client, driver: driver, meter: meterObs, ledger: ledger,
		result: &result, target: cfg.Request.InitialReplicas}
	defer func() {
		if runErr != nil {
			result.Error = runErr.Error()
			result.ChainPass = false
		}
		if err := writeOfflineAgentJSON(filepath.Join(output, "summary.json"), result); err != nil {
			runErr = errors.Join(runErr, err)
		}
	}()
	d, err := run.deployment(ctx)
	if err != nil {
		return result, err
	}
	result.TemplateDigest = run.template
	if *d.Spec.Replicas < 1 || int(*d.Spec.Replicas) > cfg.MaxReplicas {
		return result, fmt.Errorf("current replicas are outside the live grant")
	}
	lease, err := acquireFixedLoadLiveLease(ctx, client, cfg)
	if err != nil {
		return result, err
	}
	run.lease = lease
	defer func() { lease.close(result.CleanupComplete) }()
	result.InitialReplicasSeen = int(*d.Spec.Replicas)
	run.target = result.InitialReplicasSeen
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.Protocol.ResultTimeout)+time.Duration(cfg.Request.ActionTimeout))
		defer cancel()
		nativeErr := run.freezeNative(cleanup)
		stopErr := driver.Call(cleanup, "finish", nil, nil)
		scopeErr := lease.check(cleanup)
		if run.writeUnknown {
			scopeErr = errors.Join(scopeErr, fmt.Errorf("unresolved scale write; Lease retained for reconciliation"))
		}
		final, readErr := run.deployment(cleanup)
		if readErr == nil {
			result.FinalReplicas = int(*final.Spec.Replicas)
			result.FinalReadyReplicas = int(final.Status.ReadyReplicas)
			if result.FinalReplicas != run.target {
				readErr = fmt.Errorf("final replicas differ from the last reconciled execution state")
			}
		}
		cleanupErr := errors.Join(nativeErr, stopErr, scopeErr, readErr)
		result.CleanupComplete = cleanupErr == nil
		runErr = errors.Join(runErr, cleanupErr)
		if err := run.event("finished", map[string]any{"completionPolicy": "keep-final",
			"finalReplicas": result.FinalReplicas, "finalReadyReplicas": result.FinalReadyReplicas,
			"cleanupComplete": result.CleanupComplete, "cleanupError": errorText(cleanupErr)}); err != nil {
			result.CleanupComplete = false
			runErr = errors.Join(runErr, err)
		}
	}()
	if err := writeOfflineAgentJSON(filepath.Join(output, "owner.json"), fixedLoadOwner(driver, lease.owner)); err != nil {
		return result, err
	}
	d, err = run.deployment(ctx)
	if err != nil {
		return result, err
	}
	if *d.Spec.Replicas < 1 || int(*d.Spec.Replicas) > cfg.MaxReplicas {
		return result, fmt.Errorf("current replicas changed outside the live grant")
	}
	result.InitialReplicasSeen = int(*d.Spec.Replicas)
	run.target = result.InitialReplicasSeen
	init := map[string]any{"config": cfg, "gpuUUIDs": inventory, "output": output,
		"initialReplicas": result.InitialReplicasSeen, "leaseOwner": lease.owner}
	if isFixedLoadBenchmarkVersion(p.Version) {
		init["benchmark"] = p.Benchmark.Identity
	}
	if err := driver.Call(ctx, "init", init, nil); err != nil {
		return result, err
	}
	runErr = run.run(ctx)
	return result, runErr
}

func (r *fixedLoadLiveRun) reconcileDeletingMetricMissing() {
	for uid := range r.deletingMetricMissing {
		if _, exited := r.exits[uid]; !exited {
			r.result.EnergyIssues = append(r.result.EnergyIssues, "missing Pod counters: "+uid)
		}
	}
}
