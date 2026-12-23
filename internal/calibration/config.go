package calibration

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
	"k8s.io/apimachinery/pkg/api/resource"
)

// CalibrationVersion identifies the independent calibration protocol.
const CalibrationVersion = "energyops-calibration-v1"

// CalibrationConfig describes calibration inputs without enabling an executor.
type CalibrationConfig struct {
	Version           string               `yaml:"version" json:"version"`
	ExperimentID      string               `yaml:"experimentID" json:"experimentID"`
	RunID             string               `yaml:"runID" json:"runID"`
	Source            string               `yaml:"source" json:"source"`
	Identity          CalibrationIdentity  `yaml:"identity" json:"identity"`
	RequestedReplicas int                  `yaml:"requestedReplicas" json:"requestedReplicas"`
	Replicas          []int                `yaml:"replicas" json:"replicas"`
	Load              CalibrationLoad      `yaml:"load" json:"load"`
	Capacity          CalibrationCapacity  `yaml:"capacity" json:"capacity"`
	Protocol          CalibrationProtocol  `yaml:"protocol" json:"protocol"`
	SLO               CalibrationSLO       `yaml:"slo" json:"slo"`
	Admission         CalibrationAdmission `yaml:"admission" json:"admission"`
	Execution         CalibrationExecution `yaml:"execution" json:"execution"`
	EvidenceDirectory string               `yaml:"evidenceDirectory" json:"evidenceDirectory"`
}

// CalibrationIdentity binds evidence to model, task, deployment and accounting conditions.
type CalibrationIdentity struct {
	Model                string            `yaml:"model" json:"model"`
	Revision             string            `yaml:"revision" json:"revision"`
	ServedModel          string            `yaml:"servedModel" json:"servedModel"`
	Runtime              string            `yaml:"runtime" json:"runtime"`
	RuntimeImage         string            `yaml:"runtimeImage" json:"runtimeImage"`
	TaskDigest           string            `yaml:"taskDigest" json:"taskDigest"`
	RequestDigest        string            `yaml:"requestDigest" json:"requestDigest"`
	TokenizerDigest      string            `yaml:"tokenizerDigest" json:"tokenizerDigest"`
	TemplateDigest       string            `yaml:"templateDigest" json:"templateDigest"`
	RoutingDigest        string            `yaml:"routingDigest" json:"routingDigest"`
	ClusterID            string            `yaml:"clusterID" json:"clusterID"`
	Namespace            string            `yaml:"namespace" json:"namespace"`
	Deployment           string            `yaml:"deployment" json:"deployment"`
	TargetUID            string            `yaml:"targetUID" json:"targetUID"`
	Hardware             string            `yaml:"hardware" json:"hardware"`
	DeploymentSpecDigest string            `yaml:"deploymentSpecDigest" json:"deploymentSpecDigest"`
	Resources            map[string]string `yaml:"resources" json:"resources"`
	GPUResource          string            `yaml:"gpuResource" json:"gpuResource"`
	GPUsPerReplica       int               `yaml:"gpusPerReplica" json:"gpusPerReplica"`
	GPUUUIDs             []string          `yaml:"gpuUUIDs" json:"gpuUUIDs"`
	EnergySource         string            `yaml:"energySource" json:"energySource"`
	TokenSource          string            `yaml:"tokenSource" json:"tokenSource"`
}

// CalibrationLoad selects explicit QPS or capacity-interval points.
type CalibrationLoad struct {
	Mode              string    `yaml:"mode" json:"mode"`
	QPS               []float64 `yaml:"qps" json:"qps"`
	Quantiles         []float64 `yaml:"quantiles" json:"quantiles"`
	IncludeBoundaries bool      `yaml:"includeBoundaries" json:"includeBoundaries"`
	Resolution        float64   `yaml:"resolution" json:"resolution"`
	Rounding          string    `yaml:"rounding" json:"rounding"`
	MaxCells          int       `yaml:"maxCells" json:"maxCells"`
	Order             string    `yaml:"order" json:"order"`
	Seed              int64     `yaml:"seed" json:"seed"`
}

// CalibrationEvidenceRef names immutable evidence, not proof of its validity.
type CalibrationEvidenceRef struct {
	ID     string `yaml:"id" json:"id"`
	SHA256 string `yaml:"sha256" json:"sha256"`
}

// CalibrationCapacity keeps explicit import and exploration modes separate.
type CalibrationCapacity struct {
	Mode               string                   `yaml:"mode" json:"mode"`
	Evidence           []CalibrationEvidenceRef `yaml:"evidence" json:"evidence"`
	Explore            *CalibrationExplore      `yaml:"explore" json:"explore"`
	MaxReferenceGapQPS float64                  `yaml:"maxReferenceGapQPS" json:"maxReferenceGapQPS"`
	MaxSupportedQPS    float64                  `yaml:"maxSupportedQPS" json:"maxSupportedQPS,omitempty"`
}

// CalibrationExplore bounds finite-duration capacity attempts.
type CalibrationExplore struct {
	MinQPS         float64  `yaml:"minQPS" json:"minQPS"`
	MaxQPS         float64  `yaml:"maxQPS" json:"maxQPS"`
	StepQPS        float64  `yaml:"stepQPS" json:"stepQPS"`
	Duration       Duration `yaml:"duration" json:"duration"`
	Repeats        int      `yaml:"repeats" json:"repeats"`
	MaxAttempts    int      `yaml:"maxAttempts" json:"maxAttempts"`
	Budget         Duration `yaml:"budget" json:"budget"`
	OnFailure      string   `yaml:"onFailure" json:"onFailure"`
	OnInconclusive string   `yaml:"onInconclusive" json:"onInconclusive"`
}

// CalibrationProtocol specifies preparation, steady gating and measurement.
// Durations use YAML duration strings and integer nanoseconds in JSON evidence.
type CalibrationProtocol struct {
	PreparationTimeout Duration `yaml:"preparationTimeout" json:"preparationTimeout"`
	ReadyTimeout       Duration `yaml:"readyTimeout" json:"readyTimeout"`
	WarmupTimeout      Duration `yaml:"warmupTimeout" json:"warmupTimeout"`
	WarmupRequests     int      `yaml:"warmupRequests" json:"warmupRequests"`
	WarmupConcurrency  int      `yaml:"warmupConcurrency" json:"warmupConcurrency"`
	SteadyWindow       Duration `yaml:"steadyWindow" json:"steadyWindow"`
	QueueBlocks        int      `yaml:"queueBlocks" json:"queueBlocks"`
	MaxQueueGrowth     float64  `yaml:"maxQueueGrowth" json:"maxQueueGrowth"`
	ResultTimeout      Duration `yaml:"resultTimeout" json:"resultTimeout"`
	Measurement        Duration `yaml:"measurement" json:"measurement"`
	Drain              Duration `yaml:"drain" json:"drain"`
	SampleInterval     Duration `yaml:"sampleInterval" json:"sampleInterval"`
	MaxSourceAge       Duration `yaml:"maxSourceAge" json:"maxSourceAge"`
	MaxReadSkew        Duration `yaml:"maxReadSkew" json:"maxReadSkew"`
	RequestTimeout     Duration `yaml:"requestTimeout" json:"requestTimeout"`
	MaxInflight        int      `yaml:"maxInflight" json:"maxInflight"`
	MaxSendLag         Duration `yaml:"maxSendLag" json:"maxSendLag"`
	MaxTemperatureC    float64  `yaml:"maxTemperatureC" json:"maxTemperatureC"`
	Repeats            int      `yaml:"repeats" json:"repeats"`
}

// CalibrationSLO describes rolling request-quality requirements.
type CalibrationSLO struct {
	TTFTP99MaxMS      float64  `yaml:"ttftP99MaxMs" json:"ttftP99MaxMs"`
	TPOTP99MaxMS      float64  `yaml:"tpotP99MaxMs" json:"tpotP99MaxMs"`
	MinCompletionRate float64  `yaml:"minCompletionRate" json:"minCompletionRate"`
	MinGoodputRate    float64  `yaml:"minGoodputRate" json:"minGoodputRate"`
	Window            Duration `yaml:"window" json:"window"`
	Step              Duration `yaml:"step" json:"step"`
	MinRequests       int      `yaml:"minRequests" json:"minRequests"`
}

// CalibrationAdmission permits evidence-backed preparation only, never runtime scaling.
type CalibrationAdmission struct {
	Enabled        bool                     `yaml:"enabled" json:"enabled"`
	CandidateOrder []int                    `yaml:"candidateOrder" json:"candidateOrder"`
	CapacityRefs   []CalibrationEvidenceRef `yaml:"capacityRefs" json:"capacityRefs"`
}

// CalibrationExecution declares requested authority; adapters must verify it at runtime.
type CalibrationExecution struct {
	Enabled         bool      `yaml:"enabled" json:"enabled"`
	AuthorityRef    string    `yaml:"authorityRef" json:"authorityRef"`
	ApprovalRef     string    `yaml:"approvalRef" json:"approvalRef"`
	ValidUntil      time.Time `yaml:"validUntil" json:"validUntil"`
	AllowedReplicas []int     `yaml:"allowedReplicas" json:"allowedReplicas"`
	RestoreReplicas int       `yaml:"restoreReplicas" json:"restoreReplicas"`
}

// LoadCalibrationConfig reads an independent, strict YAML config without external calls.
func LoadCalibrationConfig(path string) (CalibrationConfig, error) {
	file, err := os.Open(path)
	if err != nil {
		return CalibrationConfig{}, fmt.Errorf("open calibration config: %w", err)
	}
	defer file.Close()
	return ReadCalibrationConfig(file)
}

// ReadCalibrationConfig rejects unknown fields, extra documents and invalid inputs.
func ReadCalibrationConfig(reader io.Reader) (CalibrationConfig, error) {
	var cfg CalibrationConfig
	decoder := yaml.NewDecoder(reader)
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return CalibrationConfig{}, fmt.Errorf("decode calibration config: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return CalibrationConfig{}, fmt.Errorf("calibration config must contain exactly one YAML document")
	}
	if err := cfg.Validate(); err != nil {
		return CalibrationConfig{}, err
	}
	return cfg, nil
}

// Validate checks declared conditions only; it neither grants authority nor verifies live evidence.
func (c CalibrationConfig) Validate() error {
	var problems []error
	require := func(ok bool, message string) {
		if !ok {
			problems = append(problems, errors.New(message))
		}
	}
	text := func(value string) bool { return value != "" && strings.TrimSpace(value) == value }
	require(c.Version == CalibrationVersion, "unsupported calibration version")
	require(text(c.ExperimentID) && text(c.RunID), "experimentID and runID are required without surrounding whitespace")
	require(c.Source == "simulation" || c.Source == "live", "source must be simulation or live")
	i := c.Identity
	for name, value := range map[string]string{
		"model": i.Model, "revision": i.Revision, "servedModel": i.ServedModel,
		"runtime": i.Runtime, "runtimeImage": i.RuntimeImage,
		"clusterID": i.ClusterID, "namespace": i.Namespace, "deployment": i.Deployment,
		"targetUID": i.TargetUID, "hardware": i.Hardware,
		"energySource": i.EnergySource, "tokenSource": i.TokenSource,
	} {
		require(text(value), "identity."+name+" is required without surrounding whitespace")
	}
	for name, digest := range map[string]string{
		"taskDigest": i.TaskDigest, "requestDigest": i.RequestDigest, "tokenizerDigest": i.TokenizerDigest,
		"templateDigest": i.TemplateDigest, "routingDigest": i.RoutingDigest, "deploymentSpecDigest": i.DeploymentSpecDigest,
	} {
		require(validSHA256(digest), "identity."+name+" must be a lowercase SHA256 hex digest")
	}
	require(len(i.Resources) > 0, "identity.resources must describe per-replica resources")
	for key, value := range i.Resources {
		require(text(key) && text(value), "resource names and values cannot be blank or contain surrounding whitespace")
		quantity, err := resource.ParseQuantity(value)
		require(err == nil && quantity.Sign() > 0, "identity.resources."+key+" must be a positive Kubernetes quantity")
	}
	require(i.GPUsPerReplica > 0, "gpusPerReplica must be positive")
	gpuQuantity, gpuErr := resource.ParseQuantity(i.Resources[i.GPUResource])
	require(text(i.GPUResource) && gpuErr == nil &&
		gpuQuantity.Cmp(*resource.NewQuantity(int64(i.GPUsPerReplica), resource.DecimalSI)) == 0,
		"gpuResource must name a resource quantity equal to gpusPerReplica")
	require(calibrationUniqueStrings(i.GPUUUIDs), "gpuUUIDs must be nonempty and distinct without surrounding whitespace")
	require(calibrationUniqueReplicas(c.Replicas), "replicas must be nonempty, positive and distinct")
	require(c.RequestedReplicas > 0 && slices.Contains(c.Replicas, c.RequestedReplicas), "requestedReplicas must belong to replicas")
	for _, replicas := range c.Replicas {
		require(i.GPUsPerReplica > 0 && replicas <= len(i.GPUUUIDs)/max(1, i.GPUsPerReplica),
			fmt.Sprintf("replicas=%d exceeds the declared GPU pool", replicas))
	}
	switch c.Load.Mode {
	case "explicit":
		require(len(c.Load.QPS) > 0 && len(c.Load.Quantiles) == 0 && !c.Load.IncludeBoundaries,
			"explicit load requires qps and cannot specify quantiles or boundaries")
	case "capacity-intervals":
		require(len(c.Load.QPS) == 0 && (len(c.Load.Quantiles) > 0 || c.Load.IncludeBoundaries),
			"capacity-intervals requires quantiles or boundaries and cannot specify qps")
	default:
		require(false, "load.mode must be explicit or capacity-intervals")
	}
	for _, qps := range c.Load.QPS {
		require(finite(qps) && qps > 0, "qps must be finite and positive")
	}
	for _, quantile := range c.Load.Quantiles {
		require(finite(quantile) && quantile > 0 && quantile < 1, "quantiles must lie strictly inside (0,1)")
	}
	require(finite(c.Load.Resolution) && c.Load.Resolution > 0, "load.resolution must be finite and positive")
	require(c.Load.Rounding == "" || c.Load.Rounding == "floor" || c.Load.Rounding == "nearest" || c.Load.Rounding == "ceil",
		"load.rounding must be floor, nearest or ceil (empty means floor)")
	require(c.Load.MaxCells >= 0, "load.maxCells cannot be negative (zero means no configured limit)")
	require(finite(c.Capacity.MaxReferenceGapQPS) && c.Capacity.MaxReferenceGapQPS >= 0,
		"capacity.maxReferenceGapQPS must be finite and nonnegative (zero means exact lookup only)")
	require(finite(c.Capacity.MaxSupportedQPS) && c.Capacity.MaxSupportedQPS >= 0,
		"capacity.maxSupportedQPS must be finite and nonnegative (zero means no additional configured ceiling)")
	require(c.Load.Order == "rotate" || c.Load.Order == "random", "load.order must be rotate or random")
	switch c.Capacity.Mode {
	case "import":
		require(calibrationValidRefs(c.Capacity.Evidence), "capacity import requires distinct evidence IDs and SHA256 digests")
		require(c.Capacity.Explore == nil, "capacity import cannot specify explore")
	case "explore":
		require(len(c.Capacity.Evidence) == 0 && c.Capacity.Explore != nil, "capacity explore requires explore settings, not imported evidence")
		if e := c.Capacity.Explore; e != nil {
			require(finite(e.MinQPS) && finite(e.MaxQPS) && finite(e.StepQPS) &&
				e.MinQPS > 0 && e.MaxQPS >= e.MinQPS && e.StepQPS > 0 &&
				(e.MinQPS == e.MaxQPS || e.MinQPS+e.StepQPS > e.MinQPS),
				"capacity exploration requires finite positive bounds and a progressing step")
			require(e.Duration > 0 && e.Repeats > 0 && e.MaxAttempts > 0 && e.Budget > 0,
				"capacity exploration duration, repeats, attempt budget and time budget must be positive")
			require((e.OnFailure == "stop" || e.OnFailure == "continue") &&
				(e.OnInconclusive == "stop" || e.OnInconclusive == "continue"),
				"capacity failure and inconclusive policies must be stop or continue")
		}
	default:
		require(false, "capacity.mode must be import or explore")
	}
	p := c.Protocol
	for name, duration := range map[string]Duration{
		"preparationTimeout": p.PreparationTimeout, "readyTimeout": p.ReadyTimeout,
		"warmupTimeout": p.WarmupTimeout, "steadyWindow": p.SteadyWindow, "resultTimeout": p.ResultTimeout,
		"measurement": p.Measurement, "drain": p.Drain, "sampleInterval": p.SampleInterval,
		"maxSourceAge": p.MaxSourceAge, "maxReadSkew": p.MaxReadSkew, "requestTimeout": p.RequestTimeout,
		"maxSendLag": p.MaxSendLag, "slo.window": c.SLO.Window, "slo.step": c.SLO.Step,
	} {
		require(duration > 0, name+" must be positive")
	}
	require(p.ReadyTimeout <= p.PreparationTimeout && p.WarmupTimeout <= p.PreparationTimeout &&
		p.SteadyWindow <= p.PreparationTimeout && p.ResultTimeout <= p.PreparationTimeout,
		"preparation sub-deadlines cannot exceed preparationTimeout")
	require(p.SampleInterval <= p.SteadyWindow && p.SampleInterval <= p.Measurement &&
		p.QueueBlocks > 0 && p.SteadyWindow/max(1, Duration(p.QueueBlocks)) >= p.SampleInterval,
		"steady queue blocks and measurement must accommodate the sample interval")
	require(c.SLO.Step <= c.SLO.Window && c.SLO.Window <= p.SteadyWindow && c.SLO.Window <= p.Measurement,
		"SLO step/window must fit the steady and measurement windows")
	require(p.WarmupRequests > 0 && p.WarmupConcurrency > 0 && p.MaxInflight > 0 && p.Repeats > 0 && c.SLO.MinRequests > 0,
		"warmup requests/concurrency, maxInflight, repeats and SLO minimum requests must be positive")
	require(finite(p.MaxQueueGrowth) && p.MaxQueueGrowth >= 0 && finite(p.MaxTemperatureC) && p.MaxTemperatureC > 0,
		"queue growth must be finite and nonnegative; temperature limit must be finite and positive")
	require(finite(c.SLO.TTFTP99MaxMS) && c.SLO.TTFTP99MaxMS > 0 &&
		finite(c.SLO.TPOTP99MaxMS) && c.SLO.TPOTP99MaxMS > 0, "SLO latency limits must be finite and positive")
	for _, rate := range []float64{c.SLO.MinCompletionRate, c.SLO.MinGoodputRate} {
		require(finite(rate) && rate > 0 && rate <= 1, "SLO rates must lie in (0,1]")
	}
	if a := c.Admission; a.Enabled {
		require(calibrationUniqueReplicas(a.CandidateOrder) && calibrationValidRefs(a.CapacityRefs),
			"admission requires distinct positive candidates and capacity evidence references; probing is unsupported")
		for _, replicas := range a.CandidateOrder {
			require(slices.Contains(c.Replicas, replicas), "admission candidates must belong to replicas")
		}
	} else {
		require(len(a.CandidateOrder) == 0 && len(a.CapacityRefs) == 0, "disabled admission cannot specify candidates or evidence")
	}
	if e := c.Execution; e.Enabled {
		require(c.Source == "live" && text(e.AuthorityRef) && text(e.ApprovalRef) && !e.ValidUntil.IsZero(),
			"execution requires live source, authority/approval references and an expiry; adapters must verify them")
		require(calibrationUniqueReplicas(e.AllowedReplicas) && slices.Contains(e.AllowedReplicas, e.RestoreReplicas),
			"execution requires distinct positive authorized replicas including restoreReplicas")
		require(i.GPUsPerReplica > 0 && e.RestoreReplicas <= len(i.GPUUUIDs)/max(1, i.GPUsPerReplica),
			"restoreReplicas exceeds the declared GPU pool")
		for _, replicas := range c.Replicas {
			require(slices.Contains(e.AllowedReplicas, replicas), "replica candidates must be within declared execution authority")
		}
	} else {
		require(e.AuthorityRef == "" && e.ApprovalRef == "" && e.ValidUntil.IsZero() &&
			len(e.AllowedReplicas) == 0 && e.RestoreReplicas == 0, "disabled execution cannot contain authority settings")
	}
	require(text(c.EvidenceDirectory), "evidenceDirectory is required")
	return errors.Join(problems...)
}

// ConditionDigest binds comparable conditions, excluding replica/QPS selection and run metadata.
func (c CalibrationConfig) ConditionDigest() (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	identity := c.Identity
	identity.GPUUUIDs = slices.Sorted(slices.Values(identity.GPUUUIDs))
	return cycleDigest(struct {
		Version  string              `json:"version"`
		Identity CalibrationIdentity `json:"identity"`
		Protocol CalibrationProtocol `json:"protocol"`
		SLO      CalibrationSLO      `json:"slo"`
	}{c.Version, identity, c.Protocol, c.SLO})
}

// Digest hashes effective inputs; candidate order is preserved only where semantically ordered.
func (c CalibrationConfig) Digest() (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	c.Identity.GPUUUIDs = slices.Sorted(slices.Values(c.Identity.GPUUUIDs))
	c.Replicas = slices.Sorted(slices.Values(c.Replicas))
	c.Load.QPS = slices.Sorted(slices.Values(c.Load.QPS))
	c.Load.Quantiles = slices.Sorted(slices.Values(c.Load.Quantiles))
	c.Execution.AllowedReplicas = slices.Sorted(slices.Values(c.Execution.AllowedReplicas))
	c.Capacity.Evidence = append([]CalibrationEvidenceRef(nil), c.Capacity.Evidence...)
	c.Admission.CapacityRefs = append([]CalibrationEvidenceRef(nil), c.Admission.CapacityRefs...)
	if len(c.Admission.CandidateOrder) == 0 {
		c.Admission.CandidateOrder = nil
	}
	byID := func(a, b CalibrationEvidenceRef) int { return strings.Compare(a.ID, b.ID) }
	slices.SortFunc(c.Capacity.Evidence, byID)
	slices.SortFunc(c.Admission.CapacityRefs, byID)
	c.EvidenceDirectory = ""
	if c.Load.Rounding == "" {
		c.Load.Rounding = "floor"
	}
	c.Execution.ValidUntil = c.Execution.ValidUntil.UTC()
	return cycleDigest(c)
}

func calibrationUniqueReplicas(values []int) bool {
	if len(values) == 0 {
		return false
	}
	seen := make(map[int]bool, len(values))
	for _, value := range values {
		if value <= 0 || seen[value] {
			return false
		}
		seen[value] = true
	}
	return true
}

func calibrationUniqueStrings(values []string) bool {
	if len(values) == 0 {
		return false
	}
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		if value == "" || strings.TrimSpace(value) != value || seen[value] {
			return false
		}
		seen[value] = true
	}
	return true
}

func calibrationValidRefs(refs []CalibrationEvidenceRef) bool {
	ids := make([]string, 0, len(refs))
	for _, ref := range refs {
		if !validSHA256(ref.SHA256) {
			return false
		}
		ids = append(ids, ref.ID)
	}
	return calibrationUniqueStrings(ids)
}
