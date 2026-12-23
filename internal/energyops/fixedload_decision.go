package energyops

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

const (
	fixedLoadReferenceMode  = "fixed-load-reference-v1"
	fixedLoadCapacityPolicy = "capacity-min-replicas"
)

// FixedLoadTarget identifies one deployment, independently of its namespace peers.
type FixedLoadTarget struct {
	ClusterID string `json:"clusterID"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
}

// FixedLoadObservation records a supplied steady-state snapshot, not a live steady gate.
type FixedLoadObservation struct {
	SourceMode        string    `json:"sourceMode"`
	T0                time.Time `json:"t0"`
	StableSince       time.Time `json:"stableSince"`
	SteadyConfirmedAt time.Time `json:"steadyConfirmedAt"`
	ObservedAt        time.Time `json:"observedAt"`
	TargetUID         string    `json:"targetUID"`
	WorkloadDigest    string    `json:"workloadDigest"`
	GPUUUIDs          []string  `json:"gpuUUIDs"`
	QPS               float64   `json:"qps"`
	Desired           int       `json:"desired"`
	Actual            int       `json:"actual"`
	Ready             int       `json:"ready"`
	Available         int       `json:"available"`
	Endpoints         int       `json:"endpoints"`
	SteadyPass        bool      `json:"steadyPass"`
	QueuesStable      bool      `json:"queuesStable"`
	CountersComplete  bool      `json:"countersComplete"`
	NoRestarts        bool      `json:"noRestarts"`
}

// FixedLoadRequest keeps experiment inputs and policy bounds outside the algorithm.
type FixedLoadRequest struct {
	ExperimentID      string                  `json:"experimentID"`
	RunID             string                  `json:"runID"`
	TraceID           string                  `json:"traceID"`
	Target            FixedLoadTarget         `json:"target"`
	ProfileDigest     string                  `json:"profileDigest"`
	WorkloadDigest    string                  `json:"workloadDigest"`
	InitialReplicas   int                     `json:"initialReplicas"`
	AllowedReplicas   []int                   `json:"allowedReplicas"`
	QPS               float64                 `json:"qps"`
	TaskSeconds       int                     `json:"taskSeconds"`
	DrainSeconds      int                     `json:"drainSeconds"`
	WindowSeconds     int                     `json:"windowSeconds"`
	SelectionPolicy   string                  `json:"selectionPolicy,omitempty"`
	MaxObservationAge Duration                `json:"maxObservationAge"`
	ActionTimeout     Duration                `json:"actionTimeout"`
	Observation       FixedLoadObservation    `json:"observation"`
	DeploymentBinding *CalibrationEvidenceRef `json:"deploymentBinding,omitempty"`
}

// FixedLoadCandidate separates historical reference eligibility from execution authority.
type FixedLoadCandidate struct {
	Replicas    int                    `json:"replicas"`
	CapacityQPS float64                `json:"capacityQps"`
	Eligible    bool                   `json:"eligible"`
	Reason      string                 `json:"reason"`
	Window      *FixedLoadWindow       `json:"window,omitempty"`
	Source      CalibrationEvidenceRef `json:"source"`
}

// FixedLoadDecision selects a measured reference, not a transition or task energy forecast.
type FixedLoadDecision struct {
	TargetSMMHz                 int                     `json:"targetSmMHz,omitempty"`
	FrequencyEvidence           *CalibrationEvidenceRef `json:"frequencyEvidence,omitempty"`
	Version                     string                  `json:"version"`
	Outcome                     string                  `json:"outcome"`
	Reason                      string                  `json:"reason"`
	Message                     string                  `json:"message,omitempty"`
	InitialReplicas             int                     `json:"initialReplicas"`
	TargetReplicas              int                     `json:"targetReplicas"`
	QPS                         float64                 `json:"qps"`
	PredictedQPS                float64                 `json:"predictedQps,omitempty"`
	QPSProtectionMargin         float64                 `json:"qpsProtectionMargin,omitempty"`
	ReferenceQPS                float64                 `json:"referenceQps"`
	SelectionPolicy             string                  `json:"selectionPolicy,omitempty"`
	ProfileDigest               string                  `json:"profileDigest"`
	RequestDigest               string                  `json:"requestDigest"`
	T0                          time.Time               `json:"t0"`
	DecisionStartedAt           time.Time               `json:"decisionStartedAt"`
	DecisionCompletedAt         time.Time               `json:"decisionCompletedAt"`
	RemainingTaskSeconds        float64                 `json:"remainingTaskSeconds"`
	EligibleForAutomaticScaling bool                    `json:"eligibleForAutomaticScaling"`
	Candidates                  []FixedLoadCandidate    `json:"candidates"`
	OptimizerEvidence           json.RawMessage         `json:"optimizerEvidence,omitempty"`
	Limitations                 []string                `json:"limitations"`
	Digest                      string                  `json:"digest"`
}

// DecideFixedLoad compares references; a live observation does not grant execution rights.
func DecideFixedLoad(profile FixedLoadProfile, request FixedLoadRequest, clock func() time.Time) (FixedLoadDecision, error) {
	if clock == nil {
		clock = time.Now
	}
	start := clock().UTC()
	out := FixedLoadDecision{
		Version: fixedLoadReferenceMode, Outcome: "refuse", InitialReplicas: request.InitialReplicas,
		TargetReplicas: request.InitialReplicas, QPS: request.QPS, ProfileDigest: profile.Digest,
		SelectionPolicy: fixedLoadCapacityPolicy,
		T0:              request.Observation.T0, DecisionStartedAt: start,
		Limitations: []string{
			"resident-active measurements provide capacity references; real replica release and transition are not validated",
			"exact-load eligible references rank by measured J/token; otherwise minimum eligible capacity-covered replicas are selected; task savings are not established",
			"mock observation; no live approval or execution authority",
		},
	}
	if request.Observation.SourceMode == "live" {
		out.Limitations[2] = "live experimental observation; execution requires a separate scoped grant"
	}
	if request.DeploymentBinding != nil {
		out.Limitations = append(out.Limitations, "hardware-class transfer uses historical measured references, not a guarantee of identical performance or energy on replacement GPUs; fresh live SLO and metering remain mandatory")
	}
	if profile.Version == fixedLoadConservativeBenchmarkVersion {
		out.Limitations[1] = "exact-QPS rows rank qualified measured J/token; absent rows use the smallest allowed replicas whose confirmed passing lower bound covers the requested QPS, not measured efficiency at that QPS; task savings are not established"
	}
	if err := validateFixedLoadRequest(profile, request); err != nil {
		return out, err
	}
	var err error
	out.RequestDigest, err = cycleDigest(request)
	if err != nil {
		return out, err
	}
	if limitErr := CheckCalibrationLoadLimit(request.QPS, profile.Inputs.MaxSupportedQPS); limitErr != nil {
		out.Reason = "load-exceeds-profile-limit"
		out.Message = limitErr.Error()
	} else if reason := fixedLoadObservationGate(request, start); reason != "" {
		out.Reason = reason
	} else {
		compareFixedLoadCandidates(profile, request, &out)
	}
	out.DecisionCompletedAt = clock().UTC()
	stop := request.Observation.T0.Add(time.Duration(request.TaskSeconds) * time.Second)
	if out.DecisionCompletedAt.Before(start) {
		return out, fmt.Errorf("decision clock moved backwards")
	}
	out.RemainingTaskSeconds = max(0, stop.Sub(out.DecisionCompletedAt).Seconds())
	if out.RemainingTaskSeconds == 0 && out.Reason != "load-exceeds-profile-limit" {
		out.Outcome, out.Reason, out.TargetReplicas = "refuse", "formal-task-window-expired", request.InitialReplicas
	}
	out.Digest, err = cycleDigest(out)
	return out, err
}

func validateFixedLoadRequest(profile FixedLoadProfile, r FixedLoadRequest) error {
	if err := profile.Validate(); err != nil {
		return err
	}
	if r.ProfileDigest != profile.Digest || r.WorkloadDigest != profile.WorkloadDigest {
		return fmt.Errorf("profile seal or workload identity mismatch")
	}
	if r.DeploymentBinding != nil && r.Observation.SourceMode != "live" {
		return fmt.Errorf("hardware-class deployment evidence is only accepted for live observations")
	}
	maxSeconds := int64((time.Duration(1<<63 - 1)) / time.Second)
	if r.ExperimentID == "" || r.RunID == "" || !validSHA256(r.TraceID) ||
		r.Target.ClusterID == "" || r.Target.Namespace == "" || r.Target.Name == "" || r.Target.UID == "" ||
		r.InitialReplicas < 1 || r.InitialReplicas > profile.ResidentReplicas || !slices.Contains(r.AllowedReplicas, r.InitialReplicas) ||
		!finite(r.QPS) || r.QPS <= 0 ||
		r.TaskSeconds <= 0 || r.DrainSeconds < 0 || int64(r.TaskSeconds) > maxSeconds || int64(r.DrainSeconds) > maxSeconds-int64(r.TaskSeconds) ||
		(r.WindowSeconds != r.TaskSeconds && int64(r.WindowSeconds) != int64(r.TaskSeconds)+int64(r.DrainSeconds)) ||
		r.MaxObservationAge <= 0 || r.ActionTimeout <= 0 ||
		(r.SelectionPolicy != "" && r.SelectionPolicy != fixedLoadCapacityPolicy) ||
		(r.Observation.SourceMode != "mock" && r.Observation.SourceMode != "live") {
		return fmt.Errorf("invalid configurable fixed-load inputs or observation source")
	}
	seen := map[int]bool{}
	for _, n := range r.AllowedReplicas {
		if n < 1 || n > profile.ResidentReplicas || seen[n] {
			return fmt.Errorf("duplicate or out-of-pool allowed replica count")
		}
		seen[n] = true
	}
	return nil
}

func fixedLoadObservationGate(r FixedLoadRequest, now time.Time) string {
	o := r.Observation
	if o.T0.IsZero() || o.StableSince.IsZero() || o.SteadyConfirmedAt.IsZero() || o.ObservedAt.IsZero() ||
		!o.StableSince.Before(o.SteadyConfirmedAt) || o.SteadyConfirmedAt.After(o.T0) || o.T0.After(now) ||
		o.ObservedAt.Before(o.T0) || o.ObservedAt.After(now) || now.Sub(o.ObservedAt) > time.Duration(r.MaxObservationAge) {
		return "t0-or-fresh-steady-observation-not-established"
	}
	if o.TargetUID != r.Target.UID || o.WorkloadDigest != r.WorkloadDigest ||
		o.QPS != r.QPS || o.Desired != r.InitialReplicas || o.Actual != r.InitialReplicas ||
		o.Ready != r.InitialReplicas || o.Available != r.InitialReplicas || o.Endpoints != r.InitialReplicas ||
		!o.SteadyPass || !o.QueuesStable || !o.CountersComplete || !o.NoRestarts {
		return "initial-identity-replicas-load-or-steady-gate-failed"
	}
	return ""
}

func compareFixedLoadCandidates(profile FixedLoadProfile, r FixedLoadRequest, out *FixedLoadDecision) {
	inventory, err := fixedLoadDecisionGPUInventory(profile, r, out.DecisionStartedAt)
	if err != nil {
		out.Reason, out.Message = "invalid-hardware-class-deployment-binding", err.Error()
		return
	}
	if !sameFixedLoadPool(inventory, r.Observation.GPUUUIDs) {
		out.Reason = "observation-gpu-pool-mismatch"
		return
	}
	admission := fixedLoadAdmission(profile, r.QPS, r.InitialReplicas)
	if admission.Outcome != "admit" {
		out.Reason, out.Message = admission.Reason, admission.Message
		return
	}
	if admission.TargetReplicas > r.InitialReplicas {
		out.Reason = "initial-capacity-not-covered:pre-t0-admission-required"
		out.Message = admission.Message
		return
	}
	rankByEnergy := false
	for _, cell := range profile.Cells {
		if cell.QPS == r.QPS {
			out.ReferenceQPS = r.QPS
			rankByEnergy = true
			break
		}
	}
	if out.ReferenceQPS == 0 {
		for _, n := range r.AllowedReplicas {
			capacity := profile.CapacityReferences[n]
			if n <= r.InitialReplicas && capacity >= r.QPS &&
				(out.ReferenceQPS == 0 || capacity < out.ReferenceQPS) {
				out.ReferenceQPS = capacity
			}
		}
	}
	if out.ReferenceQPS == 0 {
		out.Reason = "no-upper-reference"
		return
	}
	if r.QPS > profile.CapacityReferences[r.InitialReplicas] || out.ReferenceQPS > profile.CapacityReferences[r.InitialReplicas] {
		out.Reason = "initial-capacity-not-covered:pre-t0-admission-required"
		return
	}
	replicas := slices.Clone(r.AllowedReplicas)
	slices.Sort(replicas)
	best := -1
	for _, n := range replicas {
		candidate := FixedLoadCandidate{Replicas: n, CapacityQPS: profile.CapacityReferences[n], Reason: "nearest-reference-missing-for-this-replica"}
		switch {
		case n > r.InitialReplicas:
			candidate.Reason = "expansion-is-pre-t0-only"
		case r.QPS > candidate.CapacityQPS || out.ReferenceQPS > candidate.CapacityQPS:
			candidate.Reason = "outside-frozen-capacity-reference"
		default:
			referenceQPS := out.ReferenceQPS
			if profile.Version == fixedLoadConservativeBenchmarkVersion && !rankByEnergy {
				referenceQPS = candidate.CapacityQPS
			}
			for _, cell := range profile.Cells {
				if cell.QPS != referenceQPS || cell.ActiveReplicas != n {
					continue
				}
				candidate.Source = cell.Source
				candidate.Reason = "nearest-reference-failed-or-unmeasured"
				if cell.Status != "pass" || !cell.MeasurementValid || !cell.ServicePass || !cell.NoAccumulationObserved {
					break
				}
				candidate.Reason = "objective-window-not-measured"
				for _, w := range cell.Windows {
					if w.Seconds == r.WindowSeconds {
						window := w
						candidate.Window, candidate.Eligible, candidate.Reason = &window, true, "measured-reference-pass"
						break
					}
				}
				break
			}
		}
		out.Candidates = append(out.Candidates, candidate)
		if candidate.Eligible {
			if best == -1 || rankByEnergy &&
				(candidate.Window.JoulesPerToken < out.Candidates[best].Window.JoulesPerToken ||
					candidate.Window.JoulesPerToken == out.Candidates[best].Window.JoulesPerToken && n == r.InitialReplicas) {
				best = len(out.Candidates) - 1
			}
		}
	}
	if best == -1 {
		out.Reason = "no-feasible-measured-reference;do-not-skip-to-farther-success"
		return
	}
	out.TargetReplicas = out.Candidates[best].Replicas
	if profile.Version == fixedLoadConservativeBenchmarkVersion && !rankByEnergy {
		out.ReferenceQPS = out.Candidates[best].CapacityQPS
	}
	out.Outcome = "hold"
	if out.TargetReplicas < r.InitialReplicas {
		out.Outcome = "scale-down"
	}
	out.Reason = "smallest-capacity-covered-measured-reference"
	if rankByEnergy {
		out.Reason = "exact-load-measured-j-per-token-reference"
	}
}
