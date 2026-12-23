package energyops

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"
)

const fixedLoadDynamicQPSProtectionMargin = 1.0

// FixedLoadQPSStage belongs to the traffic driver, not the decision input.
type FixedLoadQPSStage struct {
	Name            string  `json:"name"`
	DurationSeconds int     `json:"durationSeconds"`
	StartQPS        float64 `json:"startQps"`
	EndQPS          float64 `json:"endQps"`
}

// FixedLoadDynamicPolicy contains no future traffic information.
type FixedLoadDynamicPolicy struct {
	ScaleUpLookahead       Duration `json:"scaleUpLookahead"`
	ReevalCooldown         Duration `json:"reevalCooldown"` // Deprecated: decoded for compatibility; no action cooldown.
	ObservationWindow      Duration `json:"observationWindow"`
	ObservationMode        string   `json:"observationMode,omitempty"`
	ReferenceWindowSeconds int      `json:"referenceWindowSeconds"`
	QPSProtectionMargin    *float64 `json:"qpsProtectionMargin,omitempty"`
}

func (p FixedLoadDynamicPolicy) qpsProtectionMargin() float64 {
	if p.QPSProtectionMargin == nil {
		return fixedLoadDynamicQPSProtectionMargin
	}
	return *p.QPSProtectionMargin
}

// FixedLoadDynamicConfig explicitly opts a new run into dynamic traffic and control.
type FixedLoadDynamicConfig struct {
	FixedLoadDynamicPolicy
	ArrivalMode string              `json:"arrivalMode,omitempty"`
	QPSStages   []FixedLoadQPSStage `json:"qpsStages"`
}

func (c FixedLoadDynamicConfig) policy() FixedLoadDynamicPolicy {
	p := c.FixedLoadDynamicPolicy
	if p.ScaleUpLookahead == 0 {
		p.ScaleUpLookahead = Duration(80 * time.Second)
	}
	p.ReevalCooldown = 0
	if p.ObservationWindow == 0 {
		p.ObservationWindow = Duration(20 * time.Second)
	}
	return p
}

func (c FixedLoadLiveConfig) dynamicP() bool {
	return c.Dynamic != nil && (c.group() == "P" || c.group() == "P-f")
}

func (c FixedLoadLiveConfig) allowsLiveEntries() bool {
	return c.nativeGroup() || c.adaptiveGroup()
}

func (c FixedLoadLiveConfig) validateDynamic(p FixedLoadProfile) error {
	if c.Dynamic == nil {
		return nil
	}
	boundaryExploration := c.ZeusCalibration != nil && c.ZeusCalibration.BoundaryExplorationQPS != 0
	if boundaryExploration {
		if c.group() != "Z" {
			return fmt.Errorf("boundary exploration is exclusive to independent group Z calibration")
		}
		if err := c.validateZeusCalibration(); err != nil {
			return err
		}
	}
	policy := c.Dynamic.policy()
	if policy.ObservationMode != "" && policy.ObservationMode != "linear-current" &&
		policy.ObservationMode != "window-mean-smoothed-trend" {
		return fmt.Errorf("unsupported dynamic observation mode %q", policy.ObservationMode)
	}
	if policy.ObservationMode == "window-mean-smoothed-trend" &&
		(policy.ObservationWindow < Duration(5*time.Second) ||
			time.Duration(policy.ObservationWindow)%(5*time.Second) != 0) {
		return fmt.Errorf("smoothed-trend window must be a positive multiple of five seconds")
	}
	if c.Dynamic.ArrivalMode != "" && c.Dynamic.ArrivalMode != "poisson" &&
		c.Dynamic.ArrivalMode != "paced" && c.Dynamic.ArrivalMode != "smoothed-poisson" &&
		c.Dynamic.ArrivalMode != "hybrid" {
		return fmt.Errorf("unsupported dynamic arrival mode %q", c.Dynamic.ArrivalMode)
	}
	if policy.QPSProtectionMargin != nil && (!finite(*policy.QPSProtectionMargin) || *policy.QPSProtectionMargin < 0) {
		return fmt.Errorf("dynamic QPS protection margin must be finite and non-negative")
	}
	if policy.ScaleUpLookahead <= 0 || c.Dynamic.ReevalCooldown < 0 || policy.ObservationWindow <= 0 ||
		policy.ReferenceWindowSeconds <= 0 || len(c.Dynamic.QPSStages) == 0 || c.ComparisonID == "" {
		return fmt.Errorf("dynamic runs require a sealed trace, positive control windows and referenceWindowSeconds, " +
			"the measurement window of the profile")
	}
	names, total, previous := map[string]bool{}, int64(0), c.Request.QPS
	ceiling := 0.0
	for _, n := range c.Request.AllowedReplicas {
		ceiling = max(ceiling, p.CapacityReferences[n])
	}
	for index, stage := range c.Dynamic.QPSStages {
		if stage.Name == "" || names[stage.Name] || stage.DurationSeconds <= 0 ||
			!finite(stage.StartQPS) || !finite(stage.EndQPS) || stage.StartQPS <= 0 || stage.EndQPS <= 0 ||
			(math.Abs(stage.StartQPS-previous) > 1e-9 &&
				!(index > 0 && c.FormalTrace != nil && stage.StartQPS == stage.EndQPS)) ||
			(c.group() != "A" && !boundaryExploration &&
				max(stage.StartQPS, stage.EndQPS)+policy.qpsProtectionMargin() > ceiling) {
			return fmt.Errorf("invalid, discontinuous or capacity-uncovered dynamic QPS stages (including the QPS protection margin)")
		}
		if c.group() != "A" {
			if err := CheckCalibrationLoadLimit(max(stage.StartQPS, stage.EndQPS)+policy.qpsProtectionMargin(), p.Inputs.MaxSupportedQPS); err != nil {
				return err
			}
		}
		if int64(stage.DurationSeconds) > int64(c.Request.TaskSeconds)-total {
			return fmt.Errorf("dynamic QPS stages exceed the formal duration")
		}
		total += int64(stage.DurationSeconds)
		names[stage.Name], previous = true, stage.EndQPS
	}
	if total != int64(c.Request.TaskSeconds) {
		return fmt.Errorf("dynamic QPS stages must cover the entire formal duration")
	}
	if c.group() != "A" && !slices.ContainsFunc(p.Cells, func(cell FixedLoadCell) bool {
		return slices.Contains(c.Request.AllowedReplicas, cell.ActiveReplicas) &&
			slices.ContainsFunc(cell.Windows, func(w FixedLoadWindow) bool { return w.Seconds == policy.ReferenceWindowSeconds })
	}) {
		return fmt.Errorf("dynamic reference window has no measured profile evidence")
	}
	return nil
}

// DecideDynamicFixedLoad selects references from current observations, never a QPS script.
func DecideDynamicFixedLoad(p FixedLoadProfile, request FixedLoadRequest, s FixedLoadLiveSample,
	policy FixedLoadDynamicPolicy, clock func() time.Time) (FixedLoadDecision, error) {
	if clock == nil {
		clock = time.Now
	}
	now := clock().UTC()
	out := FixedLoadDecision{Version: "energyops-dynamic-load-reference-v2", Outcome: "refuse",
		Reason: "invalid-or-stale-load-observation", InitialReplicas: s.DeploymentDesired,
		TargetReplicas: s.DeploymentDesired, ProfileDigest: p.Digest, T0: request.Observation.T0,
		DecisionStartedAt: now, SelectionPolicy: fixedLoadCapacityPolicy,
		Limitations: []string{"historical steady references are not dynamic-task energy predictions",
			"linear arrival-rate extrapolation is not a guarantee of future demand or startup time"}}
	if err := validateFixedLoadRequest(p, request); err != nil {
		return out, err
	}
	if policy.ScaleUpLookahead <= 0 || policy.ReferenceWindowSeconds <= 0 ||
		(policy.QPSProtectionMargin != nil && (!finite(*policy.QPSProtectionMargin) || *policy.QPSProtectionMargin < 0)) {
		return out, fmt.Errorf("invalid dynamic decision policy")
	}
	inventory, err := fixedLoadDecisionGPUInventory(p, request, now)
	if err != nil {
		return out, fmt.Errorf("dynamic hardware-class observation binding failed: %v", err)
	}
	if !sameFixedLoadPool(inventory, request.Observation.GPUUUIDs) {
		return out, fmt.Errorf("dynamic observation GPU pool differs from its profile/binding")
	}
	input := struct {
		Request FixedLoadRequest
		Sample  FixedLoadLiveSample
		Policy  FixedLoadDynamicPolicy
	}{request, s, policy}
	out.RequestDigest, err = cycleDigest(input)
	if err != nil {
		return out, err
	}
	valid := s.LoadObservationValid && finite(s.ObservedQPS) && s.ObservedQPS >= 0 &&
		finite(s.ObservedQPSSlope) && !s.At.IsZero() && !s.At.After(now) &&
		now.Sub(s.At) <= time.Duration(request.MaxObservationAge) &&
		slices.Contains(request.AllowedReplicas, s.DeploymentDesired)
	if valid {
		out.PredictedQPS = s.ObservedQPS
		if s.ObservedQPSSlope > 0 {
			out.PredictedQPS += s.ObservedQPSSlope * time.Duration(policy.ScaleUpLookahead).Seconds()
		}
		out.QPSProtectionMargin = policy.qpsProtectionMargin()
		out.QPS = out.PredictedQPS + out.QPSProtectionMargin
		if !finite(out.PredictedQPS) || out.PredictedQPS <= 0 || !finite(out.QPS) {
			out.Reason = "invalid-predicted-load"
		} else if err := CheckCalibrationLoadLimit(out.QPS, p.Inputs.MaxSupportedQPS); err != nil {
			out.Reason, out.Message = "load-exceeds-profile-limit", err.Error()
		} else {
			compareDynamicFixedLoadCandidates(p, request.AllowedReplicas, policy.ReferenceWindowSeconds,
				s.ObservedQPSSlope > 0, &out)
		}
	}
	out.DecisionCompletedAt = clock().UTC()
	stop := request.Observation.T0.Add(time.Duration(request.TaskSeconds) * time.Second)
	out.RemainingTaskSeconds = max(0, stop.Sub(out.DecisionCompletedAt).Seconds())
	if request.Observation.T0.IsZero() || now.Before(request.Observation.T0) ||
		out.DecisionCompletedAt.Before(now) || out.RemainingTaskSeconds == 0 {
		out.Outcome, out.Reason, out.TargetReplicas = "refuse", "formal-task-window-expired", s.DeploymentDesired
	}
	out.Digest, err = cycleDigest(out)
	return out, err
}

func compareDynamicFixedLoadCandidates(p FixedLoadProfile, allowed []int, window int, rising bool, out *FixedLoadDecision) {
	exact := slices.ContainsFunc(p.Cells, func(c FixedLoadCell) bool { return c.QPS == out.QPS })
	if exact {
		out.ReferenceQPS = out.QPS
	} else {
		for _, n := range allowed {
			capacity := p.CapacityReferences[n]
			if capacity >= out.QPS && (out.ReferenceQPS == 0 || capacity < out.ReferenceQPS) {
				out.ReferenceQPS = capacity
			}
		}
	}
	if out.ReferenceQPS == 0 {
		out.Reason = "no-authorized-capacity-covers-predicted-load"
		return
	}
	replicas, best := slices.Clone(allowed), -1
	slices.Sort(replicas)
	for _, n := range replicas {
		candidate := FixedLoadCandidate{Replicas: n, CapacityQPS: p.CapacityReferences[n],
			Reason: "outside-frozen-capacity-reference"}
		if candidate.CapacityQPS >= out.QPS && candidate.CapacityQPS >= out.ReferenceQPS {
			reference := out.ReferenceQPS
			if p.Version == fixedLoadConservativeBenchmarkVersion && !exact {
				reference = candidate.CapacityQPS
			}
			candidate.Reason = "reference-failed-or-unmeasured"
			for _, cell := range p.Cells {
				if cell.QPS != reference || cell.ActiveReplicas != n {
					continue
				}
				candidate.Source = cell.Source
				if cell.Status == "pass" && cell.MeasurementValid && cell.ServicePass && cell.NoAccumulationObserved {
					candidate.Reason = "reference-window-not-measured"
					for _, w := range cell.Windows {
						if w.Seconds == window {
							value := w
							candidate.Window, candidate.Eligible, candidate.Reason = &value, true, "measured-reference-pass"
							break
						}
					}
					if rising && n < out.InitialReplicas {
						candidate.Eligible, candidate.Reason = false, "scale-down-disabled-for-rising-load"
					} else if !rising && n > out.InitialReplicas {
						candidate.Eligible, candidate.Reason = false, "scale-up-disabled-for-nonrising-load"
					}
				}
				break
			}
		}
		out.Candidates = append(out.Candidates, candidate)
		if candidate.Eligible && (best < 0 || exact &&
			(candidate.Window.JoulesPerToken < out.Candidates[best].Window.JoulesPerToken ||
				candidate.Window.JoulesPerToken == out.Candidates[best].Window.JoulesPerToken && n == out.InitialReplicas)) {
			best = len(out.Candidates) - 1
		}
	}
	if best < 0 {
		out.Reason = "no-feasible-measured-reference;do-not-skip-to-farther-success"
		return
	}
	out.TargetReplicas, out.Outcome, out.Reason = out.Candidates[best].Replicas, "hold", "capacity-covered-reference"
	if exact {
		out.Reason = "exact-load-measured-j-per-token-reference"
	}
	if p.Version == fixedLoadConservativeBenchmarkVersion && !exact {
		out.ReferenceQPS = out.Candidates[best].CapacityQPS
	}
	if out.TargetReplicas < out.InitialReplicas {
		out.Outcome = "scale-down"
	} else if out.TargetReplicas > out.InitialReplicas {
		out.Outcome = "scale-up"
	}
}

// FixedLoadDynamicAction binds each approved transition to its observation and readback.
type FixedLoadDynamicAction struct {
	ID                int               `json:"id"`
	FromReplicas      int               `json:"fromReplicas"`
	ToReplicas        int               `json:"toReplicas"`
	FromPodUIDs       []string          `json:"fromPodUIDs"`
	ObservationAt     time.Time         `json:"observationAt"`
	ObservedQPS       float64           `json:"observedQps"`
	ObservedSlope     float64           `json:"observedQpsSlope"`
	Decision          FixedLoadDecision `json:"decision"`
	ApprovedAt        time.Time         `json:"approvedAt"`
	ScaleRequestedAt  time.Time         `json:"scaleRequestedAt"`
	ReadyObservedAt   time.Time         `json:"readyObservedAt,omitempty"`
	EntryProvenAt     time.Time         `json:"entryProvenAt,omitempty"`
	RoutingAdmittedAt time.Time         `json:"routingAdmittedAt,omitempty"`
	ConvergedAt       time.Time         `json:"convergedAt"`
	Status            string            `json:"status"`
	Error             string            `json:"error,omitempty"`
}

func (r *fixedLoadLiveRun) finishDynamicAction(s FixedLoadLiveSample, ready bool) error {
	a := r.dynamicPending
	if a == nil {
		return nil
	}
	podsReady := len(s.Pods) == a.ToReplicas && s.Endpoints == a.ToReplicas &&
		!slices.ContainsFunc(s.Pods, func(p FixedLoadLivePod) bool { return !p.Ready || p.Deleting || p.MetricError != "" })
	if podsReady && a.ReadyObservedAt.IsZero() {
		a.ReadyObservedAt = s.At
	}
	if !ready || !podsReady {
		return nil
	}
	if len(s.RoutedPodUIDs) != a.ToReplicas {
		return nil
	}
	for _, p := range s.Pods {
		if !slices.Contains(s.RoutedPodUIDs, p.UID) {
			return nil
		}
		if a.ToReplicas > a.FromReplicas && !slices.Contains(a.FromPodUIDs, p.UID) {
			entry, ok := r.entries[p.UID]
			if !ok || entry.Pod.BootID != p.BootID || entry.Pod.Container != p.Container {
				return nil
			}
			if entry.At.After(a.EntryProvenAt) {
				a.EntryProvenAt = entry.At
			}
		}
	}
	if a.RoutingAdmittedAt.IsZero() {
		a.RoutingAdmittedAt = s.At
	}
	if a.ToReplicas < a.FromReplicas {
		if len(s.GPUAllocationsBefore) != a.ToReplicas || len(s.GPUAllocationsAfter) != a.ToReplicas {
			return nil
		}
		for _, uid := range a.FromPodUIDs {
			if slices.ContainsFunc(s.Pods, func(p FixedLoadLivePod) bool { return p.UID == uid }) {
				continue
			}
			if _, ok := r.exits[uid]; !ok || !slices.ContainsFunc(s.GPUReleases, func(g FixedLoadGPURelease) bool {
				return g.UID == uid && g.RunID == r.cfg.Request.RunID && g.GPUProcessesGone && validSHA256(g.SHA256)
			}) {
				return nil
			}
		}
	}
	a.Status, a.ConvergedAt = "completed", s.At
	r.dynamicPending = nil
	return r.event("dynamic-action-completed", a)
}

func (r *fixedLoadLiveRun) dynamicReevaluate(ctx context.Context, s FixedLoadLiveSample, ready bool) error {
	if err := r.finishDynamicAction(s, ready); err != nil {
		return err
	}
	policy := r.cfg.Dynamic.policy()
	if r.dynamicPending != nil {
		if time.Since(r.dynamicPending.ScaleRequestedAt) > time.Duration(r.cfg.Protocol.ReadyTimeout) {
			r.dynamicPending.Status = "timed-out"
			r.dynamicPending.Error = "readiness, routing admission or GPU release deadline exceeded"
			return fmt.Errorf("dynamic action %d did not converge before its readiness deadline", r.dynamicPending.ID)
		}
		return nil
	}
	if !ready || !s.LoadObservationValid {
		return nil
	}
	if r.cfg.group() == "A" && time.Since(r.aibrixLastDecisionAt) <
		time.Duration(r.cfg.AIBrix.IntervalSeconds)*time.Second {
		return nil
	}
	request := r.cfg.Request
	request.TraceID = s.TraceID
	request.Observation.SourceMode = "live"
	request.Observation.T0 = r.result.T0
	request.Observation.GPUUUIDs = r.gpuInventory()
	if r.cfg.RebindingPolicy == fixedLoadGPUClassPolicy {
		request.DeploymentBinding = &r.cfg.Binding
	}
	var decision FixedLoadDecision
	var err error
	if r.cfg.group() == "A" {
		decision, err = r.aibrixDecision(ctx, s)
		r.aibrixLastDecisionAt = time.Now()
	} else if r.cfg.group() == "P-f" {
		decision, err = decideDynamicFrequency(r.profile, request, s, policy, *r.cfg.FrequencyControl, time.Now)
	} else {
		decision, err = DecideDynamicFixedLoad(r.profile, request, s, policy, time.Now)
	}
	if err != nil {
		return err
	}
	r.result.Decisions = append(r.result.Decisions, decision)
	if err := r.event("dynamic-decision", decision); err != nil {
		return err
	}
	if decision.Outcome == "refuse" {
		if decision.Reason == "formal-task-window-expired" && !time.Now().Before(r.stop) {
			return nil
		}
		return fmt.Errorf("dynamic decision refused: %s", decision.Reason)
	}
	if decision.Outcome == "hold" {
		if r.cfg.group() == "P-f" {
			lowering := decision.TargetSMMHz != 0 && (r.frequencyMHz == 0 || decision.TargetSMMHz < r.frequencyMHz)
			if !lowering || s.QueuesStable && r.qualityPass(s.Quality) {
				return r.frequencyControl(ctx, decision.TargetSMMHz)
			}
		}
		return nil
	}
	if decision.Outcome == "scale-down" && (!s.QueuesStable || !r.qualityPass(s.Quality)) {
		return nil
	}
	var replayDigest string
	if r.cfg.group() == "A" {
		sealed := decision
		sealed.Digest = ""
		replayDigest, err = cycleDigest(sealed)
	} else {
		var replayed FixedLoadDecision
		if r.cfg.group() == "P-f" {
			replayed, err = decideDynamicFrequency(r.profile, request, s, policy, *r.cfg.FrequencyControl,
				fixedLoadReplayClock(decision.DecisionStartedAt, decision.DecisionCompletedAt))
		} else {
			replayed, err = DecideDynamicFixedLoad(r.profile, request, s, policy,
				fixedLoadReplayClock(decision.DecisionStartedAt, decision.DecisionCompletedAt))
		}
		replayDigest = replayed.Digest
	}
	if err != nil || replayDigest != decision.Digest || time.Since(s.At) > time.Duration(request.MaxObservationAge) {
		return fmt.Errorf("dynamic immutable decision approval failed")
	}
	at := time.Now().UTC()
	action := FixedLoadDynamicAction{ID: len(r.result.Actions) + 1, FromReplicas: s.DeploymentDesired,
		ToReplicas: decision.TargetReplicas, ObservationAt: s.At, ObservedQPS: s.ObservedQPS,
		ObservedSlope: s.ObservedQPSSlope, Decision: decision, ApprovedAt: at, Status: "approved"}
	for _, pod := range s.Pods {
		action.FromPodUIDs = append(action.FromPodUIDs, pod.UID)
	}
	r.result.Actions = append(r.result.Actions, action)
	r.dynamicPending = &r.result.Actions[len(r.result.Actions)-1]
	r.result.Decision, r.result.ApprovedAt = &decision, at
	if err := r.event("dynamic-approved", r.dynamicPending); err != nil {
		return err
	}
	if r.cfg.group() == "P-f" {
		if err := r.frequencyControl(ctx, 0); err != nil {
			return err
		}
	}
	if err := r.scale(ctx, "execute", decision.TargetReplicas); err != nil {
		r.dynamicPending.Status, r.dynamicPending.Error = "failed", err.Error()
		return err
	}
	r.target = decision.TargetReplicas
	r.dynamicPending.ScaleRequestedAt, r.dynamicPending.Status = r.result.ScaleRequestedAt, "converging"
	return r.event("dynamic-action-requested", r.dynamicPending)
}
