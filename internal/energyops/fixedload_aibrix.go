package energyops

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

const fixedLoadAIBrixStrategy = "aibrix-melange-cost-v1"

// FixedLoadAIBrixConfig grants only a measured, isolated cost-optimizer baseline.
type FixedLoadAIBrixConfig struct {
	Strategy            string                 `json:"strategy"`
	Profile             CalibrationEvidenceRef `json:"profile"`
	IntervalSeconds     int                    `json:"intervalSeconds"`
	SliceFactor         int                    `json:"sliceFactor"`
	LengthPolicy        string                 `json:"lengthPolicy"`
	RateObservation     string                 `json:"rateObservation,omitempty"`
	RateWindowSeconds   int                    `json:"rateWindowSeconds,omitempty"`
	LengthWindowSeconds int                    `json:"lengthWindowSeconds,omitempty"`
}

type fixedLoadAIBrixRecommendation struct {
	TargetReplicas int             `json:"targetReplicas"`
	RawReplicas    int             `json:"rawReplicas"`
	QPS            float64         `json:"qps"`
	ProfileSHA256  string          `json:"profileSHA256"`
	Objective      string          `json:"objective"`
	ObservationAt  time.Time       `json:"observationAt"`
	Evidence       json.RawMessage `json:"evidence"`
}

func (c FixedLoadLiveConfig) validateAIBrix() error {
	if c.group() != "A" {
		if c.AIBrix != nil {
			return fmt.Errorf("AIBrix policy is exclusive to group A")
		}
		return nil
	}
	p := c.AIBrix
	if c.Dynamic == nil || p == nil || p.Strategy != fixedLoadAIBrixStrategy ||
		p.IntervalSeconds < 1 || p.IntervalSeconds > 300 || p.SliceFactor < 1 || p.SliceFactor > 16 ||
		p.LengthPolicy != "completed-upper-bin-v1" {
		return fmt.Errorf("group A requires explicit dynamic observations and a frozen AIBrix cost-optimizer policy")
	}
	if p.RateObservation != "" && p.RateObservation != "arrival-count-v1" ||
		p.RateObservation == "arrival-count-v1" &&
			(p.RateWindowSeconds < 1 || p.RateWindowSeconds > 300 ||
				p.LengthWindowSeconds < 1 || p.LengthWindowSeconds > 3600) {
		return fmt.Errorf("invalid independent AIBrix observation policy")
	}
	if c.NativeKeda != nil || c.NativeGPU != nil || c.NativeKV != nil || c.NativePower != nil {
		return fmt.Errorf("group A must not carry a native KEDA/HPA policy")
	}
	var profile struct {
		Version   string `json:"version"`
		Status    string `json:"status"`
		Objective string `json:"objective"`
	}
	if _, err := readFixedLoadEvidence(p.Profile, &profile); err != nil {
		return fmt.Errorf("AIBrix performance profile: %w", err)
	}
	if profile.Version != "energyops-aibrix-performance-v1" ||
		profile.Status != "measured" || profile.Objective != "gpu-cost" {
		return fmt.Errorf("group A requires a measured AIBrix performance profile, not a legacy P energy profile")
	}
	return nil
}

func (c FixedLoadLiveConfig) adaptiveGroup() bool {
	return c.dynamicP() || c.group() == "A"
}

func (r *fixedLoadLiveRun) aibrixDecision(ctx context.Context, s FixedLoadLiveSample) (FixedLoadDecision, error) {
	now := time.Now().UTC()
	out := FixedLoadDecision{
		Version: "energyops-aibrix-decision-v1", Outcome: "refuse", Reason: "invalid-or-stale-load-observation",
		InitialReplicas: s.DeploymentDesired, TargetReplicas: s.DeploymentDesired,
		SelectionPolicy: fixedLoadAIBrixStrategy, ProfileDigest: r.cfg.AIBrix.Profile.SHA256,
		T0: r.result.T0, QPS: s.ObservedQPS, DecisionStartedAt: now,
		Limitations: []string{
			"AIBrix MelangeSolver adapter, not the full upstream controller stack",
			"minimizes GPU cost, not measured energy; formal energy and SLO are evaluated independently",
			"completed-request lengths use upper bins without extrapolation; offered QPS has no scripted lookahead",
		},
	}
	if s.LoadObservationValid && finite(s.ObservedQPS) && s.ObservedQPS > 0 &&
		!s.At.IsZero() && !s.At.After(now) && now.Sub(s.At) <= time.Duration(r.cfg.Request.MaxObservationAge) {
		var proposal fixedLoadAIBrixRecommendation
		if err := r.driver.Call(ctx, "aibrix-decide", map[string]any{
			"observation": s.AIBrixObservation, "qps": s.ObservedQPS, "at": s.At,
		}, &proposal); err != nil {
			return out, err
		}
		if proposal.QPS != s.ObservedQPS || !proposal.ObservationAt.Equal(s.At) ||
			proposal.Objective != "gpu-cost" || proposal.ProfileSHA256 != r.cfg.AIBrix.Profile.SHA256 ||
			proposal.RawReplicas < 0 || !slices.Contains(r.cfg.Request.AllowedReplicas, proposal.TargetReplicas) ||
			proposal.TargetReplicas != max(slices.Min(r.cfg.Request.AllowedReplicas), proposal.RawReplicas) ||
			len(proposal.Evidence) == 0 {
			return out, fmt.Errorf("AIBrix solver response differs from the frozen observation/profile or grant")
		}
		out.OptimizerEvidence = proposal.Evidence
		out.TargetReplicas, out.Outcome, out.Reason = proposal.TargetReplicas, "hold", "aibrix-minimum-gpu-cost"
		if out.TargetReplicas < s.DeploymentDesired {
			out.Outcome = "scale-down"
		} else if out.TargetReplicas > s.DeploymentDesired {
			out.Outcome = "scale-up"
		}
	}
	var err error
	out.RequestDigest, err = cycleDigest(struct {
		Sample FixedLoadLiveSample
		Policy *FixedLoadAIBrixConfig
	}{s, r.cfg.AIBrix})
	if err != nil {
		return out, err
	}
	out.DecisionCompletedAt = time.Now().UTC()
	out.RemainingTaskSeconds = max(0, r.stop.Sub(out.DecisionCompletedAt).Seconds())
	if !out.DecisionCompletedAt.Before(r.stop) {
		out.Outcome, out.Reason, out.TargetReplicas = "refuse", "formal-task-window-expired", s.DeploymentDesired
	}
	if time.Since(s.At) > time.Duration(r.cfg.Request.MaxObservationAge) && out.Outcome != "refuse" {
		return out, fmt.Errorf("AIBrix solver exceeded the observation freshness deadline")
	}
	out.Digest, err = cycleDigest(out)
	return out, err
}
