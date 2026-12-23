package energyops

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
)

type FixedLoadFrequencyRule struct {
	Replicas    int                    `json:"replicas"`
	MHz         int                    `json:"mhz"`
	CoverageQPS float64                `json:"coverageQps"`
	Measurement CalibrationEvidenceRef `json:"measurement"`
	SourceInput CalibrationEvidenceRef `json:"sourceInput"`
}

type FixedLoadFrequencyConfig struct {
	Profile                 CalibrationEvidenceRef   `json:"profile"`
	OriginalAutoConfirmed   bool                     `json:"originalAutoConfirmed"`
	SampleSeconds           int                      `json:"sampleSeconds"`
	Rules                   []FixedLoadFrequencyRule `json:"rules"`
	MixedDurationAuthorized bool                     `json:"mixedDurationAuthorized"`
}

func (c FixedLoadLiveConfig) validateFrequency() error {
	f := c.FrequencyControl
	if c.group() != "P-f" {
		if f != nil {
			return fmt.Errorf("frequency control is exclusive to independent P-f")
		}
		return nil
	}
	if f == nil || !f.OriginalAutoConfirmed || f.SampleSeconds != 5 || len(f.Rules) == 0 ||
		c.Dynamic == nil || c.Dynamic.ArrivalMode != "poisson" || c.FormalTrace == nil ||
		c.ComparisonID == "" || c.ZeusPower != nil || c.ZeusCalibration != nil ||
		c.NativeKeda != nil || c.NativeGPU != nil || c.NativeKV != nil || c.NativePower != nil ||
		c.AIBrix != nil || c.ProfileCell != nil {
		return fmt.Errorf("group P-f requires exclusive independent dynamic frequency control with original-auto consent")
	}
	var profile struct {
		Version string `json:"version"`
		Cells   []struct {
			Measurement CalibrationEvidenceRef `json:"measurement"`
		} `json:"cells"`
	}
	if _, err := readFixedLoadEvidence(f.Profile, &profile); err != nil {
		return err
	}
	if profile.Version != "energyops-sparse-sm-frequency-profile-v1" {
		return fmt.Errorf("group P-f requires the independent measured frequency profile")
	}
	watts := 0
	for i, rule := range f.Rules {
		if rule.Replicas < 1 || rule.MHz < 0 || !finite(rule.CoverageQPS) || rule.CoverageQPS <= 0 ||
			(i > 0 && (rule.CoverageQPS <= f.Rules[i-1].CoverageQPS || rule.Replicas < f.Rules[i-1].Replicas)) ||
			!slices.Contains(c.Request.AllowedReplicas, rule.Replicas) ||
			!slices.ContainsFunc(profile.Cells, func(cell struct {
				Measurement CalibrationEvidenceRef `json:"measurement"`
			}) bool {
				return cell.Measurement == rule.Measurement
			}) {
			return fmt.Errorf("group P-f rules must cite profile measurements with increasing coverage, never fewer replicas, inside the replica grant")
		}
		var measured struct {
			Version           string            `json:"version"`
			Replicas          int               `json:"replicas"`
			QPSMax            float64           `json:"qpsMax"`
			SMClocks          FixedLoadSMClocks `json:"smClocks"`
			ChainPass         bool              `json:"chainPass"`
			CleanupComplete   bool              `json:"cleanupComplete"`
			LiveSLOPass       bool              `json:"liveSLOPass"`
			EnergyValid       bool              `json:"energyValid"`
			IdentityPass      bool              `json:"identityPass"`
			PowerReadbackPass bool              `json:"powerReadbackPass"`
			RuntimeImage      string            `json:"runtimeImage"`
			ManifestSHA256    string            `json:"manifestSHA256"`
			WorkloadSHA256    string            `json:"workloadSHA256"`
			PowerWatts        int               `json:"powerWatts"`
			TargetUID         string            `json:"targetUID"`
		}
		if _, err := readFixedLoadEvidence(rule.Measurement, &measured); err != nil {
			return err
		}
		if i == 0 {
			watts = measured.PowerWatts
		}
		if measured.Version != "energyops-sm-frequency-screening-run-v1" ||
			measured.Replicas != rule.Replicas || measured.QPSMax != rule.CoverageQPS ||
			measured.SMClocks.MHz != rule.MHz || !measured.ChainPass || !measured.CleanupComplete ||
			!measured.LiveSLOPass || !measured.EnergyValid || !measured.IdentityPass ||
			!measured.PowerReadbackPass || measured.PowerWatts < 1 || measured.PowerWatts != watts ||
			measured.RuntimeImage != c.RuntimeImage || measured.ManifestSHA256 != c.Manifest.SHA256 ||
			measured.TargetUID != c.Request.Target.UID ||
			measured.WorkloadSHA256 != strings.TrimPrefix(c.Request.WorkloadDigest, "sha256:") {
			return fmt.Errorf("group P-f frequency reference is unqualified or differs from the experiment identity")
		}
		var source FixedLoadLiveConfig
		if _, err := readFixedLoadEvidence(rule.SourceInput, &source); err != nil {
			return err
		}
		if source.ZeusCalibration == nil || source.ZeusCalibration.SMClocks == nil ||
			source.Request.InitialReplicas != rule.Replicas || source.Request.QPS != rule.CoverageQPS ||
			source.ZeusCalibration.SMClocks.MHz != rule.MHz ||
			source.SLO.TTFTP99MaxMS != c.SLO.TTFTP99MaxMS || source.SLO.TPOTP99MaxMS != c.SLO.TPOTP99MaxMS ||
			source.SLO.MinCompletionRate != c.SLO.MinCompletionRate || source.SLO.MinGoodputRate != c.SLO.MinGoodputRate ||
			(source.SLO != c.SLO || source.Protocol.RequestTimeout != c.Protocol.RequestTimeout) && !f.MixedDurationAuthorized {
			return fmt.Errorf("group P-f source requires matching quality thresholds and explicit mixed-duration consent")
		}
	}
	return nil
}

func selectFixedLoadFrequency(qps float64, rules []FixedLoadFrequencyRule) (FixedLoadFrequencyRule, bool) {
	if !finite(qps) || qps <= 0 {
		return FixedLoadFrequencyRule{}, false
	}
	for _, rule := range rules {
		if qps <= rule.CoverageQPS {
			return rule, true
		}
	}
	return FixedLoadFrequencyRule{}, false
}

func decideDynamicFrequency(p FixedLoadProfile, request FixedLoadRequest, s FixedLoadLiveSample,
	policy FixedLoadDynamicPolicy, f FixedLoadFrequencyConfig, clock func() time.Time) (FixedLoadDecision, error) {
	out, err := DecideDynamicFixedLoad(p, request, s, policy, clock)
	if err != nil || out.QPS <= 0 || out.Reason == "formal-task-window-expired" ||
		out.Reason == "load-exceeds-profile-limit" || out.Reason == "invalid-predicted-load" {
		return out, err
	}
	out.Version, out.SelectionPolicy = "energyops-pf-joint-reference-v1", "authorized-conservative-frequency-reference"
	out.ProfileDigest = f.Profile.SHA256
	out.Candidates = nil
	out.Limitations = []string{
		"conservative measured-load coverage rules, not established capacity maxima or a global energy optimum",
		"current observations plus rising-trend lookahead; no future trace input",
		"replica transitions use automatic clocks; frequency reduction requires stable queues and live quality",
	}
	rule, ok := selectFixedLoadFrequency(out.QPS, f.Rules)
	if !ok {
		out.Outcome, out.Reason = "refuse", "predicted-load-exceeds-frequency-coverage"
		out.TargetReplicas = s.DeploymentDesired
	} else {
		if !slices.Contains(request.AllowedReplicas, rule.Replicas) {
			return out, fmt.Errorf("group P-f frequency rule exceeds the replica grant")
		}
		out.TargetReplicas, out.TargetSMMHz = rule.Replicas, rule.MHz
		out.FrequencyEvidence = &rule.Measurement
		out.ReferenceQPS, out.Reason, out.Outcome = rule.CoverageQPS, "authorized-frequency-reference-covered", "hold"
		if rule.Replicas > s.DeploymentDesired {
			out.Outcome = "scale-up"
		} else if rule.Replicas < s.DeploymentDesired {
			out.Outcome = "scale-down"
		}
	}
	out.Digest = ""
	out.Digest, err = cycleDigest(out)
	return out, err
}

func (r *fixedLoadLiveRun) frequencyControl(ctx context.Context, mhz int) error {
	if r.cfg.group() != "P-f" || !r.frequencyArmed || time.Now().After(r.cfg.ValidUntil) {
		return fmt.Errorf("group P-f frequency control outside the scoped grant")
	}
	if err := r.lease.check(ctx); err != nil {
		return err
	}
	if _, err := r.deployment(ctx); err != nil {
		return err
	}
	if mhz == r.frequencyMHz {
		return nil
	}
	if err := r.event("frequency-write-intent", map[string]any{"mhz": mhz, "at": time.Now().UTC()}); err != nil {
		return err
	}
	if err := r.driver.Call(ctx, "frequency-set", map[string]any{"mhz": mhz}, nil); err != nil {
		return err
	}
	r.frequencyMHz = mhz
	return r.event("frequency-applied", map[string]any{"mhz": mhz, "at": time.Now().UTC()})
}

func (c FixedLoadLiveConfig) validateFrequencySample(s FixedLoadLiveSample, now time.Time) error {
	var state struct {
		RunID         string  `json:"runID"`
		Status        string  `json:"status"`
		Heartbeat     float64 `json:"heartbeat"`
		WatchdogReady bool    `json:"watchdogReady"`
	}
	if err := json.Unmarshal(s.FrequencyControl, &state); err != nil {
		return fmt.Errorf("group P-f frequency recovery audit missing: %w", err)
	}
	age := float64(now.UnixNano())/1e9 - state.Heartbeat
	if state.RunID != c.Request.RunID || state.Status != "active" || !state.WatchdogReady ||
		!finite(age) || age < 0 || age > 10 {
		return fmt.Errorf("group P-f frequency recovery audit stale or fenced")
	}
	return nil
}
