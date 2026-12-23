package energyops

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"time"
)

// FixedLoadNativeKedaConfig freezes a reactive queue policy, independently of P's profile.
type FixedLoadNativeKedaConfig struct {
	ServerAddress            string  `json:"serverAddress"`
	MetricJob                string  `json:"metricJob"`
	Threshold                float64 `json:"threshold"`
	PollingSeconds           int     `json:"pollingSeconds"`
	UpStabilizationSeconds   int     `json:"upStabilizationSeconds"`
	DownStabilizationSeconds int     `json:"downStabilizationSeconds"`
	UpPods                   int     `json:"upPods"`
	UpPeriodSeconds          int     `json:"upPeriodSeconds"`
	DownPods                 int     `json:"downPods"`
	DownPeriodSeconds        int     `json:"downPeriodSeconds"`
	MetricMaxAgeSeconds      int     `json:"metricMaxAgeSeconds"`
	SourceContract           string  `json:"sourceContract,omitempty"`
	IdentityJob              string  `json:"identityJob,omitempty"`
	MetricName               string  `json:"metricName,omitempty"`
	WindowSeconds            int     `json:"windowSeconds,omitempty"`
	ScrapeSeconds            int     `json:"scrapeSeconds,omitempty"`
	MaxPowerWatts            float64 `json:"maxPowerWatts,omitempty"`
}

// FixedLoadNativeState is readback evidence from owned KEDA/HPA and external.metrics.
type FixedLoadNativeState struct {
	Ready           bool            `json:"ready"`
	Gone            bool            `json:"gone"`
	Released        bool            `json:"released"`
	ScaledUID       string          `json:"scaledUID"`
	HPAUID          string          `json:"hpaUID"`
	MetricFresh     bool            `json:"metricFresh"`
	MetricError     string          `json:"metricError,omitempty"`
	HPA             json.RawMessage `json:"hpa,omitempty"`
	ScaledObject    json.RawMessage `json:"scaledObject,omitempty"`
	ExternalMetrics json.RawMessage `json:"externalMetrics,omitempty"`
}

func (c FixedLoadLiveConfig) group() string {
	if c.Group == "" {
		return "P"
	}
	return c.Group
}

func (c FixedLoadLiveConfig) nativeGroup() bool {
	return c.group() == "K" || c.group() == "G" || c.group() == "V" || c.group() == "W"
}

func (c FixedLoadLiveConfig) nativePolicy() *FixedLoadNativeKedaConfig {
	if c.group() == "W" {
		return c.NativePower
	}
	if c.group() == "V" {
		return c.NativeKV
	}
	if c.group() == "G" {
		return c.NativeGPU
	}
	return c.NativeKeda
}

func (c FixedLoadLiveConfig) validateGroup() error {
	if c.group() != "P" && c.group() != "P-f" && c.group() != "F" && c.group() != "A" && c.group() != "Z" && c.group() != "R" && !c.nativeGroup() {
		return fmt.Errorf("fixed-load group must be P, P-f, F, K, G, V, W, A, Z or R")
	}
	if err := c.validateFrequency(); err != nil {
		return err
	}
	if err := c.validateAIBrix(); err != nil {
		return err
	}
	if err := c.validateZeus(); err != nil {
		return err
	}
	if err := c.validatePriority(); err != nil {
		return err
	}
	if c.group() != "P" && c.ComparisonID == "" {
		return fmt.Errorf("every group except P requires an independent comparison ID")
	}
	if c.FormalTrace != nil {
		dynamicReplay := c.Dynamic != nil && (c.group() != "P" || c.Dynamic.ArrivalMode == "poisson")
		if (!dynamicReplay && c.group() != "G") || c.ComparisonID == "" {
			return fmt.Errorf("formal replay requires group G, a dynamic Poisson P run or another group in dynamic mode")
		}
		if _, err := readFixedLoadEvidence(*c.FormalTrace, nil); err != nil {
			return fmt.Errorf("historical formal trace: %w", err)
		}
	}
	if c.nativeGroup() {
		values := slices.Clone(c.Request.AllowedReplicas)
		slices.Sort(values)
		for i, n := range values {
			if i > 0 && n != values[i-1]+1 {
				return fmt.Errorf("KEDA groups require a contiguous allowed replica range")
			}
		}
		if c.nativePolicy() == nil {
			return fmt.Errorf("group %s requires an explicit frozen KEDA policy", c.group())
		}
	}
	if c.group() == "G" && (c.NativeGPU.SourceContract != "prometheus-gpu-utilization-v1" ||
		c.NativeGPU.Threshold > 100 || c.NativeGPU.IdentityJob == "" || c.NativeKeda == nil ||
		c.NativeGPU.ServerAddress != c.NativeKeda.ServerAddress) {
		return fmt.Errorf("native G requires hardware GPU percent from K's Prometheus server, identity job and target in (0,100]")
	}
	if c.group() == "V" && (c.NativeKV.SourceContract != "prometheus-kv-cache-v1" ||
		c.NativeKV.Threshold > 1 || c.NativeKV.IdentityJob == "" || c.NativeKeda == nil ||
		c.NativeKV.ServerAddress != c.NativeKeda.ServerAddress ||
		c.NativeKV.MetricName != "vllm:kv_cache_usage_perc" ||
		c.NativeKV.WindowSeconds != 30 || c.NativeKV.ScrapeSeconds != 5) {
		return fmt.Errorf("native V requires same Prometheus, KV fraction, identity and complete 30s/5s window")
	}
	if c.group() != "W" && c.NativePower != nil {
		return fmt.Errorf("power policy is exclusive to group W")
	}
	if c.group() == "W" && (c.NativeGPU != nil || c.NativeKV != nil ||
		c.NativePower.SourceContract != "prometheus-gpu-power-watts-v1" ||
		c.NativePower.IdentityJob == "" || c.NativeKeda == nil ||
		c.NativePower.ServerAddress != c.NativeKeda.ServerAddress ||
		c.NativePower.MetricName != "DCGM_FI_DEV_POWER_USAGE" ||
		c.NativePower.WindowSeconds != 30 || c.NativePower.ScrapeSeconds != 5 ||
		!finite(c.NativePower.MaxPowerWatts) || c.NativePower.MaxPowerWatts <= 0 ||
		c.NativePower.Threshold > c.NativePower.MaxPowerWatts) {
		return fmt.Errorf("native W requires exclusive watts policy, same Prometheus and complete 30s/5s window")
	}
	for _, k := range []*FixedLoadNativeKedaConfig{c.NativeKeda, c.NativeGPU, c.NativeKV, c.NativePower} {
		if k == nil {
			continue
		}
		u, err := url.Parse(k.ServerAddress)
		if err != nil || u.Scheme != "http" || u.Hostname() == "" || u.User != nil ||
			u.RawQuery != "" || u.Fragment != "" || u.Path != "" ||
			k.MetricJob == "" || !finite(k.Threshold) || k.Threshold <= 0 ||
			k.PollingSeconds < 1 || k.UpPods < 1 || k.DownPods < 1 ||
			k.UpStabilizationSeconds < 0 || k.UpStabilizationSeconds > 3600 ||
			k.DownStabilizationSeconds < 0 || k.DownStabilizationSeconds > 3600 ||
			k.UpPeriodSeconds < 1 || k.UpPeriodSeconds > 1800 ||
			k.DownPeriodSeconds < 1 || k.DownPeriodSeconds > 1800 ||
			k.MetricMaxAgeSeconds < 1 {
			return fmt.Errorf("invalid frozen KEDA policy")
		}
	}
	return nil
}

func (r *fixedLoadLiveRun) nativeControl(ctx context.Context, phase string) error {
	if !r.cfg.nativeGroup() || r.nativeFrozen ||
		phase == "hold" && !r.result.T0.IsZero() ||
		phase == "release" && (r.result.T0.IsZero() || !time.Now().Before(r.stop)) ||
		time.Now().After(r.cfg.ValidUntil) {
		return fmt.Errorf("KEDA control outside the granted phase")
	}
	if err := r.lease.check(ctx); err != nil {
		return err
	}
	if _, err := r.deployment(ctx); err != nil {
		return err
	}
	if err := r.record("native-"+phase+"-intent", map[string]any{
		"actor": "native-authority-handoff", "targetUID": r.cfg.Request.Target.UID,
		"normalScaleWriter": "KEDA/external.metrics/HPA", "at": time.Now().UTC(),
	}); err != nil {
		return err
	}
	r.nativeStarted = true
	var state FixedLoadNativeState
	if err := r.driver.Call(ctx, "native-"+phase, nil, &state); err != nil {
		return err
	}
	if phase == "release" {
		r.result.NativeReleasedAt = time.Now().UTC()
	}
	return r.event("native-"+phase, state)
}

func (r *fixedLoadLiveRun) freezeNative(parent context.Context) error {
	if !r.nativeStarted || r.nativeFrozen {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, time.Duration(r.cfg.Protocol.ResultTimeout))
	defer cancel()
	if err := r.record("native-freeze-intent", map[string]any{
		"at": time.Now().UTC(), "policy": "remove-only-owned-native-writer-keep-final",
	}); err != nil {
		return err
	}
	for {
		if err := r.lease.check(ctx); err != nil {
			return err
		}
		if _, err := r.deployment(ctx); err != nil {
			return err
		}
		var state FixedLoadNativeState
		if err := r.driver.Call(ctx, "native-freeze", nil, &state); err != nil {
			return err
		}
		if state.Gone {
			d, err := r.deployment(ctx)
			if err != nil {
				return err
			}
			if !slices.Contains(r.cfg.Request.AllowedReplicas, int(*d.Spec.Replicas)) {
				return fmt.Errorf("native freeze readback outside allowed range")
			}
			r.nativeFrozen = true
			r.target = int(*d.Spec.Replicas)
			r.result.NativeFrozenAt = time.Now().UTC()
			return r.event("native-frozen", state)
		}
		if err := fixedLoadLivePause(ctx, r.cfg.Protocol.SampleInterval); err != nil {
			return err
		}
	}
}
