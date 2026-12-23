package energyops

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestDynamicBaselineFormalReplayIsOptInAndSealed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	data := []byte("{\"requestID\":\"formal-one\",\"atSeconds\":1}\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	ref := &CalibrationEvidenceRef{ID: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
	for _, group := range []string{"F", "K", "V"} {
		cfg := FixedLoadLiveConfig{Group: group, ComparisonID: "dynamic", FormalTrace: ref,
			Dynamic: &FixedLoadDynamicConfig{},
			NativeKeda: &FixedLoadNativeKedaConfig{ServerAddress: "http://metrics.test.svc:9090",
				MetricJob: "queue", Threshold: 1, PollingSeconds: 15, UpPods: 1, DownPods: 1,
				UpPeriodSeconds: 15, DownPeriodSeconds: 60, MetricMaxAgeSeconds: 10}}
		if group == "V" {
			policy := *cfg.NativeKeda
			policy.SourceContract, policy.IdentityJob = "prometheus-kv-cache-v1", "identity"
			policy.MetricName, policy.Threshold = "vllm:kv_cache_usage_perc", 0.7
			policy.WindowSeconds, policy.ScrapeSeconds = 30, 5
			cfg.NativeKV = &policy
		}
		if err := cfg.validateGroup(); err != nil {
			t.Fatal(err)
		}
		for _, mutate := range []func(*FixedLoadLiveConfig){
			func(c *FixedLoadLiveConfig) { c.Dynamic = nil },
			func(c *FixedLoadLiveConfig) { c.ComparisonID = "" },
			func(c *FixedLoadLiveConfig) { c.Group = "P" },
			func(c *FixedLoadLiveConfig) {
				c.FormalTrace = &CalibrationEvidenceRef{ID: path, SHA256: "wrong"}
			},
		} {
			current := cfg
			mutate(&current)
			if err := current.validateGroup(); err == nil {
				t.Fatal("unsealed or non-baseline replay accepted")
			}
		}
	}
}

func TestDynamicPFormalReplayRequiresExplicitPoissonAndSealedIndex(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	data := []byte("{\"requestID\":\"formal-one\",\"atSeconds\":1}\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := FixedLoadLiveConfig{Group: "P", ComparisonID: "dynamic",
		FormalTrace: &CalibrationEvidenceRef{ID: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))},
		Dynamic:     &FixedLoadDynamicConfig{ArrivalMode: "poisson"}}
	if err := cfg.validateGroup(); err != nil {
		t.Fatal(err)
	}
	for _, issue := range []string{"dynamic", "comparison", "implicit-arrival", "paced", "checksum"} {
		copy := cfg
		dynamic := *cfg.Dynamic
		copy.Dynamic = &dynamic
		switch issue {
		case "dynamic":
			copy.Dynamic = nil
		case "comparison":
			copy.ComparisonID = ""
		case "implicit-arrival":
			dynamic.ArrivalMode = ""
		case "paced":
			dynamic.ArrivalMode = "paced"
		case "checksum":
			copy.FormalTrace = &CalibrationEvidenceRef{ID: path, SHA256: "wrong"}
		}
		if err := copy.validateGroup(); err == nil {
			t.Fatalf("invalid P replay %s accepted", issue)
		}
	}
}

func TestGPUGroupRequiresSamePrometheusAndExplicitPercentPolicy(t *testing.T) {
	policy := &FixedLoadNativeKedaConfig{
		ServerAddress: "http://metrics.test.svc:9090", MetricJob: "gpu", IdentityJob: "identity",
		SourceContract: "prometheus-gpu-utilization-v1", Threshold: 70, PollingSeconds: 15,
		UpPods: 1, DownPods: 1, UpPeriodSeconds: 15, DownPeriodSeconds: 60, MetricMaxAgeSeconds: 10,
	}

	cfg := FixedLoadLiveConfig{Group: "G", ComparisonID: "new", NativeGPU: policy,
		NativeKeda: &FixedLoadNativeKedaConfig{
			ServerAddress: policy.ServerAddress, MetricJob: "queue", Threshold: 1, PollingSeconds: 15,
			UpPods: 1, DownPods: 1, UpPeriodSeconds: 15, DownPeriodSeconds: 60, MetricMaxAgeSeconds: 10,
		}, Request: FixedLoadRequest{AllowedReplicas: []int{1, 2, 3}}}
	if err := cfg.validateGroup(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*FixedLoadLiveConfig){
		func(c *FixedLoadLiveConfig) { c.NativeGPU = nil },
		func(c *FixedLoadLiveConfig) { p := *c.NativeGPU; p.Threshold = 101; c.NativeGPU = &p },
		func(c *FixedLoadLiveConfig) { p := *c.NativeGPU; p.IdentityJob = ""; c.NativeGPU = &p },
		func(c *FixedLoadLiveConfig) {
			p := *c.NativeGPU
			p.ServerAddress = "http://other:9090"
			c.NativeGPU = &p
		},
		func(c *FixedLoadLiveConfig) { c.Request.AllowedReplicas = []int{1, 3} },
		func(c *FixedLoadLiveConfig) {
			c.FormalTrace = &CalibrationEvidenceRef{ID: "missing", SHA256: "invalid"}
		},
	} {
		current := cfg
		mutate(&current)
		if err := current.validateGroup(); err == nil {
			t.Fatal("invalid GPU policy accepted")
		}
	}
	if !cfg.nativeGroup() || !(FixedLoadLiveConfig{Group: "K"}).nativeGroup() ||
		(FixedLoadLiveConfig{Group: "P"}).nativeGroup() {
		t.Fatal("native group capabilities differ")
	}
}

func TestPowerGroupRequiresExclusiveWattsAndCompleteWindow(t *testing.T) {
	policy := &FixedLoadNativeKedaConfig{
		ServerAddress: "http://metrics.test.svc:9090", MetricJob: "gpu", IdentityJob: "identity",
		SourceContract: "prometheus-gpu-power-watts-v1", MetricName: "DCGM_FI_DEV_POWER_USAGE",
		WindowSeconds: 30, ScrapeSeconds: 5, Threshold: 250, MaxPowerWatts: 1000, PollingSeconds: 15,
		UpPods: 1, DownPods: 1, UpPeriodSeconds: 15, DownPeriodSeconds: 60, MetricMaxAgeSeconds: 10,
	}
	cfg := FixedLoadLiveConfig{Group: "W", ComparisonID: "independent-w", NativePower: policy,
		NativeKeda: policy, Request: FixedLoadRequest{AllowedReplicas: []int{1, 2, 3, 4}}}
	if err := cfg.validateGroup(); err != nil {
		t.Fatal(err)
	}
	if !cfg.nativeGroup() || cfg.nativePolicy() != policy || cfg.adaptiveGroup() {
		t.Fatal("W must be a native HPA group, not an EnergyOps adaptive policy")
	}
	for _, mutate := range []func(*FixedLoadLiveConfig){
		func(c *FixedLoadLiveConfig) { c.NativePower = nil },
		func(c *FixedLoadLiveConfig) { c.NativePower.Threshold = 0 },
		func(c *FixedLoadLiveConfig) { c.NativePower.Threshold = 1001 },
		func(c *FixedLoadLiveConfig) { c.NativePower.MaxPowerWatts = 0 },
		func(c *FixedLoadLiveConfig) { c.NativePower.SourceContract = "prometheus-kv-cache-v1" },
		func(c *FixedLoadLiveConfig) { c.NativePower.MetricName = "DCGM_FI_DEV_GPU_UTIL" },
		func(c *FixedLoadLiveConfig) { c.NativePower.WindowSeconds = 10 },
		func(c *FixedLoadLiveConfig) { c.NativePower.ScrapeSeconds = 15 },
		func(c *FixedLoadLiveConfig) { c.NativePower.IdentityJob = "" },
		func(c *FixedLoadLiveConfig) { c.NativePower.ServerAddress = "http://other:9090" },
		func(c *FixedLoadLiveConfig) { c.NativeGPU = policy },
		func(c *FixedLoadLiveConfig) { c.Group = "K" },
	} {
		current, p := cfg, *policy
		current.NativePower = &p
		mutate(&current)
		if err := current.validateGroup(); err == nil {
			t.Fatal("invalid power policy accepted")
		}
	}
}

func TestKVGroupIsIndependentAndRequiresFractionWindowPolicy(t *testing.T) {
	policy := &FixedLoadNativeKedaConfig{
		ServerAddress: "http://metrics.test.svc:9090", MetricJob: "vllm", IdentityJob: "identity",
		SourceContract: "prometheus-kv-cache-v1", MetricName: "vllm:kv_cache_usage_perc",
		WindowSeconds: 30, ScrapeSeconds: 5, Threshold: 0.7, PollingSeconds: 15,
		UpPods: 1, DownPods: 1, UpPeriodSeconds: 15, DownPeriodSeconds: 60, MetricMaxAgeSeconds: 10,
	}
	cfg := FixedLoadLiveConfig{Group: "V", ComparisonID: "independent-v", NativeKV: policy,
		NativeKeda: policy, Request: FixedLoadRequest{AllowedReplicas: []int{1, 2, 3, 4}}}
	if err := cfg.validateGroup(); err != nil {
		t.Fatal(err)
	}
	if !cfg.nativeGroup() || cfg.nativePolicy() != policy || cfg.NativeGPU != nil {
		t.Fatal("V must use its own native policy without G")
	}
	for _, mutate := range []func(*FixedLoadNativeKedaConfig){
		func(p *FixedLoadNativeKedaConfig) { p.Threshold = 70 },
		func(p *FixedLoadNativeKedaConfig) { p.WindowSeconds = 1 },
		func(p *FixedLoadNativeKedaConfig) { p.ScrapeSeconds = 1 },
		func(p *FixedLoadNativeKedaConfig) { p.IdentityJob = "" },
		func(p *FixedLoadNativeKedaConfig) { p.ServerAddress = "http://other.test.svc:9090" },
	} {
		p := *policy
		mutate(&p)
		current := cfg
		current.NativeKV = &p
		if err := current.validateGroup(); err == nil {
			t.Fatal("invalid KV policy accepted")
		}
	}
}
