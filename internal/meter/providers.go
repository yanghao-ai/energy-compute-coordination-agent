package meter

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider"
	_ "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/energy/amd"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/energy/dcgm"
	_ "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/energy/kepler"
	_ "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/energy/nvml"
	_ "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/energy/zeus"
	_ "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/inference/genericprometheus"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/inference/vllm"
)

type perDeviceEnergyAdapter struct {
	perDevice provider.PerDeviceEnergy
}

func (a perDeviceEnergyAdapter) StrictDeviceEnergyJoules(ctx context.Context) (map[string]float64, error) {
	return a.perDevice.DeviceEnergyJoules(ctx)
}

// BuildEnergySource constructs a CPCA EnergySource from a registered Aitra Meter
// energy provider. "dcgm" (default) uses the single-scrape strict energy+temperature
// reader. Every other provider must implement provider.PerDeviceEnergy, because
// energy is attributed per GPU; the vendored nvml, zeus, kepler and amd providers
// only report node totals and are therefore refused.
func BuildEnergySource(name string, cfg map[string]string) (EnergySource, string, error) {
	if name == "" {
		name = "dcgm"
	}
	if name == "dcgm" {
		return dcgm.New(cfg), "dcgm", nil
	}
	ep, err := provider.NewEnergy(name, cfg)
	if err != nil {
		return nil, "", fmt.Errorf("energy provider %q: %w", name, err)
	}
	perDev, ok := ep.(provider.PerDeviceEnergy)
	if !ok {
		return nil, "", fmt.Errorf("energy provider %q does not implement PerDeviceEnergy (required for per-GPU attribution)", name)
	}
	return perDeviceEnergyAdapter{perDevice: perDev}, ep.Name(), nil
}

// BuildInferenceReader constructs a CPCA InferenceReader from any registered Aitra
// Meter inference provider. "vllm" (default) uses the single-scrape strict reader;
// "generic-prometheus" supports TGI, SGLang, Ollama, and custom Prometheus endpoints.
func BuildInferenceReader(name string, cfg map[string]string) (InferenceReader, string, error) {
	if name == "" {
		name = "vllm"
	}
	if name == "vllm" {
		return func(ctx context.Context, endpoint string) (vllm.Sample, error) {
			return vllm.NewStrict(endpoint).ReadSample(ctx)
		}, "vllm", nil
	}
	probeCfg := map[string]string{"endpoint": "http://127.0.0.1:8000/metrics"}
	maps.Copy(probeCfg, cfg)
	probe, err := provider.NewInference(name, probeCfg)
	if err != nil {
		return nil, "", fmt.Errorf("inference provider %q: %w", name, err)
	}
	resolvedName := probe.Name()
	baseCfg := maps.Clone(cfg)
	return func(ctx context.Context, endpoint string) (vllm.Sample, error) {
		epCfg := map[string]string{}
		maps.Copy(epCfg, baseCfg)
		epCfg["endpoint"] = endpoint
		p, err := provider.NewInference(name, epCfg)
		if err != nil {
			return vllm.Sample{}, err
		}
		started := time.Now().UTC()
		tokens, err := p.OutputTokens(ctx)
		if err != nil {
			return vllm.Sample{}, err
		}
		running, err := p.RequestsRunning(ctx)
		if err != nil {
			return vllm.Sample{}, err
		}
		model, err := p.ModelName(ctx)
		if err != nil {
			return vllm.Sample{}, err
		}
		completed := time.Now().UTC()
		if running < 0 {
			running = 0
		}
		return vllm.Sample{
			Model:        model,
			OutputTokens: tokens,
			Running:      uint64(running),
			Waiting:      0,
			StartedAt:    started,
			CompletedAt:  completed,
		}, nil
	}, resolvedName, nil
}
