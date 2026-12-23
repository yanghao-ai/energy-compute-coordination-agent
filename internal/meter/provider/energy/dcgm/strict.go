package dcgm

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/promsample"
)

var milliJouleUnit = regexp.MustCompile(`\bmJ\b`)

// StrictDeviceEnergyJoules is a CPCA extension to the upstream Meter provider.
// Unlike legacy reads, it rejects ambiguous devices, units and invalid values.
func (d *DCGMProvider) StrictDeviceEnergyJoules(ctx context.Context) (map[string]float64, error) {
	families, err := promsample.Read(ctx, d.client, d.endpoint)
	if err != nil {
		return nil, err
	}
	family := families[d.energyMetric]
	if family == nil || len(family.Metric) == 0 {
		return nil, fmt.Errorf("missing DCGM energy counter")
	}
	help := family.GetHelp()
	if !strings.Contains(strings.ToLower(help), "millijoule") && !milliJouleUnit.MatchString(help) {
		return nil, fmt.Errorf("DCGM energy HELP must declare millijoules")
	}
	out := make(map[string]float64, len(family.Metric))
	for _, metric := range family.Metric {
		id := promsample.Label(metric, uuidLabel)
		if id == "" {
			return nil, fmt.Errorf("DCGM energy requires GPU UUID, not a local index")
		}
		if _, exists := out[id]; exists {
			return nil, fmt.Errorf("duplicate DCGM energy series for %s", id)
		}
		value, err := promsample.Value(metric)
		if err != nil {
			return nil, fmt.Errorf("DCGM energy %s: %w", id, err)
		}
		out[id] = value / 1000
	}
	return out, nil
}

const defaultTempMetric = "DCGM_FI_DEV_GPU_TEMP"

// StrictDeviceEnergyAndTemp reads cumulative energy (J) and optional GPU
// temperature (C) from a single DCGM Prometheus scrape.
func (d *DCGMProvider) StrictDeviceEnergyAndTemp(ctx context.Context) (map[string]float64, map[string]float64, error) {
	families, err := promsample.Read(ctx, d.client, d.endpoint)
	if err != nil {
		return nil, nil, err
	}
	family := families[d.energyMetric]
	if family == nil || len(family.Metric) == 0 {
		return nil, nil, fmt.Errorf("missing DCGM energy counter")
	}
	help := family.GetHelp()
	if !strings.Contains(strings.ToLower(help), "millijoule") && !milliJouleUnit.MatchString(help) {
		return nil, nil, fmt.Errorf("DCGM energy HELP must declare millijoules")
	}
	energy := make(map[string]float64, len(family.Metric))
	for _, metric := range family.Metric {
		id := promsample.Label(metric, uuidLabel)
		if id == "" {
			return nil, nil, fmt.Errorf("DCGM energy requires GPU UUID, not a local index")
		}
		if _, exists := energy[id]; exists {
			return nil, nil, fmt.Errorf("duplicate DCGM energy series for %s", id)
		}
		value, err := promsample.Value(metric)
		if err != nil {
			return nil, nil, fmt.Errorf("DCGM energy %s: %w", id, err)
		}
		energy[id] = value / 1000
	}
	var temps map[string]float64
	if tf := families[defaultTempMetric]; tf != nil && len(tf.Metric) > 0 {
		temps = make(map[string]float64, len(tf.Metric))
		for _, metric := range tf.Metric {
			id := promsample.Label(metric, uuidLabel)
			if id == "" {
				return nil, nil, fmt.Errorf("DCGM temperature requires GPU UUID, not a local index")
			}
			if _, exists := temps[id]; exists {
				return nil, nil, fmt.Errorf("duplicate DCGM temperature series for %s", id)
			}
			value, err := promsample.Value(metric)
			if err != nil {
				return nil, nil, fmt.Errorf("DCGM temperature %s: %w", id, err)
			}
			temps[id] = value
		}
	}
	return energy, temps, nil
}
