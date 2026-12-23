package evidence

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// MeasureResidency replays archived counters/allocations and lifecycle proofs.
// It invokes no sensor, runtime, Kubernetes client or inference endpoint.
func (j *Journal) MeasureResidency(ctx context.Context, binding contract.Binding, beginID, endID string,
	limits contract.Limits, bounds contract.ResidencyBounds) (contract.ResidentEnergy, error) {
	if err := binding.Validate(); err != nil {
		return contract.ResidentEnergy{}, err
	}
	if limits.ScopeID != binding.ScopeID || limits.RunID != binding.RunID {
		return contract.ResidentEnergy{}, fmt.Errorf("resident replay requires exact scope and run limits")
	}
	records, err := j.List(ctx, binding.ScopeID, binding.RunID, "residency")
	if err != nil {
		return contract.ResidentEnergy{}, err
	}
	samples := make([]contract.ResidencySample, 0, len(records))
	for _, record := range records {
		var sample contract.ResidencySample
		if err := json.Unmarshal(record.Body, &sample); err != nil {
			return contract.ResidentEnergy{}, err
		}
		if sample.Binding != binding {
			return contract.ResidentEnergy{}, fmt.Errorf("resident replay owner/nonce mismatch")
		}
		samples = append(samples, sample)
	}
	records, err = j.List(ctx, binding.ScopeID, binding.RunID, "lifecycle")
	if err != nil {
		return contract.ResidentEnergy{}, err
	}
	events, err := decodeLifecycles(records)
	if err != nil {
		return contract.ResidentEnergy{}, err
	}
	return contract.MeasureResidentEnergy(samples, events, beginID, endID, limits, bounds)
}
