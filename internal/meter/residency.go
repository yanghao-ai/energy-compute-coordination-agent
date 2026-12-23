package meter

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

type residencyState struct {
	Binding  contract.Binding
	Known    map[string]contract.ResidentOwner
	Previous map[string]contract.ResidentOwner
}

func releasedResident(gpu string, owner contract.ResidentOwner, states contract.LifecycleResult) (bool, error) {
	state, exists := states.Processes[owner.PodUID]
	if !exists {
		return false, nil
	}
	point := state.Last
	if point.Namespace != owner.Namespace || point.Pod != owner.Pod || point.Container != owner.Container ||
		!slices.Contains(point.GPUUUIDs, gpu) {
		return false, fmt.Errorf("resident allocation and runtime lifecycle identities differ")
	}
	return state.Release != nil, nil
}

func retainResidents(raw, previous map[string]contract.ResidentOwner, states contract.LifecycleResult) (map[string]contract.ResidentOwner, error) {
	out := maps.Clone(raw)
	for gpu, owner := range raw {
		released, err := releasedResident(gpu, owner, states)
		if err != nil {
			return nil, err
		}
		if released {
			delete(out, gpu)
		}
	}
	for gpu, owner := range previous {
		released, err := releasedResident(gpu, owner, states)
		if err != nil {
			return nil, err
		}
		if released {
			continue
		}
		if current, exists := out[gpu]; exists && current != owner {
			return nil, fmt.Errorf("GPU %s reused before proven release", gpu)
		}
		out[gpu] = owner
	}
	return out, nil
}

func rememberResidents(known map[string]contract.ResidentOwner, owners map[string]contract.ResidentOwner) error {
	for _, owner := range owners {
		if prior, exists := known[owner.PodUID]; exists && prior != owner {
			return fmt.Errorf("resident identity changed for the same Pod")
		}
		known[owner.PodUID] = owner
	}
	return nil
}

// CaptureResidency is a trusted Meter-side acquisition entry, not a sensor upload.
// It samples energy even when no inference endpoint is running. Disappeared
// checkpoint entries remain resident until durable runtime release proof exists.
func (m *Meter) CaptureResidency(ctx context.Context, binding contract.Binding) (contract.ResidencySample, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out contract.ResidencySample
	var err error
	discovery, ok := m.discovery.(ResidencyDiscovery)
	if !ok || m.cfg.Journal == nil || binding.ScopeID != m.cfg.ScopeID || binding.RunID != m.cfg.RunID {
		return out, fmt.Errorf("residency capture requires durable run-bound allocation discovery")
	}
	ctx, cancel := context.WithTimeout(ctx, m.cfg.MaxReadSkew)
	defer cancel()
	if err := m.cfg.Journal.BindRun(ctx, binding); err != nil {
		return out, err
	}
	known, previous := map[string]contract.ResidentOwner{}, map[string]contract.ResidentOwner{}
	if m.residency != nil {
		if m.residency.Binding != binding {
			return out, fmt.Errorf("resident acquisition owner changed")
		}
		known, previous = maps.Clone(m.residency.Known), maps.Clone(m.residency.Previous)
	} else {
		records, err := m.cfg.Journal.List(ctx, binding.ScopeID, binding.RunID, "residency")
		if err != nil {
			return out, err
		}
		for _, record := range records {
			var sample contract.ResidencySample
			if err := json.Unmarshal(record.Body, &sample); err != nil {
				return out, err
			}
			if sample.Binding != binding || sample.SessionID != m.sessionID ||
				sample.MeterID != m.cfg.MeterID || sample.Node != m.cfg.Node {
				return out, fmt.Errorf("resident session changed; archive replay is allowed but acquisition requires a new run")
			}
			for _, owners := range []map[string]contract.ResidentOwner{sample.Before, sample.After} {
				if err := rememberResidents(known, owners); err != nil {
					return out, err
				}
			}
			previous = sample.After
		}
	}
	out = contract.ResidencySample{Binding: binding, Version: "cpca-meter-residency-v1",
		ID: rand.Text(), MeterID: m.cfg.MeterID, SessionID: m.sessionID, Node: m.cfg.Node,
		StartedAt: time.Now().UTC(), EnergyJoules: map[string]float64{}, Persisted: true}
	read := func(prior map[string]contract.ResidentOwner) (map[string]contract.ResidentOwner, string, error) {
		observed, err := discovery.ResidentAllocations(ctx, m.cfg.GPUUUIDs, maps.Clone(known))
		if err != nil {
			return nil, "", err
		}
		if err := observed.validate(m.cfg.GPUUUIDs); err != nil {
			return nil, "", err
		}
		states, err := m.cfg.Journal.Lifecycles(ctx, binding, time.Now(), m.cfg.MaxReadSkew)
		if err != nil {
			return nil, "", err
		}
		owners, err := retainResidents(observed.Owners, prior, states)
		if err != nil {
			return nil, "", err
		}
		if err := rememberResidents(known, owners); err != nil {
			return nil, "", err
		}
		digest, err := residencyDigest(struct {
			Observation AllocationObservation
			Retained    map[string]contract.ResidentOwner
			Lifecycles  contract.LifecycleResult
		}{observed, owners, states})
		return owners, digest, err
	}
	out.Before, out.BeforeDigest, err = read(previous)
	if err != nil {
		return contract.ResidencySample{}, err
	}
	out.EnergyStartedAt = time.Now().UTC()
	values, err := m.energy.StrictDeviceEnergyJoules(ctx)
	if err != nil {
		return contract.ResidencySample{}, err
	}
	out.EnergyCompletedAt = time.Now().UTC()
	for _, gpu := range m.cfg.GPUUUIDs {
		value, ok := values[gpu]
		if !ok {
			return contract.ResidencySample{}, fmt.Errorf("missing scoped residency energy")
		}
		out.EnergyJoules[gpu] = value
	}
	out.After, out.AfterDigest, err = read(out.Before)
	if err != nil {
		return contract.ResidencySample{}, err
	}
	next, err := m.counterProgress(out.EnergyJoules, out.EnergyCompletedAt)
	if err != nil {
		return contract.ResidencySample{}, err
	}
	out.EnergyProgress = map[string]contract.CounterProgress{}
	for gpu, state := range next {
		out.EnergyProgress[gpu] = cloneProgress(state.Evidence)
	}
	out.CompletedAt = time.Now().UTC()
	if err := out.Seal(); err != nil {
		return contract.ResidencySample{}, err
	}
	if err := out.Validate(out.CompletedAt, contract.Limits{MeterID: m.cfg.MeterID, ScopeID: m.cfg.ScopeID,
		RunID: m.cfg.RunID, Node: m.cfg.Node, MaxAge: m.cfg.MaxReadSkew, MaxReadSkew: m.cfg.MaxReadSkew,
		RequireDurable: true}); err != nil {
		return contract.ResidencySample{}, err
	}
	if _, err := m.cfg.Journal.Put(ctx, "residency", out.ID, binding.ScopeID, binding.RunID, out.CompletedAt, out); err != nil {
		return contract.ResidencySample{}, err
	}
	m.progress = next
	m.residency = &residencyState{Binding: binding, Known: known, Previous: maps.Clone(out.After)}
	return out, nil
}
