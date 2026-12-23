package energyops

import (
	"fmt"
	"slices"
	"time"
)

const FixedLoadResidentEnergyScope = "target-gpu-residency-v2"

type FixedLoadGPURelease struct {
	RunID            string    `json:"runID"`
	UID              string    `json:"uid"`
	GPUUUID          string    `json:"gpuUUID"`
	Container        string    `json:"container"`
	At               time.Time `json:"at"`
	ContainerState   string    `json:"containerState"`
	GPUProcessesGone bool      `json:"gpuProcessesGone"`
	KnownGPUPIDs     []string  `json:"knownGPUPIDs"`
	ObservedGPUPIDs  []string  `json:"observedGPUPIDs"`
	SHA256           string    `json:"sha256"`
}

// FixedLoadResidentGPU bounds energy attribution, not statistical uncertainty.
type FixedLoadResidentGPU struct {
	GPUUUID string  `json:"gpuUUID"`
	LowerJ  float64 `json:"lowerJ"`
	UpperJ  float64 `json:"upperJ"`
}

// MeasureFixedLoadResidentEnergy excludes GPUs not allocated to the target.
// Transition brackets are widened for exporter lag and non-atomic acquisition.
func MeasureFixedLoadResidentEnergy(samples []FixedLoadLiveSample, pool []string, protocol CalibrationProtocol) ([]FixedLoadResidentGPU, error) {
	if len(samples) < 2 || len(pool) == 0 || protocol.MaxSourceAge <= 0 || protocol.MaxReadSkew <= 0 {
		return nil, fmt.Errorf("missing target GPU residency evidence")
	}
	known := make(map[string]bool)
	bindings := make(map[string]string)
	containers := make(map[string]string)
	for _, s := range samples {
		for _, p := range s.Pods {
			known[p.UID] = true
			if p.Container != "" {
				containers[p.UID] = p.Container
			}
			if p.GPUUUID != "" {
				if previous := bindings[p.UID]; previous != "" && previous != p.GPUUUID {
					return nil, fmt.Errorf("target GPU binding changed within a Pod lifecycle")
				}
				bindings[p.UID] = p.GPUUUID
			}
		}
	}
	for i, s := range samples {
		if s.GPUAllocationsBefore == nil || s.GPUAllocationsAfter == nil || s.StartedAt.IsZero() ||
			s.At.Before(s.StartedAt) || i > 0 && !s.At.After(samples[i-1].At) {
			return nil, fmt.Errorf("missing or unordered target GPU allocation samples")
		}
		for _, allocations := range []map[string]string{s.GPUAllocationsBefore, s.GPUAllocationsAfter} {
			owners := make(map[string]bool)
			for gpu, uid := range allocations {
				if uid == "" || !known[uid] || owners[uid] || !slices.Contains(pool, gpu) ||
					bindings[uid] != "" && bindings[uid] != gpu {
					return nil, fmt.Errorf("unbound or shared target GPU allocation")
				}
				owners[uid] = true
			}
		}
		for _, gpu := range pool {
			value, ok := s.EnergyJ[gpu]
			if !ok || !finite(value) || value < 0 || i > 0 && value < samples[i-1].EnergyJ[gpu] {
				return nil, fmt.Errorf("missing or reset resident GPU energy counter")
			}
		}
		if i > 0 {
			releases := make(map[string]FixedLoadGPURelease)
			for _, release := range s.GPUReleases {
				releases[release.UID] = release
			}
			for _, previous := range []map[string]string{
				samples[i-1].GPUAllocationsBefore, samples[i-1].GPUAllocationsAfter,
			} {
				for gpu, uid := range previous {
					if s.GPUAllocationsBefore[gpu] == uid || s.GPUAllocationsAfter[gpu] == uid {
						continue
					}
					release, ok := releases[uid]
					if !ok || release.GPUUUID != gpu || !release.GPUProcessesGone ||
						len(release.KnownGPUPIDs) == 0 || len(release.ObservedGPUPIDs) != 0 ||
						containers[uid] != "" && release.Container != containers[uid] ||
						!slices.Contains([]string{"exited", "dead", "absent"}, release.ContainerState) ||
						release.At.IsZero() || release.At.After(s.At) || !validSHA256(release.SHA256) {
						return nil, fmt.Errorf("target GPU disappeared without runtime release proof")
					}
				}
			}
		}
	}
	padding := time.Duration(protocol.MaxSourceAge) + time.Duration(protocol.MaxReadSkew)
	var result []FixedLoadResidentGPU
	for _, gpu := range pool {
		row := FixedLoadResidentGPU{GPUUUID: gpu}
		present := false
		for i := 1; i < len(samples); i++ {
			begin, end := samples[i-1], samples[i]
			if end.At.Sub(begin.At) > time.Duration(protocol.MaxSourceAge) {
				return nil, fmt.Errorf("target GPU residency sample gap exceeded")
			}
			delta := end.EnergyJ[gpu] - begin.EnergyJ[gpu]
			owned, unowned := false, false
			owner := ""
			for j, s := range samples {
				if j != i && j != i-1 && (s.At.Before(begin.StartedAt.Add(-padding)) ||
					s.StartedAt.After(end.At.Add(padding))) {
					continue
				}
				for _, allocations := range []map[string]string{s.GPUAllocationsBefore, s.GPUAllocationsAfter} {
					if allocations[gpu] != "" {
						if owner != "" && owner != allocations[gpu] {
							unowned = true
						}
						owner = allocations[gpu]
						owned, present = true, true
					} else {
						unowned = true
					}
				}
			}
			if owned {
				row.UpperJ += delta
				if !unowned {
					row.LowerJ += delta
				}
			}
		}
		if present {
			result = append(result, row)
		}
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("no proven target GPU residency")
	}
	return result, nil
}
