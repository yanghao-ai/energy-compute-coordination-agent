package contract

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"time"
)

// ResidentOwner is a checkpoint allocation, including startup before routing.
type ResidentOwner struct {
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	PodUID    string `json:"podUID"`
	Container string `json:"container"`
}

// ResidencySample remains measurable with no running inference endpoints.
type ResidencySample struct {
	Binding
	Version           string                     `json:"version"`
	ID                string                     `json:"id"`
	MeterID           string                     `json:"meterID"`
	SessionID         string                     `json:"sessionID"`
	Node              string                     `json:"node"`
	StartedAt         time.Time                  `json:"startedAt"`
	CompletedAt       time.Time                  `json:"completedAt"`
	EnergyStartedAt   time.Time                  `json:"energyStartedAt"`
	EnergyCompletedAt time.Time                  `json:"energyCompletedAt"`
	EnergyJoules      map[string]float64         `json:"energyJoules"`
	EnergyProgress    map[string]CounterProgress `json:"energyProgress"`
	Before            map[string]ResidentOwner   `json:"before"`
	After             map[string]ResidentOwner   `json:"after"`
	BeforeDigest      string                     `json:"beforeDigest"`
	AfterDigest       string                     `json:"afterDigest"`
	Persisted         bool                       `json:"persisted"`
	Digest            string                     `json:"digest"`
}

// Seal hashes the complete allocation/counter evidence.
func (s *ResidencySample) Seal() error {
	copy := *s
	copy.Digest = ""
	digest, err := hashJSON(copy)
	if err != nil {
		return err
	}
	s.Digest = digest
	return nil
}

// Validate does not infer a runtime release from an empty checkpoint.
func (s ResidencySample) Validate(now time.Time, limits Limits) error {
	if err := s.Binding.Validate(); err != nil {
		return err
	}
	if s.Version != "cpca-meter-residency-v1" || s.ID == "" || limits.MeterID == "" ||
		limits.ScopeID == "" || limits.Node == "" || limits.MaxReadSkew <= 0 || limits.MaxAge <= 0 ||
		limits.MaxCounterStall < 0 || s.MeterID != limits.MeterID || s.ScopeID != limits.ScopeID ||
		s.Node != limits.Node || s.SessionID == "" ||
		limits.SessionID != "" && limits.SessionID != s.SessionID ||
		limits.RunID != "" && limits.RunID != s.RunID || limits.RequireDurable && !s.Persisted {
		return fmt.Errorf("residency identity, run, session or durability mismatch")
	}
	if s.StartedAt.IsZero() || s.CompletedAt.Before(s.StartedAt) || s.CompletedAt.After(now) ||
		now.Sub(s.CompletedAt) > limits.MaxAge || s.CompletedAt.Sub(s.StartedAt) > limits.MaxReadSkew ||
		s.EnergyStartedAt.Before(s.StartedAt) || s.EnergyCompletedAt.Before(s.EnergyStartedAt) ||
		s.EnergyCompletedAt.After(s.CompletedAt) || len(s.EnergyJoules) == 0 ||
		s.Before == nil || s.After == nil || !digestText(s.BeforeDigest) || !digestText(s.AfterDigest) {
		return fmt.Errorf("missing or unbounded residency acquisition")
	}
	for gpu, value := range s.EnergyJoules {
		if gpu == "" || !nonnegative(value) {
			return fmt.Errorf("invalid residency energy counter")
		}
	}
	for _, owners := range []map[string]ResidentOwner{s.Before, s.After} {
		for gpu, owner := range owners {
			if _, ok := s.EnergyJoules[gpu]; !ok || owner.Namespace == "" || owner.Pod == "" ||
				owner.PodUID == "" || owner.Container == "" {
				return fmt.Errorf("unscoped or unidentified resident allocation")
			}
		}
	}
	if err := s.validateProgress(limits.MaxCounterStall); err != nil {
		return err
	}
	copy := s
	if err := copy.Seal(); err != nil || copy.Digest != s.Digest {
		return fmt.Errorf("residency evidence digest mismatch")
	}
	return nil
}

func (s ResidencySample) validateProgress(maxStall time.Duration) error {
	progress := Snapshot{EnergyJoules: s.EnergyJoules, EnergyProgress: s.EnergyProgress,
		EnergyCompletedAt: s.EnergyCompletedAt}
	return progress.validateProgress(maxStall)
}

// ResidencyBounds explicitly labels the exporter delay as a supplied assumption.
// Counter-progress observations cannot establish this upper bound.
type ResidencyBounds struct {
	MaxSampleGap      time.Duration `json:"maxSampleGap"`
	ExporterLagBound  time.Duration `json:"exporterLagBound"`
	LagBasis          string        `json:"lagBasis"`
	LagEvidenceDigest string        `json:"lagEvidenceDigest"`
}

// Validate requires an explicit conditional lag assumption, not a progress proxy.
func (b ResidencyBounds) Validate(maxReadSkew time.Duration) error {
	if b.MaxSampleGap <= 0 || b.ExporterLagBound < 0 || b.LagBasis != "configured-upper-bound" ||
		!digestText(b.LagEvidenceDigest) || maxReadSkew <= 0 ||
		b.ExporterLagBound > time.Duration(1<<63-1)-maxReadSkew {
		return fmt.Errorf("explicit sampling and exporter-lag assumptions are required")
	}
	return nil
}

// ResidentEnergy contains conditional bounds, never a fabricated point estimate.
type ResidentEnergy struct {
	BeginID       string              `json:"beginID"`
	EndID         string              `json:"endID"`
	Basis         string              `json:"basis"`
	Bounds        ResidencyBounds     `json:"bounds"`
	MaxReadSkew   time.Duration       `json:"maxReadSkew"`
	SourcesDigest string              `json:"sourcesDigest"`
	PerGPU        []ResidentGPUEnergy `json:"perGPU"`
	LowerJ        float64             `json:"lowerJ"`
	UpperJ        float64             `json:"upperJ"`
	PoolEnergyJ   float64             `json:"poolEnergyJ"`
}

// ResidentGPUEnergy retains uncertainty for each explicitly scoped GPU.
type ResidentGPUEnergy struct {
	GPUUUID string  `json:"gpuUUID"`
	LowerJ  float64 `json:"lowerJ"`
	UpperJ  float64 `json:"upperJ"`
}

func validateResidencyOwners(samples []ResidencySample, events []LifecycleEvent, limits Limits) error {
	last := samples[len(samples)-1]
	if _, err := ReplayLifecycles(events, samples[0].Binding, last.CompletedAt, limits.MaxReadSkew); err != nil {
		return err
	}
	releases := map[string]LifecycleEvent{}
	for _, event := range events {
		if event.Kind == "release" {
			releases[event.Point.PodUID] = event
		}
	}
	bindings := map[string]ResidentOwner{}
	devices := map[string][]string{}
	previous := map[string]ResidentOwner{}
	for _, sample := range samples {
		for _, owners := range []map[string]ResidentOwner{sample.Before, sample.After} {
			currentDevices := map[string][]string{}
			for gpu, owner := range owners {
				if prior, exists := bindings[owner.PodUID]; exists && prior != owner {
					return fmt.Errorf("resident Pod identity changed")
				}
				bindings[owner.PodUID] = owner
				currentDevices[owner.PodUID] = append(currentDevices[owner.PodUID], gpu)
				if release, exists := releases[owner.PodUID]; exists && !sample.StartedAt.Before(release.Point.At) {
					return fmt.Errorf("released process reappeared in resident allocation")
				}
			}
			for uid, gpus := range currentDevices {
				slices.Sort(gpus)
				if prior, exists := devices[uid]; exists && !slices.Equal(prior, gpus) {
					return fmt.Errorf("GPU binding changed within a resident Pod lifetime")
				}
				devices[uid] = gpus
			}
			for gpu, prior := range previous {
				if owners[gpu] == prior {
					continue
				}
				release, exists := releases[prior.PodUID]
				if !exists || release.Point.Namespace != prior.Namespace || release.Point.Pod != prior.Pod ||
					release.Point.Container != prior.Container || !slices.Contains(release.Point.GPUUUIDs, gpu) ||
					release.Point.At.After(sample.CompletedAt) {
					return fmt.Errorf("resident GPU disappeared or changed owner without release proof")
				}
			}
			previous = owners
		}
	}
	return nil
}

// MeasureResidentEnergy bounds a selected interval, allowing extra guard samples.
// Bounds are conditional on checkpoint sampling and the explicit exporter-lag
// assumption. Unobserved transitions cannot be ruled out by polling alone.
func MeasureResidentEnergy(samples []ResidencySample, events []LifecycleEvent, beginID, endID string,
	limits Limits, bounds ResidencyBounds) (ResidentEnergy, error) {
	out := ResidentEnergy{BeginID: beginID, EndID: endID, Bounds: bounds, MaxReadSkew: limits.MaxReadSkew,
		Basis: "conditional-checkpoint-sampled-residency-v1"}
	if err := bounds.Validate(limits.MaxReadSkew); err != nil {
		return out, err
	}
	if len(samples) < 2 {
		return out, fmt.Errorf("at least two residency samples are required")
	}
	begin, end := -1, -1
	ids := map[string]bool{}
	guardLimits := limits
	guardLimits.MaxCounterStall = 0
	for i, sample := range samples {
		if err := sample.Validate(sample.CompletedAt, guardLimits); err != nil {
			return out, err
		}
		if ids[sample.ID] || sample.Binding != samples[0].Binding || sample.SessionID != samples[0].SessionID ||
			len(sample.EnergyJoules) != len(samples[0].EnergyJoules) ||
			i > 0 && (!sample.StartedAt.After(samples[i-1].CompletedAt) ||
				sample.CompletedAt.Sub(samples[i-1].CompletedAt) > bounds.MaxSampleGap) {
			return out, fmt.Errorf("changed scope/session, duplicate or gapped residency evidence")
		}
		ids[sample.ID] = true
		for gpu, value := range sample.EnergyJoules {
			if _, ok := samples[0].EnergyJoules[gpu]; !ok || i > 0 && value < samples[i-1].EnergyJoules[gpu] {
				return out, fmt.Errorf("missing or reset scoped residency counter")
			}
		}
		if sample.ID == beginID {
			begin = i
		}
		if sample.ID == endID {
			end = i
		}
	}
	if begin < 0 || end <= begin {
		return out, fmt.Errorf("a measured begin/end interval is required")
	}
	for _, sample := range samples[begin : end+1] {
		if err := sample.validateProgress(limits.MaxCounterStall); err != nil {
			return out, err
		}
	}
	if err := validateResidencyOwners(samples, events, limits); err != nil {
		return out, err
	}
	padding := bounds.ExporterLagBound + limits.MaxReadSkew
	for gpu := range samples[0].EnergyJoules {
		owned, changes := make([]int, 2*len(samples)+1), make([]int, 2*len(samples)+1)
		previous := ""
		for i, sample := range samples {
			for j, owners := range []map[string]ResidentOwner{sample.Before, sample.After} {
				index, uid := 2*i+j, owners[gpu].PodUID
				owned[index+1], changes[index+1] = owned[index], changes[index]
				if uid != "" {
					owned[index+1]++
				}
				if index > 0 && uid != previous {
					changes[index+1]++
				}
				previous = uid
			}
		}
		row := ResidentGPUEnergy{GPUUUID: gpu}
		for i := begin + 1; i <= end; i++ {
			left := samples[i-1].StartedAt.Add(-padding)
			right := samples[i].CompletedAt.Add(padding)
			lo := sort.Search(len(samples), func(j int) bool { return !samples[j].CompletedAt.Before(left) })
			hi := sort.Search(len(samples), func(j int) bool { return samples[j].StartedAt.After(right) }) - 1
			lo, hi = min(lo, i-1), max(hi, i)
			start, stop := 2*lo, 2*hi+2
			count := owned[stop] - owned[start]
			unbounded := left.Before(samples[0].CompletedAt) || right.After(samples[len(samples)-1].StartedAt)
			delta := samples[i].EnergyJoules[gpu] - samples[i-1].EnergyJoules[gpu]
			if count > 0 || unbounded {
				row.UpperJ += delta
				if !unbounded && count == stop-start && changes[stop]-changes[start+1] == 0 {
					row.LowerJ += delta
				}
			}
		}
		poolDelta := samples[end].EnergyJoules[gpu] - samples[begin].EnergyJoules[gpu]
		row.UpperJ = min(row.UpperJ, poolDelta)
		row.LowerJ = min(row.LowerJ, row.UpperJ)
		out.PerGPU = append(out.PerGPU, row)
		out.LowerJ += row.LowerJ
		out.UpperJ += row.UpperJ
		out.PoolEnergyJ += poolDelta
	}
	slices.SortFunc(out.PerGPU, func(a, b ResidentGPUEnergy) int {
		switch {
		case a.GPUUUID < b.GPUUUID:
			return -1
		case a.GPUUUID > b.GPUUUID:
			return 1
		default:
			return 0
		}
	})
	if math.IsInf(out.LowerJ, 0) || math.IsInf(out.UpperJ, 0) || math.IsInf(out.PoolEnergyJ, 0) {
		return out, fmt.Errorf("resident energy overflow")
	}
	digest, err := hashJSON(struct {
		Samples []ResidencySample
		Events  []LifecycleEvent
		Limits  Limits
	}{samples, events, limits})
	if err != nil {
		return out, err
	}
	out.SourcesDigest = digest
	return out, nil
}
