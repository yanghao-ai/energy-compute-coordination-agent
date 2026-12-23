// Package contract defines CPCA's versioned Meter evidence, independent of experiments.
package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"time"
)

// Version identifies this project's extension, not an upstream Meter RPC.
const Version = "cpca-meter-snapshot-v1"

// Attribution carries optional upstream Aitra Meter Kubernetes metadata
// from Pod labels/annotations (aitra-ai.github.io/*).
type Attribution struct {
	ModelName  string `json:"modelName,omitempty"`
	Workload   string `json:"workload,omitempty"`
	Precision  string `json:"precision,omitempty"`
	Team       string `json:"team,omitempty"`
	CostCentre string `json:"costCentre,omitempty"`
}

// Target identifies one inference process and its exclusive GPU allocation.
type Target struct {
	Namespace   string       `json:"namespace"`
	Pod         string       `json:"pod"`
	PodUID      string       `json:"podUID"`
	Container   string       `json:"container"`
	ProcessID   string       `json:"processID"`
	Model       string       `json:"model"`
	GPUUUIDs    []string     `json:"gpuUUIDs"`
	Ready       bool         `json:"ready"`
	Attribution *Attribution `json:"attribution,omitempty"`
}

// Reading retains counters rather than a precomputed, irreversible J/token ratio.
type Reading struct {
	Target
	EngineBootID string    `json:"engineBootID,omitempty"`
	EnginePID    int       `json:"enginePID,omitempty"`
	OutputTokens uint64    `json:"outputTokens"`
	Running      uint64    `json:"running"`
	Waiting      uint64    `json:"waiting"`
	StartedAt    time.Time `json:"startedAt"`
	CompletedAt  time.Time `json:"completedAt"`
}

// CounterProgress describes observed counter changes, not exporter refresh times.
type CounterProgress struct {
	FirstObservedAt time.Time  `json:"firstObservedAt"`
	LastChangedAt   *time.Time `json:"lastChangedAt,omitempty"`
	Observations    uint64     `json:"observations"`
}

// Snapshot records acquisition boundaries, not invented exporter source timestamps.
type Snapshot struct {
	Version           string                     `json:"version"`
	ID                string                     `json:"id"`
	MeterID           string                     `json:"meterID"`
	SessionID         string                     `json:"sessionID"`
	RunID             string                     `json:"runID,omitempty"`
	ScopeID           string                     `json:"scopeID"`
	Node              string                     `json:"node"`
	Mode              string                     `json:"mode"`
	StartedAt         time.Time                  `json:"startedAt"`
	CompletedAt       time.Time                  `json:"completedAt"`
	EnergyStartedAt   time.Time                  `json:"energyStartedAt"`
	EnergyCompletedAt time.Time                  `json:"energyCompletedAt"`
	EnergyJoules      map[string]float64         `json:"energyJoules"`
	TemperatureC      map[string]float64         `json:"temperatureC,omitempty"`
	EnergyProgress    map[string]CounterProgress `json:"energyProgress,omitempty"`
	Readings          []Reading                  `json:"readings"`
	Persisted         bool                       `json:"persisted"`
	Digest            string                     `json:"digest"`
}

// Limits binds a consumer to one configured Meter scope and freshness budget.
type Limits struct {
	MeterID               string
	SessionID             string
	RunID                 string
	ScopeID               string
	Node                  string
	MaxAge                time.Duration
	MaxReadSkew           time.Duration
	RequireDurable        bool
	RequireEngineIdentity bool
	MaxCounterStall       time.Duration
}

// Seal hashes evidence for archive integrity; authentication is a separate concern.
func (s *Snapshot) Seal() error {
	digest, err := s.hash()
	if err != nil {
		return err
	}
	s.Digest = digest
	return nil
}

func (s Snapshot) hash() (string, error) {
	s.Digest = ""
	return hashJSON(s)
}

func hashJSON(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// Validate rejects stale, ambiguous or incomplete evidence without fallback.
func (s Snapshot) Validate(now time.Time, limits Limits) error {
	if limits.MeterID == "" || limits.ScopeID == "" || limits.Node == "" ||
		limits.MaxAge <= 0 || limits.MaxReadSkew <= 0 || limits.MaxCounterStall < 0 {
		return fmt.Errorf("explicit Meter identity, scope, node and positive time limits are required")
	}
	if s.Version != Version || s.ID == "" || s.SessionID == "" ||
		s.MeterID != limits.MeterID || s.ScopeID != limits.ScopeID || s.Node != limits.Node ||
		limits.SessionID != "" && s.SessionID != limits.SessionID ||
		limits.RunID != "" && s.RunID != limits.RunID ||
		limits.RequireDurable && (!s.Persisted || s.RunID == "") ||
		s.Mode != "single-endpoint" && s.Mode != "per-model" {
		return fmt.Errorf("meter version, identity, session, scope or mode mismatch")
	}
	if s.StartedAt.IsZero() || s.CompletedAt.Before(s.StartedAt) || s.CompletedAt.After(now) ||
		now.Sub(s.CompletedAt) > limits.MaxAge || s.CompletedAt.Sub(s.StartedAt) > limits.MaxReadSkew ||
		s.EnergyStartedAt.Before(s.StartedAt) || s.EnergyCompletedAt.Before(s.EnergyStartedAt) ||
		s.EnergyCompletedAt.After(s.CompletedAt) {
		return fmt.Errorf("invalid, stale or excessive acquisition interval")
	}
	if len(s.Readings) == 0 || len(s.EnergyJoules) == 0 ||
		s.Mode == "single-endpoint" && len(s.Readings) != 1 {
		return fmt.Errorf("missing or ambiguous Meter readings")
	}
	for gpu, energy := range s.EnergyJoules {
		if gpu == "" || math.IsNaN(energy) || math.IsInf(energy, 0) || energy < 0 {
			return fmt.Errorf("invalid GPU cumulative energy")
		}
	}
	if err := s.validateProgress(limits.MaxCounterStall); err != nil {
		return err
	}
	pods, gpus := map[string]bool{}, map[string]bool{}
	for _, reading := range s.Readings {
		if reading.Namespace == "" || reading.Pod == "" || reading.PodUID == "" ||
			reading.Container == "" || reading.ProcessID == "" || reading.Model == "" ||
			pods[reading.PodUID] || len(reading.GPUUUIDs) == 0 ||
			reading.StartedAt.Before(s.StartedAt) || reading.CompletedAt.Before(reading.StartedAt) ||
			reading.CompletedAt.After(s.CompletedAt) {
			return fmt.Errorf("missing, duplicate or unbounded process reading")
		}
		if (reading.EngineBootID == "") != (reading.EnginePID == 0) || reading.EnginePID < 0 ||
			limits.RequireEngineIdentity && reading.EngineBootID == "" {
			return fmt.Errorf("missing or inconsistent inference engine identity")
		}
		pods[reading.PodUID] = true
		for _, gpu := range reading.GPUUUIDs {
			if _, ok := s.EnergyJoules[gpu]; !ok || gpus[gpu] {
				return fmt.Errorf("missing or shared GPU energy attribution")
			}
			gpus[gpu] = true
		}
	}
	digest, err := s.hash()
	if err != nil || digest != s.Digest {
		return fmt.Errorf("meter evidence digest mismatch")
	}
	return nil
}

// Window is valid only for unchanged process/allocation sets at its boundaries.
// Dynamic lifecycle finalization requires additional evidence, not guessed deltas.
type Window struct {
	BeginID        string             `json:"beginID"`
	EndID          string             `json:"endID"`
	EnergyJoules   float64            `json:"energyJoules"`
	OutputTokens   uint64             `json:"outputTokens"`
	JoulesPerToken *float64           `json:"joulesPerToken"`
	PerPodEnergy   map[string]float64 `json:"perPodEnergy"`
	ResidualEnergy float64            `json:"residualEnergy"`
}

// MeasureWindow differences counters and refuses resets or unfinalized lifecycles.
func MeasureWindow(begin, end Snapshot, limits Limits, maxGap time.Duration) (Window, error) {
	out := Window{BeginID: begin.ID, EndID: end.ID, PerPodEnergy: map[string]float64{}}
	for _, snapshot := range []Snapshot{begin, end} {
		if err := snapshot.Validate(snapshot.CompletedAt, limits); err != nil {
			return out, err
		}
	}
	if maxGap <= 0 || !end.StartedAt.After(begin.CompletedAt) ||
		end.CompletedAt.Sub(begin.CompletedAt) > maxGap ||
		begin.SessionID != end.SessionID || begin.Mode != end.Mode ||
		len(begin.EnergyJoules) != len(end.EnergyJoules) || len(begin.Readings) != len(end.Readings) {
		return out, fmt.Errorf("window has a gap, changed scope or unfinalized lifecycle")
	}
	deltas := map[string]float64{}
	for gpu, before := range begin.EnergyJoules {
		after, ok := end.EnergyJoules[gpu]
		if !ok || after < before {
			return out, fmt.Errorf("missing or reset GPU counter")
		}
		deltas[gpu] = after - before
	}
	previous := map[string]Reading{}
	for _, reading := range begin.Readings {
		previous[reading.PodUID] = reading
	}
	owned := map[string]bool{}
	for _, reading := range end.Readings {
		before, ok := previous[reading.PodUID]
		if !ok || before.ProcessID != reading.ProcessID || before.Model != reading.Model ||
			before.EngineBootID != reading.EngineBootID || before.EnginePID != reading.EnginePID ||
			before.Namespace != reading.Namespace || before.Pod != reading.Pod ||
			before.Container != reading.Container || !slices.Equal(before.GPUUUIDs, reading.GPUUUIDs) ||
			reading.OutputTokens < before.OutputTokens {
			return out, fmt.Errorf("changed process/allocation or reset token counter")
		}
		delta := reading.OutputTokens - before.OutputTokens
		if ^uint64(0)-out.OutputTokens < delta {
			return out, fmt.Errorf("output token delta overflow")
		}
		out.OutputTokens += delta
		for _, gpu := range reading.GPUUUIDs {
			out.PerPodEnergy[reading.PodUID] += deltas[gpu]
			out.EnergyJoules += deltas[gpu]
			owned[gpu] = true
		}
	}
	for gpu, delta := range deltas {
		if !owned[gpu] {
			out.ResidualEnergy += delta
		}
	}
	if math.IsInf(out.EnergyJoules, 0) || math.IsInf(out.ResidualEnergy, 0) {
		return out, fmt.Errorf("window energy overflow")
	}
	if out.OutputTokens > 0 {
		ratio := out.EnergyJoules / float64(out.OutputTokens)
		out.JoulesPerToken = &ratio
	}
	return out, nil
}
