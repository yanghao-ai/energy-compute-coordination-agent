package energyops

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
)

// FixedLoadProfileInputs pins the two calibration results that a profile was made from.
type FixedLoadProfileInputs struct {
	Main            CalibrationEvidenceRef `json:"main"`
	Boundary        CalibrationEvidenceRef `json:"boundary"`
	MaxSupportedQPS float64                `json:"maxSupportedQps,omitempty"`
}

// FixedLoadEnergy retains conditional energy bounds, not token-ratio confidence intervals.
type FixedLoadEnergy struct {
	Joules       float64 `json:"joules"`
	LowerJ       float64 `json:"conditionalLowerJ"`
	UpperJ       float64 `json:"conditionalUpperJ"`
	AverageWatts float64 `json:"averageWatts"`
}

// FixedLoadWindow uses the energy scope declared by its profile and benchmark layout.
type FixedLoadWindow struct {
	Seconds           int             `json:"seconds"`
	Energy            FixedLoadEnergy `json:"energy"`
	OutputTokens      int64           `json:"outputTokens"`
	JoulesPerToken    float64         `json:"joulesPerOutputToken"`
	AccountingSeconds float64         `json:"accountingSeconds,omitempty"`
}

// FixedLoadCell preserves rejected and unmeasured cells as well as passing observations.
type FixedLoadCell struct {
	QPS                     float64                    `json:"qps"`
	ActiveReplicas          int                        `json:"activeReplicas"`
	Status                  string                     `json:"status"`
	MeasurementValid        bool                       `json:"measurementValid"`
	ServicePass             bool                       `json:"servicePass"`
	NoAccumulationObserved  bool                       `json:"noAccumulationObserved"`
	Windows                 []FixedLoadWindow          `json:"windows"`
	Profile                 CalibrationEvidenceRef     `json:"profile"`
	Source                  CalibrationEvidenceRef     `json:"source"`
	TraceSHA256             string                     `json:"traceSHA256,omitempty"`
	BenchmarkLayout         string                     `json:"benchmarkLayout,omitempty"`
	BenchmarkCapacityStatus string                     `json:"benchmarkCapacityStatus,omitempty"`
	InvalidReasons          []string                   `json:"invalidReasons,omitempty"`
	Repeats                 []FixedLoadBenchmarkRepeat `json:"repeats,omitempty"`
}

// FixedLoadProfile is a reference catalog, never authorization for real scaling.
type FixedLoadProfile struct {
	Version                     string                 `json:"version"`
	Inputs                      FixedLoadProfileInputs `json:"inputs"`
	Scope                       string                 `json:"scope"`
	ResidentReplicas            int                    `json:"residentReplicas"`
	GPUUUIDs                    []string               `json:"gpuUUIDs"`
	WorkloadDigest              string                 `json:"workloadDigest"`
	IdentityCoverage            string                 `json:"identityCoverage"`
	RepeatsPerCell              int                    `json:"repeatsPerCell"`
	EligibleForAutomaticScaling bool                   `json:"eligibleForAutomaticScaling"`
	CapacityReferences          map[int]float64        `json:"capacityReferences"`
	Cells                       []FixedLoadCell        `json:"cells"`
	Limitations                 []string               `json:"limitations"`
	Digest                      string                 `json:"digest"`
	Benchmark                   *FixedLoadBenchmark    `json:"benchmark,omitempty"`
}

// LoadFixedLoadProfile reads only the profile; original evidence is not reopened.
func LoadFixedLoadProfile(ref CalibrationEvidenceRef) (FixedLoadProfile, error) {
	var profile FixedLoadProfile
	raw, err := readFixedLoadEvidence(ref, nil)
	if err != nil {
		return profile, err
	}
	if err := decodeCalibrationJSON(raw, &profile); err != nil {
		return FixedLoadProfile{}, err
	}
	if err := profile.Validate(); err != nil {
		return FixedLoadProfile{}, err
	}
	return profile, nil
}

// Validate checks the catalog seal and prevents contradictory status/scope/measurement records.
func (p FixedLoadProfile) Validate() error {
	seal := p.Digest
	p.Digest = ""
	digest, err := cycleDigest(p)
	benchmark := isFixedLoadBenchmarkVersion(p.Version)
	if err != nil || !calibrationDigest(seal) || seal != digest ||
		(p.Version != "energyops-fixed-load-reference-v1" && !benchmark) ||
		(p.Scope != "resident-active-fixed-pool" && (p.Version != fixedLoadConservativeBenchmarkVersion || p.Scope != "layout-gpus")) ||
		p.EligibleForAutomaticScaling || p.ResidentReplicas < 1 ||
		(!benchmark && len(p.GPUUUIDs) != p.ResidentReplicas) || !sameFixedLoadPool(p.GPUUUIDs, p.GPUUUIDs) ||
		!calibrationDigest(p.WorkloadDigest) || p.RepeatsPerCell < 1 || len(p.Cells) == 0 || len(p.CapacityReferences) == 0 {
		return fmt.Errorf("invalid profile seal or identity")
	}
	if !finite(p.Inputs.MaxSupportedQPS) || p.Inputs.MaxSupportedQPS < 0 {
		return fmt.Errorf("invalid configured profile load ceiling")
	}
	for _, ref := range []CalibrationEvidenceRef{p.Inputs.Main, p.Inputs.Boundary} {
		if ref.ID == "" || !validSHA256(ref.SHA256) {
			return fmt.Errorf("missing original profile provenance")
		}
	}
	if benchmark {
		return validateFixedLoadBenchmark(p)
	}
	if p.Benchmark != nil {
		return fmt.Errorf("benchmark metadata is not allowed in a legacy profile")
	}
	for n, qps := range p.CapacityReferences {
		if n < 1 || n > p.ResidentReplicas || !finite(qps) || qps <= 0 {
			return fmt.Errorf("invalid capacity reference")
		}
	}
	seen := map[string]bool{}
	for _, cell := range p.Cells {
		if cell.BenchmarkLayout != "" || cell.BenchmarkCapacityStatus != "" ||
			len(cell.Repeats) != 0 || len(cell.InvalidReasons) != 0 {
			return fmt.Errorf("benchmark cell metadata is not allowed in a legacy profile")
		}
		key := fmt.Sprintf("%g/%d", cell.QPS, cell.ActiveReplicas)
		if !finite(cell.QPS) || cell.QPS <= 0 || cell.ActiveReplicas < 1 || cell.ActiveReplicas > p.ResidentReplicas ||
			seen[key] || (cell.Profile != p.Inputs.Main && cell.Profile != p.Inputs.Boundary) {
			return fmt.Errorf("duplicate, invalid or unbound cell")
		}
		seen[key] = true
		if cell.Status == "outside-capacity-reference" {
			if len(cell.Windows) != 0 || cell.MeasurementValid || cell.ServicePass || cell.NoAccumulationObserved ||
				cell.QPS <= p.CapacityReferences[cell.ActiveReplicas] || cell.Source.ID != "" {
				return fmt.Errorf("inconsistent excluded cell")
			}
			continue
		}
		if (cell.Status != "pass" && cell.Status != "rejected") ||
			(cell.Status == "pass" && (!cell.MeasurementValid || !cell.ServicePass || !cell.NoAccumulationObserved)) ||
			cell.Source.ID == "" || !validSHA256(cell.Source.SHA256) || !validSHA256(cell.TraceSHA256) || len(cell.Windows) == 0 {
			return fmt.Errorf("inconsistent measured cell status or provenance")
		}
		windows := map[int]bool{}
		for _, window := range cell.Windows {
			if window.AccountingSeconds != 0 {
				return fmt.Errorf("legacy measurement window cannot aggregate repeat durations")
			}
			if window.Seconds <= 0 || windows[window.Seconds] {
				return fmt.Errorf("duplicate or invalid window")
			}
			windows[window.Seconds] = true
			if err := validateFixedLoadWindow(window); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateFixedLoadWindow(w FixedLoadWindow) error {
	e := w.Energy
	for _, v := range []float64{e.Joules, e.LowerJ, e.UpperJ, e.AverageWatts, w.JoulesPerToken} {
		if !finite(v) || v < 0 {
			return fmt.Errorf("invalid energy/token measurement")
		}
	}
	accounting := float64(w.Seconds)
	if w.AccountingSeconds != 0 {
		if !finite(w.AccountingSeconds) || w.AccountingSeconds <= 0 {
			return fmt.Errorf("invalid energy accounting duration")
		}
		accounting = w.AccountingSeconds
	}
	if w.OutputTokens <= 0 || e.LowerJ > e.Joules || e.UpperJ < e.Joules ||
		!nearFixedLoadValue(e.Joules/float64(w.OutputTokens), w.JoulesPerToken) ||
		!nearFixedLoadValue(e.Joules/accounting, e.AverageWatts) {
		return fmt.Errorf("inconsistent same-window energy/token ratio or bounds")
	}
	return nil
}

func nearFixedLoadValue(a, b float64) bool {
	return math.Abs(a-b) <= 1e-12*math.Max(1, math.Max(math.Abs(a), math.Abs(b)))
}

func readFixedLoadEvidence(ref CalibrationEvidenceRef, target any) ([]byte, error) {
	if ref.ID == "" || !validSHA256(ref.SHA256) {
		return nil, fmt.Errorf("profile/evidence path and expected SHA256 are required")
	}
	raw, err := os.ReadFile(ref.ID)
	if err != nil {
		return nil, err
	}
	if fixedLoadRawRef(ref.ID, raw).SHA256 != ref.SHA256 {
		return nil, fmt.Errorf("SHA256 mismatch: %s", ref.ID)
	}
	if target != nil {
		err = json.Unmarshal(raw, target)
	}
	return raw, err
}

func fixedLoadRawRef(path string, raw []byte) CalibrationEvidenceRef {
	hash := sha256.Sum256(raw)
	return CalibrationEvidenceRef{ID: path, SHA256: hex.EncodeToString(hash[:])}
}

func sameFixedLoadPool(a, b []string) bool {
	left, right := slices.Clone(a), slices.Clone(b)
	slices.Sort(left)
	slices.Sort(right)
	return len(left) > 0 && !slices.Contains(left, "") && len(slices.Compact(slices.Clone(left))) == len(left) && slices.Equal(left, right)
}

func fixedLoadWorkloadDigest(raw json.RawMessage) (string, error) {
	var manifest map[string]json.RawMessage
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return "", err
	}
	identity := map[string]any{}
	for _, key := range []string{"dataset", "tokenizer", "inference", "quality"} {
		var value any
		if len(manifest[key]) == 0 {
			return "", fmt.Errorf("missing workload identity %s", key)
		}
		if err := json.Unmarshal(manifest[key], &value); err != nil {
			return "", err
		}
		identity[key] = value
	}
	return cycleDigest(identity)
}
