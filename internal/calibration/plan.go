package calibration

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
)

// CalibrationPointSelection preserves rounding, duplicates and skipped intervals.
type CalibrationPointSelection struct {
	Replicas int     `json:"replicas"`
	LowerQPS float64 `json:"lowerQps"`
	UpperQPS float64 `json:"upperQps"`
	RawQPS   float64 `json:"rawQps"`
	QPS      float64 `json:"qps"`
	Rule     string  `json:"rule"`
	Result   string  `json:"result"`
}

// CalibrationPlannedCell distinguishes planning support from actual SLO admission.
type CalibrationPlannedCell struct {
	Cell          CalibrationCell `json:"cell"`
	State         string          `json:"state"`
	Reason        string          `json:"reason"`
	Message       string          `json:"message,omitempty"`
	CapacityQPS   float64         `json:"capacityQps"`
	CapacityScope string          `json:"capacityScope"`
}

// CalibrationPlan freezes all selected and excluded cells without execution authority.
type CalibrationPlan struct {
	Version         string                      `json:"version"`
	Source          string                      `json:"source"`
	ConfigDigest    string                      `json:"configDigest"`
	ConditionDigest string                      `json:"conditionDigest"`
	CapacityDigest  string                      `json:"capacityDigest"`
	QPS             []float64                   `json:"qps"`
	Selection       []CalibrationPointSelection `json:"selection"`
	Traces          []CalibrationTrace          `json:"traces"`
	Cells           []CalibrationPlannedCell    `json:"cells"`
	Digest          string                      `json:"digest"`
}

// CalibrationLoadPoints generates only the load grid; trace generation remains separate.
func CalibrationLoadPoints(cfg CalibrationConfig, catalog CalibrationCapacityCatalog) ([]float64, []CalibrationPointSelection, error) {
	if err := validateCalibrationCatalog(cfg, catalog); err != nil {
		return nil, nil, err
	}
	points := map[float64]bool{}
	var audit []CalibrationPointSelection
	add := func(raw float64, selection CalibrationPointSelection, rounding bool) error {
		qps := raw
		if rounding {
			qps = roundCalibrationQPS(raw, cfg.Load.Resolution, cfg.Load.Rounding)
		}
		if !finite(qps) {
			return errors.New("load-point rounding overflow")
		}
		selection.RawQPS, selection.QPS, selection.Result = raw, qps, "selected"
		switch {
		case qps <= 0:
			selection.Result = "skipped-nonpositive-after-rounding"
		case points[qps]:
			selection.Result = "deduplicated"
		default:
			points[qps] = true
		}
		audit = append(audit, selection)
		return nil
	}
	if cfg.Load.Mode == "explicit" {
		for _, qps := range slices.Sorted(slices.Values(cfg.Load.QPS)) {
			if err := add(qps, CalibrationPointSelection{Rule: "explicit-unmodified"}, false); err != nil {
				return nil, nil, err
			}
		}
	} else {
		lower := 0.0
		for _, replicas := range slices.Sorted(slices.Values(cfg.Replicas)) {
			baseline, ok := calibrationBaseline(catalog, replicas, cfg.Protocol.Measurement)
			if !ok {
				audit = append(audit, CalibrationPointSelection{Replicas: replicas, Result: "missing-confirmed-capacity"})
				continue
			}
			upper := baseline.Record.QPS
			base := CalibrationPointSelection{Replicas: replicas, LowerQPS: lower, UpperQPS: upper}
			if upper <= lower {
				base.Result = "skipped-empty-or-nonmonotonic-interval"
				audit = append(audit, base)
			} else {
				for _, quantile := range slices.Sorted(slices.Values(cfg.Load.Quantiles)) {
					delta := new(big.Rat).Sub(calibrationDecimal(upper), calibrationDecimal(lower))
					raw, _ := delta.Mul(delta, calibrationDecimal(quantile)).Add(delta, calibrationDecimal(lower)).Float64()
					base.Rule = "interval-quantile:" + strconv.FormatFloat(quantile, 'g', -1, 64)
					if err := add(raw, base, true); err != nil {
						return nil, nil, err
					}
				}
			}
			if cfg.Load.IncludeBoundaries {
				base.Rule = "capacity-boundary"
				if err := add(upper, base, true); err != nil {
					return nil, nil, err
				}
			}
			lower = upper
		}
	}
	loads := make([]float64, 0, len(points))
	for qps := range points {
		loads = append(loads, qps)
	}
	slices.Sort(loads)
	if len(loads) == 0 {
		return nil, audit, errors.New("load grid has no positive selected points")
	}
	return loads, audit, nil
}

// BuildCalibrationPlan seals a repeat schedule and the same trace for each QPS.
// "planned" permits preparation for measurement, not task admission or a claimed J/token result.
func BuildCalibrationPlan(cfg CalibrationConfig, catalog CalibrationCapacityCatalog, traces []CalibrationTrace) (CalibrationPlan, error) {
	var plan CalibrationPlan
	loads, audit, err := CalibrationLoadPoints(cfg, catalog)
	if err != nil {
		return plan, err
	}
	if err := validateCalibrationTraces(traces, cfg.Identity.RequestDigest, cfg.Protocol.Measurement); err != nil {
		return plan, err
	}
	if len(traces) != len(loads) {
		return plan, errors.New("exactly one frozen trace per selected QPS is required")
	}
	count := len(loads)
	for _, multiplier := range []int{len(cfg.Replicas), cfg.Protocol.Repeats} {
		if count > math.MaxInt/multiplier {
			return plan, errors.New("measurement matrix size overflows")
		}
		count *= multiplier
	}
	if cfg.Load.MaxCells > 0 && count > cfg.Load.MaxCells {
		return plan, errors.New("measurement matrix exceeds configured maxCells, including excluded cells")
	}
	config, err := cfg.Digest()
	if err != nil {
		return plan, err
	}
	condition, err := cfg.ConditionDigest()
	if err != nil {
		return plan, err
	}
	plan = CalibrationPlan{Version: CalibrationVersion, Source: cfg.Source,
		ConfigDigest: config, ConditionDigest: condition, CapacityDigest: catalog.digest,
		QPS: loads, Selection: audit, Traces: slices.Clone(traces)}
	slices.SortFunc(plan.Traces, func(a, b CalibrationTrace) int {
		if a.QPS < b.QPS {
			return -1
		}
		if a.QPS > b.QPS {
			return 1
		}
		return 0
	})
	for loadIndex, qps := range loads {
		trace, ok := findCalibrationTrace(traces, qps)
		if !ok {
			return CalibrationPlan{}, fmt.Errorf("missing frozen trace for QPS %g", qps)
		}
		for repeat := 1; repeat <= cfg.Protocol.Repeats; repeat++ {
			replicas := calibrationReplicaOrder(cfg, qps, loadIndex, repeat)
			for _, replica := range replicas {
				cell := CalibrationPlannedCell{Cell: CalibrationCell{ConditionDigest: condition,
					TraceSHA256: trace.SHA256, RequestedReplicas: replica, ActualReplicas: replica,
					QPS: qps, Duration: cfg.Protocol.Measurement, Repetition: repeat},
					State: "not-admitted", Reason: "missing-confirmed-capacity"}
				baseline, ok := calibrationBaseline(catalog, replica, cfg.Protocol.Measurement)
				if ok {
					cell.CapacityQPS, cell.CapacityScope = baseline.Record.QPS, baseline.Scope
				}
				switch limitErr := CheckCalibrationLoadLimit(qps, cfg.Capacity.MaxSupportedQPS); {
				case limitErr != nil:
					cell.Reason, cell.Message = "load-exceeds-profile-limit:not-a-measured-SLO-failure", limitErr.Error()
				case !ok:
				case qps > baseline.Record.QPS:
					cell.Reason = "outside-confirmed-capacity-baseline:not-a-measured-SLO-failure"
				case calibrationPointConflict(catalog, replica, qps, baseline.Scope):
					cell.Reason = "conflicting-or-unsuccessful-evidence-at-this-point"
				default:
					cell.State, cell.Reason = "planned", "capacity-prior-only:requires-real-layout-and-steady-gate"
				}
				plan.Cells = append(plan.Cells, cell)
			}
		}
	}
	plan.Digest, err = calibrationPlanDigest(plan)
	return plan, err
}

// Validate checks the seal and reconstructs the schedule to detect additions, omissions or substitutions.
func (p CalibrationPlan) Validate(cfg CalibrationConfig, catalog CalibrationCapacityCatalog) error {
	expected, err := BuildCalibrationPlan(cfg, catalog, p.Traces)
	if err != nil {
		return err
	}
	digest, err := calibrationPlanDigest(p)
	if err != nil {
		return err
	}
	if p.Digest != digest || p.Digest != expected.Digest {
		return errors.New("calibration plan seal or frozen inputs mismatch")
	}
	return nil
}

// CalibrationCapacityDecision records the nearest upper reference without changing actual QPS.
type CalibrationCapacityDecision struct {
	Replicas     int     `json:"replicas"`
	RequestedQPS float64 `json:"requestedQps"`
	ReferenceQPS float64 `json:"referenceQps"`
	CapacityQPS  float64 `json:"capacityQps"`
	Eligible     bool    `json:"eligible"`
	Reason       string  `json:"reason"`
	Message      string  `json:"message,omitempty"`
}

// LookupCalibrationCapacity applies the nearest-upper rule before per-replica filtering.
// It never uses active-endpoint priors, skips a failing reference, or extrapolates energy.
func LookupCalibrationCapacity(cfg CalibrationConfig, catalog CalibrationCapacityCatalog, replicas int, qps float64) (CalibrationCapacityDecision, error) {
	refs := append(slices.Clone(cfg.Capacity.Evidence), cfg.Admission.CapacityRefs...)
	return lookupCalibrationCapacity(cfg, catalog, replicas, qps, refs)
}

func lookupCalibrationCapacity(cfg CalibrationConfig, catalog CalibrationCapacityCatalog, replicas int, qps float64, refs []CalibrationEvidenceRef) (CalibrationCapacityDecision, error) {
	result := CalibrationCapacityDecision{Replicas: replicas, RequestedQPS: qps, Reason: "missing-real-replica-reference"}
	if err := validateCalibrationCatalog(cfg, catalog); err != nil {
		return result, err
	}
	if !finite(qps) || qps <= 0 || !slices.Contains(cfg.Replicas, replicas) {
		return result, errors.New("invalid capacity lookup QPS or replica candidate")
	}
	if err := CheckCalibrationLoadLimit(qps, cfg.Capacity.MaxSupportedQPS); err != nil {
		result.Reason, result.Message = "load-exceeds-profile-limit", err.Error()
		return result, nil
	}
	for _, point := range catalog.points {
		if point.Scope != "resident-steady" || !slices.Contains(refs, point.Document) ||
			(cfg.Source == "live" && point.Source != "live") {
			continue
		}
		if point.Record.QPS >= qps && (result.ReferenceQPS == 0 || point.Record.QPS < result.ReferenceQPS) {
			result.ReferenceQPS = point.Record.QPS
		}
		if point.Record.Role == "baseline" && point.Record.Replicas == replicas && point.Confirmed && point.Record.Duration >= cfg.Protocol.Measurement {
			result.CapacityQPS = max(result.CapacityQPS, point.Record.QPS)
		}
	}
	if result.ReferenceQPS == 0 {
		return result, nil
	}
	if calibrationDecimal(result.ReferenceQPS).Sub(calibrationDecimal(result.ReferenceQPS), calibrationDecimal(qps)).
		Cmp(calibrationDecimal(cfg.Capacity.MaxReferenceGapQPS)) > 0 {
		result.Reason = "nearest-upper-reference-exceeds-configured-gap"
		return result, nil
	}
	if qps > result.CapacityQPS || result.ReferenceQPS > result.CapacityQPS {
		result.Reason = "outside-confirmed-capacity-baseline"
		return result, nil
	}
	found := false
	for _, point := range catalog.points {
		if point.Scope != "resident-steady" || point.Record.Replicas != replicas || point.Record.QPS != result.ReferenceQPS ||
			!slices.Contains(refs, point.Document) || (cfg.Source == "live" && point.Source != "live") {
			continue
		}
		found = true
		if !point.Confirmed || !point.RawVerified || point.Record.Duration < cfg.Protocol.Measurement {
			result.Reason = "nearest-reference-missing-confirmation-or-raw-verification"
			return result, nil
		}
	}
	if found {
		result.Eligible, result.Reason = true, "evidence-eligible:still-requires-authorization-and-live-steady-gate"
	} else {
		result.Reason = "nearest-upper-reference-missing-for-this-replica"
	}
	return result, nil
}

// CalibrationAdmissionPlan is a new preparation proposal, never an executed Scale or task decision.
type CalibrationAdmissionPlan struct {
	ParentPlanDigest string                        `json:"parentPlanDigest"`
	ConfigDigest     string                        `json:"configDigest"`
	Cell             CalibrationCell               `json:"cell"`
	Outcome          string                        `json:"outcome"`
	Checks           []CalibrationCapacityDecision `json:"checks"`
	Digest           string                        `json:"digest"`
}

// ProposeCalibrationAdmission preserves the original cell and chooses the configured larger candidate.
func ProposeCalibrationAdmission(cfg CalibrationConfig, parent CalibrationPlan, catalog CalibrationCapacityCatalog, original CalibrationCell) (CalibrationAdmissionPlan, error) {
	var proposal CalibrationAdmissionPlan
	if err := parent.Validate(cfg, catalog); err != nil {
		return proposal, err
	}
	originalDigest, err := original.Digest()
	if err != nil {
		return proposal, err
	}
	found := false
	for _, planned := range parent.Cells {
		id, _ := planned.Cell.Digest()
		if id == originalDigest {
			found = true
			break
		}
	}
	if !found {
		return proposal, errors.New("original cell is not in the sealed parent plan")
	}
	proposal = CalibrationAdmissionPlan{ParentPlanDigest: parent.Digest, ConfigDigest: parent.ConfigDigest, Cell: original, Outcome: "refuse"}
	initial, err := LookupCalibrationCapacity(cfg, catalog, original.ActualReplicas, original.QPS)
	if err != nil {
		return proposal, err
	}
	proposal.Checks = append(proposal.Checks, initial)
	if initial.Eligible {
		proposal.Outcome = "hold"
	} else if cfg.Admission.Enabled {
		for _, replicas := range cfg.Admission.CandidateOrder {
			if replicas <= original.ActualReplicas {
				continue
			}
			check, err := lookupCalibrationCapacity(cfg, catalog, replicas, original.QPS, cfg.Admission.CapacityRefs)
			if err != nil {
				return proposal, err
			}
			proposal.Checks = append(proposal.Checks, check)
			if check.Eligible {
				proposal.Cell.ActualReplicas = replicas
				proposal.Cell.ParentPlanDigest = parent.Digest
				proposal.Cell.AdmissionReason = "confirmed-real-replica-capacity"
				proposal.Outcome = "scale-up-before-task"
				break
			}
		}
	}
	proposal.Digest, err = cycleDigest(proposal)
	return proposal, err
}

func validateCalibrationCatalog(cfg CalibrationConfig, catalog CalibrationCapacityCatalog) error {
	condition, err := cfg.ConditionDigest()
	if err != nil {
		return err
	}
	if catalog.conditionDigest != condition || !calibrationDigest(catalog.digest) {
		return errors.New("capacity catalog is absent or belongs to different conditions")
	}
	if catalog.searchConfig != "" {
		config, err := cfg.Digest()
		if err != nil {
			return err
		}
		if config != catalog.searchConfig {
			return errors.New("sealed search belongs to different frozen inputs; re-import its document for a new plan")
		}
		return nil
	}
	declared := append(slices.Clone(cfg.Capacity.Evidence), cfg.Admission.CapacityRefs...)
	for _, ref := range declared {
		if !slices.Contains(catalog.references, ref) {
			return fmt.Errorf("capacity catalog omitted declared evidence %q", ref.ID)
		}
	}
	for _, ref := range catalog.references {
		if !slices.Contains(declared, ref) {
			return fmt.Errorf("capacity catalog contains undeclared evidence %q", ref.ID)
		}
	}
	return nil
}

func calibrationBaseline(catalog CalibrationCapacityCatalog, replicas int, duration Duration) (CalibrationCapacityPoint, bool) {
	var best CalibrationCapacityPoint
	found := false
	for _, point := range catalog.points {
		if point.Record.Role != "baseline" || point.Record.Replicas != replicas || !point.Confirmed || point.Record.Duration < duration {
			continue
		}
		if !found || (point.Scope == "resident-steady" && best.Scope != "resident-steady") ||
			(point.Scope == best.Scope && point.Record.QPS > best.Record.QPS) {
			best, found = point, true
		}
	}
	return best, found
}

func calibrationPointConflict(catalog CalibrationCapacityCatalog, replicas int, qps float64, scope string) bool {
	for _, point := range catalog.points {
		if point.Scope == scope && point.Record.Replicas == replicas && point.Record.QPS == qps && !point.Confirmed {
			return true
		}
	}
	return false
}

func roundCalibrationQPS(value, resolution float64, mode string) float64 {
	ratio := new(big.Rat).Quo(calibrationDecimal(value), calibrationDecimal(resolution))
	integer, remainder := new(big.Int), new(big.Int)
	integer.QuoRem(ratio.Num(), ratio.Denom(), remainder)
	if (mode == "ceil" && remainder.Sign() > 0) ||
		(mode == "nearest" && new(big.Int).Lsh(remainder, 1).Cmp(ratio.Denom()) >= 0) {
		integer.Add(integer, big.NewInt(1))
	}
	result, _ := new(big.Rat).Mul(new(big.Rat).SetInt(integer), calibrationDecimal(resolution)).Float64()
	return result
}

func calibrationReplicaOrder(cfg CalibrationConfig, qps float64, loadIndex, repeat int) []int {
	replicas := slices.Sorted(slices.Values(cfg.Replicas))
	if cfg.Load.Order == "rotate" {
		n := len(replicas)
		offset := (int((cfg.Load.Seed%int64(n)+int64(n))%int64(n)) + loadIndex%n + (repeat-1)%n) % n
		return append(slices.Clone(replicas[offset:]), replicas[:offset]...)
	}
	score := func(replica int) [sha256.Size]byte {
		return sha256.Sum256([]byte(fmt.Sprintf("%d:%g:%d:%d", cfg.Load.Seed, qps, repeat, replica)))
	}
	slices.SortFunc(replicas, func(a, b int) int {
		left, right := score(a), score(b)
		return bytes.Compare(left[:], right[:])
	})
	return replicas
}

func calibrationPlanDigest(plan CalibrationPlan) (string, error) {
	plan.Digest = ""
	return cycleDigest(plan)
}
