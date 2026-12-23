package calibration

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
)

// CalibrationLoadLimitError identifies overload without granting admission below the limit.
type CalibrationLoadLimitError struct {
	RequestedQPS float64
	MaxQPS       float64
}

func (e *CalibrationLoadLimitError) Error() string {
	return fmt.Sprintf("requested load %g QPS exceeds the profile limit of %g QPS", e.RequestedQPS, e.MaxQPS)
}

// CheckCalibrationLoadLimit rejects overload for the matching profile/layout.
// Zero means no additional configured ceiling; capacity/SLO evidence is still required.
func CheckCalibrationLoadLimit(qps, maxQPS float64) error {
	if !finite(qps) || qps <= 0 || !finite(maxQPS) || maxQPS < 0 {
		return errors.New("load must be finite and positive; profile ceiling must be finite and nonnegative")
	}
	if maxQPS > 0 && qps > maxQPS {
		return &CalibrationLoadLimitError{RequestedQPS: qps, MaxQPS: maxQPS}
	}
	return nil
}

// CalibrationEvidenceResolver reads immutable documents or raw evidence by reference.
type CalibrationEvidenceResolver func(CalibrationEvidenceRef) ([]byte, error)

// CalibrationCapacityVerifier verifies attempt classifications against raw evidence.
// Without it, imports can guide measurement planning but cannot authorize capacity admission.
type CalibrationCapacityVerifier func(CalibrationCapacityAttempt, map[string][]byte) error

// CalibrationCapacityRecord retains the entire prescribed repeat set at one operating point.
type CalibrationCapacityRecord struct {
	Role             string                       `json:"role"`
	Replicas         int                          `json:"replicas"`
	ResidentReplicas int                          `json:"residentReplicas"`
	QPS              float64                      `json:"qps"`
	Duration         Duration                     `json:"duration"`
	RequiredRepeats  int                          `json:"requiredRepeats"`
	Attempts         []CalibrationCapacityAttempt `json:"attempts"`
}

// CalibrationCapacityDocument distinguishes active-endpoint priors from real replica layouts.
type CalibrationCapacityDocument struct {
	Version            string                      `json:"version"`
	ID                 string                      `json:"id"`
	ConditionDigest    string                      `json:"conditionDigest"`
	Source             string                      `json:"source"`
	Scope              string                      `json:"scope"`
	Records            []CalibrationCapacityRecord `json:"records"`
	SearchConfigDigest string                      `json:"searchConfigDigest,omitempty"`
	StopReason         string                      `json:"stopReason,omitempty"`
}

// CalibrationCapacityPoint separates prescribed-repeat completeness from raw classification verification.
type CalibrationCapacityPoint struct {
	Document    CalibrationEvidenceRef    `json:"document"`
	Scope       string                    `json:"scope"`
	Source      string                    `json:"source"`
	Record      CalibrationCapacityRecord `json:"record"`
	Confirmed   bool                      `json:"confirmed"`
	RawVerified bool                      `json:"rawVerified"`
	Reasons     []string                  `json:"reasons"`
}

// CalibrationCapacityCatalog can only be constructed by verifying declared evidence.
type CalibrationCapacityCatalog struct {
	conditionDigest string
	points          []CalibrationCapacityPoint
	digest          string
	references      []CalibrationEvidenceRef
	searchConfig    string
}

// Snapshot returns an isolated copy suitable for evidence persistence.
func (c CalibrationCapacityCatalog) Snapshot() ([]CalibrationCapacityPoint, string, error) {
	points, err := cloneCalibrationValue(c.points)
	return points, c.digest, err
}

// ImportCalibrationCapacity validates checksums, conditions, scope, durations and repeat completeness.
// A verifier is mandatory for admission eligibility, not for reference-only planning.
func ImportCalibrationCapacity(cfg CalibrationConfig, refs []CalibrationEvidenceRef, resolve CalibrationEvidenceResolver, verify CalibrationCapacityVerifier) (CalibrationCapacityCatalog, error) {
	var catalog CalibrationCapacityCatalog
	condition, err := cfg.ConditionDigest()
	if err != nil {
		return catalog, err
	}
	if !calibrationValidRefs(refs) || resolve == nil {
		return catalog, errors.New("capacity import requires distinct declared references and a resolver")
	}
	declared := append(slices.Clone(cfg.Capacity.Evidence), cfg.Admission.CapacityRefs...)
	for _, ref := range declared {
		if !slices.Contains(refs, ref) {
			return catalog, fmt.Errorf("capacity import omitted declared evidence %q", ref.ID)
		}
	}
	read := calibrationEvidenceReader(resolve)
	refs = slices.Clone(refs)
	slices.SortFunc(refs, func(a, b CalibrationEvidenceRef) int { return strings.Compare(a.ID, b.ID) })
	seenAttempts := map[string]bool{}
	for _, ref := range refs {
		if !slices.Contains(declared, ref) {
			return catalog, fmt.Errorf("capacity reference %q is not declared in config", ref.ID)
		}
		raw, err := read(ref)
		if err != nil {
			return catalog, err
		}
		var doc CalibrationCapacityDocument
		if err := decodeCalibrationJSON(raw, &doc); err != nil {
			return catalog, err
		}
		if doc.Version != CalibrationVersion || doc.ID != ref.ID || doc.ConditionDigest != condition ||
			(doc.Source != "live" && doc.Source != "simulation") ||
			(doc.Scope != "resident-active" && doc.Scope != "resident-steady") || len(doc.Records) == 0 ||
			(doc.SearchConfigDigest != "" && !calibrationDigest(doc.SearchConfigDigest)) {
			return catalog, errors.New("capacity document identity, provenance or scope mismatch")
		}
		for _, record := range doc.Records {
			point, err := verifyCalibrationCapacityRecord(cfg, doc, ref, record, read, verify, seenAttempts)
			if err != nil {
				return catalog, err
			}
			catalog.points = append(catalog.points, point)
		}
	}
	catalog.conditionDigest = condition
	catalog.references = slices.Clone(refs)
	catalog.digest, err = cycleDigest(catalog.points)
	return catalog, err
}

func verifyCalibrationCapacityRecord(cfg CalibrationConfig, doc CalibrationCapacityDocument, ref CalibrationEvidenceRef, record CalibrationCapacityRecord,
	read CalibrationEvidenceResolver, verify CalibrationCapacityVerifier, seen map[string]bool) (CalibrationCapacityPoint, error) {
	point := CalibrationCapacityPoint{Document: ref, Scope: doc.Scope, Source: doc.Source, Record: record, RawVerified: verify != nil}
	if (record.Role != "baseline" && record.Role != "reference" && record.Role != "exploration") ||
		!slices.Contains(cfg.Replicas, record.Replicas) || !finite(record.QPS) || record.QPS <= 0 ||
		record.Duration <= 0 || record.RequiredRepeats <= 0 || len(record.Attempts) > record.RequiredRepeats ||
		record.ResidentReplicas < record.Replicas || record.ResidentReplicas > len(cfg.Identity.GPUUUIDs)/cfg.Identity.GPUsPerReplica ||
		(doc.Scope == "resident-steady" && record.ResidentReplicas != record.Replicas) {
		return point, errors.New("invalid capacity record or physical layout")
	}
	repetitions := map[int]bool{}
	trace := ""
	point.Confirmed = record.Role != "exploration" && len(record.Attempts) == record.RequiredRepeats
	for _, attempt := range record.Attempts {
		if err := attempt.Validate(); err != nil {
			return point, err
		}
		cell, envelope := attempt.Cell, attempt.Envelope
		if seen[envelope.ID] || envelope.Source != doc.Source || envelope.ConditionDigest != doc.ConditionDigest ||
			cell.ActualReplicas != record.Replicas || cell.RequestedReplicas != record.Replicas ||
			cell.QPS != record.QPS || cell.Duration != record.Duration ||
			cell.Repetition > record.RequiredRepeats || repetitions[cell.Repetition] ||
			(trace != "" && cell.TraceSHA256 != trace) {
			return point, errors.New("capacity attempts have conflicting identity, trace, duration or repetition")
		}
		seen[envelope.ID], repetitions[cell.Repetition], trace = true, true, cell.TraceSHA256
		evidence := map[string][]byte{}
		for _, rawRef := range envelope.Evidence {
			raw, err := read(rawRef)
			if err != nil {
				return point, err
			}
			evidence[rawRef.ID] = raw
		}
		if verify != nil {
			copyAttempt, err := cloneCalibrationValue(attempt)
			if err != nil {
				return point, err
			}
			if err := verify(copyAttempt, evidence); err != nil {
				return point, fmt.Errorf("verify capacity attempt %q: %w", envelope.ID, err)
			}
		}
		if attempt.Outcome != "pass" {
			point.Confirmed = false
			point.Reasons = append(point.Reasons, envelope.ID+":"+attempt.Outcome)
		}
	}
	if len(record.Attempts) < record.RequiredRepeats {
		point.Reasons = append(point.Reasons, "missing-prescribed-repeats")
	}
	if record.Role == "exploration" {
		point.Reasons = append(point.Reasons, "exploration-not-confirmed-capacity")
	}
	if !point.RawVerified {
		point.Reasons = append(point.Reasons, "reference-only:raw-classification-not-verified")
	}
	if doc.Scope == "resident-active" {
		point.Reasons = append(point.Reasons, "active-endpoint-prior:not-real-replica-admission")
	}
	if record.Duration < cfg.Protocol.Measurement {
		point.Reasons = append(point.Reasons, "capacity-duration-shorter-than-measurement")
	}
	return cloneCalibrationValue(point)
}

// CalibrationTrace binds the same immutable requests to each replica/repeat at a QPS.
type CalibrationTrace struct {
	QPS           float64  `json:"qps"`
	RequestDigest string   `json:"requestDigest"`
	Duration      Duration `json:"duration"`
	SHA256        string   `json:"sha256"`
}

// FreezeCalibrationTrace hashes supplied trace bytes without generating or sending requests.
func FreezeCalibrationTrace(qps float64, requestDigest string, duration Duration, raw []byte) (CalibrationTrace, error) {
	if !finite(qps) || qps <= 0 || !validSHA256(requestDigest) || duration <= 0 || len(raw) == 0 {
		return CalibrationTrace{}, errors.New("invalid calibration trace inputs")
	}
	sum := sha256.Sum256(raw)
	return CalibrationTrace{qps, requestDigest, duration, hex.EncodeToString(sum[:])}, nil
}

// CalibrationCapacityTrial is one frozen request for the future measurement runner.
type CalibrationCapacityTrial struct {
	ID   string          `json:"id"`
	Cell CalibrationCell `json:"cell"`
}

// CalibrationCapacitySearch advances only after recording the outstanding attempt.
// It contains no cluster, load generator, sleeps or implicit retries.
type CalibrationCapacitySearch struct {
	cfg       CalibrationConfig
	condition string
	config    string
	traces    []CalibrationTrace
	deadline  time.Time
	lastAt    time.Time
	replica   int
	step      int
	repeat    int
	lastQPS   float64
	attempts  []CalibrationCapacityAttempt
	pending   *CalibrationCapacityTrial
	stopped   string
}

// NewCalibrationCapacitySearch seals a bounded exploration, including trace identities.
func NewCalibrationCapacitySearch(cfg CalibrationConfig, traces []CalibrationTrace, started time.Time) (*CalibrationCapacitySearch, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Capacity.Mode != "explore" || started.IsZero() {
		return nil, errors.New("capacity search requires explore mode and a start time")
	}
	copyCfg, err := cloneCalibrationValue(cfg)
	if err != nil {
		return nil, err
	}
	copyCfg.Replicas = slices.Sorted(slices.Values(copyCfg.Replicas))
	if err := validateCalibrationTraces(traces, cfg.Identity.RequestDigest, cfg.Capacity.Explore.Duration); err != nil {
		return nil, err
	}
	condition, err := cfg.ConditionDigest()
	if err != nil {
		return nil, err
	}
	config, err := cfg.Digest()
	if err != nil {
		return nil, err
	}
	return &CalibrationCapacitySearch{cfg: copyCfg, condition: condition, config: config,
		traces: slices.Clone(traces), lastAt: started,
		deadline: started.Add(cfg.Capacity.Explore.Budget.AsDuration())}, nil
}

// Next returns at most one trial, respecting time/attempt budgets and configured bounds.
func (s *CalibrationCapacitySearch) Next(now time.Time) (*CalibrationCapacityTrial, error) {
	if now.Before(s.lastAt) {
		return nil, errors.New("capacity search clock moved backwards")
	}
	if s.pending != nil {
		return nil, errors.New("record the outstanding capacity attempt before requesting another")
	}
	s.lastAt = now
	if s.stopped != "" {
		return nil, nil
	}
	e := s.cfg.Capacity.Explore
	if !now.Before(s.deadline) || s.deadline.Sub(now) < e.Duration.AsDuration() {
		s.stopped = "time-budget"
		return nil, nil
	}
	if len(s.attempts) >= e.MaxAttempts {
		s.stopped = "attempt-budget"
		return nil, nil
	}
	for s.replica < len(s.cfg.Replicas) {
		offset := new(big.Rat).Mul(calibrationDecimal(e.StepQPS), new(big.Rat).SetInt64(int64(s.step)))
		qps, _ := offset.Add(offset, calibrationDecimal(e.MinQPS)).Float64()
		if !finite(qps) || qps > e.MaxQPS {
			s.replica++
			s.step, s.repeat = 0, 0
			s.lastQPS = 0
			continue
		}
		if s.repeat == 0 && qps <= s.lastQPS {
			s.stopped = "nonprogressing-step"
			return nil, errors.New("capacity step no longer advances at float64 precision")
		}
		trace, ok := findCalibrationTrace(s.traces, qps)
		if !ok {
			return nil, fmt.Errorf("missing frozen capacity trace for QPS %g", qps)
		}
		cell := CalibrationCell{ConditionDigest: s.condition, TraceSHA256: trace.SHA256,
			RequestedReplicas: s.cfg.Replicas[s.replica], ActualReplicas: s.cfg.Replicas[s.replica],
			QPS: qps, Duration: e.Duration, Repetition: s.repeat + 1}
		id, err := cycleDigest(struct {
			Config string          `json:"config"`
			Cell   CalibrationCell `json:"cell"`
		}{s.config, cell})
		if err != nil {
			return nil, err
		}
		s.pending = &CalibrationCapacityTrial{ID: id, Cell: cell}
		s.lastQPS = qps
		result := *s.pending
		return &result, nil
	}
	s.stopped = "bounds-complete"
	return nil, nil
}

// Record retains the original result, including late completions and safety stops.
func (s *CalibrationCapacitySearch) Record(attempt CalibrationCapacityAttempt, finished time.Time) error {
	if s.pending == nil || finished.Before(s.lastAt) || finished.Sub(s.lastAt) < attempt.ObservedDuration.AsDuration() {
		return errors.New("capacity result has no pending trial or an invalid completion time")
	}
	if err := attempt.Validate(); err != nil {
		return err
	}
	expected, _ := s.pending.Cell.Digest()
	actual, _ := attempt.Cell.Digest()
	if expected != actual || attempt.Envelope.ID != s.pending.ID ||
		attempt.Envelope.ConfigDigest != s.config || attempt.Envelope.Source != s.cfg.Source ||
		attempt.Envelope.ExperimentID != s.cfg.ExperimentID || attempt.Envelope.RunID != s.cfg.RunID ||
		attempt.Envelope.Confirmation != "unconfirmed" {
		return errors.New("capacity result does not match the outstanding frozen trial")
	}
	copyAttempt, err := cloneCalibrationValue(attempt)
	if err != nil {
		return err
	}
	s.attempts = append(s.attempts, copyAttempt)
	s.pending, s.lastAt = nil, finished
	e := s.cfg.Capacity.Explore
	switch {
	case attempt.Outcome == "safety-stop":
		s.stopped = "safety-stop"
	case attempt.Outcome == "fail" && e.OnFailure == "stop":
		s.stopped = "failure-policy"
	case (attempt.Outcome == "inconclusive" || attempt.Outcome == "missing" || attempt.Outcome == "not-admitted") && e.OnInconclusive == "stop":
		s.stopped = "inconclusive-policy"
	case !finished.Before(s.deadline):
		s.stopped = "time-budget"
	}
	s.repeat++
	if s.repeat == e.Repeats {
		s.step++
		s.repeat = 0
	}
	return nil
}

// Results returns all attempts, not just the highest passing candidate.
func (s *CalibrationCapacitySearch) Results() ([]CalibrationCapacityAttempt, string, error) {
	attempts, err := cloneCalibrationValue(s.attempts)
	return attempts, s.stopped, err
}

// Seal freezes a stopped search, including partial repeat sets, for the next planning phase.
func (s *CalibrationCapacitySearch) Seal(resolve CalibrationEvidenceResolver, verify CalibrationCapacityVerifier) (CalibrationCapacityDocument, CalibrationCapacityCatalog, error) {
	var catalog CalibrationCapacityCatalog
	doc := CalibrationCapacityDocument{Version: CalibrationVersion, ID: "capacity-search-" + strings.TrimPrefix(s.config, "sha256:"),
		ConditionDigest: s.condition, Source: s.cfg.Source, Scope: "resident-steady", SearchConfigDigest: s.config, StopReason: s.stopped}
	if s.pending != nil || s.stopped == "" || resolve == nil {
		return doc, catalog, errors.New("only a stopped search without outstanding attempts can be sealed; a resolver is required")
	}
	for _, attempt := range s.attempts {
		index := slices.IndexFunc(doc.Records, func(record CalibrationCapacityRecord) bool {
			return record.Replicas == attempt.Cell.ActualReplicas && record.QPS == attempt.Cell.QPS
		})
		if index < 0 {
			doc.Records = append(doc.Records, CalibrationCapacityRecord{
				Role:     "reference",
				Replicas: attempt.Cell.ActualReplicas, ResidentReplicas: attempt.Cell.ActualReplicas,
				QPS: attempt.Cell.QPS, Duration: attempt.Cell.Duration, RequiredRepeats: s.cfg.Capacity.Explore.Repeats})
			index = len(doc.Records) - 1
		}
		copyAttempt, err := cloneCalibrationValue(attempt)
		if err != nil {
			return doc, catalog, err
		}
		doc.Records[index].Attempts = append(doc.Records[index].Attempts, copyAttempt)
	}
	best := map[int]int{}
	for index, record := range doc.Records {
		complete := len(record.Attempts) == record.RequiredRepeats
		for _, attempt := range record.Attempts {
			complete = complete && attempt.Outcome == "pass"
		}
		old, exists := best[record.Replicas]
		if complete && (!exists || record.QPS > doc.Records[old].QPS) {
			best[record.Replicas] = index
		}
	}
	for _, index := range best {
		doc.Records[index].Role = "baseline"
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return doc, catalog, err
	}
	sum := sha256.Sum256(raw)
	ref := CalibrationEvidenceRef{ID: doc.ID, SHA256: hex.EncodeToString(sum[:])}
	seen := map[string]bool{}
	read := calibrationEvidenceReader(resolve)
	for _, record := range doc.Records {
		point, err := verifyCalibrationCapacityRecord(s.cfg, doc, ref, record, read, verify, seen)
		if err != nil {
			return doc, catalog, err
		}
		catalog.points = append(catalog.points, point)
	}
	catalog.conditionDigest = s.condition
	catalog.searchConfig = s.config
	catalog.digest, err = cycleDigest(catalog.points)
	return doc, catalog, err
}

func calibrationEvidenceReader(resolve CalibrationEvidenceResolver) CalibrationEvidenceResolver {
	cache := map[string][]byte{}
	hashes := map[string]string{}
	return func(ref CalibrationEvidenceRef) ([]byte, error) {
		if !calibrationValidRefs([]CalibrationEvidenceRef{ref}) {
			return nil, errors.New("invalid evidence reference")
		}
		if old, ok := hashes[ref.ID]; ok {
			if old != ref.SHA256 {
				return nil, fmt.Errorf("conflicting evidence digest for %q", ref.ID)
			}
			return bytes.Clone(cache[ref.ID]), nil
		}
		raw, err := resolve(ref)
		if err != nil {
			return nil, fmt.Errorf("read evidence %q: %w", ref.ID, err)
		}
		sum := sha256.Sum256(raw)
		if hex.EncodeToString(sum[:]) != ref.SHA256 {
			return nil, fmt.Errorf("evidence checksum mismatch: %s", ref.ID)
		}
		hashes[ref.ID], cache[ref.ID] = ref.SHA256, bytes.Clone(raw)
		return bytes.Clone(raw), nil
	}
}

func validateCalibrationTraces(traces []CalibrationTrace, requestDigest string, duration Duration) error {
	seen := map[float64]bool{}
	for _, trace := range traces {
		if !finite(trace.QPS) || trace.QPS <= 0 || seen[trace.QPS] || !validSHA256(trace.SHA256) ||
			trace.RequestDigest != requestDigest || trace.Duration < duration {
			return errors.New("invalid, duplicate or mismatched frozen calibration trace")
		}
		seen[trace.QPS] = true
	}
	if len(traces) == 0 {
		return errors.New("at least one frozen trace is required")
	}
	return nil
}

func findCalibrationTrace(traces []CalibrationTrace, qps float64) (CalibrationTrace, bool) {
	for _, trace := range traces {
		if trace.QPS == qps {
			return trace, true
		}
	}
	return CalibrationTrace{}, false
}

func decodeCalibrationJSON(raw []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return fmt.Errorf("decode capacity evidence: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("capacity evidence must contain exactly one JSON object")
	}
	return nil
}

func cloneCalibrationValue[T any](value T) (T, error) {
	var result T
	raw, err := json.Marshal(value)
	if err == nil {
		err = json.Unmarshal(raw, &result)
	}
	return result, err
}

func calibrationDecimal(value float64) *big.Rat {
	result, _ := new(big.Rat).SetString(strconv.FormatFloat(value, 'g', -1, 64))
	return result
}
