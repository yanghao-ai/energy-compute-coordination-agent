package calibration

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// CalibrationEnvelope records provenance separately from outcome and confirmation.
type CalibrationEnvelope struct {
	Version         string                   `json:"version"`
	Kind            string                   `json:"kind"`
	ID              string                   `json:"id"`
	ExperimentID    string                   `json:"experimentID"`
	RunID           string                   `json:"runID"`
	Source          string                   `json:"source"`
	Confirmation    string                   `json:"confirmation"`
	ConditionDigest string                   `json:"conditionDigest"`
	ConfigDigest    string                   `json:"configDigest"`
	CreatedAt       time.Time                `json:"createdAt"`
	Evidence        []CalibrationEvidenceRef `json:"evidence"`
}

// Validate checks envelope structure, not the truth or repeat completeness of referenced evidence.
func (e CalibrationEnvelope) Validate() error {
	if e.Version != CalibrationVersion || !calibrationUniqueStrings([]string{e.ID}) ||
		strings.TrimSpace(e.ExperimentID) == "" || strings.TrimSpace(e.RunID) == "" || e.CreatedAt.IsZero() {
		return errors.New("invalid calibration envelope identity/version/time")
	}
	if e.Kind != "capacity" && e.Kind != "resident-steady" {
		return fmt.Errorf("unsupported calibration kind %q; transition sampling is not implemented", e.Kind)
	}
	if (e.Source != "simulation" && e.Source != "live") ||
		(e.Confirmation != "unconfirmed" && e.Confirmation != "repeat-confirmed" && e.Confirmation != "live-confirmed") ||
		(e.Confirmation == "live-confirmed" && e.Source != "live") {
		return errors.New("invalid calibration provenance/confirmation")
	}
	if !calibrationDigest(e.ConditionDigest) || !calibrationDigest(e.ConfigDigest) ||
		!calibrationValidRefs(e.Evidence) {
		return errors.New("calibration envelope requires valid digests and evidence references")
	}
	return nil
}

// CalibrationCell identifies a single replica/QPS/trace measurement and its preparation origin.
type CalibrationCell struct {
	ConditionDigest   string   `json:"conditionDigest"`
	TraceSHA256       string   `json:"traceSHA256"`
	RequestedReplicas int      `json:"requestedReplicas"`
	ActualReplicas    int      `json:"actualReplicas"`
	QPS               float64  `json:"qps"`
	Duration          Duration `json:"duration"`
	Repetition        int      `json:"repetition"`
	ParentPlanDigest  string   `json:"parentPlanDigest,omitempty"`
	AdmissionReason   string   `json:"admissionReason,omitempty"`
}

// Digest validates and hashes the cell without inferring capacity or measurement success.
func (c CalibrationCell) Digest() (string, error) {
	if !calibrationDigest(c.ConditionDigest) || !validSHA256(c.TraceSHA256) ||
		c.RequestedReplicas <= 0 || c.ActualReplicas <= 0 || !finite(c.QPS) || c.QPS <= 0 ||
		c.Duration <= 0 || c.Repetition <= 0 {
		return "", errors.New("invalid calibration cell")
	}
	if c.ActualReplicas != c.RequestedReplicas &&
		(c.ActualReplicas < c.RequestedReplicas || !calibrationDigest(c.ParentPlanDigest) || strings.TrimSpace(c.AdmissionReason) == "") {
		return "", errors.New("admission expansion requires a larger actual replica count and parent plan/reason")
	}
	if c.ParentPlanDigest != "" && !calibrationDigest(c.ParentPlanDigest) {
		return "", errors.New("invalid parent plan digest")
	}
	return cycleDigest(c)
}

// CalibrationReadTiming preserves non-atomic read boundaries and optional source time.
type CalibrationReadTiming struct {
	StartedAt  time.Time  `json:"startedAt"`
	FinishedAt time.Time  `json:"finishedAt"`
	SourceAt   *time.Time `json:"sourceAt"`
}

// CalibrationTokenCounter belongs to one Pod and process lifetime.
type CalibrationTokenCounter struct {
	PodUID       string `json:"podUID"`
	ProcessID    string `json:"processID"`
	Model        string `json:"model"`
	OutputTokens uint64 `json:"outputTokens"`
	Running      int    `json:"running"`
	Waiting      int    `json:"waiting"`
}

// CalibrationInferenceReading retains source quality rather than inventing missing counters.
type CalibrationInferenceReading struct {
	Timing   CalibrationReadTiming     `json:"timing"`
	Counters []CalibrationTokenCounter `json:"counters"`
	Errors   []string                  `json:"errors"`
}

// CalibrationWindow carries same-window raw numerator/denominator evidence, not averaged ratios.
type CalibrationWindow struct {
	From           time.Time               `json:"from"`
	To             time.Time               `json:"to"`
	EnergyReads    []CalibrationReadTiming `json:"energyReads"`
	TokenReads     []CalibrationReadTiming `json:"tokenReads"`
	EnergyJoules   map[string]float64      `json:"energyJoules"`
	OutputTokens   uint64                  `json:"outputTokens"`
	Valid          bool                    `json:"valid"`
	InvalidReasons []string                `json:"invalidReasons"`
}

// CalibrationAttempt preserves rejected and failed attempts independently of later expanded cells.
type CalibrationAttempt struct {
	Envelope  CalibrationEnvelope `json:"envelope"`
	Cell      CalibrationCell     `json:"cell"`
	Outcome   string              `json:"outcome"`
	Reason    string              `json:"reason"`
	T0        *time.Time          `json:"t0"`
	Formal    *CalibrationWindow  `json:"formal"`
	WithDrain *CalibrationWindow  `json:"withDrain"`
}

// Validate checks attempt structure; measurement validity and repeat verification belong to the verifier.
func (a CalibrationAttempt) Validate() error {
	if err := a.Envelope.Validate(); err != nil {
		return err
	}
	if a.Envelope.Kind != "resident-steady" {
		return errors.New("steady attempt requires resident-steady kind")
	}
	if _, err := a.Cell.Digest(); err != nil {
		return err
	}
	if a.Cell.ConditionDigest != a.Envelope.ConditionDigest {
		return errors.New("cell and envelope conditions differ")
	}
	switch a.Outcome {
	case "pass":
		if a.T0 == nil || a.T0.IsZero() || a.Formal == nil || a.WithDrain == nil {
			return errors.New("passing attempt requires t0 and both measurement windows")
		}
		for _, window := range []*CalibrationWindow{a.Formal, a.WithDrain} {
			if !window.Valid || len(window.InvalidReasons) != 0 || window.OutputTokens == 0 ||
				len(window.EnergyJoules) == 0 || len(window.EnergyReads) == 0 || len(window.TokenReads) == 0 ||
				!window.From.Equal(*a.T0) || !window.To.After(window.From) {
				return errors.New("passing attempt requires valid same-origin windows and nonzero output")
			}
			for _, joules := range window.EnergyJoules {
				if !finite(joules) || joules < 0 {
					return errors.New("invalid window energy")
				}
			}
			for _, reading := range append(append([]CalibrationReadTiming(nil), window.EnergyReads...), window.TokenReads...) {
				if reading.StartedAt.IsZero() || reading.FinishedAt.Before(reading.StartedAt) ||
					(reading.SourceAt != nil && reading.SourceAt.IsZero()) {
					return errors.New("invalid counter read timing")
				}
			}
		}
		if a.Formal.To.Sub(a.Formal.From) != a.Cell.Duration.AsDuration() ||
			a.WithDrain.To.Before(a.Formal.To) || a.WithDrain.OutputTokens < a.Formal.OutputTokens ||
			len(a.WithDrain.EnergyJoules) != len(a.Formal.EnergyJoules) {
			return errors.New("inconsistent formal/drain duration, counters or GPU pool")
		}
		for device, joules := range a.Formal.EnergyJoules {
			if drained, ok := a.WithDrain.EnergyJoules[device]; !ok || drained < joules {
				return errors.New("drain energy must cover the formal window on the same GPU pool")
			}
		}
	case "fail", "inconclusive", "safety-stop", "not-admitted", "missing":
		if strings.TrimSpace(a.Reason) == "" || a.Envelope.Confirmation != "unconfirmed" {
			return errors.New("unsuccessful attempts require a reason and cannot claim confirmation")
		}
		if (a.Outcome == "not-admitted" || a.Outcome == "missing") && (a.T0 != nil || a.Formal != nil || a.WithDrain != nil) {
			return errors.New("unmeasured attempts cannot contain t0 or measurement windows")
		}
	default:
		return errors.New("unknown calibration outcome")
	}
	return nil
}

// CalibrationCapacityAttempt classifies capacity without requiring an energy-efficiency window.
type CalibrationCapacityAttempt struct {
	Envelope         CalibrationEnvelope `json:"envelope"`
	Cell             CalibrationCell     `json:"cell"`
	Outcome          string              `json:"outcome"`
	Reason           string              `json:"reason"`
	SteadyPassed     bool                `json:"steadyPassed"`
	SLOPassed        bool                `json:"sloPassed"`
	ObservedDuration Duration            `json:"observedDuration"`
}

// Validate checks capacity structure; imported evidence still requires independent verification.
func (a CalibrationCapacityAttempt) Validate() error {
	if err := a.Envelope.Validate(); err != nil {
		return err
	}
	if _, err := a.Cell.Digest(); err != nil {
		return err
	}
	if a.Envelope.Kind != "capacity" || a.Envelope.ConditionDigest != a.Cell.ConditionDigest {
		return errors.New("capacity attempt kind/conditions mismatch")
	}
	switch a.Outcome {
	case "pass":
		if !a.SteadyPassed || !a.SLOPassed || a.ObservedDuration != a.Cell.Duration {
			return errors.New("capacity pass requires steady-state, SLO and a complete observed duration")
		}
	case "fail", "inconclusive", "safety-stop", "not-admitted", "missing":
		if strings.TrimSpace(a.Reason) == "" || a.Envelope.Confirmation != "unconfirmed" {
			return errors.New("unsuccessful capacity attempts require a reason and cannot claim confirmation")
		}
	default:
		return errors.New("unknown capacity outcome")
	}
	if a.ObservedDuration < 0 || a.ObservedDuration > a.Cell.Duration {
		return errors.New("observed capacity duration must lie within the requested duration")
	}
	return nil
}

func calibrationDigest(value string) bool {
	return strings.HasPrefix(value, "sha256:") && validSHA256(strings.TrimPrefix(value, "sha256:"))
}
