package contract

import (
	"encoding/json"
	"fmt"
	"time"
)

// DurableDigest binds the plan to the journal receipt envelope, not just its body.
func (p RequestPlan) DurableDigest() (string, error) {
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return hashJSON(struct {
		Kind    string          `json:"kind"`
		ID      string          `json:"id"`
		ScopeID string          `json:"scopeID"`
		RunID   string          `json:"runID"`
		At      time.Time       `json:"at"`
		Body    json.RawMessage `json:"body"`
		Digest  string          `json:"digest"`
	}{"request-plan", p.TraceID, p.ScopeID, p.RunID, p.OriginAt.UTC(), raw, ""})
}

// RequestBatch contains only measurement events, never prompt contents.
type RequestBatch struct {
	ScopeID string         `json:"scopeID"`
	RunID   string         `json:"runID"`
	TraceID string         `json:"traceID"`
	Events  []RequestEvent `json:"events"`
}

// RequestQuery distinguishes cohort boundaries from actual-arrival observation windows.
type RequestQuery struct {
	ScopeID      string  `json:"scopeID"`
	RunID        string  `json:"runID"`
	TraceID      string  `json:"traceID"`
	BeginSeconds float64 `json:"beginSeconds"`
	EndSeconds   float64 `json:"endSeconds"`
	SLO          SLO     `json:"slo"`
	NowSeconds   float64 `json:"nowSeconds"`
	Window       float64 `json:"windowSeconds"`
	Mode         string  `json:"mode"`
}

// Receipt acknowledges durable evidence identities, not merely HTTP reception.
type Receipt struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Digest string `json:"digest"`
}

// RequestMeasurement binds a query result to its inputs and an authenticated Meter.
type RequestMeasurement struct {
	Version      string           `json:"version"`
	ID           string           `json:"id"`
	MeterID      string           `json:"meterID"`
	SessionID    string           `json:"sessionID"`
	Node         string           `json:"node"`
	Query        RequestQuery     `json:"query"`
	At           time.Time        `json:"at"`
	Kind         string           `json:"kind"`
	Quality      *Quality         `json:"quality,omitempty"`
	Load         *LoadObservation `json:"load,omitempty"`
	PlanDigest   string           `json:"planDigest"`
	EventsDigest string           `json:"eventsDigest"`
	Persisted    bool             `json:"persisted"`
	Digest       string           `json:"digest"`
}

// Seal hashes a request measurement for immutable archive replay.
func (m *RequestMeasurement) Seal() error {
	copy := *m
	copy.Digest = ""
	digest, err := hashJSON(copy)
	if err != nil {
		return err
	}
	m.Digest = digest
	return nil
}

// Validate refuses wrong queries, sources, sessions, freshness or persistence.
func (m RequestMeasurement) Validate(query RequestQuery, kind string, now time.Time, limits Limits) error {
	if m.Version != "cpca-meter-request-measurement-v1" || m.ID == "" ||
		m.MeterID != limits.MeterID || m.Node != limits.Node || m.SessionID == "" ||
		limits.SessionID != "" && limits.SessionID != m.SessionID || m.Query != query ||
		query.ScopeID != limits.ScopeID || query.RunID == "" ||
		limits.RunID != "" && query.RunID != limits.RunID ||
		limits.MaxAge <= 0 || m.At.IsZero() || m.At.After(now) || now.Sub(m.At) > limits.MaxAge ||
		!m.Persisted || !digestText(m.PlanDigest) || !digestText(m.EventsDigest) || m.Kind != kind {
		return fmt.Errorf("request measurement provenance, query or freshness mismatch")
	}
	switch kind {
	case "quality":
		if m.Quality == nil || m.Load != nil || m.Quality.TraceID != query.TraceID ||
			m.Quality.Source != "client" && m.Quality.Source != "gateway" {
			return fmt.Errorf("missing or ambiguous request quality")
		}
	case "load":
		if m.Load == nil || m.Quality != nil ||
			m.Load.Source != "client" && m.Load.Source != "gateway" ||
			!nonnegative(m.Load.ObservedQPS) || mathInvalid(m.Load.ObservedQPSSlope) {
			return fmt.Errorf("missing or invalid arrival observation")
		}
	default:
		return fmt.Errorf("unsupported request measurement kind")
	}
	copy := m
	if err := copy.Seal(); err != nil || copy.Digest != m.Digest {
		return fmt.Errorf("request measurement digest mismatch")
	}
	return nil
}
