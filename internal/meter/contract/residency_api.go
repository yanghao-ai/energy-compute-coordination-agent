package contract

import (
	"fmt"
	"time"
)

// ResidencyQuery selects archived boundaries, never client-supplied sensor values.
type ResidencyQuery struct {
	ScopeID string `json:"scopeID"`
	RunID   string `json:"runID"`
	BeginID string `json:"beginID"`
	EndID   string `json:"endID"`
}

// ResidentMeasurement is the Meter-authenticated, durable conditional energy result.
type ResidentMeasurement struct {
	Version   string         `json:"version"`
	ID        string         `json:"id"`
	MeterID   string         `json:"meterID"`
	SessionID string         `json:"sessionID"`
	Node      string         `json:"node"`
	Query     ResidencyQuery `json:"query"`
	At        time.Time      `json:"at"`
	Result    ResidentEnergy `json:"result"`
	Persisted bool           `json:"persisted"`
	Digest    string         `json:"digest"`
}

// Seal covers result, scope, acquisition assumptions and exact boundary IDs.
func (m *ResidentMeasurement) Seal() error {
	copy := *m
	copy.Digest = ""
	digest, err := hashJSON(copy)
	if err != nil {
		return err
	}
	m.Digest = digest
	return nil
}

// Validate does not relabel conditional bounds as exact event-time attribution.
func (m ResidentMeasurement) Validate(query ResidencyQuery, now time.Time, limits Limits) error {
	r := m.Result
	if m.Version != "cpca-meter-resident-measurement-v1" || m.ID == "" || m.MeterID != limits.MeterID ||
		m.Node != limits.Node || m.SessionID == "" || limits.SessionID != "" && limits.SessionID != m.SessionID ||
		m.Query != query || query.ScopeID != limits.ScopeID || query.RunID == "" ||
		limits.RunID != "" && query.RunID != limits.RunID || !m.Persisted ||
		m.At.IsZero() || m.At.After(now) || limits.MaxAge <= 0 || now.Sub(m.At) > limits.MaxAge ||
		r.BeginID != query.BeginID || r.EndID != query.EndID || query.BeginID == "" || query.EndID == "" ||
		r.Basis != "conditional-checkpoint-sampled-residency-v1" || !digestText(r.SourcesDigest) ||
		!nonnegative(r.LowerJ) || !nonnegative(r.UpperJ) || !nonnegative(r.PoolEnergyJ) ||
		r.LowerJ > r.UpperJ || r.UpperJ > r.PoolEnergyJ ||
		r.Bounds.LagBasis != "configured-upper-bound" || !digestText(r.Bounds.LagEvidenceDigest) {
		return fmt.Errorf("resident measurement query, provenance or bounds mismatch")
	}
	copy := m
	if err := copy.Seal(); err != nil || copy.Digest != m.Digest {
		return fmt.Errorf("resident measurement digest mismatch")
	}
	return nil
}
