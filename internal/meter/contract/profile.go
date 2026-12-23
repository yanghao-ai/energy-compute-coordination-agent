package contract

import (
	"fmt"
	"time"
)

// ProfileRow is a measured reference, not a capacity limit or an execution grant.
type ProfileRow struct {
	ID     string         `json:"id"`
	Window MeasuredWindow `json:"window"`
}

// Profile deliberately has a different version from legacy exact-J/token profiles.
type Profile struct {
	Version        string       `json:"version"`
	Model          string       `json:"model"`
	WorkloadDigest string       `json:"workloadDigest"`
	Rows           []ProfileRow `json:"rows"`
	Digest         string       `json:"digest"`
}

// NewProfile seals measured windows without extrapolating capacity or merging bounds.
func NewProfile(rows []ProfileRow, limits Limits) (Profile, error) {
	out := Profile{Version: "cpca-meter-profile-v1", Rows: rows}
	if len(rows) == 0 {
		return out, fmt.Errorf("measured profile rows required")
	}
	out.Model, out.WorkloadDigest = rows[0].Window.Model, rows[0].Window.WorkloadDigest
	if err := out.validateRows(limits); err != nil {
		return Profile{}, err
	}
	digest, err := hashJSON(out)
	out.Digest = digest
	return out, err
}

func (p Profile) validateRows(limits Limits) error {
	if p.Version != "cpca-meter-profile-v1" || p.Model == "" || !digestText(p.WorkloadDigest) || len(p.Rows) == 0 {
		return fmt.Errorf("invalid Meter profile identity")
	}
	seen := map[string]bool{}
	for _, row := range p.Rows {
		w := row.Window
		if row.ID == "" || seen[row.ID] || w.Model != p.Model || w.WorkloadDigest != p.WorkloadDigest {
			return fmt.Errorf("mixed or duplicated profile references")
		}
		seen[row.ID] = true
		if err := w.Validate(w.CapturedAt, limits); err != nil {
			return err
		}
	}
	return nil
}

func (p Profile) Validate(limits Limits) error {
	if err := p.validateRows(limits); err != nil {
		return err
	}
	copy := p
	copy.Digest = ""
	digest, err := hashJSON(copy)
	if err != nil || digest != p.Digest {
		return fmt.Errorf("meter profile digest mismatch")
	}
	return nil
}

// FormalResult keeps experiment metadata outside the measurement protocol.
type FormalResult struct {
	Version             string         `json:"version"`
	ExperimentID        string         `json:"experimentID"`
	Window              MeasuredWindow `json:"window"`
	ServicePass         bool           `json:"servicePass"`
	ExecutionAuthorized bool           `json:"executionAuthorized"`
}

func SummarizeFormal(experimentID string, window MeasuredWindow, now time.Time, limits Limits) (FormalResult, error) {
	if experimentID == "" {
		return FormalResult{}, fmt.Errorf("experiment identity required")
	}
	if err := window.Validate(now, limits); err != nil {
		return FormalResult{}, err
	}
	return FormalResult{Version: "cpca-meter-formal-result-v1", ExperimentID: experimentID,
		Window: window, ServicePass: window.Quality.Quality.Pass && window.Quality.Quality.RollingPass}, nil
}
