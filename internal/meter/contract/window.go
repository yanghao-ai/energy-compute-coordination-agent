package contract

import (
	"fmt"
	"reflect"
	"time"
)

// Window preserves distinct sensor, server-counter and request-cohort boundaries.
// Conditional energy intervals must not be collapsed into legacy exact J/token.
type MeasuredWindow struct {
	Version            string              `json:"version"`
	WorkloadDigest     string              `json:"workloadDigest"`
	Model              string              `json:"model"`
	CapturedAt         time.Time           `json:"capturedAt"`
	Plan               RequestPlan         `json:"plan"`
	Begin              Cycle               `json:"begin"`
	End                Cycle               `json:"end"`
	Quality            RequestMeasurement  `json:"quality"`
	Load               RequestMeasurement  `json:"load"`
	Energy             ResidentMeasurement `json:"energy"`
	ServerOutputTokens uint64              `json:"serverOutputTokens"`
	JoulesPerTokenLow  *float64            `json:"joulesPerTokenLow"`
	JoulesPerTokenHigh *float64            `json:"joulesPerTokenHigh"`
	Digest             string              `json:"digest"`
}

func (w *MeasuredWindow) Seal() error {
	copy := *w
	copy.Digest = ""
	digest, err := hashJSON(copy)
	if err != nil {
		return err
	}
	w.Digest = digest
	return nil
}

// Validate also supports historical replay at CapturedAt; callers choose freshness.
func (w MeasuredWindow) Validate(now time.Time, limits Limits) error {
	if w.Version != "cpca-meter-window-v1" || !digestText(w.WorkloadDigest) || w.Model == "" ||
		w.CapturedAt.IsZero() || w.CapturedAt.After(now) || now.Sub(w.CapturedAt) > limits.MaxAge {
		return fmt.Errorf("invalid or stale Meter window")
	}
	if err := w.Plan.Validate(); err != nil {
		return err
	}
	if err := w.Begin.Validate(w.Begin.CompletedAt, limits); err != nil {
		return err
	}
	if err := w.End.Validate(now, limits); err != nil {
		return err
	}
	if !w.Begin.Complete || !w.End.Complete || w.Begin.Binding != w.End.Binding ||
		w.End.Binding != w.Plan.Binding || w.Begin.SessionID != w.End.SessionID ||
		!w.Begin.CompletedAt.Before(w.End.StartedAt) {
		return fmt.Errorf("window needs complete ordered cycles from the same bound session")
	}
	if err := w.Quality.Validate(w.Quality.Query, "quality", now, limits); err != nil {
		return err
	}
	if err := w.Load.Validate(w.Load.Query, "load", now, limits); err != nil {
		return err
	}
	query := ResidencyQuery{ScopeID: w.Plan.ScopeID, RunID: w.Plan.RunID,
		BeginID: w.Begin.Residency.ID, EndID: w.End.Residency.ID}
	if err := w.Energy.Validate(query, now, limits); err != nil {
		return err
	}
	planDigest, err := w.Plan.DurableDigest()
	if err != nil {
		return err
	}
	q, l := w.Quality.Query, w.Load.Query
	begin := max(0, w.Begin.CompletedAt.Sub(w.Plan.OriginAt).Seconds())
	end := w.End.StartedAt.Sub(w.Plan.OriginAt).Seconds()
	for _, m := range []RequestMeasurement{w.Quality, w.Load} {
		if m.Query.ScopeID != w.Plan.ScopeID || m.Query.RunID != w.Plan.RunID ||
			m.Query.TraceID != w.Plan.TraceID || m.SessionID != w.End.SessionID ||
			m.PlanDigest != planDigest || m.At.Before(w.End.CompletedAt) || m.At.After(w.CapturedAt) {
			return fmt.Errorf("request measurement is not correlated with the window")
		}
	}
	if q.BeginSeconds != begin || q.EndSeconds != end || end <= begin ||
		l.NowSeconds != end || l.Window <= 0 ||
		w.Quality.Quality.Source != w.Plan.Source || w.Load.Load.Source != w.Plan.Source ||
		w.Quality.EventsDigest != w.Load.EventsDigest ||
		w.Energy.SessionID != w.End.SessionID || w.Energy.At.Before(w.End.CompletedAt) ||
		w.Energy.At.After(w.CapturedAt) || w.Quality.Quality.BeginSeconds != begin ||
		w.Quality.Quality.EndSeconds != end {
		return fmt.Errorf("mixed request cohorts, sources, sessions or acquisition boundaries")
	}
	for _, c := range []Cycle{w.Begin, w.End} {
		for _, state := range c.Lifecycles.Processes {
			if state.Baseline.Model != w.Model || state.Last.Model != w.Model {
				return fmt.Errorf("mixed model counters in a profiling window")
			}
		}
	}
	for uid, previous := range w.Begin.Lifecycles.Processes {
		next, ok := w.End.Lifecycles.Processes[uid]
		if !ok || !reflect.DeepEqual(previous.Baseline, next.Baseline) ||
			next.Delta < previous.Delta ||
			previous.Final != nil && !reflect.DeepEqual(previous.Final, next.Final) ||
			previous.Release != nil && !reflect.DeepEqual(previous.Release, next.Release) {
			return fmt.Errorf("window lost or changed an earlier process lifetime")
		}
	}
	if w.End.Lifecycles.OutputTokens < w.Begin.Lifecycles.OutputTokens ||
		w.ServerOutputTokens != w.End.Lifecycles.OutputTokens-w.Begin.Lifecycles.OutputTokens {
		return fmt.Errorf("window server-token delta mismatch")
	}
	if w.ServerOutputTokens == 0 {
		if w.JoulesPerTokenLow != nil || w.JoulesPerTokenHigh != nil {
			return fmt.Errorf("zero-token window cannot have an efficiency")
		}
	} else if w.JoulesPerTokenLow == nil || w.JoulesPerTokenHigh == nil ||
		*w.JoulesPerTokenLow != w.Energy.Result.LowerJ/float64(w.ServerOutputTokens) ||
		*w.JoulesPerTokenHigh != w.Energy.Result.UpperJ/float64(w.ServerOutputTokens) {
		return fmt.Errorf("efficiency does not preserve Meter bounds/server counters")
	}
	copy := w
	if err := copy.Seal(); err != nil || copy.Digest != w.Digest {
		return fmt.Errorf("meter window digest mismatch")
	}
	return nil
}
