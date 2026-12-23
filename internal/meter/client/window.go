package client

import (
	"context"
	"fmt"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// WindowOptions is experiment-independent. It has no raw sensor or control settings.
type WindowOptions struct {
	Plan           contract.RequestPlan `json:"plan"`
	WorkloadDigest string               `json:"workloadDigest"`
	Model          string               `json:"model"`
	SLO            contract.SLO         `json:"slo"`
	LoadWindow     float64              `json:"loadWindowSeconds"`
	LoadMode       string               `json:"loadMode"`
}

// CollectWindow is the common profiling/formal-experiment measurement adapter.
// The caller obtains begin via ObserveCycle before its separately controlled task.
func (c *Client) CollectWindow(ctx context.Context, begin contract.Cycle, options WindowOptions) (contract.MeasuredWindow, error) {
	var out contract.MeasuredWindow
	if err := options.Plan.Validate(); err != nil {
		return out, err
	}
	if err := begin.Validate(begin.CompletedAt, c.cfg.Limits); err != nil {
		return out, err
	}
	if begin.Binding != options.Plan.Binding || options.Model == "" || options.WorkloadDigest == "" {
		return out, fmt.Errorf("window plan/workload/model binding is required")
	}
	end, err := c.ObserveCycle(ctx)
	if err != nil {
		return out, err
	}
	query := contract.RequestQuery{ScopeID: options.Plan.ScopeID, RunID: options.Plan.RunID,
		TraceID: options.Plan.TraceID, BeginSeconds: max(0, begin.CompletedAt.Sub(options.Plan.OriginAt).Seconds()),
		EndSeconds: end.StartedAt.Sub(options.Plan.OriginAt).Seconds(), SLO: options.SLO}
	quality, err := c.RequestMeasurement(ctx, query, "quality")
	if err != nil {
		return out, err
	}
	load, err := c.RequestMeasurement(ctx, contract.RequestQuery{ScopeID: query.ScopeID, RunID: query.RunID,
		TraceID: query.TraceID, NowSeconds: query.EndSeconds, Window: options.LoadWindow, Mode: options.LoadMode}, "load")
	if err != nil {
		return out, err
	}
	energy, err := c.ResidentEnergy(ctx, contract.ResidencyQuery{ScopeID: query.ScopeID, RunID: query.RunID,
		BeginID: begin.Residency.ID, EndID: end.Residency.ID})
	if err != nil {
		return out, err
	}
	if end.Lifecycles.OutputTokens < begin.Lifecycles.OutputTokens {
		return out, fmt.Errorf("server token total decreased")
	}
	out = contract.MeasuredWindow{Version: "cpca-meter-window-v1", WorkloadDigest: options.WorkloadDigest,
		Model: options.Model, CapturedAt: time.Now().UTC(), Plan: options.Plan, Begin: begin, End: end,
		Quality: quality, Load: load, Energy: energy,
		ServerOutputTokens: end.Lifecycles.OutputTokens - begin.Lifecycles.OutputTokens}
	if out.ServerOutputTokens != 0 {
		low, high := energy.Result.LowerJ/float64(out.ServerOutputTokens), energy.Result.UpperJ/float64(out.ServerOutputTokens)
		out.JoulesPerTokenLow, out.JoulesPerTokenHigh = &low, &high
	}
	if err := out.Seal(); err != nil {
		return contract.MeasuredWindow{}, err
	}
	return out, out.Validate(time.Now(), c.cfg.Limits)
}
