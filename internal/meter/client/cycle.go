package client

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// ObserveCycle has no path to a GPU, exporter, Kubernetes or helper endpoint.
func (c *Client) ObserveCycle(ctx context.Context) (contract.Cycle, error) {
	var out contract.Cycle
	if err := c.call(ctx, http.MethodGet, "/api/v1/cycle", c.cfg.Token, nil, &out); err != nil {
		return contract.Cycle{}, err
	}
	if err := out.Validate(time.Now(), c.cfg.Limits); err != nil {
		return contract.Cycle{}, err
	}
	return out, nil
}

// ResidentEnergy asks Meter to replay its archive under its configured lag assumptions.
func (c *Client) ResidentEnergy(ctx context.Context, query contract.ResidencyQuery) (contract.ResidentMeasurement, error) {
	if err := c.requestScope(query.ScopeID, query.RunID); err != nil {
		return contract.ResidentMeasurement{}, err
	}
	if query.BeginID == "" || query.EndID == "" {
		return contract.ResidentMeasurement{}, fmt.Errorf("explicit resident interval required")
	}
	var out contract.ResidentMeasurement
	if err := c.call(ctx, http.MethodPost, "/api/v1/residency/energy", c.cfg.Token, query, &out); err != nil {
		return contract.ResidentMeasurement{}, err
	}
	return out, out.Validate(query, time.Now(), c.cfg.Limits)
}
