package client

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func (c *Client) requestScope(scope, run string) error {
	if scope != c.cfg.Limits.ScopeID || run == "" ||
		c.cfg.Limits.RunID != "" && c.cfg.Limits.RunID != run {
		return fmt.Errorf("request measurement run/scope mismatch")
	}
	return nil
}

// RegisterPlan records the expected cohort using a separate request-emitter credential.
func (c *Client) RegisterPlan(ctx context.Context, plan contract.RequestPlan) (contract.Receipt, error) {
	var receipt contract.Receipt
	if err := c.requestScope(plan.ScopeID, plan.RunID); err != nil {
		return receipt, err
	}
	if err := plan.Validate(); err != nil {
		return receipt, err
	}
	err := c.call(ctx, http.MethodPost, "/api/v1/requests/plan", c.cfg.RequestToken, plan, &receipt)
	if err == nil && (receipt.Kind != "request-plan" || receipt.ID != plan.TraceID || receipt.Digest == "") {
		return contract.Receipt{}, fmt.Errorf("invalid request plan receipt")
	}
	return receipt, err
}

// RecordRequests delivers events idempotently; successful receipt means durable commit.
func (c *Client) RecordRequests(ctx context.Context, batch contract.RequestBatch) ([]contract.Receipt, error) {
	if err := c.requestScope(batch.ScopeID, batch.RunID); err != nil {
		return nil, err
	}
	var receipts []contract.Receipt
	err := c.call(ctx, http.MethodPost, "/api/v1/requests/events", c.cfg.RequestToken, batch, &receipts)
	if err != nil {
		return nil, err
	}
	if len(receipts) != len(batch.Events) {
		return nil, fmt.Errorf("incomplete durable event acknowledgement")
	}
	for i, receipt := range receipts {
		if receipt.Kind != "request-event" || receipt.ID != batch.Events[i].ID() || receipt.Digest == "" {
			return nil, fmt.Errorf("request event acknowledgement mismatch")
		}
	}
	return receipts, nil
}

// RequestMeasurement queries Meter; CPCA does not recompute from uncommitted local records.
func (c *Client) RequestMeasurement(ctx context.Context, query contract.RequestQuery, kind string) (contract.RequestMeasurement, error) {
	var measurement contract.RequestMeasurement
	if err := c.requestScope(query.ScopeID, query.RunID); err != nil {
		return measurement, err
	}
	if kind != "quality" && kind != "load" {
		return measurement, fmt.Errorf("unsupported request measurement kind")
	}
	if err := c.call(ctx, http.MethodPost, "/api/v1/requests/"+kind, c.cfg.Token, query, &measurement); err != nil {
		return contract.RequestMeasurement{}, err
	}
	if err := measurement.Validate(query, kind, time.Now().UTC(), c.cfg.Limits); err != nil {
		return contract.RequestMeasurement{}, err
	}
	return measurement, nil
}
