package meter

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func (m *Meter) requestScope(scope, run string) error {
	if m.cfg.Journal == nil || run == "" || run != m.cfg.RunID || scope != m.cfg.ScopeID {
		return fmt.Errorf("durable Meter run/scope is unavailable or mismatched")
	}
	return nil
}

func (m *Meter) registerPlan(ctx context.Context, plan contract.RequestPlan) (contract.Receipt, error) {
	if err := m.requestScope(plan.ScopeID, plan.RunID); err != nil {
		return contract.Receipt{}, err
	}
	record, err := m.cfg.Journal.RegisterPlan(ctx, plan)
	return contract.Receipt{Kind: record.Kind, ID: record.ID, Digest: record.Digest}, err
}

func (m *Meter) recordRequests(ctx context.Context, batch contract.RequestBatch) ([]contract.Receipt, error) {
	if err := m.requestScope(batch.ScopeID, batch.RunID); err != nil {
		return nil, err
	}
	records, err := m.cfg.Journal.RecordRequests(ctx, batch.ScopeID, batch.RunID, batch.TraceID,
		batch.Events, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	receipts := make([]contract.Receipt, 0, len(records))
	for _, record := range records {
		receipts = append(receipts, contract.Receipt{Kind: record.Kind, ID: record.ID, Digest: record.Digest})
	}
	return receipts, nil
}

func (m *Meter) requestMeasurement(ctx context.Context, query contract.RequestQuery, kind string) (contract.RequestMeasurement, error) {
	var out contract.RequestMeasurement
	if err := m.requestScope(query.ScopeID, query.RunID); err != nil {
		return out, err
	}
	now := time.Now().UTC()
	data, err := m.cfg.Journal.Requests(ctx, query.ScopeID, query.RunID, query.TraceID, now)
	if err != nil {
		return out, err
	}
	out = contract.RequestMeasurement{Version: "cpca-meter-request-measurement-v1", ID: rand.Text(),
		MeterID: m.cfg.MeterID, SessionID: m.sessionID, Node: m.cfg.Node, Query: query,
		At: now, Kind: kind, Persisted: true}
	switch kind {
	case "quality":
		quality, err := data.EvaluateQuality(query.BeginSeconds, query.EndSeconds, now, query.SLO)
		if err != nil {
			return out, err
		}
		out.Quality = &quality
	case "load":
		if query.NowSeconds > now.Sub(data.Plan.OriginAt).Seconds() {
			return out, fmt.Errorf("arrival observations cannot query the future")
		}
		load, err := data.ObserveLoad(query.NowSeconds, query.Window, query.Mode)
		if err != nil {
			return out, err
		}
		out.Load = &load
	default:
		return out, fmt.Errorf("unsupported request measurement")
	}
	plan, err := m.cfg.Journal.Get(ctx, "request-plan", query.TraceID, query.ScopeID, query.RunID)
	if err != nil {
		return out, err
	}
	out.PlanDigest = plan.Digest
	raw, err := json.Marshal(struct {
		Arrivals map[string]contract.RequestEvent `json:"arrivals"`
		Results  map[string]contract.RequestEvent `json:"results"`
	}{data.Arrivals, data.Results})
	if err != nil {
		return out, err
	}
	digest := sha256.Sum256(raw)
	out.EventsDigest = "sha256:" + hex.EncodeToString(digest[:])
	if err := out.Seal(); err != nil {
		return out, err
	}
	if _, err := m.cfg.Journal.Put(ctx, "request-"+kind, out.ID, query.ScopeID,
		query.RunID, now, out); err != nil {
		return contract.RequestMeasurement{}, err
	}
	return out, nil
}
