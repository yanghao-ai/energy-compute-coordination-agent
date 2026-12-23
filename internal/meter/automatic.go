package meter

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/sources"
)

// Routing is the real gateway's exclusive admission boundary.
type Routing interface {
	Fence(context.Context, contract.RouteTarget) (contract.RouteFence, error)
	Admit(context.Context, contract.RouteTarget) error
}

// AutomaticConfig has no experimental group, schedule or scaling authority.
type AutomaticConfig struct {
	Binding         contract.Binding
	Interval        time.Duration
	ExitTimeout     time.Duration
	Finals          sources.FinalFiles
	Runtime         sources.RuntimeReader
	Router          Routing
	ResidencyBounds *contract.ResidencyBounds
}

// Automatic polls live sensors and persists a correlated cycle or reports failure.
type Automatic struct {
	meter  *Meter
	cfg    AutomaticConfig
	mu     sync.Mutex
	last   string
	err    error
	routes map[string]contract.RouteTarget
}

// NewAutomatic is inert; callers explicitly run Step/Run after separate authorization.
func NewAutomatic(m *Meter, cfg AutomaticConfig) (*Automatic, error) {
	if m == nil || m.cfg.Journal == nil || m.cfg.EngineReader == nil ||
		cfg.Binding.ScopeID != m.cfg.ScopeID || cfg.Binding.RunID != m.cfg.RunID ||
		cfg.Interval <= 0 || cfg.ExitTimeout <= 0 || cfg.Router == nil ||
		cfg.Finals.Root == nil || cfg.Finals.ScriptSHA256 != m.cfg.EngineReader.ScriptSHA256 ||
		cfg.Finals.MaxReadSkew != m.cfg.MaxReadSkew || cfg.Runtime.MaxReadSkew != m.cfg.MaxReadSkew {
		return nil, fmt.Errorf("automatic collection requires durable Meter, helper, routing and bounded runtime sources")
	}
	if _, ok := m.discovery.(LifecycleInventory); !ok {
		return nil, fmt.Errorf("lifecycle inventory required")
	}
	if _, ok := m.discovery.(ResidencyDiscovery); !ok {
		return nil, fmt.Errorf("residency inventory required")
	}
	if err := cfg.Binding.Validate(); err != nil {
		return nil, err
	}
	if cfg.ResidencyBounds != nil {
		if err := cfg.ResidencyBounds.Validate(m.cfg.MaxReadSkew); err != nil {
			return nil, err
		}
		copy := *cfg.ResidencyBounds
		cfg.ResidencyBounds = &copy
	}
	return &Automatic{meter: m, cfg: cfg, routes: map[string]contract.RouteTarget{}}, nil
}

func routeFor(endpoint Endpoint) contract.RouteTarget {
	return contract.RouteTarget{Target: endpoint.Target, URL: endpoint.URL}
}

func (a *Automatic) limits() contract.Limits {
	m := a.meter
	return contract.Limits{MeterID: m.cfg.MeterID, SessionID: m.sessionID, ScopeID: m.cfg.ScopeID,
		RunID: m.cfg.RunID, Node: m.cfg.Node, MaxAge: 2*a.cfg.Interval + m.cfg.MaxReadSkew,
		MaxReadSkew: m.cfg.MaxReadSkew, RequireDurable: true, RequireEngineIdentity: true}
}

func (a *Automatic) point(ctx context.Context, endpoint Endpoint) (contract.LifecyclePoint, string, string, time.Time, uint64, error) {
	m := a.meter
	start := time.Now().UTC()
	var out contract.LifecyclePoint
	before, err := m.cfg.EngineReader.Read(ctx, endpoint.URL, endpoint.Target.PodUID)
	if err != nil {
		return out, "", "", start, 0, err
	}
	sample, err := m.inference(ctx, endpoint.URL)
	if err != nil {
		return out, "", "", start, 0, err
	}
	after, err := m.cfg.EngineReader.Read(ctx, endpoint.URL, endpoint.Target.PodUID)
	if err != nil || before.BootID != after.BootID || before.PID != after.PID ||
		before.AdmissionClosed != after.AdmissionClosed || before.EnginePaused != after.EnginePaused ||
		endpoint.Target.Model != "" && endpoint.Target.Model != sample.Model {
		return out, "", "", start, 0, fmt.Errorf("engine/model identity changed during automatic observation")
	}
	out = contract.LifecyclePoint{Target: endpoint.Target, EngineBootID: before.BootID, EnginePID: before.PID,
		At: time.Now().UTC(), Tokens: sample.OutputTokens, Running: sample.Running, Waiting: sample.Waiting}
	out.Model = sample.Model
	out.Ready = out.Ready && !before.AdmissionClosed && !before.EnginePaused
	record, err := m.cfg.Journal.Put(ctx, "engine-reading", rand.Text(), a.cfg.Binding.ScopeID,
		a.cfg.Binding.RunID, out.At, struct {
			Point         contract.LifecyclePoint
			Before, After sources.EngineState
		}{out, before, after})
	return out, record.ID, record.Digest, start, max(before.Inflight, after.Inflight), err
}

func (a *Automatic) exits(ctx context.Context, states contract.LifecycleResult) (map[string]bool, error) {
	exiting := map[string]bool{}
	collector := sources.LifecycleCollector{Journal: a.meter.cfg.Journal, Binding: a.cfg.Binding,
		Limits: a.limits(), Finals: a.cfg.Finals, Runtime: a.cfg.Runtime}
	for uid, state := range states.Processes {
		if state.Release != nil {
			continue
		}
		request, err := a.cfg.Finals.Request(a.cfg.Binding, state.Last)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return exiting, err
		}
		exiting[uid] = true
		at, _ := time.Parse(time.RFC3339Nano, request.RequestedAt)
		if time.Since(at) > a.cfg.ExitTimeout {
			return exiting, fmt.Errorf("exit evidence deadline exceeded for %s", uid)
		}
		// The route URL is recovered from the trusted, immutable collector record.
		record, err := a.meter.cfg.Journal.Get(ctx, "route-target", uid, a.cfg.Binding.ScopeID, a.cfg.Binding.RunID)
		if err != nil {
			return exiting, err
		}
		var target contract.RouteTarget
		if err := json.Unmarshal(record.Body, &target); err != nil {
			return exiting, err
		}
		fence, err := a.cfg.Router.Fence(ctx, target)
		if err != nil {
			return exiting, err
		}
		if err := a.cfg.Finals.AcknowledgeRouting(ctx, a.meter.cfg.Journal, a.cfg.Binding, state.Last, fence); err != nil {
			return exiting, err
		}
		if _, err := collector.CollectExit(ctx, uid); err != nil &&
			!os.IsNotExist(err) && !errors.Is(err, sources.ErrReleasePending) {
			return exiting, err
		}
	}
	return exiting, nil
}

func (a *Automatic) initial(ctx context.Context, endpoints []Endpoint) (map[string]bool, error) {
	j, binding := a.meter.cfg.Journal, a.cfg.Binding
	record, err := j.Get(ctx, "auto-session", "initial", binding.ScopeID, binding.RunID)
	if errors.Is(err, sql.ErrNoRows) {
		ids := []string{}
		for _, endpoint := range endpoints {
			ids = append(ids, endpoint.Target.PodUID)
		}
		record, err = j.Put(ctx, "auto-session", "initial", binding.ScopeID, binding.RunID, time.Now(), struct {
			SessionID string
			UIDs      []string
		}{a.meter.sessionID, ids})
	}
	if err != nil {
		return nil, err
	}
	var session struct {
		SessionID string
		UIDs      []string
	}
	if err := json.Unmarshal(record.Body, &session); err != nil {
		return nil, err
	}
	if session.SessionID != a.meter.sessionID {
		return nil, fmt.Errorf("collector session changed; a new run is required")
	}
	initial := map[string]bool{}
	for _, uid := range session.UIDs {
		initial[uid] = true
	}
	return initial, nil
}

// Step handles entry, observation and exit once. A failed step never republishes
// a previous good cycle as fresh. New routes are admitted only after durable proof.
func (a *Automatic) Step(ctx context.Context) (out contract.Cycle, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	defer func() {
		a.err = err
		if err != nil {
			closed, cancel := context.WithCancel(context.Background())
			cancel()
			for _, target := range a.routes {
				_, _ = a.cfg.Router.Fence(closed, target)
			}
		}
	}()
	m, binding := a.meter, a.cfg.Binding
	ctx, cancel := context.WithTimeout(ctx, m.cfg.MaxReadSkew)
	defer cancel()
	start := time.Now().UTC()
	if err := m.cfg.Journal.BindRun(ctx, binding); err != nil {
		return out, err
	}
	if err := a.cfg.Finals.Activate(binding); err != nil {
		return out, err
	}
	states, err := m.cfg.Journal.Lifecycles(ctx, binding, time.Now(), m.cfg.MaxReadSkew)
	if err != nil {
		return out, err
	}
	exiting, err := a.exits(ctx, states)
	if err != nil {
		return out, err
	}
	endpoints, err := m.discovery.(LifecycleInventory).LifecycleEndpoints(ctx)
	if err != nil {
		return out, err
	}
	canonicalEndpoints(endpoints)
	initial, err := a.initial(ctx, endpoints)
	if err != nil {
		return out, err
	}
	states, err = m.cfg.Journal.Lifecycles(ctx, binding, time.Now(), m.cfg.MaxReadSkew)
	if err != nil {
		return out, err
	}
	present := map[string]bool{}
	for _, endpoint := range endpoints {
		present[endpoint.Target.PodUID] = true
	}
	for uid := range initial {
		if _, exists := states.Processes[uid]; !exists && !present[uid] {
			return out, fmt.Errorf("initial target disappeared before its baseline")
		}
	}
	// Missing initial baselines precede existing observations, including retries.
	slices.SortStableFunc(endpoints, func(x, y Endpoint) int {
		_, xKnown := states.Processes[x.Target.PodUID]
		_, yKnown := states.Processes[y.Target.PodUID]
		xMissing, yMissing := initial[x.Target.PodUID] && !xKnown, initial[y.Target.PodUID] && !yKnown
		if xMissing && !yMissing {
			return -1
		}
		if yMissing && !xMissing {
			return 1
		}
		return 0
	})
	for _, endpoint := range endpoints {
		uid := endpoint.Target.PodUID
		state, known := states.Processes[uid]
		if exiting[uid] || known && state.Final != nil {
			continue
		}
		if endpoint.Deleting {
			return out, fmt.Errorf("terminating target lacks a bound exit request")
		}
		target := routeFor(endpoint)
		_, routeKnown := a.routes[uid]
		a.routes[uid] = target
		var fence contract.RouteFence
		if !known || !endpoint.Target.Ready || !routeKnown {
			fence, err = a.cfg.Router.Fence(ctx, target)
			if err != nil {
				return out, err
			}
		}
		point, id, digest, began, inflight, err := a.point(ctx, endpoint)
		if err != nil {
			return out, err
		}
		kind := "observation"
		if !known {
			kind = "entry"
			if initial[uid] {
				kind = "baseline"
			}
			if point.Running != 0 || point.Waiting != 0 || inflight != 0 {
				return out, fmt.Errorf("initial/entry engine is not drained")
			}
			if err := fence.Validate(binding, endpoint.Target, time.Now(), m.cfg.MaxReadSkew); err != nil {
				return out, err
			}
			// Stable metadata is written once; readiness is a per-cycle fact.
			stable := target
			stable.Ready = false
			prior, readErr := m.cfg.Journal.Get(ctx, "route-target", uid, binding.ScopeID, binding.RunID)
			if errors.Is(readErr, sql.ErrNoRows) {
				_, readErr = m.cfg.Journal.Put(ctx, "route-target", uid, binding.ScopeID, binding.RunID, point.At, stable)
			} else if readErr == nil {
				var old contract.RouteTarget
				readErr = json.Unmarshal(prior.Body, &old)
				if readErr == nil && (old.URL != stable.URL ||
					!(contract.LifecyclePoint{Target: old.Target}).SameProcess(contract.LifecyclePoint{Target: stable.Target})) {
					readErr = fmt.Errorf("immutable route identity changed")
				}
			}
			if readErr != nil {
				return out, readErr
			}
		}
		event := contract.LifecycleEvent{Binding: binding, Kind: kind, Point: point, SnapshotID: id,
			SourceDigest: digest, Source: "meter-vllm", StartedAt: began,
			RoutingFenced: !known, RoutingFencedAt: fence.At, Inflight: inflight}
		if _, err := m.cfg.Journal.RecordLifecycle(ctx, event, time.Now(), m.cfg.MaxReadSkew); err != nil {
			return out, err
		}
		if _, err := a.cfg.Runtime.RecordOwnership(ctx, m.cfg.Journal, binding, point); err != nil {
			return out, err
		}
		if !point.Ready {
			if _, err := a.cfg.Router.Fence(ctx, target); err != nil {
				return out, err
			}
		}
		out.Readings = append(out.Readings, point)
	}
	// Missing initial targets cannot be silently reclassified as new baselines later.
	states, err = m.cfg.Journal.Lifecycles(ctx, binding, time.Now(), m.cfg.MaxReadSkew)
	if err != nil {
		return out, err
	}
	for uid := range initial {
		if _, exists := states.Processes[uid]; !exists {
			return out, fmt.Errorf("initial target disappeared before its baseline")
		}
	}
	residency, err := m.CaptureResidency(ctx, binding)
	if err != nil {
		return out, err
	}
	out.Binding, out.Version, out.ID = binding, "cpca-meter-cycle-v1", rand.Text()
	out.MeterID, out.SessionID, out.Node = m.cfg.MeterID, m.sessionID, m.cfg.Node
	out.StartedAt, out.CompletedAt = start, time.Now().UTC()
	out.Lifecycles, out.Residency, out.Persisted = states, residency, true
	out.Complete = states.Complete(out.Readings) == nil
	if err := out.Seal(); err != nil {
		return out, err
	}
	if err := out.Validate(out.CompletedAt, a.limits()); err != nil {
		return out, err
	}
	if _, err := m.cfg.Journal.Put(ctx, "cycle", out.ID, binding.ScopeID, binding.RunID, out.CompletedAt, out); err != nil {
		return out, err
	}
	for _, endpoint := range endpoints {
		for _, point := range out.Readings {
			if point.PodUID == endpoint.Target.PodUID && point.Ready {
				if err := a.cfg.Router.Admit(ctx, routeFor(endpoint)); err != nil {
					return out, err
				}
			}
		}
	}
	a.last = out.ID
	return out, nil
}

// Latest reads the last committed cycle, refusing an intervening collection error.
func (a *Automatic) Latest(ctx context.Context) (contract.Cycle, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out contract.Cycle
	if a.err != nil || a.last == "" {
		return out, fmt.Errorf("automatic measurement unavailable: %v", a.err)
	}
	record, err := a.meter.cfg.Journal.Get(ctx, "cycle", a.last, a.cfg.Binding.ScopeID, a.cfg.Binding.RunID)
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(record.Body, &out); err != nil {
		return out, err
	}
	return out, out.Validate(time.Now(), a.limits())
}

func (a *Automatic) energy(ctx context.Context, query contract.ResidencyQuery) (contract.ResidentMeasurement, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out contract.ResidentMeasurement
	if a.err != nil || a.last == "" || a.cfg.ResidencyBounds == nil ||
		query.ScopeID != a.cfg.Binding.ScopeID || query.RunID != a.cfg.Binding.RunID {
		return out, fmt.Errorf("resident measurement unavailable or assumptions not configured")
	}
	record, err := a.meter.cfg.Journal.Get(ctx, "cycle", a.last, query.ScopeID, query.RunID)
	if err != nil {
		return out, err
	}
	var latest contract.Cycle
	if err := json.Unmarshal(record.Body, &latest); err != nil {
		return out, err
	}
	if err := latest.Validate(time.Now(), a.limits()); err != nil {
		return out, err
	}
	result, err := a.meter.cfg.Journal.MeasureResidency(ctx, a.cfg.Binding, query.BeginID, query.EndID,
		a.limits(), *a.cfg.ResidencyBounds)
	if err != nil {
		return out, err
	}
	out = contract.ResidentMeasurement{Version: "cpca-meter-resident-measurement-v1", ID: rand.Text(),
		MeterID: a.meter.cfg.MeterID, SessionID: a.meter.sessionID, Node: a.meter.cfg.Node,
		Query: query, At: time.Now().UTC(), Result: result, Persisted: true}
	if err := out.Seal(); err != nil {
		return contract.ResidentMeasurement{}, err
	}
	if _, err := a.meter.cfg.Journal.Put(ctx, "resident-measurement", out.ID, query.ScopeID, query.RunID,
		out.At, out); err != nil {
		return contract.ResidentMeasurement{}, err
	}
	return out, nil
}

// Run is a bounded polling loop; construction/configuration never starts it.
func (a *Automatic) Run(ctx context.Context) error {
	ticker := time.NewTicker(a.cfg.Interval)
	defer ticker.Stop()
	for {
		_, _ = a.Step(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
