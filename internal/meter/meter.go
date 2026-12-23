// Package meter integrates selected official Aitra Meter capabilities for CPCA.
package meter

import (
	"context"
	"crypto/rand"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/inference/vllm"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/sources"
)

// Endpoint couples inference metrics to an allocation discovered by Meter.
type Endpoint struct {
	Target   contract.Target
	URL      string
	Deleting bool
}

// Discovery is implemented by static single-endpoint or Kubernetes per-model discovery.
type Discovery interface {
	Endpoints(context.Context) ([]Endpoint, error)
}

// EnergySource is the strict extension of Meter's per-device cumulative counter.
type EnergySource interface {
	StrictDeviceEnergyJoules(context.Context) (map[string]float64, error)
}

// EnergyTemperatureSource optionally returns per-GPU temperatures from the same scrape.
type EnergyTemperatureSource interface {
	StrictDeviceEnergyAndTemp(context.Context) (map[string]float64, map[string]float64, error)
}

// InferenceReader reads a complete inference snapshot in a single scrape.
type InferenceReader func(context.Context, string) (vllm.Sample, error)

// Config contains measurement scope, not workload schedules or experimental groups.
type Config struct {
	MeterID         string
	ScopeID         string
	Node            string
	Mode            string
	GPUUUIDs        []string
	MaxReadSkew     time.Duration
	RunID           string
	Journal         *evidence.Journal
	EngineReader    *sources.EngineReader
	MaxCounterStall time.Duration
	OnSnapshot      func(contract.Snapshot)
}

// Meter produces fresh, all-or-error snapshots without stale-cache fallback.
type Meter struct {
	cfg       Config
	discovery Discovery
	energy    EnergySource
	inference InferenceReader
	sessionID string
	mu        sync.Mutex
	progress  map[string]energyProgress
	residency *residencyState
}

// New constructs a read-only measurement session; restarting starts a new session.
func New(cfg Config, discovery Discovery, energy EnergySource, inference InferenceReader) (*Meter, error) {
	if cfg.MeterID == "" || cfg.ScopeID == "" || cfg.Node == "" || cfg.MaxReadSkew <= 0 ||
		cfg.Mode != "single-endpoint" && cfg.Mode != "per-model" ||
		len(cfg.GPUUUIDs) == 0 || discovery == nil || energy == nil || cfg.MaxCounterStall < 0 {
		return nil, fmt.Errorf("explicit identity, mode, GPU scope, discovery and energy source are required")
	}
	if cfg.Journal != nil && cfg.RunID == "" {
		return nil, fmt.Errorf("durable Meter capture requires an explicit run identity")
	}
	if cfg.EngineReader != nil {
		if err := cfg.EngineReader.Validate(); err != nil {
			return nil, err
		}
	}
	cfg.GPUUUIDs = slices.Clone(cfg.GPUUUIDs)
	slices.Sort(cfg.GPUUUIDs)
	for i, gpu := range cfg.GPUUUIDs {
		if gpu == "" || i > 0 && gpu == cfg.GPUUUIDs[i-1] {
			return nil, fmt.Errorf("GPU scope contains an empty or duplicate UUID")
		}
	}
	if inference == nil {
		inference = func(ctx context.Context, endpoint string) (vllm.Sample, error) {
			return vllm.NewStrict(endpoint).ReadSample(ctx)
		}
	}
	return &Meter{cfg: cfg, discovery: discovery, energy: energy, inference: inference,
		sessionID: rand.Text(), progress: map[string]energyProgress{}}, nil
}

func canonicalEndpoints(endpoints []Endpoint) {
	for i := range endpoints {
		slices.Sort(endpoints[i].Target.GPUUUIDs)
	}
	sort.Slice(endpoints, func(i, j int) bool {
		return endpoints[i].Target.PodUID < endpoints[j].Target.PodUID
	})
}

// readEnergy also returns the GPU temperatures if the source reports them in the same scrape.
func (m *Meter) readEnergy(ctx context.Context) (energy, temperatures map[string]float64, err error) {
	if source, ok := m.energy.(EnergyTemperatureSource); ok {
		return source.StrictDeviceEnergyAndTemp(ctx)
	}
	energy, err = m.energy.StrictDeviceEnergyJoules(ctx)
	return energy, nil, err
}

// Capture brackets energy and inference acquisition with allocation observations.
func (m *Meter) Capture(ctx context.Context) (contract.Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contract.Snapshot{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, m.cfg.MaxReadSkew)
	defer cancel()
	snapshot := contract.Snapshot{
		Version: contract.Version, ID: rand.Text(), MeterID: m.cfg.MeterID,
		SessionID: m.sessionID, RunID: m.cfg.RunID, ScopeID: m.cfg.ScopeID, Node: m.cfg.Node, Mode: m.cfg.Mode,
		StartedAt: time.Now().UTC(), EnergyJoules: map[string]float64{}, TemperatureC: map[string]float64{},
	}
	before, err := m.discovery.Endpoints(ctx)
	if err != nil {
		return contract.Snapshot{}, fmt.Errorf("discover allocation: %w", err)
	}
	canonicalEndpoints(before)
	if len(before) == 0 || m.cfg.Mode == "single-endpoint" && len(before) != 1 {
		return contract.Snapshot{}, fmt.Errorf("no measurable target or invalid single-endpoint scope")
	}
	snapshot.EnergyStartedAt = time.Now().UTC()
	energy, temperatures, err := m.readEnergy(ctx)
	if err != nil {
		return contract.Snapshot{}, fmt.Errorf("meter energy: %w", err)
	}
	snapshot.EnergyCompletedAt = time.Now().UTC()
	for _, gpu := range m.cfg.GPUUUIDs {
		value, ok := energy[gpu]
		if !ok {
			return contract.Snapshot{}, fmt.Errorf("meter missing configured GPU %s", gpu)
		}
		snapshot.EnergyJoules[gpu] = value
		if celsius, ok := temperatures[gpu]; ok {
			snapshot.TemperatureC[gpu] = celsius
		}
	}
	for _, endpoint := range before {
		var identity sources.EngineState
		if m.cfg.EngineReader != nil {
			identity, err = m.cfg.EngineReader.Read(ctx, endpoint.URL, endpoint.Target.PodUID)
			if err != nil {
				return contract.Snapshot{}, fmt.Errorf("meter engine identity: %w", err)
			}
		}
		sample, err := m.inference(ctx, endpoint.URL)
		if err != nil {
			return contract.Snapshot{}, fmt.Errorf("meter inference %s: %w", endpoint.Target.PodUID, err)
		}
		target := endpoint.Target
		if target.Model != "" && target.Model != sample.Model {
			return contract.Snapshot{}, fmt.Errorf("meter model identity differs from target")
		}
		target.Model = sample.Model
		if m.cfg.EngineReader != nil {
			after, err := m.cfg.EngineReader.Read(ctx, endpoint.URL, endpoint.Target.PodUID)
			if err != nil || after.BootID != identity.BootID || after.PID != identity.PID ||
				after.AdmissionClosed != identity.AdmissionClosed || after.EnginePaused != identity.EnginePaused {
				return contract.Snapshot{}, fmt.Errorf("engine identity/fence changed during measurement")
			}
			target.Ready = target.Ready && !identity.AdmissionClosed && !identity.EnginePaused
		}
		snapshot.Readings = append(snapshot.Readings, contract.Reading{
			Target: target, OutputTokens: sample.OutputTokens, Running: sample.Running,
			Waiting: sample.Waiting, StartedAt: sample.StartedAt, CompletedAt: sample.CompletedAt,
			EngineBootID: identity.BootID, EnginePID: identity.PID,
		})
	}
	after, err := m.discovery.Endpoints(ctx)
	if err != nil {
		return contract.Snapshot{}, fmt.Errorf("recheck allocation: %w", err)
	}
	canonicalEndpoints(after)
	if !reflect.DeepEqual(before, after) {
		return contract.Snapshot{}, fmt.Errorf("target allocation changed during acquisition")
	}
	if err := ctx.Err(); err != nil {
		return contract.Snapshot{}, err
	}
	snapshot.CompletedAt = time.Now().UTC()
	nextProgress, err := m.counterProgress(snapshot.EnergyJoules, snapshot.EnergyCompletedAt)
	if err != nil {
		return contract.Snapshot{}, err
	}
	snapshot.EnergyProgress = map[string]contract.CounterProgress{}
	for gpu, state := range nextProgress {
		snapshot.EnergyProgress[gpu] = cloneProgress(state.Evidence)
	}
	snapshot.Persisted = m.cfg.Journal != nil
	if err := snapshot.Seal(); err != nil {
		return contract.Snapshot{}, err
	}
	err = snapshot.Validate(snapshot.CompletedAt, contract.Limits{
		MeterID: m.cfg.MeterID, ScopeID: m.cfg.ScopeID, Node: m.cfg.Node,
		MaxAge: m.cfg.MaxReadSkew, MaxReadSkew: m.cfg.MaxReadSkew,
	})
	if err != nil {
		return contract.Snapshot{}, err
	}
	if m.cfg.Journal != nil {
		if _, err := m.cfg.Journal.Put(ctx, "snapshot", snapshot.ID, snapshot.ScopeID,
			snapshot.RunID, snapshot.CompletedAt, snapshot); err != nil {
			return contract.Snapshot{}, fmt.Errorf("persist meter snapshot: %w", err)
		}
	}
	m.progress = nextProgress
	if m.cfg.OnSnapshot != nil {
		m.cfg.OnSnapshot(snapshot)
	}
	return snapshot, nil
}
