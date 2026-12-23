package meter

import (
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	measurementv1 "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/proto/measurement/v1"
)

const (
	defaultReportWindow = 30 * time.Second
	minServingTokens    = 30
	maxCVSamples        = 100
	cvStabilityLimit    = 0.03
)

// WindowReporterConfig configures co-sourced 30s gRPC WindowReport emission
// to an upstream Aitra Meter aggregation-service.
type WindowReporterConfig struct {
	Node              string
	GPUUUIDs          []string
	EnergyProvider    string
	InferenceProvider string
	WindowDuration    time.Duration
	Client            measurementv1.MeasurementServiceClient
	Capture           func(context.Context) (contract.Snapshot, error)
	Logger            func(format string, args ...any)
}

// WindowReporter consumes CPCA's high-frequency (e.g. 2s) snapshots and emits
// upstream-compatible WindowReports (default 30s, including _idle residual)
// over gRPC without blocking the control-plane snapshot path.
type WindowReporter struct {
	cfg WindowReporterConfig

	mu          sync.Mutex
	startSnap   *contract.Snapshot
	latestSnap  *contract.Snapshot
	lastTokens  map[string]uint64
	jPerTokHist map[string][]float64
}

// NewWindowReporter creates a co-sourced upstream WindowReport emitter.
func NewWindowReporter(cfg WindowReporterConfig) (*WindowReporter, error) {
	if cfg.Node == "" || len(cfg.GPUUUIDs) == 0 || cfg.Client == nil {
		return nil, fmt.Errorf("window reporter requires node, gpuUUIDs, and gRPC client")
	}
	if cfg.WindowDuration <= 0 {
		cfg.WindowDuration = defaultReportWindow
	}
	if cfg.EnergyProvider == "" {
		cfg.EnergyProvider = "dcgm"
	}
	if cfg.InferenceProvider == "" {
		cfg.InferenceProvider = "vllm"
	}
	cfg.GPUUUIDs = slices.Clone(cfg.GPUUUIDs)
	slices.Sort(cfg.GPUUUIDs)
	return &WindowReporter{
		cfg:         cfg,
		lastTokens:  map[string]uint64{},
		jPerTokHist: map[string][]float64{},
	}, nil
}

// Observe records a fresh CPCA snapshot for the current reporting window.
// It is non-blocking and never fails the caller.
func (r *WindowReporter) Observe(snap contract.Snapshot) {
	r.mu.Lock()
	defer r.mu.Unlock()
	copied := snap
	if r.startSnap == nil {
		r.startSnap = &copied
	}
	r.latestSnap = &copied
}

// Run ticks every WindowDuration to flush WindowReports to aggregation-service.
// On context cancellation it flushes one final window with a 5s timeout, matching
// upstream measurement-agent behavior.
func (r *WindowReporter) Run(ctx context.Context) {
	ticker := time.NewTicker(r.cfg.WindowDuration)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			r.Flush(flushCtx)
			cancel()
			return
		case <-ticker.C:
			r.ensureWindowSample(ctx)
			r.Flush(ctx)
		}
	}
}

func (r *WindowReporter) ensureWindowSample(ctx context.Context) {
	if r.cfg.Capture == nil {
		return
	}
	r.mu.Lock()
	needCapture := r.startSnap == nil || r.latestSnap == nil ||
		r.latestSnap.ID == r.startSnap.ID ||
		time.Since(r.latestSnap.CompletedAt) > 2*time.Second
	r.mu.Unlock()
	if !needCapture {
		return
	}
	snap, err := r.cfg.Capture(ctx)
	if err != nil {
		r.logf("aitra-meter window capture skipped: %v", err)
		return
	}
	r.Observe(snap)
}

// Flush closes the current window, sends per-model and _idle residual
// WindowReports to aggregation-service (best-effort, non-blocking on failure),
// and advances the window baseline. Returns the number of reports sent.
func (r *WindowReporter) Flush(ctx context.Context) int {
	r.mu.Lock()
	if r.startSnap == nil || r.latestSnap == nil || r.latestSnap.ID == r.startSnap.ID {
		r.mu.Unlock()
		return 0
	}
	start := *r.startSnap
	end := *r.latestSnap
	r.startSnap = &end
	reports := r.buildReportsLocked(start, end)
	r.mu.Unlock()

	sent := 0
	for _, rep := range reports {
		rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := r.cfg.Client.ReportWindow(rpcCtx, rep)
		cancel()
		if err != nil {
			r.logf("aitra-meter ReportWindow failed (model=%s): %v", rep.ModelName, err)
			continue
		}
		sent++
	}
	return sent
}

func (r *WindowReporter) buildReportsLocked(start, end contract.Snapshot) []*measurementv1.WindowReport {
	elapsed := end.EnergyCompletedAt.Sub(start.EnergyCompletedAt).Seconds()
	if elapsed <= 0 {
		elapsed = end.CompletedAt.Sub(start.CompletedAt).Seconds()
	}
	if elapsed <= 0 {
		return nil
	}

	startTokensByPod := map[string]uint64{}
	for _, rd := range start.Readings {
		startTokensByPod[rd.PodUID] = rd.OutputTokens
	}

	type modelAgg struct {
		gpus        map[string]struct{}
		deltaTokens uint64
	}
	models := map[string]*modelAgg{}
	allocatedGPUs := map[string]struct{}{}

	for _, rd := range end.Readings {
		name := rd.Model
		if rd.Attribution != nil && rd.Attribution.ModelName != "" {
			name = rd.Attribution.ModelName
		}
		if name == "" {
			name = "unknown"
		}
		agg := models[name]
		if agg == nil {
			agg = &modelAgg{gpus: map[string]struct{}{}}
			models[name] = agg
		}
		if prev, ok := startTokensByPod[rd.PodUID]; ok && rd.OutputTokens >= prev {
			agg.deltaTokens += rd.OutputTokens - prev
		}
		for _, gpu := range rd.GPUUUIDs {
			agg.gpus[gpu] = struct{}{}
			allocatedGPUs[gpu] = struct{}{}
		}
	}

	modelNames := make([]string, 0, len(models))
	for name := range models {
		modelNames = append(modelNames, name)
	}
	sort.Strings(modelNames)

	tsMs := end.CompletedAt.UnixMilli()
	var reports []*measurementv1.WindowReport

	for _, name := range modelNames {
		agg := models[name]
		var energyJ float64
		for gpu := range agg.gpus {
			sVal, sOK := start.EnergyJoules[gpu]
			eVal, eOK := end.EnergyJoules[gpu]
			if sOK && eOK && eVal >= sVal {
				energyJ += eVal - sVal
			}
		}
		deltaTokens := agg.deltaTokens
		cv, stable := r.updateCVLocked(name, energyJ, deltaTokens)
		reports = append(reports, &measurementv1.WindowReport{
			WindowId:          rand.Text(),
			Node:              r.cfg.Node,
			ModelName:         name,
			EnergyJoules:      energyJ,
			OutputTokens:      deltaTokens,
			PowerWatts:        energyJ / elapsed,
			Stable:            stable,
			Cv:                cv,
			EnergyProvider:    r.cfg.EnergyProvider,
			InferenceProvider: r.cfg.InferenceProvider,
			TimestampUnixMs:   tsMs,
		})
	}

	// Residual _idle reporting for unallocated GPUs (upstream ADR-0007 / Section 4.1).
	var idleJ float64
	idleCount := 0
	for _, gpu := range r.cfg.GPUUUIDs {
		if _, used := allocatedGPUs[gpu]; used {
			continue
		}
		idleCount++
		sVal, sOK := start.EnergyJoules[gpu]
		eVal, eOK := end.EnergyJoules[gpu]
		if sOK && eOK && eVal >= sVal {
			idleJ += eVal - sVal
		}
	}
	if idleCount > 0 {
		reports = append(reports, &measurementv1.WindowReport{
			WindowId:          rand.Text(),
			Node:              r.cfg.Node,
			ModelName:         measurementv1.ResidualModelName,
			EnergyJoules:      idleJ,
			OutputTokens:      0,
			PowerWatts:        idleJ / elapsed,
			Stable:            true,
			Cv:                0,
			EnergyProvider:    r.cfg.EnergyProvider,
			InferenceProvider: r.cfg.InferenceProvider,
			TimestampUnixMs:   tsMs,
		})
	}

	return reports
}

func (r *WindowReporter) updateCVLocked(model string, energyJ float64, deltaTokens uint64) (float64, bool) {
	if deltaTokens >= minServingTokens && energyJ > 0 {
		jpt := energyJ / float64(deltaTokens)
		hist := append(r.jPerTokHist[model], jpt)
		if len(hist) > maxCVSamples {
			hist = hist[len(hist)-maxCVSamples:]
		}
		r.jPerTokHist[model] = hist
	}
	hist := r.jPerTokHist[model]
	if len(hist) < 2 {
		return 0, true
	}
	var sum float64
	for _, v := range hist {
		sum += v
	}
	mean := sum / float64(len(hist))
	if mean <= 0 {
		return 0, true
	}
	var sq float64
	for _, v := range hist {
		d := v - mean
		sq += d * d
	}
	cv := math.Sqrt(sq/float64(len(hist))) / mean
	return cv, cv < cvStabilityLimit
}

func (r *WindowReporter) logf(format string, args ...any) {
	if r.cfg.Logger != nil {
		r.cfg.Logger(format, args...)
	}
}
