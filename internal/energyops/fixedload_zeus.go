package energyops

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"time"
)

func (r *fixedLoadLiveRun) armZeus(ctx context.Context) error {
	if r.cfg.group() != "Z" {
		return nil
	}
	if r.zeusArmed || !r.result.T0.IsZero() || r.last == nil ||
		r.last.DeploymentDesired != r.cfg.Request.InitialReplicas {
		return fmt.Errorf("group Z power arming requires completed initial replica preparation")
	}
	if err := r.lease.check(ctx); err != nil {
		return err
	}
	if err := r.driver.Call(ctx, "zeus-arm", nil, nil); err != nil {
		return fmt.Errorf("group Z power arming failed: %w", err)
	}
	r.zeusArmed = true
	return r.event("zeus-power-armed", map[string]any{"replicas": r.target, "normalScaling": false})
}

// FixedLoadZeusConfig authorizes power changes, never formal replica changes.
type FixedLoadZeusConfig struct {
	SourceContract     string                 `json:"sourceContract"`
	Measurements       CalibrationEvidenceRef `json:"measurements"`
	SlowdownFactor     float64                `json:"slowdownFactor"`
	IntervalSeconds    int                    `json:"intervalSeconds"`
	ObservationSeconds int                    `json:"observationSeconds"`
	WatchdogSeconds    int                    `json:"watchdogSeconds"`
}

type FixedLoadZeusCalibration struct {
	SourceContract         string                 `json:"sourceContract"`
	PowerWatts             int                    `json:"powerWatts"`
	ReferenceWatts         int                    `json:"referenceWatts"`
	QPSMax                 float64                `json:"qpsMax"`
	DurationSeconds        int                    `json:"durationSeconds"`
	EvaluationTrace        CalibrationEvidenceRef `json:"evaluationTrace"`
	WorkloadSHA256         string                 `json:"workloadSHA256"`
	RecoveryProbe          bool                   `json:"recoveryProbe,omitempty"`
	RecoveryProbeWatts     int                    `json:"recoveryProbeWatts,omitempty"`
	SMClocks               *FixedLoadSMClocks     `json:"smClocks,omitempty"`
	BoundaryExplorationQPS float64                `json:"boundaryExplorationQps,omitempty"`
	ShortRunBudgetSeconds  int                    `json:"shortRunBudgetSeconds,omitempty"`
}

type FixedLoadSMClocks struct {
	Mode                  string `json:"mode"`
	MHz                   int    `json:"mhz"`
	OriginalAutoConfirmed bool   `json:"originalAutoConfirmed"`
	RestoreMode           string `json:"restoreMode"`
	SampleSeconds         int    `json:"sampleSeconds"`
}

func (c FixedLoadLiveConfig) validateZeusCalibration() error {
	z := c.ZeusCalibration
	minimumSeconds := 60
	if z.ShortRunBudgetSeconds != 0 {
		budget := time.Duration(z.ShortRunBudgetSeconds) * time.Second
		if z.ShortRunBudgetSeconds != 120 || z.SMClocks == nil || z.RecoveryProbe ||
			z.DurationSeconds < 30 || z.DurationSeconds > 60 {
			return fmt.Errorf("short calibration requires an explicit 120s budget and independent 30-60s SM measurement")
		}
		for _, duration := range []Duration{c.Protocol.PreparationTimeout,
			Duration(time.Duration(z.DurationSeconds) * time.Second), c.Protocol.Drain,
			c.Protocol.ResultTimeout, c.Request.ActionTimeout} {
			if duration <= 0 || time.Duration(duration) > budget {
				return fmt.Errorf("short calibration budget must reserve preparation, measurement, drain, verification and cleanup")
			}
			budget -= time.Duration(duration)
		}
		minimumSeconds = 30
	}
	if c.ZeusPower != nil || z.SourceContract != "zeus-independent-calibration-v1" ||
		z.PowerWatts < 1 || z.ReferenceWatts < z.PowerWatts || !finite(z.QPSMax) || z.QPSMax <= 0 ||
		z.DurationSeconds < minimumSeconds || z.DurationSeconds != c.Request.TaskSeconds ||
		!validSHA256(z.WorkloadSHA256) || c.FormalTrace == nil || c.Dynamic == nil ||
		len(c.Dynamic.QPSStages) != 1 || c.Dynamic.QPSStages[0].StartQPS != z.QPSMax ||
		c.Dynamic.QPSStages[0].EndQPS != z.QPSMax || c.Request.QPS != z.QPSMax ||
		len(c.Request.AllowedReplicas) != 1 || c.Request.AllowedReplicas[0] != c.Request.InitialReplicas ||
		c.NativeKeda != nil || c.NativeGPU != nil || c.NativeKV != nil || c.NativePower != nil ||
		c.AIBrix != nil || c.ProfileCell != nil || c.ComparisonID == "" {
		return fmt.Errorf("zeus calibration requires exclusive fixed-cap, fixed-replica independent work")
	}
	if z.RecoveryProbe != (z.RecoveryProbeWatts > 0) || z.RecoveryProbeWatts < 0 ||
		z.RecoveryProbeWatts >= z.ReferenceWatts {
		return fmt.Errorf("zeus recovery probe requires an explicit cap below the reference")
	}
	if z.EvaluationTrace.SHA256 == c.FormalTrace.SHA256 {
		return fmt.Errorf("zeus calibration cannot reuse the formal evaluation trace")
	}
	if z.BoundaryExplorationQPS != 0 && (!finite(z.BoundaryExplorationQPS) ||
		z.BoundaryExplorationQPS != z.QPSMax || z.SMClocks == nil || z.RecoveryProbe) {
		return fmt.Errorf("boundary exploration requires an explicit exact QPS grant and independent SM calibration")
	}
	if sm := z.SMClocks; sm != nil {
		if !sm.OriginalAutoConfirmed || sm.RestoreMode != "auto" || sm.SampleSeconds != 5 ||
			(sm.Mode != "auto" || sm.MHz != 0) && (sm.Mode != "locked" || sm.MHz <= 0) ||
			z.PowerWatts != z.ReferenceWatts || z.RecoveryProbe {
			return fmt.Errorf("SM calibration requires original-auto consent, unchanged power and 5s sampling")
		}
	}
	if _, err := readFixedLoadEvidence(z.EvaluationTrace, nil); err != nil {
		return fmt.Errorf("zeus held-out evaluation trace: %w", err)
	}
	return nil
}

func (c FixedLoadLiveConfig) validateZeusSample(s FixedLoadLiveSample, now time.Time) error {
	var state struct {
		RunID         string         `json:"runID"`
		Status        string         `json:"status"`
		Heartbeat     float64        `json:"heartbeat"`
		WatchdogReady bool           `json:"watchdogReady"`
		Expected      map[string]int `json:"expected"`
		Original      map[string]int `json:"original"`
	}
	if err := json.Unmarshal(s.ZeusPower, &state); err != nil {
		return fmt.Errorf("group Z power audit is missing: %w", err)
	}
	if state.RunID != c.Request.RunID || !state.WatchdogReady ||
		(state.Status != "armed" && state.Status != "active") || !finite(state.Heartbeat) ||
		float64(now.UnixNano())/1e9-state.Heartbeat < 0 ||
		float64(now.UnixNano())/1e9-state.Heartbeat > 10 ||
		len(state.Expected) != c.Request.InitialReplicas || len(state.Original) != c.Request.InitialReplicas {
		return fmt.Errorf("group Z power ownership, recovery watchdog or heartbeat is invalid")
	}
	for _, pod := range s.Pods {
		if !pod.Deleting && (state.Expected[pod.GPUUUID] <= 0 || state.Original[pod.GPUUUID] <= 0) {
			return fmt.Errorf("group Z power audit does not cover a live Pod GPU")
		}
	}
	return nil
}

func (c FixedLoadLiveConfig) validateZeus() error {
	if c.group() != "Z" {
		if c.ZeusPower != nil || c.ZeusCalibration != nil {
			return fmt.Errorf("zeus power policy is exclusive to group Z")
		}
		return nil
	}
	if c.ZeusCalibration != nil {
		return c.validateZeusCalibration()
	}
	z := c.ZeusPower
	if z == nil || z.SourceContract != "zeus-max-slowdown-power-v1" ||
		z.SlowdownFactor != 1.10 || z.IntervalSeconds != 2 || z.ObservationSeconds != 20 ||
		z.WatchdogSeconds != 10 || c.NativeKeda != nil || c.NativeGPU != nil ||
		c.NativeKV != nil || c.NativePower != nil || c.AIBrix != nil || c.ProfileCell != nil ||
		c.ComparisonID == "" || len(c.Request.AllowedReplicas) != 1 ||
		c.Request.AllowedReplicas[0] != c.Request.InitialReplicas ||
		c.MaxReplicas < c.Request.InitialReplicas || c.Dynamic == nil || c.FormalTrace == nil {
		return fmt.Errorf("group Z requires exclusive qualified Zeus policy, fixed replicas and sealed dynamic replay")
	}
	var profile struct {
		Version      string   `json:"version"`
		ZeusVersion  string   `json:"zeusVersion"`
		Independent  bool     `json:"independent"`
		Replicas     int      `json:"replicas"`
		ManifestSHA  string   `json:"manifestSHA256"`
		TargetUID    string   `json:"targetUID"`
		RuntimeImage string   `json:"runtimeImage"`
		WorkloadSHA  string   `json:"workloadSHA256"`
		SelectionSHA string   `json:"selectionTraceSHA256"`
		GPUClass     []string `json:"gpuClass"`
		EngineSHA    string   `json:"engineTemplateSHA256"`
		ProtocolSHA  string   `json:"protocolSHA256"`
		SLOSHA       string   `json:"sloSHA256"`
		Reference    int      `json:"referenceWatts"`
		Cells        []struct {
			QPSMax float64                  `json:"qpsMax"`
			Runs   []CalibrationEvidenceRef `json:"runs"`
			Trace  CalibrationEvidenceRef   `json:"trace"`
		} `json:"cells"`
	}
	if _, err := readFixedLoadEvidence(z.Measurements, &profile); err != nil {
		return fmt.Errorf("zeus independent measurements: %w", err)
	}
	if profile.Version != "zeus-inference-power-measurements-v1" || profile.ZeusVersion != "0.17.0" ||
		!profile.Independent || profile.Replicas != c.Request.InitialReplicas ||
		profile.ManifestSHA != c.Manifest.SHA256 || profile.TargetUID != c.Request.Target.UID ||
		profile.RuntimeImage != c.RuntimeImage || !validSHA256(profile.WorkloadSHA) ||
		!validSHA256(profile.SelectionSHA) || profile.SelectionSHA == c.FormalTrace.SHA256 ||
		len(profile.Cells) == 0 || len(profile.GPUClass) == 0 || !validSHA256(profile.EngineSHA) ||
		!validSHA256(profile.ProtocolSHA) || !validSHA256(profile.SLOSHA) || profile.Reference <= 0 {
		return fmt.Errorf("zeus measurements require independent same-runtime work, not the formal evaluation trace")
	}
	previous := 0.0
	for _, cell := range profile.Cells {
		if !finite(cell.QPSMax) || cell.QPSMax <= previous || len(cell.Runs) < 2 {
			return fmt.Errorf("zeus cells require increasing QPS coverage and at least two measured power limits")
		}
		limits := map[int]bool{}
		for _, run := range cell.Runs {
			var measurement struct {
				Watts int `json:"powerWatts"`
			}
			if _, err := readFixedLoadEvidence(run, &measurement); err != nil || limits[measurement.Watts] ||
				measurement.Watts > profile.Reference {
				return fmt.Errorf("zeus candidate limits are missing, invalid or duplicated")
			}
			limits[measurement.Watts] = true
			if err := c.validateZeusRun(run, cell.Trace, cell.QPSMax, profile.WorkloadSHA,
				profile.GPUClass, profile.EngineSHA, profile.ProtocolSHA, profile.SLOSHA); err != nil {
				return fmt.Errorf("zeus calibration run: %w", err)
			}
		}

		if !limits[profile.Reference] {
			return fmt.Errorf("zeus cell lacks the highest-power reference")
		}
		previous = cell.QPSMax
	}
	for _, stage := range c.Dynamic.QPSStages {
		if stage.StartQPS > previous || stage.EndQPS > previous {
			return fmt.Errorf("zeus independent measurements do not cover the offered QPS range")
		}
	}
	return nil
}

func (c FixedLoadLiveConfig) validateZeusRun(ref, traceRef CalibrationEvidenceRef, qps float64,
	workload string, gpuClass []string, engine, protocol, slo string) error {
	var run struct {
		Version      string                 `json:"version"`
		Independent  bool                   `json:"independent"`
		Chain        bool                   `json:"chainPass"`
		Cleanup      bool                   `json:"cleanupComplete"`
		SLO          bool                   `json:"liveSLOPass"`
		Readback     bool                   `json:"powerReadbackPass"`
		Identity     bool                   `json:"identityPass"`
		EnergyValid  bool                   `json:"energyValid"`
		CompleteTime bool                   `json:"timeIncludesQueueAndDrain"`
		Replicas     int                    `json:"replicas"`
		TargetUID    string                 `json:"targetUID"`
		Manifest     string                 `json:"manifestSHA256"`
		Image        string                 `json:"runtimeImage"`
		Workload     string                 `json:"workloadSHA256"`
		GPUClass     []string               `json:"gpuClass"`
		Engine       string                 `json:"engineTemplateSHA256"`
		Protocol     string                 `json:"protocolSHA256"`
		SLOContract  string                 `json:"sloSHA256"`
		Trace        string                 `json:"traceSHA256"`
		QPS          float64                `json:"qpsMax"`
		Watts        int                    `json:"powerWatts"`
		Seconds      float64                `json:"timeSeconds"`
		Joules       float64                `json:"energyJ"`
		Expected     int                    `json:"expectedRequests"`
		Completed    int                    `json:"completedRequests"`
		Success      int                    `json:"successfulRequests"`
		Failed       int                    `json:"failedRequests"`
		Cancelled    int                    `json:"cancelledRequests"`
		T0           time.Time              `json:"t0"`
		GPUs         []string               `json:"gpuUUIDs"`
		Requests     CalibrationEvidenceRef `json:"requests"`
		Energy       CalibrationEvidenceRef `json:"energy"`
	}
	if _, err := readFixedLoadEvidence(ref, &run); err != nil {
		return err
	}
	if run.Version != "zeus-independent-power-run-v1" || !run.Independent || !run.Chain || !run.Cleanup ||
		!run.SLO || !run.Readback || !run.Identity || !run.EnergyValid || !run.CompleteTime ||
		run.Replicas != c.Request.InitialReplicas || run.TargetUID != c.Request.Target.UID ||
		run.Manifest != c.Manifest.SHA256 || run.Image != c.RuntimeImage || run.Workload != workload ||
		!slices.Equal(run.GPUClass, gpuClass) || run.Engine != engine || run.Protocol != protocol ||
		run.SLOContract != slo || run.Trace != traceRef.SHA256 || run.Trace == c.FormalTrace.SHA256 ||
		run.QPS != qps || run.Watts <= 0 || !finite(run.Seconds) || run.Seconds <= 0 ||
		!finite(run.Joules) || run.Joules <= 0 || run.Expected <= 0 ||
		run.Completed != run.Expected || run.Success != run.Expected || run.Failed != 0 || run.Cancelled != 0 {
		return fmt.Errorf("incomplete, mismatched or unqualified independent Zeus work")
	}
	raw, err := readFixedLoadEvidence(traceRef, nil)
	if err != nil {
		return err
	}
	expected := map[string]bool{}
	scheduled := map[string]time.Time{}
	firstOffset, previous := 0.0, 0.0
	for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
		var row struct {
			ID string  `json:"requestID"`
			At float64 `json:"atSeconds"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		if row.ID == "" || expected[row.ID] || !finite(row.At) || row.At < previous {
			return fmt.Errorf("invalid Zeus frozen trace")
		}
		if len(expected) == 0 {
			firstOffset = row.At
		}
		expected[row.ID], previous = true, row.At
		scheduled[row.ID] = run.T0.Add(time.Duration(row.At * float64(time.Second)))
	}
	if len(expected) != run.Expected || run.T0.IsZero() {
		return fmt.Errorf("zeus frozen request count or first scheduled timestamp differs")
	}
	raw, err = readFixedLoadEvidence(run.Requests, nil)
	if err != nil {
		return err
	}
	last, completed := time.Time{}, map[string]bool{}
	for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
		var record struct {
			ID       string    `json:"requestID"`
			Success  bool      `json:"success"`
			Finished time.Time `json:"finishedAt"`
		}
		if err := json.Unmarshal(line, &record); err != nil {
			return err
		}
		if expected[record.ID] {
			if completed[record.ID] || !record.Success || record.Finished.IsZero() ||
				record.Finished.Before(scheduled[record.ID]) {
				return fmt.Errorf("zeus raw request did not finish exactly once successfully")
			}
			completed[record.ID] = true
			if record.Finished.After(last) {
				last = record.Finished
			}
		}
	}
	first := run.T0.Add(time.Duration(firstOffset * float64(time.Second)))
	if len(completed) != run.Expected || math.Abs(last.Sub(first).Seconds()-run.Seconds) > 0.001 {
		return fmt.Errorf("zeus raw completion time excludes queued or unfinished work")
	}
	var energy struct {
		Begin  time.Time          `json:"beginAt"`
		End    time.Time          `json:"endAt"`
		BeginJ map[string]float64 `json:"beginJ"`
		EndJ   map[string]float64 `json:"endJ"`
	}
	if _, err := readFixedLoadEvidence(run.Energy, &energy); err != nil {
		return err
	}
	if energy.Begin.After(first) || energy.Begin.Before(first.Add(-2*time.Second)) ||
		energy.End.Before(last) || energy.End.After(last.Add(2*time.Second)) ||
		len(energy.BeginJ) != run.Replicas || len(energy.EndJ) != run.Replicas ||
		len(slices.Compact(slices.Sorted(slices.Values(run.GPUs)))) != run.Replicas {
		return fmt.Errorf("zeus energy evidence does not cover exclusive full completion")
	}
	sum := 0.0
	for _, uuid := range run.GPUs {
		begin, beginOK := energy.BeginJ[uuid]
		end, endOK := energy.EndJ[uuid]
		if !beginOK || !endOK || !finite(begin) || !finite(end) || begin < 0 || end <= begin {
			return fmt.Errorf("zeus energy counter is invalid or reset")
		}
		sum += end - begin
	}
	if math.Abs(sum-run.Joules) > 0.001 {
		return fmt.Errorf("zeus measured joules differ from raw counters")
	}
	return nil
}
