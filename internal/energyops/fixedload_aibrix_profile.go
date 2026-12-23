package energyops

import (
	"fmt"
	"time"
)

// FixedLoadAIBrixProfileCell explicitly grants fixed-length characterization, not formal QA.
type FixedLoadAIBrixProfileCell struct {
	Plan         CalibrationEvidenceRef `json:"plan"`
	InputTokens  int                    `json:"inputTokens"`
	OutputTokens int                    `json:"outputTokens"`
}

func (c FixedLoadLiveConfig) validateProfileCell() error {
	p := c.ProfileCell
	if p == nil {
		return nil
	}
	if c.group() != "F" || c.AIBrix != nil || c.FormalTrace != nil ||
		c.NativeKeda != nil || c.NativeGPU != nil || c.NativeKV != nil || c.NativePower != nil ||
		c.Request.InitialReplicas != 1 || c.MaxReplicas != 1 ||
		len(c.Request.AllowedReplicas) != 1 || c.Request.AllowedReplicas[0] != 1 ||
		p.InputTokens < 1 || p.OutputTokens < 2 || c.Dynamic == nil ||
		c.Dynamic.ArrivalMode != "paced" || len(c.Dynamic.QPSStages) != 1 ||
		c.Request.TaskSeconds < 60 || c.Protocol.Measurement < Duration(60*time.Second) {
		return fmt.Errorf("profiling requires an isolated, single-replica paced F characterization grant")
	}
	stage := c.Dynamic.QPSStages[0]
	if stage.StartQPS != c.Request.QPS || stage.EndQPS != c.Request.QPS {
		return fmt.Errorf("profiling requires a constant request rate")
	}
	var plan struct {
		Version          string `json:"version"`
		Status           string `json:"status"`
		SecondsPerCell   int    `json:"secondsPerCell"`
		ExecutionEnabled bool   `json:"executionEnabled"`
		Cells            []struct {
			InputTokens  int     `json:"inputTokens"`
			OutputTokens int     `json:"outputTokens"`
			QPS          float64 `json:"qps"`
		} `json:"cells"`
	}
	if _, err := readFixedLoadEvidence(p.Plan, &plan); err != nil {
		return fmt.Errorf("profiling plan: %w", err)
	}
	if plan.Version != "energyops-aibrix-profile-plan-v1" || plan.Status != "planned-not-measured" ||
		plan.ExecutionEnabled || plan.SecondsPerCell != c.Request.TaskSeconds {
		return fmt.Errorf("profiling plan identity or duration differs")
	}
	for _, cell := range plan.Cells {
		if cell.InputTokens == p.InputTokens && cell.OutputTokens == p.OutputTokens && cell.QPS == c.Request.QPS {
			return nil
		}
	}
	return fmt.Errorf("profiling point is absent from the frozen plan")
}
