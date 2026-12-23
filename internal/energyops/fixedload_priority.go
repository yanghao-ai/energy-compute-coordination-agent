package energyops

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

type FixedLoadPriorityConfig struct {
	SourceContract       string                 `json:"sourceContract"`
	Router               string                 `json:"router"`
	Labels               CalibrationEvidenceRef `json:"labels"`
	EngineTemplateSHA256 string                 `json:"engineTemplateSHA256"`
	FixedPowerWatts      int                    `json:"fixedPowerWatts"`
}

type fixedLoadPriorityLabel struct {
	RequestID         string  `json:"requestID"`
	AtSeconds         float64 `json:"atSeconds"`
	RequestBodySHA256 string  `json:"requestBodySHA256"`
	WorkloadClass     string  `json:"workloadClass"`
}

func fixedLoadPriorityRebindingTemplate(old, current corev1.PodTemplateSpec, c FixedLoadLiveConfig) bool {
	if c.group() != "R" {
		return reflect.DeepEqual(old, current)
	}
	if c.validatePriority() != nil {
		return false
	}
	expected := old.DeepCopy()
	found := false
	for index := range expected.Spec.Containers {
		model := &expected.Spec.Containers[index]
		if model.Name != c.Container {
			continue
		}
		found = true
		policies := 0
		for _, field := range []*[]string{&model.Command, &model.Args} {
			cleaned := make([]string, 0, len(*field))
			for i := 0; i < len(*field); i++ {
				arg := (*field)[i]
				switch {
				case arg == "--scheduling-policy":
					if i+1 == len(*field) || (*field)[i+1] != "fcfs" {
						return false
					}
					policies++
					i++
				case strings.HasPrefix(arg, "--scheduling-policy="):
					if arg != "--scheduling-policy=fcfs" {
						return false
					}
					policies++
				default:
					cleaned = append(cleaned, arg)
				}
			}
			if len(*field) != 0 {
				*field = cleaned
			}
		}
		if policies > 1 {
			return false
		}
		model.Args = append(model.Args, "--scheduling-policy", "priority")
	}
	return found && reflect.DeepEqual(*expected, current)
}

func (c FixedLoadLiveConfig) validatePriority() error {
	p := c.Priority
	if c.group() != "R" {
		if p != nil {
			return fmt.Errorf("priority policy is exclusive to group R")
		}
		return nil
	}
	if p == nil || p.SourceContract != "vllm-native-priority-v1" ||
		p.Router != "priority-binary-threshold-v1" || p.FixedPowerWatts < 1 ||
		!validSHA256(p.EngineTemplateSHA256) || c.FormalTrace == nil ||
		c.Dynamic == nil || c.Dynamic.ArrivalMode != "poisson" ||
		!slices.Equal(c.Request.AllowedReplicas, []int{c.Request.InitialReplicas}) ||
		c.Request.InitialReplicas < 1 || c.MaxReplicas < c.Request.InitialReplicas ||
		c.NativeKeda != nil || c.NativeGPU != nil || c.NativeKV != nil || c.NativePower != nil ||
		c.AIBrix != nil || c.ProfileCell != nil || c.ZeusPower != nil || c.ZeusCalibration != nil {
		return fmt.Errorf("group R requires exclusive fixed replicas, a fixed power cap and native priority routing")
	}
	var labels struct {
		Version       string                   `json:"version"`
		TraceSHA256   string                   `json:"traceSHA256"`
		Requests      int                      `json:"requests"`
		LiveRequests  int                      `json:"liveRequests"`
		BatchRequests int                      `json:"batchRequests"`
		Labels        []fixedLoadPriorityLabel `json:"labels"`
	}
	if _, err := readFixedLoadEvidence(p.Labels, &labels); err != nil {
		return fmt.Errorf("priority labels: %w", err)
	}
	raw, err := readFixedLoadEvidence(*c.FormalTrace, nil)
	if err != nil {
		return err
	}
	lines := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
	if labels.Version != "frozen-workload-class-labels-v1" ||
		labels.TraceSHA256 != c.FormalTrace.SHA256 || labels.Requests != len(lines) ||
		len(labels.Labels) != len(lines) || len(lines) == 0 {
		return fmt.Errorf("priority labels do not match the frozen trace")
	}
	seen, previous, live, batch := map[string]bool{}, -1.0, 0, 0
	for index, line := range lines {
		var row fixedLoadPriorityLabel
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		label := labels.Labels[index]
		if row.RequestID == "" || seen[row.RequestID] || !finite(row.AtSeconds) ||
			row.AtSeconds < 0 || row.AtSeconds < previous || !validSHA256(row.RequestBodySHA256) ||
			row.RequestID != label.RequestID || row.AtSeconds != label.AtSeconds ||
			row.RequestBodySHA256 != label.RequestBodySHA256 {
			return fmt.Errorf("priority label identity, arrival or request body differs")
		}
		switch label.WorkloadClass {
		case "live":
			live++
		case "batch":
			batch++
		default:
			return fmt.Errorf("unknown priority workload class")
		}
		seen[row.RequestID], previous = true, row.AtSeconds
	}
	if live != labels.LiveRequests || batch != labels.BatchRequests {
		return fmt.Errorf("priority class counts differ")
	}
	return nil
}
