package energyops

import "fmt"

// FixedLoadAdmission selects startup replicas without granting execution authority.
type FixedLoadAdmission struct {
	Outcome           string  `json:"outcome"`
	Reason            string  `json:"reason"`
	Message           string  `json:"message"`
	ProfileDigest     string  `json:"profileDigest"`
	QPS               float64 `json:"qps"`
	RequestedReplicas int     `json:"requestedReplicas"`
	TargetReplicas    int     `json:"targetReplicas"`
	EligibleReplicas  []int   `json:"eligibleReplicas,omitempty"`
}

// AdmitFixedLoad advances one replica at a time; only frozen capacity references admit load.
func AdmitFixedLoad(p FixedLoadProfile, qps float64, replicas int) (FixedLoadAdmission, error) {
	if err := p.Validate(); err != nil {
		return FixedLoadAdmission{}, err
	}
	if !finite(qps) || qps <= 0 || replicas < 1 || replicas > p.ResidentReplicas {
		return FixedLoadAdmission{}, fmt.Errorf("invalid startup QPS or replica count")
	}
	return fixedLoadAdmission(p, qps, replicas), nil
}

func fixedLoadAdmission(p FixedLoadProfile, qps float64, replicas int) FixedLoadAdmission {
	out := FixedLoadAdmission{
		Outcome: "refuse", ProfileDigest: p.Digest, QPS: qps,
		RequestedReplicas: replicas, TargetReplicas: replicas,
	}
	if err := CheckCalibrationLoadLimit(qps, p.Inputs.MaxSupportedQPS); err != nil {
		out.Reason, out.Message = "load-exceeds-profile-limit", err.Error()
		return out
	}
	measuredRequired := p.Version == fixedLoadConservativeBenchmarkVersion
	if measuredRequired {
		for n := 1; n <= p.ResidentReplicas; n++ {
			if p.CapacityReferences[n] >= qps && fixedLoadExactPointPass(p, fixedLoadReferenceQPS(p, qps, n), n) {
				out.EligibleReplicas = append(out.EligibleReplicas, n)
			}
		}
	}
	for n := replicas; n <= p.ResidentReplicas; n++ {
		if capacity := p.CapacityReferences[n]; capacity >= qps &&
			(!measuredRequired || fixedLoadExactPointPass(p, fixedLoadReferenceQPS(p, qps, n), n)) {
			out.Outcome, out.TargetReplicas = "admit", n
			out.Reason = "startup-capacity-covered"
			if n > replicas {
				out.Reason = "startup-next-capacity-covered-replicas"
			}
			out.Message = fmt.Sprintf("total QPS %g: startup replicas %d -> %d, confirmed capacity %g QPS; replicas are only added before the task starts, and deployment binding, authorization and health checks still apply",
				qps, replicas, n, capacity)
			if measuredRequired && fixedLoadReferenceQPS(p, qps, n) != qps {
				out.Reason = "startup-capacity-boundary-covered"
				out.Message += "; this QPS has no measured row, so the confirmed capacity of that replica count is used, which says nothing about efficiency at this QPS"
			}
			return out
		}
	}
	out.Reason = "max-replica-capacity-unconfirmed"
	out.Message = fmt.Sprintf("no confirmed capacity evidence that the largest replica count %d can serve %g QPS; refusing to start", p.ResidentReplicas, qps)
	lower := p.CapacityReferences[p.ResidentReplicas]
	var upper float64
	if p.Benchmark != nil {
		for _, bracket := range p.Benchmark.Brackets {
			if bracket.Replicas != p.ResidentReplicas {
				continue
			}
			if bracket.LowerQPS != nil && finite(*bracket.LowerQPS) && *bracket.LowerQPS > 0 {
				lower = *bracket.LowerQPS
			}
			if bracket.UpperQPS != nil && finite(*bracket.UpperQPS) && *bracket.UpperQPS > lower {
				upper = *bracket.UpperQPS
			}
		}
	}
	if lower > 0 && qps > lower {
		out.Reason = "load-exceeds-max-replica-capacity"
		out.Message = fmt.Sprintf("total QPS %g exceeds the confirmed capacity of the largest replica count %d (%g QPS) and no replica can be added; refusing to start",
			qps, p.ResidentReplicas, lower)
		if upper > 0 && qps < upper {
			out.Message += fmt.Sprintf("; the load lies between the highest passing and the lowest failing (%g QPS) measurement, so this is a conservative refusal and not proof of a physical limit", upper)
		}
	} else if measuredRequired && p.CapacityReferences[p.ResidentReplicas] >= qps {
		out.Reason = "no-qualified-exact-qps-reference"
		out.Message = fmt.Sprintf("%g QPS was measured, but no measurement at %d or more replicas passed; failed and inconclusive rows are not bypassed, calibrate this point first",
			qps, replicas)
	}
	return out
}

func fixedLoadReferenceQPS(p FixedLoadProfile, qps float64, replicas int) float64 {
	for _, cell := range p.Cells {
		if cell.QPS == qps {
			return qps
		}
	}
	return p.CapacityReferences[replicas]
}

func fixedLoadExactPointPass(p FixedLoadProfile, qps float64, replicas int) bool {
	for _, cell := range p.Cells {
		if cell.QPS == qps && cell.ActiveReplicas == replicas {
			return cell.Status == "pass" && cell.MeasurementValid && cell.ServicePass &&
				cell.NoAccumulationObserved && len(cell.Windows) == 1 &&
				cell.Windows[0].Seconds == p.Benchmark.MeasurementSeconds
		}
	}
	return false
}
