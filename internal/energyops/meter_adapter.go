package energyops

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// MeterDeploymentObservation is Kubernetes control-plane evidence, not a sensor.
// The existing scoped controller remains responsible for obtaining these facts.
type MeterDeploymentObservation struct {
	TargetUID       string
	ObservedAt      time.Time
	ResourceVersion string
	Desired         int
	Actual          int
	Ready           int
	Available       int
	Endpoints       int
}

type MeterDecisionEvidence struct {
	Window               contract.MeasuredWindow
	SteadyHistory        []contract.Cycle
	SteadyPolicy         contract.SteadyPolicy
	Deployment           MeterDeploymentObservation
	Limits               contract.Limits
	QPSRelativeTolerance float64
}

// DecideFixedLoadWithMeter reuses the existing sealed reference policy. It does
// not translate conditional energy bounds into old exact-efficiency profile rows.
func DecideFixedLoadWithMeter(profile FixedLoadProfile, request FixedLoadRequest,
	evidence MeterDecisionEvidence, clock func() time.Time) (FixedLoadDecision, error) {
	if clock == nil {
		clock = time.Now
	}
	now := clock().UTC()
	observation, err := FixedLoadObservationFromMeter(request, evidence, now)
	if err != nil {
		return FixedLoadDecision{}, err
	}
	request.TraceID = evidence.Window.Plan.TraceID
	request.Observation = observation
	decision, err := DecideFixedLoad(profile, request, clock)
	if err != nil {
		return decision, err
	}
	decision.Limitations = append(decision.Limitations,
		"Meter-only observation: "+evidence.Window.Digest+"; actual-arrival load: "+evidence.Window.Load.Digest,
		"conditional Meter energy intervals are not converted to legacy exact J/token; no execution is performed")
	decision.Digest = ""
	decision.Digest, err = cycleDigest(decision)
	return decision, err
}

// FixedLoadObservationFromMeter keeps queue-history and Kubernetes gates separate.
func FixedLoadObservationFromMeter(request FixedLoadRequest, evidence MeterDecisionEvidence,
	now time.Time) (FixedLoadObservation, error) {
	w, deployment := evidence.Window, evidence.Deployment
	if err := w.Validate(now, evidence.Limits); err != nil {
		return FixedLoadObservation{}, err
	}
	steady, err := contract.EvaluateSteady(evidence.SteadyHistory, w.Begin.CompletedAt, evidence.Limits, evidence.SteadyPolicy)
	if err != nil {
		return FixedLoadObservation{}, err
	}
	tolerance := evidence.QPSRelativeTolerance
	if math.IsNaN(tolerance) || math.IsInf(tolerance, 0) || tolerance < 0 || tolerance > 1 ||
		w.Plan.RunID != request.RunID || w.Plan.TargetUID != request.Target.UID ||
		w.WorkloadDigest != request.WorkloadDigest || request.QPS <= 0 ||
		!w.Load.Load.LoadObservationValid || !w.Quality.Quality.Pass || !w.Quality.Quality.RollingPass ||
		math.Abs(w.Load.Load.ObservedQPS-request.QPS) > request.QPS*tolerance ||
		deployment.TargetUID != request.Target.UID || deployment.ResourceVersion == "" ||
		deployment.ObservedAt.Before(w.End.StartedAt) || deployment.ObservedAt.After(now) ||
		now.Sub(deployment.ObservedAt) > evidence.Limits.MaxReadSkew ||
		deployment.Desired != request.InitialReplicas || deployment.Actual != request.InitialReplicas ||
		deployment.Ready != request.InitialReplicas || deployment.Available != request.InitialReplicas ||
		deployment.Endpoints != request.InitialReplicas || len(w.End.Readings) != request.InitialReplicas {
		return FixedLoadObservation{}, fmt.Errorf("meter/control-plane target, quality, actual load or replica gate failed")
	}
	historyEnd := evidence.SteadyHistory[len(evidence.SteadyHistory)-1]
	if len(historyEnd.Readings) != len(w.End.Readings) ||
		len(historyEnd.Lifecycles.Processes) != len(w.End.Lifecycles.Processes) {
		return FixedLoadObservation{}, fmt.Errorf("process census changed after steady confirmation")
	}
	for _, point := range w.End.Readings {
		matched := false
		for _, prior := range historyEnd.Readings {
			if point.SameProcess(prior) && point.Tokens >= prior.Tokens &&
				point.Running <= prior.Running && point.Waiting <= prior.Waiting && point.Ready {
				matched = true
			}
		}
		if !matched {
			return FixedLoadObservation{}, fmt.Errorf("process/queue stability does not extend to decision observation")
		}
	}
	gpus := make([]string, 0, len(w.End.Residency.EnergyJoules))
	for gpu := range w.End.Residency.EnergyJoules {
		gpus = append(gpus, gpu)
	}
	slices.Sort(gpus)
	// T0 remains the caller's frozen protocol boundary; never invent confirmation.
	return FixedLoadObservation{SourceMode: "live", T0: request.Observation.T0,
		StableSince: steady.Since, SteadyConfirmedAt: steady.ConfirmedAt, ObservedAt: w.End.CompletedAt,
		TargetUID: w.Plan.TargetUID, WorkloadDigest: w.WorkloadDigest, GPUUUIDs: gpus,
		QPS: request.QPS, Desired: deployment.Desired, Actual: deployment.Actual, Ready: deployment.Ready,
		Available: deployment.Available, Endpoints: deployment.Endpoints,
		SteadyPass: true, QueuesStable: true, CountersComplete: w.End.Complete, NoRestarts: true}, nil
}
