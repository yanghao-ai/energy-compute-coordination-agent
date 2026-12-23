package energyops

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const fixedLoadGPUClassPolicy = "same-node-equivalent-gpu-class-v1"
const fixedLoadGPUCountAuthorization = "equivalent-class-count-v1"

func fixedLoadConfiguredRebindingPolicy(c FixedLoadLiveConfig) (string, error) {
	if c.RebindingPolicy == "" {
		if c.GPUCandidateCount != 0 || c.GPUCandidateConfirmation != nil || c.GPUCandidateAuthorization != "" {
			return "", fmt.Errorf("GPU candidate inputs require an explicit hardware-class reuse policy")
		}
		return fixedLoadRebindingPolicy, nil
	}
	if c.RebindingPolicy != fixedLoadGPUClassPolicy {
		return "", fmt.Errorf("unsupported explicit GPU reuse policy")
	}
	if c.GPUCandidateAuthorization != "" && c.GPUCandidateAuthorization != fixedLoadGPUCountAuthorization {
		return "", fmt.Errorf("unsupported GPU candidate authorization")
	}
	if c.GPUCandidateAuthorization == fixedLoadGPUCountAuthorization {
		for _, n := range c.Request.AllowedReplicas {
			if n > c.GPUCandidateCount {
				return "", fmt.Errorf("allowed replicas exceed the user-approved GPU count")
			}
		}
	}
	return c.RebindingPolicy, nil
}

// PCI address identifies a card's location, not its reusable hardware class.
func fixedLoadGPUClass(fields []string) ([]string, error) {
	if len(fields) != 7 || fields[0] == "" || fields[3] == "" {
		return nil, fmt.Errorf("GPU class requires model, full memory, driver, power limit and configured application clocks")
	}
	class := []string{fields[0], "", fields[3], "", "", ""}
	for index, source := range map[int]int{1: 2, 3: 4, 4: 5, 5: 6} {
		v, err := strconv.ParseFloat(fields[source], 64)
		if err != nil || !finite(v) || v <= 0 {
			return nil, fmt.Errorf("GPU class has missing or invalid memory/power/application-clock evidence")
		}
		class[index] = strconv.FormatFloat(v, 'f', -1, 64)
	}
	return class, nil
}

func verifyFixedLoadGPUClassInventory(reference, current map[string][]string, template corev1.PodTemplateSpec, container string) error {
	var expected []string
	for _, fields := range reference {
		class, err := fixedLoadGPUClass(fields)
		if err != nil {
			return err
		}
		if expected != nil && !slices.Equal(expected, class) {
			return fmt.Errorf("heterogeneous measured GPUs cannot define a uniform portable class")
		}
		expected = class
	}
	if expected == nil || len(current) == 0 {
		return fmt.Errorf("missing reference or current GPU class")
	}
	var allowed []string
	for _, c := range template.Spec.Containers {
		if c.Name == container {
			for _, env := range c.Env {
				if env.Name == "ENERGYOPS_ALLOWED_GPU_UUIDS" {
					if env.ValueFrom != nil || allowed != nil {
						return fmt.Errorf("GPU startup scope must be a single literal allowed-device list")
					}
					allowed = strings.Split(env.Value, ",")
				}
			}
		}
	}
	for uuid, fields := range current {
		class, err := fixedLoadGPUClass(fields)
		if err != nil || !strings.HasPrefix(uuid, "GPU-") || !slices.Equal(class, expected) ||
			(allowed != nil && !slices.Contains(allowed, uuid)) {
			return fmt.Errorf("current physical GPU does not match the measured class or approved startup scope: %s", uuid)
		}
	}
	return nil
}

func fixedLoadInspectionGPUInventory(i FixedLoadBindingInspection) []string {
	result := make([]string, 0, len(i.Hardware))
	for uuid := range i.Hardware {
		result = append(result, uuid)
	}
	slices.Sort(result)
	return result
}

func (c FixedLoadLiveConfig) liveGPUInventory(p FixedLoadProfile) ([]string, error) {
	if c.RebindingPolicy != fixedLoadGPUClassPolicy {
		return slices.Clone(p.GPUUUIDs), nil
	}
	b, err := c.benchmarkBinding(p)
	if err != nil {
		return nil, err
	}
	return fixedLoadInspectionGPUInventory(b.Rebinding.Inspection), nil
}

func (r *fixedLoadLiveRun) gpuInventory() []string {
	if r.gpuUUIDs != nil {
		return r.gpuUUIDs
	}
	return r.profile.GPUUUIDs
}

func fixedLoadDecisionGPUInventory(p FixedLoadProfile, r FixedLoadRequest, at time.Time) ([]string, error) {
	if r.DeploymentBinding == nil {
		return p.GPUUUIDs, nil
	}
	var b FixedLoadDeploymentBinding
	if _, err := readFixedLoadEvidence(*r.DeploymentBinding, &b); err != nil {
		return nil, err
	}
	if r.Observation.SourceMode != "live" || b.Version != "energyops-deployment-binding-v3" ||
		b.Rebinding == nil || b.Rebinding.Policy != fixedLoadGPUClassPolicy ||
		b.ProfileDigest != p.Digest || b.WorkloadDigest != p.WorkloadDigest || b.Target != r.Target ||
		b.Context == "" || !calibrationDigest(b.TemplateDigest) || !calibrationDigest(b.ServiceDigest) ||
		b.ServiceUID == "" || b.VerifiedAt.IsZero() || b.VerifiedAt.After(at) ||
		!b.VerifiedAt.Before(b.ValidUntil) || !at.Before(b.ValidUntil) {
		return nil, fmt.Errorf("decision requires fresh, profile/target-bound hardware-class evidence")
	}
	var identity fixedLoadBenchmarkIdentity
	if p.Benchmark == nil || json.Unmarshal(p.Benchmark.Identity, &identity) != nil {
		return nil, fmt.Errorf("hardware-class reuse requires a frozen benchmark identity")
	}
	c := FixedLoadLiveConfig{Request: r, Context: b.Context, Container: b.Rebinding.Container,
		RebindingPolicy: fixedLoadGPUClassPolicy, RebindingBaseline: b.Rebinding.Baseline,
		GPUCandidateCount: b.Rebinding.GPUCandidateCount, GPUCandidateConfirmation: b.Rebinding.GPUCandidateConfirmation,
		GPUCandidateAuthorization: b.Rebinding.GPUCandidateAuthorization,
		ExitTimeout:               b.Rebinding.ExitTimeout}
	c.Protocol.RequestTimeout = Duration(time.Duration(identity.Protocol.RequestTimeoutSeconds * float64(time.Second)))
	c.LifecycleScript.SHA256 = b.Rebinding.Inspection.LifecycleSHA256
	if err := validateFixedLoadRebindingEvidence(p, c, b); err != nil {
		return nil, err
	}
	if err := validateFixedLoadGPUConfirmation(p, c, b); err != nil {
		return nil, err
	}
	return fixedLoadInspectionGPUInventory(b.Rebinding.Inspection), nil
}
