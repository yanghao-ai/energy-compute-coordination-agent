package energyops

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

	"k8s.io/client-go/kubernetes"
)

type FixedLoadGPUCandidateProposal struct {
	Version        string                     `json:"version"`
	CandidateCount int                        `json:"candidateCount"`
	GPUUUIDs       []string                   `json:"gpuUUIDs"`
	Binding        FixedLoadDeploymentBinding `json:"binding"`
}

type FixedLoadGPUCandidateConfirmation struct {
	Version        string                 `json:"version"`
	Proposal       CalibrationEvidenceRef `json:"proposal"`
	CandidateCount int                    `json:"candidateCount"`
	GPUUUIDs       []string               `json:"gpuUUIDs"`
	Confirmed      bool                   `json:"confirmed"`
	ConfirmedAt    time.Time              `json:"confirmedAt"`
	Authorization  string                 `json:"authorization,omitempty"`
	GPUClass       []string               `json:"gpuClass,omitempty"`
}

// A proposal is read-only evidence, not a live binding or execution grant.
func PreviewFixedLoadGPUCandidates(ctx context.Context, p FixedLoadProfile, c FixedLoadLiveConfig,
	client kubernetes.Interface, inspection *FixedLoadBindingInspection) (FixedLoadGPUCandidateProposal, error) {
	var out FixedLoadGPUCandidateProposal
	if c.RebindingPolicy != fixedLoadGPUClassPolicy || c.GPUCandidateCount < 1 || c.GPUCandidateConfirmation != nil {
		return out, fmt.Errorf("GPU preview requires an explicit positive count and no prior confirmation")
	}
	b, err := bindFixedLoadDeploymentInspected(ctx, p, c, client, inspection, false, true)
	if err != nil {
		return out, err
	}
	version := "energyops-gpu-candidate-proposal-v1"
	if c.GPUCandidateAuthorization == fixedLoadGPUCountAuthorization {
		version = "energyops-gpu-candidate-proposal-v2"
	}
	return FixedLoadGPUCandidateProposal{Version: version,
		CandidateCount: c.GPUCandidateCount, GPUUUIDs: fixedLoadInspectionGPUInventory(b.Rebinding.Inspection),
		Binding: b}, nil
}

func validateFixedLoadGPUConfirmation(p FixedLoadProfile, c FixedLoadLiveConfig, b FixedLoadDeploymentBinding) error {
	if c.RebindingPolicy != fixedLoadGPUClassPolicy {
		return nil
	}
	e := b.Rebinding
	if e == nil || c.GPUCandidateCount < 1 || c.GPUCandidateConfirmation == nil ||
		!reflect.DeepEqual(e.GPUCandidateConfirmation, c.GPUCandidateConfirmation) {
		return fmt.Errorf("missing or changed explicit GPU candidate confirmation")
	}
	var confirmed FixedLoadGPUCandidateConfirmation
	if _, err := readFixedLoadEvidence(*c.GPUCandidateConfirmation, &confirmed); err != nil {
		return err
	}
	countOnly := c.GPUCandidateAuthorization == fixedLoadGPUCountAuthorization
	version, proposalVersion := "energyops-gpu-candidate-confirmation-v1", "energyops-gpu-candidate-proposal-v1"
	if countOnly {
		version, proposalVersion = "energyops-gpu-candidate-confirmation-v2", "energyops-gpu-candidate-proposal-v2"
	}
	if confirmed.Version != version || !confirmed.Confirmed ||
		confirmed.ConfirmedAt.IsZero() || confirmed.ConfirmedAt.After(b.VerifiedAt) ||
		confirmed.CandidateCount != c.GPUCandidateCount ||
		confirmed.Authorization != c.GPUCandidateAuthorization ||
		(!countOnly && (len(confirmed.GPUUUIDs) != c.GPUCandidateCount ||
			!sameFixedLoadPool(confirmed.GPUUUIDs, fixedLoadInspectionGPUInventory(e.Inspection)))) {
		return fmt.Errorf("GPU inventory differs from the user's confirmed count or device list")
	}
	var proposal FixedLoadGPUCandidateProposal
	if _, err := readFixedLoadEvidence(confirmed.Proposal, &proposal); err != nil {
		return err
	}
	old := proposal.Binding
	if proposal.Version != proposalVersion ||
		proposal.CandidateCount != confirmed.CandidateCount ||
		!sameFixedLoadPool(proposal.GPUUUIDs, confirmed.GPUUUIDs) ||
		old.Version != "energyops-deployment-binding-v3" || old.Rebinding == nil ||
		old.Rebinding.GPUCandidateAuthorization != c.GPUCandidateAuthorization ||
		old.Rebinding.GPUCandidateConfirmation != nil || !old.VerifiedAt.Before(confirmed.ConfirmedAt) ||
		old.ProfileDigest != b.ProfileDigest || old.WorkloadDigest != b.WorkloadDigest ||
		old.Target != b.Target || old.Context != b.Context || old.TemplateDigest != b.TemplateDigest ||
		old.ServiceUID != b.ServiceUID || old.ServiceDigest != b.ServiceDigest ||
		old.Rebinding.Inspection.NodeIdentity != e.Inspection.NodeIdentity ||
		(!countOnly && !reflect.DeepEqual(old.Rebinding.Inspection.Hardware, e.Inspection.Hardware)) {
		return fmt.Errorf("GPU proposal source, deployment, class or approved devices changed; preview and confirm again")
	}
	if countOnly {
		for _, inventory := range []map[string][]string{old.Rebinding.Inspection.Hardware, e.Inspection.Hardware} {
			if len(inventory) < c.GPUCandidateCount {
				return fmt.Errorf("GPU class inventory cannot cover the user-approved count")
			}
			for _, fields := range inventory {
				class, err := fixedLoadGPUClass(fields)
				if err != nil || !slices.Equal(class, confirmed.GPUClass) {
					return fmt.Errorf("GPU hardware differs from the user-approved class")
				}
			}
		}
	}
	preview := c
	preview.GPUCandidateConfirmation = nil
	return validateFixedLoadRebindingEvidence(p, preview, old)
}
