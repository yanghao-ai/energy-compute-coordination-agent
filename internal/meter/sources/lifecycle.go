package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
)

// LifecycleCollector joins Meter snapshots, helper finals and runtime release
// evidence. Only trusted Meter-side code calls it; there is no sensor upload API.
type LifecycleCollector struct {
	Journal *evidence.Journal
	Binding contract.Binding
	Limits  contract.Limits
	Finals  FinalFiles
	Runtime RuntimeReader
}

func (c LifecycleCollector) validate() error {
	if c.Journal == nil || c.Binding.ScopeID != c.Limits.ScopeID ||
		c.Binding.RunID != c.Limits.RunID || c.Limits.MaxReadSkew <= 0 {
		return fmt.Errorf("a durable lifecycle collector requires matching run/scope limits")
	}
	return c.Binding.Validate()
}

// RecordSnapshot records initial baselines or observations of known processes.
// New Pods during an observation are rejected until a pre-routing entry source
// registers their zero-counter entry. Readiness alone is never an entry fence.
func (c LifecycleCollector) RecordSnapshot(ctx context.Context, snapshot contract.Snapshot, baseline bool) error {
	if err := c.validate(); err != nil {
		return err
	}
	limits := c.Limits
	limits.RequireDurable, limits.RequireEngineIdentity = true, true
	if err := snapshot.Validate(time.Now(), limits); err != nil {
		return err
	}
	archived, err := c.Journal.Get(ctx, "snapshot", snapshot.ID, snapshot.ScopeID, snapshot.RunID)
	if err != nil {
		return fmt.Errorf("lifecycle snapshot is not in this Meter archive: %w", err)
	}
	var persisted contract.Snapshot
	if err := json.Unmarshal(archived.Body, &persisted); err != nil {
		return err
	}
	if persisted.Digest != snapshot.Digest {
		return fmt.Errorf("lifecycle snapshot differs from archived source")
	}
	if c.Limits.SessionID == "" {
		return fmt.Errorf("lifecycle acquisition must pin the Meter session")
	}
	kind := "observation"
	if baseline {
		kind = "baseline"
	}
	for _, reading := range snapshot.Readings {
		point := contract.LifecyclePoint{Target: reading.Target, EngineBootID: reading.EngineBootID,
			EnginePID: reading.EnginePID, At: reading.CompletedAt, Tokens: reading.OutputTokens,
			Running: reading.Running, Waiting: reading.Waiting}
		event := contract.LifecycleEvent{Binding: c.Binding, Kind: kind, Point: point,
			StartedAt: reading.StartedAt, SnapshotID: snapshot.ID, SourceDigest: snapshot.Digest, Source: "meter-vllm"}
		if _, err := c.Journal.RecordLifecycle(ctx, event, time.Now(), c.Limits.MaxReadSkew); err != nil {
			return err
		}
		if _, err := c.Runtime.RecordOwnership(ctx, c.Journal, c.Binding, point); err != nil {
			return err
		}
	}
	return nil
}

// ExitProgress distinguishes a durable final counter from physical GPU release.
type ExitProgress struct {
	Final   contract.LifecycleEvent  `json:"final"`
	Release *contract.LifecycleEvent `json:"release,omitempty"`
}

// CollectExit acknowledges the helper only when ownership and the final counter
// are durable. A still-running container returns the final plus a release error;
// callers retry after shutdown without duplicating tokens or changing receipts.
func (c LifecycleCollector) CollectExit(ctx context.Context, podUID string) (ExitProgress, error) {
	var out ExitProgress
	if err := c.validate(); err != nil {
		return out, err
	}
	states, err := c.Journal.Lifecycles(ctx, c.Binding, time.Now(), c.Limits.MaxReadSkew)
	if err != nil {
		return out, err
	}
	state, exists := states.Processes[podUID]
	if !exists {
		return out, fmt.Errorf("cannot finalize an unregistered process")
	}
	candidate, err := c.Finals.ReadFinal(c.Binding, state.Last, time.Now())
	if err != nil {
		return out, err
	}
	records, err := c.Journal.List(ctx, c.Binding.ScopeID, c.Binding.RunID, "runtime-owner")
	if err != nil {
		return out, err
	}
	var ownershipID string
	for _, record := range slices.Backward(records) {
		var owner RuntimeOwnership
		if err := json.Unmarshal(record.Body, &owner); err != nil {
			return out, err
		}
		if owner.Binding == c.Binding && owner.Point.SameProcess(state.Last) &&
			len(owner.KnownGPUPIDs) > 0 && !owner.CompletedAt.After(candidate.Point.At) {
			ownershipID = record.ID
			break
		}
	}
	if ownershipID == "" {
		return out, fmt.Errorf("no durable GPU process ownership; helper will not be acknowledged")
	}
	final, err := c.Finals.CollectAndAcknowledge(ctx, c.Journal, c.Binding, state.Last, time.Now())
	out.Final = final
	if err != nil {
		return out, err
	}
	release, err := c.Runtime.CollectRelease(ctx, c.Journal, c.Binding, final.Point, ownershipID)
	if err != nil {
		return out, err
	}
	out.Release = &release
	return out, nil
}
