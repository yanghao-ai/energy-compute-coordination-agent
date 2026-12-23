package sources

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
)

// ExitRequest preserves requestedAt verbatim for the existing Python handshake.
type ExitRequest struct {
	helperBinding
	RequestedAt string `json:"requestedAt"`
}

func publishJSON(root *os.Root, name string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	// Evidence files are tiny. Reusing the receipt publisher keeps no-replace semantics.
	return publishFile(root, name, raw)
}

// Activate never steals an existing lifecycle owner.
func (f FinalFiles) Activate(binding contract.Binding) error {
	if err := binding.Validate(); err != nil {
		return err
	}
	if f.Root == nil || !sha256Text.MatchString(f.ScriptSHA256) {
		return fmt.Errorf("pinned lifecycle root/script required")
	}
	return publishJSON(f.Root, "active.json", struct {
		RunID        string `json:"runID"`
		Nonce        string `json:"nonce"`
		TargetUID    string `json:"targetUID"`
		ScriptSHA256 string `json:"scriptSHA256"`
	}{binding.RunID, binding.Nonce, binding.TargetUID, f.ScriptSHA256})
}

// Request reads only the known engine's request and rejects another run's files.
func (f FinalFiles) Request(binding contract.Binding, point contract.LifecyclePoint) (ExitRequest, error) {
	var out ExitRequest
	if f.Root == nil || !safeIdentity.MatchString(point.PodUID) || !safeIdentity.MatchString(point.EngineBootID) {
		return out, fmt.Errorf("bounded exit request identity required")
	}
	if _, err := readJSON(f.Root, path.Join(point.PodUID, point.EngineBootID, "request.json"), &out); err != nil {
		return out, err
	}
	at, err := time.Parse(time.RFC3339Nano, out.RequestedAt)
	if err != nil || at.IsZero() || at.After(time.Now()) || out.helperBinding != helperOwner(binding, point) {
		return out, fmt.Errorf("exit request owner or timestamp mismatch")
	}
	return out, binding.Validate()
}

// AcknowledgeRouting journals the actual gateway fence before unblocking preStop.
func (f FinalFiles) AcknowledgeRouting(ctx context.Context, journal *evidence.Journal, binding contract.Binding,
	point contract.LifecyclePoint, fence contract.RouteFence) error {
	request, err := f.Request(binding, point)
	if err != nil {
		return err
	}
	if err := fence.Validate(binding, point.Target, time.Now(), f.MaxReadSkew); err != nil {
		return err
	}
	at, _ := time.Parse(time.RFC3339Nano, request.RequestedAt)
	if fence.At.Before(at) || journal == nil {
		return fmt.Errorf("routing fence predates the exit request or lacks durability")
	}
	name := path.Join(point.PodUID, point.EngineBootID, "routing-ack.json")
	type acknowledgement struct {
		ExitRequest
		At            time.Time `json:"at"`
		RoutingFenced bool      `json:"routingFenced"`
		Inflight      *uint64   `json:"inflight"`
	}
	stored, err := journal.Get(ctx, "routing-fence", point.PodUID+"/"+point.EngineBootID, binding.ScopeID, binding.RunID)
	if err == nil {
		var ack acknowledgement
		if err := json.Unmarshal(stored.Body, &ack); err != nil {
			return err
		}
		if ack.ExitRequest != request || ack.At.Before(at) || ack.At.After(fence.At) ||
			!ack.RoutingFenced || ack.Inflight == nil || *ack.Inflight != 0 {
			return fmt.Errorf("stored routing fence does not bind this exit")
		}
		return publishJSON(f.Root, name, ack)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// Repeated polls must preserve the exact acknowledged time/JSON spelling.
	var prior acknowledgement
	if _, err := readJSON(f.Root, name, &prior); err == nil {
		if prior.ExitRequest != request || !prior.RoutingFenced || prior.Inflight == nil || *prior.Inflight != 0 {
			return fmt.Errorf("existing routing acknowledgement belongs to other evidence")
		}
		return fmt.Errorf("routing acknowledgement exists without the Meter's durable fence")
	} else if !os.IsNotExist(err) {
		return err
	}
	ack := struct {
		ExitRequest
		At            time.Time `json:"at"`
		RoutingFenced bool      `json:"routingFenced"`
		Inflight      uint64    `json:"inflight"`
	}{request, fence.At, true, 0}
	if _, err := journal.Put(ctx, "routing-fence", point.PodUID+"/"+point.EngineBootID,
		binding.ScopeID, binding.RunID, fence.At, ack); err != nil {
		return err
	}
	return publishJSON(f.Root, name, ack)
}
