package sources

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"strings"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
)

type helperBinding struct {
	RunID     string `json:"runID"`
	Nonce     string `json:"nonce"`
	TargetUID string `json:"targetUID"`
	PodUID    string `json:"podUID"`
	BootID    string `json:"bootID"`
}

type routingAck struct {
	helperBinding
	RequestedAt   time.Time `json:"requestedAt"`
	At            time.Time `json:"at"`
	RoutingFenced bool      `json:"routingFenced"`
	Inflight      *uint64   `json:"inflight"`
}

func helperOwner(binding contract.Binding, point contract.LifecyclePoint) helperBinding {
	return helperBinding{RunID: binding.RunID, Nonce: binding.Nonce, TargetUID: binding.TargetUID,
		PodUID: point.PodUID, BootID: point.EngineBootID}
}

// FinalFiles reads the existing preStop protocol on the Meter node.
// It acknowledges only after a validated final point has durably committed.
type FinalFiles struct {
	Root         *os.Root
	ScriptSHA256 string
	MaxReadSkew  time.Duration
}

func readJSON(root *os.Root, name string, output any) ([]byte, error) {
	file, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close() //nolint:errcheck
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return nil, fmt.Errorf("invalid or oversized lifecycle evidence file")
	}
	raw, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
	if err != nil || len(raw) > 1<<20 {
		return nil, fmt.Errorf("cannot read bounded lifecycle evidence")
	}
	if err := json.Unmarshal(raw, output); err != nil {
		return nil, err
	}
	return raw, nil
}

// legacyDigest preserves JSON numeric lexemes such as 123.0 used by the helper.
func legacyDigest(raw []byte) (string, error) {
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return "", err
	}
	var canonical bytes.Buffer
	encoder := json.NewEncoder(&canonical)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return "", err
	}
	encoded := bytes.TrimSuffix(canonical.Bytes(), []byte("\n"))
	for _, c := range encoded {
		if c > 127 {
			return "", fmt.Errorf("legacy helper evidence must use ASCII identity fields")
		}
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// ReadFinal verifies the complete request/routing-ack/final chain, not file existence.
func (f FinalFiles) ReadFinal(binding contract.Binding, point contract.LifecyclePoint, now time.Time) (contract.LifecycleEvent, error) {
	var out contract.LifecycleEvent
	if f.Root == nil || !sha256Text.MatchString(f.ScriptSHA256) || f.MaxReadSkew <= 0 ||
		!safeIdentity.MatchString(point.PodUID) || !safeIdentity.MatchString(point.EngineBootID) {
		return out, fmt.Errorf("invalid final-evidence source or process identity")
	}
	if err := binding.Validate(); err != nil {
		return out, err
	}
	var active struct {
		RunID        string `json:"runID"`
		Nonce        string `json:"nonce"`
		TargetUID    string `json:"targetUID"`
		ScriptSHA256 string `json:"scriptSHA256"`
	}
	if _, err := readJSON(f.Root, "active.json", &active); err != nil {
		return out, err
	}
	if active.RunID != binding.RunID || active.Nonce != binding.Nonce ||
		active.TargetUID != binding.TargetUID || active.ScriptSHA256 != f.ScriptSHA256 {
		return out, fmt.Errorf("active lifecycle owner mismatch")
	}
	expected := helperOwner(binding, point)
	var request struct {
		helperBinding
		RequestedAt time.Time `json:"requestedAt"`
	}
	var final struct {
		helperBinding
		Version         string      `json:"version"`
		PID             int         `json:"pid"`
		ScriptSHA256    string      `json:"scriptSHA256"`
		StartedAt       time.Time   `json:"startedAt"`
		At              time.Time   `json:"at"`
		Tokens          json.Number `json:"tokens"`
		Running         *float64    `json:"running"`
		Waiting         *float64    `json:"waiting"`
		AdmissionClosed bool        `json:"admissionClosed"`
		EnginePaused    bool        `json:"enginePaused"`
		Inflight        *uint64     `json:"inflight"`
		TokenSource     string      `json:"tokenSource"`
		RoutingAck      *routingAck `json:"routingAck"`
	}
	folder := path.Join(point.PodUID, point.EngineBootID)
	if _, err := readJSON(f.Root, path.Join(folder, "request.json"), &request); err != nil {
		return out, err
	}
	var persistedAck routingAck
	if _, err := readJSON(f.Root, path.Join(folder, "routing-ack.json"), &persistedAck); err != nil {
		return out, err
	}
	raw, err := readJSON(f.Root, path.Join(folder, "final.json"), &final)
	if err != nil {
		return out, err
	}
	ack := final.RoutingAck
	tokens, tokenErr := final.Tokens.Float64()
	if request.helperBinding != expected || request.RequestedAt.IsZero() ||
		final.helperBinding != expected || final.Version != "energyops-vllm-exit-v1" ||
		final.ScriptSHA256 != f.ScriptSHA256 || final.PID != point.EnginePID ||
		!final.AdmissionClosed || !final.EnginePaused ||
		final.TokenSource != "vllm:generation_tokens_total" ||
		final.Running == nil || *final.Running != 0 || final.Waiting == nil || *final.Waiting != 0 ||
		final.Inflight == nil || *final.Inflight != 0 || tokenErr != nil ||
		math.IsNaN(tokens) || math.IsInf(tokens, 0) || tokens < 0 || tokens > 1<<53 || math.Trunc(tokens) != tokens ||
		ack == nil || ack.helperBinding != expected || !ack.RequestedAt.Equal(request.RequestedAt) ||
		persistedAck.helperBinding != expected || !persistedAck.RequestedAt.Equal(request.RequestedAt) ||
		!persistedAck.At.Equal(ack.At) || !persistedAck.RoutingFenced ||
		persistedAck.Inflight == nil || *persistedAck.Inflight != 0 ||
		!ack.RoutingFenced || ack.Inflight == nil || *ack.Inflight != 0 || ack.At.IsZero() ||
		ack.At.Before(request.RequestedAt) || final.StartedAt.Before(ack.At) {
		return out, fmt.Errorf("final server counter lacks a complete bound drain/fence proof")
	}
	digest, err := legacyDigest(raw)
	if err != nil {
		return out, err
	}
	point.At, point.Tokens, point.Running, point.Waiting = final.At, uint64(tokens), 0, 0
	out = contract.LifecycleEvent{Binding: binding, Kind: "final", Point: point,
		SnapshotID: "final-" + digest, SourceDigest: digest, Source: "meter-vllm-final",
		StartedAt: final.StartedAt, RoutingFencedAt: ack.At, RoutingFenced: true,
		AdmissionClosed: true, EnginePaused: true, ScriptSHA256: f.ScriptSHA256}
	return out, out.Validate(binding, now, f.MaxReadSkew)
}

// CollectAndAcknowledge never writes receipt.json before the durable final commit.
func (f FinalFiles) CollectAndAcknowledge(ctx context.Context, journal *evidence.Journal,
	binding contract.Binding, point contract.LifecyclePoint, now time.Time) (contract.LifecycleEvent, error) {
	if journal == nil {
		return contract.LifecycleEvent{}, fmt.Errorf("durable journal required before acknowledging final tokens")
	}
	event, err := f.ReadFinal(binding, point, now)
	if err != nil {
		return event, err
	}
	if _, err := journal.RecordLifecycle(ctx, event, now, f.MaxReadSkew); err != nil {
		return event, err
	}
	type receipt struct {
		helperBinding
		SnapshotSHA256  string    `json:"snapshotSHA256"`
		LedgerPersisted bool      `json:"ledgerPersisted"`
		At              time.Time `json:"at"`
	}
	want := receipt{helperBinding: helperOwner(binding, point), SnapshotSHA256: event.SourceDigest,
		LedgerPersisted: true, At: now}
	file := path.Join(point.PodUID, point.EngineBootID, "receipt.json")
	verifyExisting := func() error {
		var existing receipt
		if _, err := readJSON(f.Root, file, &existing); err != nil {
			return err
		}
		if existing.helperBinding != want.helperBinding || existing.SnapshotSHA256 != want.SnapshotSHA256 ||
			!existing.LedgerPersisted || existing.At.IsZero() {
			return fmt.Errorf("existing lifecycle receipt differs from committed final evidence")
		}
		return nil
	}
	if err := verifyExisting(); err == nil {
		return event, nil
	} else if !os.IsNotExist(err) {
		return event, err
	}
	raw, err := json.Marshal(want)
	if err != nil {
		return event, err
	}
	temporary := path.Join(point.PodUID, point.EngineBootID, "meter-receipt-"+rand.Text()+".tmp")
	handle, err := f.Root.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return event, err
	}
	defer f.Root.Remove(temporary) //nolint:errcheck
	if _, err := handle.Write(raw); err != nil {
		_ = handle.Close()
		return event, err
	}
	if err := handle.Sync(); err != nil {
		_ = handle.Close()
		return event, err
	}
	if err := handle.Close(); err != nil {
		return event, err
	}
	// Link publishes the complete receipt atomically without replacing another owner.
	if err := f.Root.Link(temporary, file); err != nil {
		if !os.IsExist(err) {
			return event, err
		}
		if err := verifyExisting(); err != nil {
			return event, err
		}
	}
	directory, err := f.Root.Open(path.Dir(file))
	if err != nil {
		return event, err
	}
	defer directory.Close() //nolint:errcheck
	if err := directory.Sync(); err != nil {
		return event, err
	}
	if strings.HasPrefix(event.SourceDigest, "sha256:") {
		return event, fmt.Errorf("legacy helper receipt requires an unprefixed checksum")
	}
	return event, nil
}
