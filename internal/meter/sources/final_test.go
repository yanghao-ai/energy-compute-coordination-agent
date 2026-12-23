package sources

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
)

func finalFixture(t *testing.T) (FinalFiles, contract.Binding, contract.LifecyclePoint, *evidence.Journal, string) {
	t.Helper()
	dir := t.TempDir()
	binding := contract.Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"}
	at := time.Now().UTC().Add(-5 * time.Second)
	point := contract.LifecyclePoint{Target: contract.Target{Namespace: "ns", Pod: "pod", PodUID: "uid",
		Container: "vllm", ProcessID: "docker://" + strings.Repeat("a", 64), Model: "model", GPUUUIDs: []string{"GPU-a"}},
		EngineBootID: "boot", EnginePID: 123, At: at, Tokens: 100}
	sha := strings.Repeat("b", 64)
	owner := map[string]any{"runID": "run", "nonce": "nonce", "targetUID": "target",
		"podUID": "uid", "bootID": "boot"}
	request := map[string]any{"requestedAt": at.Add(time.Second)}
	ack := map[string]any{"requestedAt": request["requestedAt"], "at": at.Add(2 * time.Second),
		"routingFenced": true, "inflight": 0}
	final := map[string]any{"version": "energyops-vllm-exit-v1", "scriptSHA256": sha,
		"pid": 123, "startedAt": at.Add(2010 * time.Millisecond), "at": at.Add(2100 * time.Millisecond),
		"tokens": json.Number("140.0"), "running": 0, "waiting": 0, "inflight": 0,
		"admissionClosed": true, "enginePaused": true, "tokenSource": "vllm:generation_tokens_total",
		"routingAck": ack}
	for key, value := range owner {
		request[key], ack[key], final[key] = value, value, value
	}
	write := func(name string, value any) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0700); err != nil {
			t.Fatal(err)
		}
		raw, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("active.json", map[string]any{"runID": "run", "nonce": "nonce", "targetUID": "target", "scriptSHA256": sha})
	write("uid/boot/request.json", request)
	write("uid/boot/routing-ack.json", ack)
	write("uid/boot/final.json", final)
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	journal, err := evidence.Open(filepath.Join(t.TempDir(), "evidence.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = journal.Close() })
	baseline := contract.LifecycleEvent{Binding: binding, Kind: "baseline", Point: point,
		StartedAt: at, SnapshotID: "baseline", SourceDigest: strings.Repeat("c", 64), Source: "meter-vllm"}
	if _, err := journal.RecordLifecycle(context.Background(), baseline, time.Now(), time.Second); err != nil {
		t.Fatal(err)
	}
	return FinalFiles{Root: root, ScriptSHA256: sha, MaxReadSkew: time.Second}, binding, point, journal, dir
}

func TestFinalDigestMatchesExistingPythonHelper(t *testing.T) {
	for _, tt := range []struct {
		raw  string
		want string
	}{
		{`{"tokens":140.0,"waiting":0.0,"running":0.0,"name":"a<b&c"}`,
			"d6a5631c4fa419f4f6dc7def7fea292c6ba77977e58b09e611e779ab045586c7"},
		{`{"tokens":0.0,"routingAck":{"routingFenced":true,"inflight":0},"count":123}`,
			"32756a8baa3152be6095a029cb18927be9afe0188445311c30396c8dd63cc5de"},
	} {
		got, err := legacyDigest([]byte(tt.raw))
		if err != nil || got != tt.want {
			t.Fatalf("helper cannot match receipt checksum: got=%s want=%s err=%v", got, tt.want, err)
		}
	}
}

func TestFinalCollectorCommitsBeforeHelperReceipt(t *testing.T) {
	source, binding, point, journal, dir := finalFixture(t)
	event, err := source.CollectAndAcknowledge(context.Background(), journal, binding, point, time.Now())
	if err != nil || event.Point.Tokens != 140 {
		t.Fatalf("final counter not collected: %+v %v", event, err)
	}
	if _, err := journal.Get(context.Background(), "lifecycle", event.ID(), "scope", "run"); err != nil {
		t.Fatalf("helper was acknowledged without durable evidence: %v", err)
	}
	var receipt struct {
		SnapshotSHA256  string `json:"snapshotSHA256"`
		LedgerPersisted bool   `json:"ledgerPersisted"`
	}
	raw, err := os.ReadFile(filepath.Join(dir, "uid/boot/receipt.json"))
	if err != nil || json.Unmarshal(raw, &receipt) != nil || !receipt.LedgerPersisted ||
		receipt.SnapshotSHA256 != event.SourceDigest {
		t.Fatalf("receipt does not bind the actual final source: %s %v", raw, err)
	}
	if _, err := source.CollectAndAcknowledge(context.Background(), journal, binding, point, time.Now()); err != nil {
		t.Fatalf("replayed final acknowledgement was not idempotent: %v", err)
	}
}

func TestFinalCollectorDoesNotAcknowledgeFailedDurability(t *testing.T) {
	source, binding, point, journal, dir := finalFixture(t)
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CollectAndAcknowledge(context.Background(), journal, binding, point, time.Now()); err == nil {
		t.Fatal("closed journal was acknowledged")
	}
	if _, err := os.Stat(filepath.Join(dir, "uid/boot/receipt.json")); !os.IsNotExist(err) {
		t.Fatalf("receipt appeared before durable commit: %v", err)
	}
}

func TestFinalCollectorRejectsMissingFenceAndCrossRun(t *testing.T) {
	for _, mode := range []string{"missing-ack", "cross-run", "invalid-path", "wrong-engine", "wrong-script"} {
		t.Run(mode, func(t *testing.T) {
			source, binding, point, _, dir := finalFixture(t)
			switch mode {
			case "missing-ack":
				if err := os.Remove(filepath.Join(dir, "uid/boot/routing-ack.json")); err != nil {
					t.Fatal(err)
				}
			case "cross-run":
				binding.Nonce = "other"
			case "invalid-path":
				point.PodUID = "../outside"
			case "wrong-engine":
				point.EnginePID = 456
			case "wrong-script":
				source.ScriptSHA256 = strings.Repeat("a", 64)
			}
			if _, err := source.ReadFinal(binding, point, time.Now()); err == nil {
				t.Fatal("incomplete or foreign final evidence accepted")
			}
		})
	}
}
