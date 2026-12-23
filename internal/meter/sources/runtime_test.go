package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/evidence"
)

func TestRuntimeReleaseNeedsDurableOwnershipFinalAndActualDisappearance(t *testing.T) {
	for _, mode := range []string{"valid", "still-running", "gpu-pid-present", "inventory-unavailable",
		"wrong-runtime-pod", "missing-final", "no-owned-gpu", "foreign-gpu-pid", "malformed-inventory"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			journal, err := evidence.Open(filepath.Join(t.TempDir(), "evidence.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = journal.Close() }()
			at := time.Now().UTC().Add(-time.Second)
			binding := contract.Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"}
			point := contract.LifecyclePoint{Target: contract.Target{Namespace: "ns", Pod: "pod",
				PodUID: "uid", Container: "vllm", ProcessID: "docker://" + strings.Repeat("a", 64),
				Model: "model", GPUUUIDs: []string{"GPU-a"}}, EngineBootID: "boot", EnginePID: 123,
				At: at, Tokens: 100}
			base := contract.LifecycleEvent{Binding: binding, Kind: "baseline", Point: point,
				StartedAt: at, Source: "meter-vllm", SourceDigest: strings.Repeat("c", 64), SnapshotID: "baseline"}
			if _, err := journal.RecordLifecycle(ctx, base, time.Now(), time.Second); err != nil {
				t.Fatal(err)
			}
			terminal := false
			reader := RuntimeReader{MaxReadSkew: time.Second, Run: func(_ context.Context, name string, args ...string) ([]byte, error) {
				switch name {
				case "docker":
					if args[0] == "top" {
						return []byte("PID\n345\n346\n"), nil
					}
					if args[0] != "inspect" || args[len(args)-1] != inspectIdentity {
						t.Fatalf("unexpected runtime command: %s %v", name, args)
					}
					pod, status, running, pid := "uid", "running", true, 345
					if terminal && mode != "still-running" {
						status, running, pid = "exited", false, 0
					}
					if terminal && mode == "wrong-runtime-pod" {
						pod = "other"
					}
					raw, err := json.Marshal(map[string]any{"id": strings.Repeat("a", 64), "podUID": pod,
						"state": map[string]any{"Status": status, "Running": running, "Pid": pid}})
					return raw, err
				case "nvidia-smi":
					if !terminal {
						switch mode {
						case "no-owned-gpu":
							return nil, nil
						case "foreign-gpu-pid":
							return []byte("GPU-a, 999\n"), nil
						}
						return []byte("GPU-a, 346\n"), nil
					}
					switch mode {
					case "gpu-pid-present":
						return []byte("GPU-b, 346\n"), nil
					case "inventory-unavailable":
						return nil, fmt.Errorf("NVML unavailable")
					case "malformed-inventory":
						return []byte("GPU-a, N/A\n"), nil
					}
					return []byte("GPU-b, 999\n"), nil
				default:
					t.Fatalf("unexpected executable %s", name)
					return nil, nil
				}
			}}
			owner, err := reader.RecordOwnership(ctx, journal, binding, point)
			if mode == "no-owned-gpu" || mode == "foreign-gpu-pid" {
				if err == nil {
					t.Fatal("unobserved or foreign GPU ownership accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			point.At, point.Tokens = time.Now().UTC(), 140
			final := contract.LifecycleEvent{Binding: binding, Kind: "final", Point: point, StartedAt: point.At,
				SnapshotID: "final", Source: "meter-vllm-final", SourceDigest: strings.Repeat("d", 64),
				ScriptSHA256: strings.Repeat("b", 64), RoutingFencedAt: point.At,
				RoutingFenced: true, AdmissionClosed: true, EnginePaused: true}
			if mode != "missing-final" {
				if _, err := journal.RecordLifecycle(ctx, final, time.Now(), time.Second); err != nil {
					t.Fatal(err)
				}
			}
			terminal = true
			release, err := reader.CollectRelease(ctx, journal, binding, point, owner.ID)
			if (err == nil) != (mode == "valid") {
				t.Fatalf("mode=%s release=%+v err=%v", mode, release, err)
			}
			if mode != "valid" {
				return
			}
			again, err := reader.CollectRelease(ctx, journal, binding, point, owner.ID)
			if err != nil || !again.Point.At.Equal(release.Point.At) {
				t.Fatalf("release retry changed the archived evidence: %+v %v", again, err)
			}
			result, err := journal.Lifecycles(ctx, binding, time.Now(), time.Second)
			if err != nil || result.OutputTokens != 40 || result.Complete(nil) != nil {
				t.Fatalf("departed lifecycle did not survive replay: %+v %v", result, err)
			}
		})
	}
}

func TestRuntimeReaderSupportsContainerd(t *testing.T) {
	ctx := context.Background()
	journal, err := evidence.Open(filepath.Join(t.TempDir(), "evidence.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	id := strings.Repeat("c", 64)
	binding := contract.Binding{ScopeID: "scope", RunID: "run-cri", TargetUID: "deploy-1", Nonce: "n1"}
	now := time.Now().UTC()
	point := contract.LifecyclePoint{
		Target: contract.Target{
			Namespace: "energyops", Pod: "vllm-0", PodUID: "pod-cri-1",
			Container: "vllm", ProcessID: "containerd://" + id, Model: "qwen25-7b",
			GPUUUIDs: []string{"GPU-1"}, Ready: true,
		},
		EngineBootID: "boot-cri-1", EnginePID: 4000, At: now, Tokens: 100,
	}
	if _, err := journal.RecordLifecycle(ctx, contract.LifecycleEvent{
		Binding: binding, Kind: "baseline", Point: point, StartedAt: now,
		SnapshotID: "snap-1", SourceDigest: strings.Repeat("d", 64), Source: "meter-vllm",
	}, now, 5*time.Second); err != nil {
		t.Fatal(err)
	}

	running := true
	reader := RuntimeReader{
		MaxReadSkew: 5 * time.Second,
		Run: func(_ context.Context, name string, args ...string) ([]byte, error) {
			switch name {
			case "crictl":
				if running {
					return []byte(`{"status":{"id":"` + id + `","state":"CONTAINER_RUNNING","labels":{"io.kubernetes.pod.uid":"pod-cri-1"}},"info":{"pid":4000}}`), nil
				}
				return []byte(`{"status":{"id":"` + id + `","state":"CONTAINER_EXITED","labels":{"io.kubernetes.pod.uid":"pod-cri-1"}},"info":{"pid":0}}`), nil
			case "ps":
				return []byte("4000 1\n4001 4000\n9999 1\n"), nil
			case "nvidia-smi":
				if running {
					return []byte("GPU-1, 4001\n"), nil
				}
				return []byte(""), nil
			default:
				return nil, fmt.Errorf("unexpected command %s", name)
			}
		},
	}

	rec, err := reader.RecordOwnership(ctx, journal, binding, point)
	if err != nil {
		t.Fatalf("containerd RecordOwnership failed: %v", err)
	}
	running = false
	final := point
	final.At = time.Now().UTC()
	final.Tokens = 250
	if _, err := journal.RecordLifecycle(ctx, contract.LifecycleEvent{
		Binding: binding, Kind: "final", Point: final, StartedAt: final.At,
		SnapshotID: "snap-2", SourceDigest: strings.Repeat("e", 64), Source: "meter-vllm-final",
		ScriptSHA256: strings.Repeat("b", 64), RoutingFencedAt: final.At,
		RoutingFenced: true, AdmissionClosed: true, EnginePaused: true,
	}, final.At, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	ev, err := reader.CollectRelease(ctx, journal, binding, final, rec.ID)
	if err != nil {
		t.Fatalf("containerd CollectRelease failed: %v", err)
	}
	if !ev.GPUProcessesGone || ev.ContainerState != "exited" {
		t.Fatalf("unexpected containerd release event: %+v", ev)
	}
}
