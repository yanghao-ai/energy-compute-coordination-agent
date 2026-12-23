package energyops

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

type preparationSampleDriver struct {
	calls      int
	sample     func(int) (FixedLoadLiveSample, error)
	allowStart bool
}

func (d *preparationSampleDriver) Call(_ context.Context, method string, _ any, output any) error {
	if d.allowStart && (method == "warmup" || method == "start") {
		return nil
	}
	if method != "sample" {
		return errors.New("unexpected preparation driver operation: " + method)
	}
	d.calls++
	sample, err := d.sample(d.calls)
	if err == nil {
		*output.(*FixedLoadLiveSample) = sample
	}
	return err
}

func (*preparationSampleDriver) Close() error { return nil }

func preparationWaitFixture(t *testing.T, group string) (*fixedLoadLiveRun, *fake.Clientset, *preparationSampleDriver) {
	t.Helper()
	_, c, client := liveBenchmarkBindingFixture(t)
	c.Group, c.LeaseName, c.LeaseSeconds = group, "preparation-test", 15
	c.Request.RunID = "preparation-test"
	c.Protocol.SampleInterval = Duration(time.Millisecond)
	c.Protocol.MaxSourceAge = Duration(10 * time.Second)
	c.Request.InitialReplicas, c.MaxReplicas = 3, 3
	c.Request.QPS, c.Request.AllowedReplicas = 5, []int{1, 2, 3}
	c.GPUCandidateAuthorization, c.GPUCandidateCount = fixedLoadGPUCountAuthorization, 3
	ctx := context.Background()
	d, err := client.AppsV1().Deployments("test").Get(ctx, "model", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	*d.Spec.Replicas = 3
	d.Status.Replicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas = 3, 3, 3
	if _, err := client.AppsV1().Deployments("test").Update(ctx, d, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	lease, err := acquireFixedLoadLiveLease(ctx, client, c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lease.close(true) })
	ledger, err := OpenLedger(filepath.Join(t.TempDir(), "ledger.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ledger.Close() })
	driver := &preparationSampleDriver{sample: func(call int) (FixedLoadLiveSample, error) {
		at := time.Now().UTC()
		return FixedLoadLiveSample{StartedAt: at.Add(-time.Millisecond), At: at,
			TraceID: strings.Repeat("a", 64), EnergyJ: map[string]float64{
				"GPU-one": float64(100 + call), "GPU-two": float64(200 + call), "GPU-three": float64(300 + call)},
			Pods: []FixedLoadLivePod{
				{UID: "pod-0", GPUUUID: "GPU-one", Container: "container-0", BootID: "boot-0", Ready: true},
				{UID: "pod-1", GPUUUID: "GPU-two", Container: "container-1", BootID: "boot-1", Ready: true},
				{UID: "pod-2", GPUUUID: "GPU-three", Container: "container-2", BootID: "boot-2", Ready: true}},
			NativeKeda: &FixedLoadNativeState{Ready: true}, Endpoints: 3}, nil
	}}
	run := &fixedLoadLiveRun{cfg: c, profile: FixedLoadProfile{GPUUUIDs: []string{"GPU-one", "GPU-two", "GPU-three"}},
		client: client, driver: driver, ledger: ledger, lease: lease, target: 3,
		result: &FixedLoadLiveResult{}, nativeStarted: c.nativeGroup()}
	client.ClearActions()
	return run, client, driver
}

func TestPreparationWaitDoesNotAcquireUnreadyReplicas(t *testing.T) {
	for _, group := range []string{"P", "F", "K", "G", "V", "W", "A", "Z", "R"} {
		t.Run(group, func(t *testing.T) {
			run, client, driver := preparationWaitFixture(t, group)
			d, _ := client.AppsV1().Deployments("test").Get(context.Background(), "model", metav1.GetOptions{})
			reads := 0
			client.PrependReactor("get", "deployments", func(ktesting.Action) (bool, runtime.Object, error) {
				reads++
				current := d.DeepCopy()
				if reads <= 2 {
					if driver.calls != 0 {
						t.Fatal("full acquisition ran before replicas became ready")
					}
					current.Status.ReadyReplicas, current.Status.AvailableReplicas = 2, 2
					if reads == 1 {
						current.Status.Replicas = 2
					}
				}
				return true, current, nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := run.waitReady(ctx); err != nil {
				t.Fatal(err)
			}
			if driver.calls != 1 || !run.result.T0.IsZero() || len(run.residentSamples) != 0 {
				t.Fatal("readiness wait started formal measurement or repeated acquisition")
			}
		})
	}
}

func TestPPreparationRequiresFullSteadyWindowAfterRejectedSample(t *testing.T) {
	run, client, driver := preparationWaitFixture(t, "P")
	run.result.InitialReplicasSeen = 3
	run.cfg.Protocol.PreparationTimeout = Duration(time.Minute)
	run.cfg.Protocol.ReadyTimeout = Duration(time.Minute)
	run.cfg.Protocol.WarmupTimeout = Duration(time.Minute)
	run.cfg.Protocol.SteadyWindow = Duration(time.Minute)
	d, _ := client.AppsV1().Deployments("test").Get(context.Background(), "model", metav1.GetOptions{})
	client.PrependReactor("get", "deployments", func(action ktesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "scale" {
			return true, &autoscalingv1.Scale{ObjectMeta: metav1.ObjectMeta{
				UID: d.UID, ResourceVersion: "1"}, Spec: autoscalingv1.ScaleSpec{Replicas: 3}}, nil
		}
		return false, nil, nil
	})
	driver.allowStart = true
	valid := driver.sample
	origin := time.Now().UTC().Add(-3 * time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	driver.sample = func(call int) (FixedLoadLiveSample, error) {
		s, err := valid(call)
		if call == 5 { // two good samples followed the rejected one and did not end the wait
			cancel()
		}
		if call == 2 {
			s.StartedAt = s.At.Add(-3 * time.Second)
		} else if call > 2 {
			s.LoadStartedAt, s.QueuesStable = origin, true
			s.Quality = FixedLoadLiveQuality{BeginAt: s.At.Add(-2 * time.Minute), EndAt: s.At,
				Expected: run.cfg.SLO.MinRequests, Completed: run.cfg.SLO.MinRequests,
				SuccessRate: 1, GoodputRate: 1, RollingPass: true}
		}
		return s, err
	}
	err := run.run(ctx)
	if !errors.Is(err, context.Canceled) || !run.result.T0.IsZero() || run.formal != nil ||
		run.preparationSampleRejectedAt.IsZero() || driver.calls != 5 {
		t.Fatalf("P bypassed a fresh full steady window after rejection: calls=%d err=%v", driver.calls, err)
	}
}

func TestPreparationWaitDiscardsTransientAcquisitionsAndRecovers(t *testing.T) {
	for _, group := range []string{"P", "F", "K", "G", "Z"} {
		for _, issue := range []string{"read-skew", "source-age", "missing-energy"} {
			t.Run(group+"/"+issue, func(t *testing.T) {
				run, _, driver := preparationWaitFixture(t, group)
				valid := driver.sample
				driver.sample = func(call int) (FixedLoadLiveSample, error) {
					s, err := valid(call)
					if call == 1 {
						switch issue {
						case "read-skew":
							s.StartedAt = s.At.Add(-3 * time.Second)
						case "source-age":
							s.StartedAt, s.At = s.StartedAt.Add(-11*time.Second), s.At.Add(-11*time.Second)
						case "missing-energy":
							delete(s.EnergyJ, "GPU-two")
						}
					}
					return s, err
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := run.waitReady(ctx); err != nil {
					t.Fatal(err)
				}
				var rejected int
				if err := run.ledger.db.QueryRow(`SELECT COUNT(*) FROM audit_events
				WHERE event_type='fixed-load-live/preparation-sample-rejected'`).Scan(&rejected); err != nil {
					t.Fatal(err)
				}
				if driver.calls != 2 || rejected != 1 || run.last.EnergyJ["GPU-one"] != 102 ||
					!run.result.T0.IsZero() || len(run.residentSamples) != 0 {
					t.Fatal("rejected acquisition was lost, accepted, or used as a formal sample")
				}
				var raw string
				if err := run.ledger.db.QueryRow(`SELECT details_json FROM audit_events
				WHERE event_type='fixed-load-live/preparation-sample-rejected'`).Scan(&raw); err != nil {
					t.Fatal(err)
				}
				var diagnostic struct {
					Discarded bool
					Sample    FixedLoadLiveSample
				}
				if err := json.Unmarshal([]byte(raw), &diagnostic); err != nil ||
					!diagnostic.Discarded || diagnostic.Sample.StartedAt.IsZero() ||
					diagnostic.Sample.EnergyJ["GPU-one"] != 101 {
					t.Fatalf("rejected raw sample was not preserved: %s (%v)", raw, err)
				}
			})
		}
	}
}

func TestPreparationWaitFencesChangedDesiredReplicas(t *testing.T) {
	for _, group := range []string{"P", "F", "K", "G"} {
		t.Run(group, func(t *testing.T) {
			run, client, driver := preparationWaitFixture(t, group)
			ctx := context.Background()
			d, _ := client.AppsV1().Deployments("test").Get(ctx, "model", metav1.GetOptions{})
			*d.Spec.Replicas = 2
			if _, err := client.AppsV1().Deployments("test").Update(ctx, d, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := run.waitReady(ctx); err == nil || driver.calls != 0 {
				t.Fatalf("unexpected desired replicas were silently waited out: %v", err)
			}
		})
	}
}

func TestPreparationWaitCannotExtendItsDeadline(t *testing.T) {
	for _, group := range []string{"P", "F", "K", "G"} {
		t.Run(group, func(t *testing.T) {
			run, _, driver := preparationWaitFixture(t, group)
			valid := driver.sample
			driver.sample = func(call int) (FixedLoadLiveSample, error) {
				s, err := valid(call)
				s.StartedAt = s.At.Add(-3 * time.Second)
				return s, err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
			defer cancel()
			if err := run.waitReady(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("preparation did not stop at its deadline: %v", err)
			}
			if driver.calls == 0 || run.last != nil || !run.result.T0.IsZero() {
				t.Fatal("unqualified acquisition established a baseline")
			}
		})
	}
}

func TestPreparationStillFailsUnsafeSamplesWithoutRetry(t *testing.T) {
	for _, group := range []string{"P", "F", "K", "G"} {
		for _, issue := range []string{"driver-ownership", "trace", "changed-trace", "invalid-energy",
			"decreased-energy", "invalid-pod", "excess-residency"} {
			t.Run(group+"/"+issue, func(t *testing.T) {
				run, _, driver := preparationWaitFixture(t, group)
				valid := driver.sample
				if issue == "changed-trace" || issue == "decreased-energy" {
					baseline, _ := valid(0)
					run.last = &baseline
				}
				driver.sample = func(call int) (FixedLoadLiveSample, error) {
					s, err := valid(call)
					s.StartedAt = s.At.Add(-3 * time.Second)
					switch issue {
					case "driver-ownership":
						return s, errors.New("unexpected external process occupies the target GPU")
					case "trace":
						s.TraceID = "invalid"
					case "changed-trace":
						s.TraceID = strings.Repeat("b", 64)
					case "invalid-energy":
						s.EnergyJ["GPU-one"] = -1
					case "decreased-energy":
						s.EnergyJ["GPU-one"] = 99
					case "invalid-pod":
						s.Pods[0].Restarts = 1
					case "excess-residency":
						s.Pods = append(s.Pods, FixedLoadLivePod{UID: "foreign"})
					}
					return s, err
				}
				if err := run.waitReady(context.Background()); err == nil || errors.Is(err, errFixedLoadAcquisitionNotReady) {
					t.Fatalf("unsafe acquisition was treated as recoverable: %v", err)
				}
				if driver.calls != 1 || !run.preparationSampleRejectedAt.IsZero() {
					t.Fatal("unsafe acquisition was retried")
				}
			})
		}
	}
}

func TestPreparationDoesNotRetryUnqualifiedLifecycleProofs(t *testing.T) {
	for _, group := range []string{"P", "F", "K", "G"} {
		for _, proof := range []string{"exit", "entry", "release"} {
			t.Run(group+"/"+proof, func(t *testing.T) {
				run, _, driver := preparationWaitFixture(t, group)
				valid := driver.sample
				driver.sample = func(call int) (FixedLoadLiveSample, error) {
					s, err := valid(call)
					s.StartedAt = s.At.Add(-3 * time.Second)
					switch proof {
					case "exit":
						s.Exits = []FixedLoadLiveExit{{Version: "invalid"}}
					case "entry":
						s.Entries = []FixedLoadLiveEntry{{Version: "invalid"}}
					case "release":
						s.GPUReleases = []FixedLoadGPURelease{{RunID: "foreign-run"}}
					}
					return s, err
				}
				if err := run.waitReady(context.Background()); err == nil ||
					driver.calls != 1 || !run.preparationSampleRejectedAt.IsZero() {
					t.Fatalf("unqualified lifecycle evidence was retried: %v", err)
				}
			})
		}
	}
}

func TestSteadyPreparationDiscardsBadSamplesButFormalAcquisitionRemainsStrict(t *testing.T) {
	for _, group := range []string{"P", "F", "K", "G"} {
		for _, boundary := range []string{"t0", "baseline"} {
			t.Run(group+"/"+boundary, func(t *testing.T) {
				run, _, driver := preparationWaitFixture(t, group)
				valid := driver.sample
				driver.sample = func(call int) (FixedLoadLiveSample, error) {
					s, err := valid(call)
					s.StartedAt = s.At.Add(-3 * time.Second)
					return s, err
				}
				s, ready, err := run.preparationSample(context.Background(), "steady-gating")
				if err != nil || ready || !s.At.IsZero() || run.preparationSampleRejectedAt.IsZero() || run.last != nil {
					t.Fatalf("steady preparation accepted the bad sample: %v", err)
				}
				if boundary == "t0" {
					run.result.T0 = time.Now().UTC()
				} else {
					run.formal = &FixedLoadLiveSample{}
				}
				_, _, err = run.preparationSample(context.Background(), "steady-gating")
				if err == nil || !strings.Contains(err.Error(), "incomplete or stale") || driver.calls != 2 {
					t.Fatalf("post-t0 acquisition error was hidden: %v", err)
				}
			})
		}
	}
}

func TestEventsOfASuccessfulStepNameNoError(t *testing.T) {
	if text := errorText(nil); text != "" {
		t.Fatalf("a step without an error recorded %q", text)
	}
	if text := errorText(errors.New("lease lost")); text != "lease lost" {
		t.Fatalf("the error was recorded as %q", text)
	}
}
