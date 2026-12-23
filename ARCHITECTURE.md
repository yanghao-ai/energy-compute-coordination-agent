# Architecture

This page explains what the parts are, what happens during one run, and where to find each group in the code.
The [README](README.md) explains what the project is for.

## Components

| Part | Code | Task |
| --- | --- | --- |
| Meter | `cmd/cpca-meter`, `internal/meter` | Reads GPU energy, tokens, queues and GPU assignments, and serves them as one snapshot |
| Meter client | `cmd/cpca-observe` | Reads snapshots from the command line |
| Controller | `cmd/energyops`, `internal/energyops` | Checks profiles, makes decisions, holds the lock, scales the Deployment, judges the result |
| Driver | `scripts/energyops-fixed-load.py`, `scripts/lib` | Sends requests, collects samples, watches Pods start and stop. One child process of the controller per run |
| Lifecycle proxy | `scripts/energyops-vllm-lifecycle.py` | Runs inside each model container in front of vLLM. Stops taking requests before a replica ends and saves its final token counters |
| Calibration | `scripts/energyops-benchmark.py`, `scripts/lib/energyops_bench` | Finds the capacity of each replica count and measures energy |
| Entry points | `scripts/energyops-*.py` | Create and check the inputs, start the controller, compare and export results |
| Dashboard | `showcase-dashboard` | Shows finished runs. Reads one JSON file and never talks to the cluster |

The controller and the driver run on the GPU node, because they read local files and processes: the kubelet's
device assignments, `nvidia-smi` and the container runtime.

## From a measurement to a decision

```
prompts ──► workload ──► calibration ──► profile ──► binding ──► run ──► result ──► comparison
            (frozen)     (raw evidence)   (sealed)    (24 h)     (30 min)
```

- **Workload.** The prompts are counted with a local tokenizer and written to `dataset.jsonl` with a manifest.
- **Calibration.** Every measured point keeps its requests, samples and verdict. `analyze` recalculates all
  results from these files.
- **Profile.** The controller's own copy of the measurements. It names the model, image, workload, latency limits
  and GPUs it is valid for.
- **Binding.** Read-only proof that the running Deployment, its Service and its Pods are the ones the profile
  describes. It expires after 24 hours by default.
- **Run.** One group under one time-limited grant, 30 minutes by default. The grant lists the Deployment UID, the
  allowed replica counts and the expiry time.

Files refer to each other by path and SHA-256. If one of them changes, the next step refuses it.

## One run, step by step

`internal/energyops/fixedload_live.go` runs these steps for every group:

1. **Check** the configuration, profile, binding and grant without contacting the cluster. Without `-execute` the
   run ends here.
2. **Lock** the target with a Kubernetes Lease and a file on the GPU node. Only one run can control a Deployment at a
   time.
3. **Prepare**: scale to the starting replica count, wait until all replicas are ready, send warm-up requests, then
   the test load. The run waits until queues and latency have been steady for a full window.
4. **Start** the measured period (`t0`). From here every request belongs to the frozen trace.
5. **Control**: the group's policy takes over. P, P-f and A decide in the controller. K, G, V and W hand the
   Deployment to KEDA through a ScaledObject. F, Z and R keep the replica count.
6. **Stop** sending requests, stop scaling, and let running requests finish within the drain time.
7. **Judge** the run by four separate criteria: the control chain worked (`chainPass`), the latency limits were met
   (`sloPass`), the energy evidence is complete (`energyValid`), and everything was cleaned up
   (`cleanupComplete`).
8. **Clean up**: remove the ScaledObject, stop the driver, check the final state, release the lock. The Deployment
   keeps the replica count it has at the end.

If cleanup cannot be proven, the [lock stays held](docs/guides/getting-started.md#release-the-lock-of-a-broken-run) and no
other run can start.

## How P decides

The profile holds two things for each replica count: the highest load that passed every repeat (its confirmed
capacity), and joules per output token for each measured load.

**Constant load.** P decides once, when the measured period starts. It can keep or lower the replica count but
never raises it. A higher count is chosen earlier, before the run starts, if the requested one cannot serve the
load.

**Changing load.** P looks at the request rate every sample. It extrapolates a rising rate by 80 seconds, adds a
margin of 1 request per second, and then compares:

- If exactly this load was measured, the replica count with the lowest joules per token wins.
- Otherwise the smallest count whose confirmed capacity covers the load wins.
- While the rate rises, P does not scale down. While it does not rise, P does not scale up.
- It scales down only if queues are stable and recent latency is within the limits.
- One change finishes before the next one starts.

P never sees the planned load curve. If no allowed replica count covers the expected load, P does not guess: the run
stops with an error. This also happens when more replicas are needed but the rate no longer rises.

The code is in `fixedload_decision.go` and `fixedload_dynamic.go`. Look-ahead, margin and observation window are
settings, see [dynamic load](docs/guides/dynamic-load.md#settings-of-p).

## How energy is counted

- The meter reads the cumulative energy counter of each GPU. It never estimates energy from power or utilization.
- A run counts a GPU from the moment one of the target's Pods holds it until the Pod's container is gone and its
  GPU processes have ended. Loading a model and shutting down are therefore included.
- Samples are two seconds apart, so the exact moment of a change is unknown. The result has a lower and an upper
  bound, and `energyJ` is the middle.
- Output tokens come from the vLLM server counters. A replica that stops hands over its final counters first.
- A missing sample, a counter that goes backwards or a Pod without proof of its end makes the energy result
  invalid. It is reported as invalid and not filled in.

## Limits on what a run can change

- Commands only check their inputs until `--execute` is given. The
  [command reference](docs/reference/commands.md) lists what each command can change.
- A scale request names the Deployment UID and the expected version. If someone else changed the Deployment, the run
  stops.
- The target must have no other HorizontalPodAutoscaler or ScaledObject.
- A new replica receives requests only after its counters were read. A replica that stops first refuses new
  requests, finishes the running ones and writes its final counters.
- Groups Z and P-f also start a watchdog. It restores the original power limit or clock if the run dies, loses its
  Lease or stops reporting.
- Runs only use objects in the target's namespace, and the manifests create no cluster roles. The one read outside it
  is optional: `cpca-meter -metrics-addr` looks up the labels of its node and does without them if it may not.

## Where to find each group

All groups share the coordinator, the driver, the meter and the comparison. This table lists what is specific to
one group.

| Group | Controller (`internal/energyops`) | Scripts | Examples and manifests |
| --- | --- | --- | --- |
| P | `fixedload_admission.go`, `fixedload_decision.go`, `fixedload_dynamic.go` | `energyops-project.py`, `energyops-dynamic-load.py`, `lib/energyops_controller_profile.py` | `project.json`, `benchmark.json` |
| P-f | `fixedload_frequency.go` | `energyops-calibrate-frequency.py`, `lib/energyops_frequency_control.py`, `lib/energyops_sm_clocks.py` | – |
| F | `fixedload_groups.go` | `energyops-run-fixed-load.py` | – |
| K | `fixedload_groups.go` | `lib/energyops_keda.py` | `fixed-load-queue-policy-down30.json`, `fixed-load-keda-metrics.yaml` |
| G | `fixedload_groups.go` | `lib/energyops_gpu_metrics.py`, `energyops-enable-gpu-scrape.py` | `native-gpu-policy.json`, `observability/` |
| V | `fixedload_groups.go` | `lib/energyops_kv_metrics.py`, `energyops-dynamic-baselines.py` | `fixed-load-kv-policy.json` |
| W | `fixedload_groups.go` | `lib/energyops_power_metrics.py` | `fixed-load-power-policy.json` |
| A | `fixedload_aibrix.go`, `fixedload_aibrix_profile.go` | `energyops-aibrix.py`, `lib/energyops_aibrix*.py`, `lib/energyops_aibrix_solver/` | – |
| R | `fixedload_priority.go` | `label-workload-classes.py`, `energyops-prepare-priority.py`, `energyops-priority-deployment.py`, `lib/energyops_priority*.py` | – |
| Z | `fixedload_zeus.go` | `energyops-calibrate-zeus.py`, `lib/energyops_zeus_power.py` | `fixed-load-zeus-policy.pending.json` |

Many files and types carry `fixed-load` in their name, because constant load was supported first. They serve
changing load as well.

## Relation to Aitra Meter

`internal/meter` started from [Aitra Meter](https://github.com/aitra-ai/aitra-meter) at commit `fd7c25f`. The
provider interfaces, the DCGM and vLLM readers and the measurement protocol come from there. This project adds
strict reads that fail instead of falling back, GPU ownership over time, durable evidence and the snapshot API. The
[meter's README](internal/meter/README.md) has the details.

Aitra Meter is not needed at run time. With `-metrics-addr`, `cpca-meter` also exports the `aitra_*` metrics, so
dashboards and alerts made for Aitra Meter work with it. These names stay compatible.

## Adding to it

- **An energy source.** Implement `PerDeviceEnergy` in `internal/meter/provider`. Only sources that report energy
  per GPU can be used, because energy is assigned per GPU.
- **An inference server.** The meter reads servers through `internal/meter/provider/inference`. The benchmark, the
  lifecycle proxy and the queue checks currently support vLLM only, see
  `scripts/lib/energyops_bench/engines.py`.
- **A group.** Add its letter and its validation in `fixedload_groups.go`, its control step in `fixedload_live.go`
  or in the driver, and its entry in the launcher. Every group has to pass the same four criteria.
