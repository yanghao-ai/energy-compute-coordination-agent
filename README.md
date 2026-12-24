# Compute-Power Coordination Agent (Aitra CPCA)

> Closed-loop compute-power coordination for LLM inference on Kubernetes: measure energy per output token (`J/token`), scale GPU replicas within latency SLO bounds using measured efficiency profiles, and benchmark fairly against mainstream policies on the exact same request trace.

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![CI](https://github.com/yanghao-ai/energy-compute-coordination-agent/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/yanghao-ai/energy-compute-coordination-agent/actions/workflows/ci.yml)

English | [简体中文](README.zh-CN.md)

## Why CPCA

Production LLM inference workloads (such as vLLM) exhibit strong peak-to-trough traffic swings. Static peak GPU provisioning wastes substantial idle power during off-peak periods, while conventional queue- or utilization-based autoscalers optimize only for compute metrics without observing actual energy consumption—making it difficult to balance **energy efficiency** and **latency SLOs**.

The **Compute-Power Coordination Agent (CPCA)** brings **energy per effective output (`J/token`)** directly into the Kubernetes inference control loop:

- **Attributable energy metering**: Attributes physical GPU energy accurately to each vLLM Pod and its output tokens, bridging power consumption with effective inference output.
- **SLO-bounded efficiency decisions**: Uses offline-calibrated `(QPS, replicas)` profiles and online load trends to pick the GPU replica count with the lowest `J/token` within your latency limits.
- **Fair same-trace benchmarking**: Replays frozen prompts and identical Poisson request traces across CPCA, KEDA, AIBrix, Zeus, and vLLM priority baselines so energy savings and SLO compliance can be audited side by side in the dashboard.

CPCA is part of the Aitra ecosystem. Its built-in meter (`cpca-meter`) extends [Aitra Meter](https://github.com/aitra-ai/aitra-meter), preserves the `aitra_` metric naming convention, and runs standalone without requiring any other Aitra service.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.svg">
  <img src="docs/images/overview-light.svg" width="100%" alt="The driver sends the same requests to a vLLM Deployment under every policy. cpca-meter combines the token counts of vLLM with the GPU energy from DCGM. energyops reads its snapshots and scales the Deployment.">
</picture>

The system operates across three stages—**Offline Calibration → Online Closed Loop → Same-Trace Verification**:

1. **Offline calibration (calibrate once, reuse safely)**<br>
   Freezes your prompt set, searches the maximum request rate each replica count can sustain within latency SLOs, measures `J/token` across `(QPS, replicas)` combinations, and seals the result as a reusable efficiency profile.
2. **Online coordination loop (Measure → Decide → Act safely)**
   - **Measure & attribute (`cpca-meter`)**: Collects physical GPU energy counters (DCGM) alongside vLLM output tokens and queue depth, correlates `kubelet / CRI` device records for `Pod ↔ GPU` attribution, and serves unified `J/token` snapshots.
   - **Dynamic efficiency decision (`energyops`)**: Uses only measured, passing profile points. Under rising load, it extrapolates the request-rate trend and adds a safety margin (+1 QPS by default), selecting the lowest-`J/token` replica count that satisfies SLOs—and refusing to act if no count can cover the load.
   - **Safety gate & actuation**: Commands default to dry-run validation until explicitly approved with `--execute`. Every run is scoped to a single target Deployment, allowed replica bounds, and a fixed duration, protected by a Kubernetes Lease and verified for Pod readiness and GPU release.
3. **Same-trace comparison & dashboard audit**<br>
   The replay driver runs each policy sequentially against the same trace, validates comparability and four independent audit gates (chain, SLO, energy metering, cleanup), and displays up to four dynamic-load runs side by side in the showcase dashboard.

## Policies

Each policy is assigned a group letter spanning three coordination dimensions—**compute orchestration, power steering, and workload priority**—all directly comparable in the dashboard:

| Group | Policy | Coordination dimension | Replica count set by | Guide |
| --- | --- | --- | --- | --- |
| **P** | **CPCA**: scales dynamically using measured `J/token` profiles, request rate, and trend | Compute orchestration (this project) | CPCA | [Getting started](docs/guides/getting-started.md), [dynamic load](docs/guides/dynamic-load.md) |
| **A** | **AIBrix solver**: minimizes GPU cost for observed request rate and lengths | Compute orchestration (baseline) | AIBrix solver | [AIBrix](docs/guides/aibrix.md) |
| **K** | **KEDA (queue)**: scales on waiting requests in vLLM | Compute orchestration (baseline) | KEDA | [KEDA](docs/guides/keda.md) |
| **W** | **KEDA (power)**: scales on real-time GPU power | Compute orchestration (baseline) | KEDA | [KEDA](docs/guides/keda.md) |
| **Z** | **Zeus**: sets a GPU power cap for the observed request rate | Power steering (baseline) | Fixed | [GPU power and clocks](docs/guides/gpu-power.md) |
| **R** | **vLLM priority**: prioritizes live requests over batch requests | Workload priority (baseline) | Fixed | [Request priority](docs/guides/priority.md) |

**P** is this project's own controller; all other groups are baselines built with upstream KEDA, AIBrix, Zeus, and vLLM components.

Four more groups help to explain the results: **F** (nothing changes; the plain baseline), **G** (KEDA on GPU utilization), **V** (KEDA on KV cache usage), and **P-f** (P plus a measured GPU clock). See [Getting started](docs/guides/getting-started.md), [KEDA](docs/guides/keda.md), and [GPU power and clocks](docs/guides/gpu-power.md).

## Try the dashboard without a GPU

The showcase dashboard runs locally on sample data (requires Node.js 22.18 or newer):

```bash
cd showcase-dashboard
npm ci
npm run sample                 # writes sample/dynamic.json
cp .env.example .env.local     # set ENERGYOPS_DYNAMIC_DATA_FILE to the absolute path of that file
npm run dev                    # http://localhost:3504
```

> Sample numbers are synthetic and only illustrate dashboard charts and interactions.

## Run on a GPU node

### Prerequisites

- A Linux node with NVIDIA GPUs in a Kubernetes cluster, with root access to the node;
- Docker or containerd as the container runtime, plus the NVIDIA Device Plugin;
- Go 1.26 and Python 3.10+ to build and run the tooling;
- KEDA installed in the cluster (required for the KEDA groups **K**, **W**, **G**, and **V** only).

### Steps

1. Follow [Deployment](deploy/energyops/README.md) to deploy the vLLM model and GPU metrics.
2. Follow [Getting started](docs/guides/getting-started.md) to calibrate the model and run policy comparisons:

```bash
project() { python3 scripts/energyops-project.py --project my-project/project.json "$@"; }

project doctor                # verify required tools
project prepare               # freeze prompts
project plan                  # validate benchmark plan without sending traffic
project calibrate --execute   # measure capacity and J/token energy matrix
project analyze               # recalculate summaries from raw recordings
project profile               # generate the controller efficiency profile

project run --group P --qps 5 --replicas 2 --allowed-replicas 1 2            # dry-run check
project run --group P --qps 5 --replicas 2 --allowed-replicas 1 2 --execute  # execute run
```

> Offline calibration repeats each `(QPS, replicas)` point three times for three minutes each (capped at five hours in the example config); once sealed, the profile can be reused across runs under the same environment.

## Status and limits

This is an early open-source release (0.x); commands and configuration schemas may still evolve:

- **Experiment system scope**: The controller manages the lifecycle of a bounded experiment run rather than acting as a 24/7 cluster Operator.
- **Single-node whole-GPU support**: Supports vLLM on a single node with one dedicated NVIDIA GPU per replica; MIG, shared GPUs, and multi-GPU replicas are not yet supported.
- **Strict profile binding**: A profile is valid only for the exact model, image, GPU model, workload, and latency SLO it was measured with; the controller refuses mismatched profiles.
- **Energy boundary**: Energy refers to physical GPU energy only and excludes CPU, host memory, and cooling overhead.
- **Repeatability**: A single comparison reflects one sequence of runs; repeat experiments before drawing statistical conclusions.

See [ROADMAP.md](ROADMAP.md) for planned improvements.

## Documentation

| Document | Content |
| --- | --- |
| [Deployment](deploy/energyops/README.md) | Model, GPU metrics, and Prometheus manifests |
| [Getting started](docs/guides/getting-started.md) | From a deployed model to the first comparison |
| [Calibration](docs/guides/calibration.md) | Capacity search, energy matrix, and profile reuse |
| [Dynamic load](docs/guides/dynamic-load.md) | Changing request rates, trace replays, and dashboard |
| [KEDA](docs/guides/keda.md), [AIBrix](docs/guides/aibrix.md), [request priority](docs/guides/priority.md), [GPU power and clocks](docs/guides/gpu-power.md) | Baseline policy guides |
| [Configuration](docs/reference/configuration.md) | All project, benchmark, and meter configuration fields |
| [Commands](docs/reference/commands.md) | What each command does and what it can modify |
| [Results](docs/reference/results.md) | Output artifacts, pass criteria, and energy accounting |
| [Meter](docs/reference/meter.md) | HTTP snapshot API and Prometheus metrics |
| [Architecture](ARCHITECTURE.md) | Components, step-by-step run flow, and code locations |
| [Changelog](CHANGELOG.md) | Changes per release |

## Repository layout

```
cmd/                  energyops, cpca-meter, and cpca-observe entrypoints
internal/energyops/   decisions, run coordinator, and Kubernetes access
internal/calibration/ calibration evidence types and validation
internal/meter/       energy meter extended from Aitra Meter
scripts/              CLI tools, load generator, and experiment driver
deploy/energyops/     Kubernetes manifests
examples/energyops/   copy-ready configuration files
showcase-dashboard/   web dashboard for finished runs
docs/                 guides and reference documentation
```

## Contributing

Bug reports, questions, and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for build, test, and sign-off instructions, and [SECURITY.md](SECURITY.md) for security disclosures.

## License

[Apache License 2.0](LICENSE). Third-party notices are listed in [NOTICE](NOTICE).
