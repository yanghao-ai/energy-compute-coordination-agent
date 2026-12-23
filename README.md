# Energy-Compute Coordination Agent

> Energy-aware scaling for LLM inference on Kubernetes: measure the energy, choose the replica count from the measurements, and check the choice against other policies on the same requests.

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![CI](../../actions/workflows/ci.yml/badge.svg?branch=main&event=push)](../../actions/workflows/ci.yml)

English | [简体中文](README.zh-CN.md)

The Energy-Compute Coordination Agent, CPCA for short, measures how many **joules per output token** a vLLM
service needs at each combination of load and replica count. From these measurements it chooses the replica
count for the current load, within the latency limits you set.

It also answers the question that follows: does this save energy compared with what you could use today? An
experiment driver sends the same requests to the same model under other policies, such as KEDA, a GPU power cap
or a fixed replica count, and records energy, latency and errors for each of them in the same way.

CPCA is part of the Aitra ecosystem. Its meter is built in and extends [Aitra Meter](https://github.com/aitra-ai/aitra-meter).
It needs no other Aitra service and keeps the `aitra_` metric names.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.svg">
  <img src="docs/images/overview-light.svg" width="100%" alt="The driver sends the same requests to a vLLM Deployment under every policy. cpca-meter combines the token counts of vLLM with the GPU energy from DCGM. energyops reads its snapshots and scales the Deployment.">
</picture>

1. **Measure.** `cpca-meter` reads the energy counters of each GPU and the token and queue metrics of each vLLM Pod.
   The records of the kubelet and the container runtime tell which GPU belongs to which Pod. It serves all of this
   as one snapshot and can store the snapshots in SQLite.
2. **Calibrate.** A benchmark freezes your prompts, finds out how many requests per second each replica count can
   serve within the latency limits, and measures joules per token for each load and replica count. The result is a
   profile that you can use again.
3. **Decide.** The controller only uses points that were measured and passed. If the load was measured exactly,
   it takes the replica count with the lowest joules per token. Otherwise it takes the smallest count whose
   confirmed capacity covers the load. Under changing load it first extrapolates a rising request rate and adds a
   safety margin, 1 request per second by default. If no count covers the load, it refuses to act.
4. **Act safely.** Most commands only check their inputs until you approve the action with `--execute`; the
   [command reference](docs/reference/commands.md) names the exceptions. A run is limited to one Deployment, the
   replica counts you allow and a fixed time. A Kubernetes Lease lets only one run control a Deployment at a time.
5. **Compare.** The driver repeats the same requests with another policy and checks that both runs are
   comparable before it reports a difference. The dashboard shows up to four dynamic-load runs side by side.

## Policies

The code calls each policy a group and gives it a letter. These are the six main groups:

| Group | Policy | Replica count set by | Guide |
| --- | --- | --- | --- |
| **P** | CPCA: measured energy and capacity, request rate and its trend | CPCA | [Getting started](docs/guides/getting-started.md), [dynamic load](docs/guides/dynamic-load.md) |
| **K** | KEDA on the number of requests waiting in vLLM | KEDA | [KEDA](docs/guides/keda.md) |
| **W** | KEDA on GPU power | KEDA | [KEDA](docs/guides/keda.md) |
| **A** | AIBrix solver: lowest GPU cost for the observed rate and request lengths | AIBrix solver | [AIBrix](docs/guides/aibrix.md) |
| **R** | vLLM priorities: live requests before batch requests | fixed | [Request priority](docs/guides/priority.md) |
| **Z** | Zeus: a GPU power limit chosen for the request rate | fixed | [GPU power and clocks](docs/guides/gpu-power.md) |

Four more groups help to explain a result:

| Group | Policy | Replica count set by | Guide |
| --- | --- | --- | --- |
| **F** | nothing changes; the plain baseline | fixed | [Getting started](docs/guides/getting-started.md) |
| **G** | KEDA on GPU utilization | KEDA | [KEDA](docs/guides/keda.md) |
| **V** | KEDA on KV-cache usage | KEDA | [KEDA](docs/guides/keda.md) |
| **P-f** | as P, and also sets a measured GPU clock | CPCA | [GPU power and clocks](docs/guides/gpu-power.md) |

P and P-f are this project's own controller. The others are baselines, built with the original KEDA, AIBrix,
Zeus and vLLM components.

## Try it without a GPU

The dashboard runs on sample data. It needs Node.js 22.18 or newer:

```bash
cd showcase-dashboard
npm ci
npm run sample                 # writes sample/dynamic.json
cp .env.example .env.local     # set ENERGYOPS_DYNAMIC_DATA_FILE to the absolute path of that file
npm run dev                    # http://localhost:3504
```

The sample numbers are invented. They only show what the charts look like.

## Run it on a GPU node

You need:

- a Linux node with NVIDIA GPUs in a Kubernetes cluster, and root access to that node;
- Docker or containerd as the container runtime, and the NVIDIA device plugin;
- Go 1.26 and Python 3.10 or newer to build and run the tools;
- KEDA in the cluster, for groups K, G, V and W only.

Then:

1. [Deploy the model and the GPU metrics](deploy/energyops/README.md).
2. Follow [getting started](docs/guides/getting-started.md): calibrate the model, run P against the fixed and the
   KEDA baseline, and compare the results.

One command leads through the whole experiment:

```bash
project() { python3 scripts/energyops-project.py --project my-project/project.json "$@"; }

project doctor                # are all tools installed?
project prepare               # freeze the prompts
project plan                  # check the benchmark; sends nothing
project calibrate --execute   # measure capacity and energy
project analyze               # recalculate the results from the raw files
project profile               # write the profile for the controller

project run --group P --qps 5 --replicas 2 --allowed-replicas 1 2            # check only
project run --group P --qps 5 --replicas 2 --allowed-replicas 1 2 --execute  # run
```

The guide explains the files these commands need and one step between the calibration and the first run.

The calibration takes time: it measures each load for three minutes, three times, for every replica count. The
example configuration stops after five hours at the latest.

## Status and limits

This is an early version (0.x). Commands and file formats can still change.

- **This repository does not contain results from real GPUs yet.** This version was checked with automated tests and
  on a simulated GPU node. The documentation therefore does not say how much energy CPCA saves. Measure it on
  your own hardware.
- **It is an experiment system.** The controller works for the length of a run that you start. It is not an
  operator that scales a service around the clock.
- It supports vLLM on one node, with one whole NVIDIA GPU per replica. MIG, shared GPUs and replicas with several
  GPUs are not supported.
- A profile is valid for the model, image, GPU type, workload and latency limits it was measured with. The
  controller refuses to use it for anything else.
- Energy means GPU energy. CPU, memory and cooling are not included.
- One comparison is one sequence of runs. It describes what was measured and is not statistical evidence. Repeat
  it before you draw conclusions.

The [roadmap](ROADMAP.md) lists ideas for later versions.

## Documentation

| Document | Content |
| --- | --- |
| [Deployment](deploy/energyops/README.md) | Model, GPU metrics and Prometheus manifests |
| [Getting started](docs/guides/getting-started.md) | From a deployed model to the first comparison |
| [Calibration](docs/guides/calibration.md) | Capacity search, energy matrix, reusing a profile |
| [Dynamic load](docs/guides/dynamic-load.md) | Changing request rates, replays, the dashboard |
| [KEDA](docs/guides/keda.md), [AIBrix](docs/guides/aibrix.md), [request priority](docs/guides/priority.md), [GPU power and clocks](docs/guides/gpu-power.md) | The other groups |
| [Configuration](docs/reference/configuration.md) | Every field of the project, benchmark and meter files |
| [Commands](docs/reference/commands.md) | What each command does and what it can change |
| [Results](docs/reference/results.md) | Output files, pass criteria, how energy is counted |
| [Meter](docs/reference/meter.md) | HTTP API and Prometheus metrics |
| [Architecture](ARCHITECTURE.md) | Components, one run step by step, where to find each group in the code |
| [Changelog](CHANGELOG.md) | Changes per version |

## Repository layout

```
cmd/                  energyops, cpca-meter and cpca-observe
internal/energyops/   decisions, run coordinator, Kubernetes access
internal/calibration/ types and checks for calibration evidence
internal/meter/       the meter, extended from Aitra Meter
scripts/              command-line tools, load generator, experiment driver
deploy/energyops/     Kubernetes manifests
examples/energyops/   configuration files to copy
showcase-dashboard/   web dashboard for finished runs
docs/                 guides and reference
```

## Contributing

Bug reports, questions and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) explains how to build,
test and sign off a change. Please report security problems as described in [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE). [NOTICE](NOTICE) lists the parts that come from other projects.
