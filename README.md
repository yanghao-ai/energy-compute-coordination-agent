# Energy-Compute Coordination Agent

> Runs an LLM service on the replica count that its own measurements show to be the most energy-efficient, and tests that choice against eight other policies.

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![CI](https://github.com/aitra-ai/energy-compute-coordination-agent/actions/workflows/ci.yml/badge.svg)](https://github.com/aitra-ai/energy-compute-coordination-agent/actions/workflows/ci.yml)

English | [简体中文](README.zh-CN.md)

The Energy-Compute Coordination Agent, CPCA for short, measures how many **joules per output token** a vLLM
service needs at each combination of load and replica count. From these measurements it chooses the replica
count for the current load, within the latency limits you set.

It also answers the question that follows: does this save energy compared with what you could use today? An
experiment driver sends the same requests to the same model under other policies, such as KEDA, a GPU power cap
or a fixed replica count, and records energy, latency and errors for each of them in the same way.

CPCA is part of the Aitra ecosystem. Its meter extends [Aitra Meter](https://github.com/aitra-ai/aitra-meter).

## How it works

```
                    the same requests for every policy
                                   │
                                   ▼
 ┌──────────────────────┐   scale   ┌──────────────────────────┐
 │ energyops            │ ────────► │ Deployment with vLLM     │
 │ runs one policy      │           │ one GPU per replica      │
 └──────────▲───────────┘           └────────────┬─────────────┘
            │ snapshots                          │ tokens, queues
            │                                    ▼
 ┌──────────┴───────────┐  energy   ┌──────────────────────────┐
 │ cpca-meter           │ ◄──────── │ DCGM exporter            │
 │ joules per token     │           │ kubelet GPU assignments  │
 └──────────────────────┘           └──────────────────────────┘
```

1. **Measure.** `cpca-meter` reads the energy counters of each GPU and the token counters of each vLLM Pod, and
   uses the kubelet's records to tell which GPU belongs to which Pod.
2. **Calibrate.** A benchmark finds out how many requests per second each replica count can serve within the
   latency limits, and measures joules per token for each load and replica count.
3. **Decide.** The controller only uses points that were measured and passed. If the load was measured exactly,
   it takes the replica count with the lowest joules per token. Otherwise it takes the smallest count whose
   confirmed capacity covers the load. If no count covers the load, it refuses to act.
4. **Compare.** The driver repeats the same requests with another policy and checks that both runs are
   comparable before it reports a difference.

Most commands only check their inputs until you add `--execute`. The [command reference](docs/reference/commands.md)
names the exceptions.

## Policies

The code calls each policy a group and gives it a letter.

| Group | Replica count | Decides by | Guide |
| --- | --- | --- | --- |
| **P** | CPCA | measured energy and capacity, request rate and its trend | [Getting started](docs/guides/getting-started.md), [dynamic load](docs/guides/dynamic-load.md) |
| **P-f** | CPCA | as P, and also sets a measured GPU clock | [GPU power and clocks](docs/guides/gpu-power.md) |
| **F** | fixed | nothing; the plain baseline | [Getting started](docs/guides/getting-started.md) |
| **K** | KEDA | requests waiting in the vLLM queue | [KEDA](docs/guides/keda.md) |
| **G** | KEDA | GPU utilization | [KEDA](docs/guides/keda.md) |
| **V** | KEDA | KV-cache usage | [KEDA](docs/guides/keda.md) |
| **W** | KEDA | GPU power draw | [KEDA](docs/guides/keda.md) |
| **A** | AIBrix solver | lowest GPU cost for the observed rate and request lengths | [AIBrix](docs/guides/aibrix.md) |
| **R** | fixed | serves live requests before batch requests | [Request priority](docs/guides/priority.md) |
| **Z** | fixed | Zeus picks a GPU power limit for the request rate | [GPU power and clocks](docs/guides/gpu-power.md) |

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

The calibration takes time: it measures each load for three minutes, three times, for every replica count. The
example configuration stops after five hours at the latest.

## Status and limits

This is an early version (0.x). Commands and file formats can still change.

- **There are no results from real GPUs yet.** This version was checked with automated tests and on a simulated GPU
  node. This repository therefore does not say how much energy CPCA saves. Measure it on your own hardware.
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
