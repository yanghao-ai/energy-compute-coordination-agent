# Commands

Every command prints its options with `--help` (`-h` for the Go programs). This page shows what each one is for and what
it can change.

## What can change something

Commands that send load, scale or change a GPU need `--execute`, or `-execute` for the Go programs. Without it, most of
them only check their input. `calibrate`, `energyops-k8s-capacity.py` and `--execute-plan` refuse to start.

These are the exceptions; they act at once:

| Command | Effect |
| --- | --- |
| `energyops-run-dynamic.py --group …` | Runs the group. Use `--check` to only validate |
| `energyops-run-dynamic.py --recover …` | Restores the Deployment after a broken run of group R |
| `energyops-loadgen.py`, `energyops-qa-capacity.py` | Send requests to the address you give them |

`energyops-enable-gpu-scrape.py` changes the Prometheus configuration only with `--apply`. `energyops-project.py`
changes `project.json` only with `gpu-confirm --accept`; a copy of the old file is kept.

No command overwrites results of a run. If an output path exists, the command stops. Only
`energyops-export-dynamic-dashboard.py` and `energyops-export-fixed-load.py` replace their own export, which they can
always create again.

**Exit codes:** 0 means success. 1 means that an input was refused or something failed. 2 means that the measurement
ended, but not everything passed, or that an option was wrong. 130 means that you stopped it. `run` also ends with 0 if
the comparison is `UNQUALIFIED`, so read the table.

## Project tool

`scripts/energyops-project.py --project my-project/project.json COMMAND` covers the calibration and constant load. See
[getting started](../guides/getting-started.md).

| Command | What it does | Contacts |
| --- | --- | --- |
| `doctor` | Checks that all tools are installed | nothing |
| `prepare` | Counts the tokens of your prompts and freezes them | nothing |
| `plan` | Checks `benchmark.json` and shows what will be measured | nothing |
| `calibrate --execute` | Measures capacity and energy | model, meter |
| `analyze` | Recalculates all results from the raw files | nothing |
| `profile` | Writes the profile for the controller | nothing |
| `binding-baseline --output FILE` | Records the hardware of the calibrated Pods | cluster (reads), node |
| `run --group … --qps … --replicas …` | Runs one or more groups under constant load | cluster, and with `--execute` model and meter |
| `bind --qps … --replicas …` | Writes `live.json`, the input for dynamic load | cluster (reads), node |
| `export --round DIR --output FILE` | Collects the results of a round in one file | nothing |
| `gpu-candidates`, `gpu-confirm` | Use a profile on [other GPUs of the same type](../guides/calibration.md#use-a-profile-with-new-pods) | cluster (reads), node |

`run` without `--execute` also contacts the cluster: it proves that the running Pods match the profile.

## Dynamic load

| Script | What it does |
| --- | --- |
| `energyops-dynamic-load.py` | One run of P with a changing request rate. Also writes the input that repeats an earlier run |
| `energyops-dynamic-baselines.py` | Repeats a run of P with F, K and V |
| `energyops-run-dynamic.py` | Runs a prepared group (P, A, K, W, Z or R) from a preset file |
| `energyops-export-dynamic-dashboard.py` | Collects finished runs in one file for the dashboard. `--watch` keeps it up to date |

See [dynamic load](../guides/dynamic-load.md).

## Groups with their own preparation

| Script | Group | What it does |
| --- | --- | --- |
| `energyops-enable-gpu-scrape.py` | G, V, W | Adds GPU metrics to the experiment's Prometheus |
| `energyops-aibrix.py` | A | Measures the throughput profile, runs the group, and tries the solver offline |
| `label-workload-classes.py` | R | Splits the requests into live and batch |
| `energyops-prepare-priority.py` | R | Creates the input of the group |
| `energyops-priority-deployment.py` | R | Changes the Deployment to priority scheduling and back. The launcher does this for you |
| `energyops-calibrate-zeus.py` | Z | Measures several power limits |
| `energyops-calibrate-frequency.py` | P-f | Measures several GPU clocks |

See [KEDA](../guides/keda.md), [AIBrix](../guides/aibrix.md), [request priority](../guides/priority.md) and
[GPU power and clocks](../guides/gpu-power.md).

## Quick capacity scans

These need neither a meter nor a profile. They help to choose `minQPS` and `maxQPS` before a calibration.

| Script | What it does |
| --- | --- |
| `energyops-qa-capacity.py` | Sends the frozen prompts to one or two model containers in Docker, at the rates you give |
| `energyops-k8s-capacity.py` | The same for a Deployment with two replicas, with one and with two of them. Needs the settings recorded by the other scan, and a Deployment with the same image, arguments, CPU limit and memory limit as the container of that scan |
| `energyops-loadgen.py` | Sends the requests of a [trace file](../../examples/energyops/trace.jsonl) to `/v1/completions` of any server with the OpenAI API. Records every request if you give `--output-dir` |

All three take their latency limits as options; see `--help`.

## Building blocks

The tools above call these. You need them only for your own scripts.

| Command | What it does |
| --- | --- |
| `energyops fixed-load-profile-import` | Checks an exported calibration and writes the controller's profile |
| `energyops fixed-load-profile` | Checks and prints a profile |
| `energyops fixed-load-admit` | Answers whether a load is covered, and with how many replicas |
| `energyops fixed-load-bind` | Proves that the running Deployment matches the profile. Only reads |
| `energyops fixed-load-live` | Checks one run. With `-execute` it runs it |
| `energyops fixed-load-decide-meter` | Calculates one decision of P from a saved profile, request and meter evidence |
| `energyops-benchmark.py` | The calibration behind `prepare`, `plan`, `calibrate` and `analyze` |
| `energyops-run-fixed-load.py` | The runner behind `run` |
| `energyops-compare-groups.py --fixed-load` | Compares the `summary.json` files of several runs |
| `energyops-export-fixed-load.py` | Writes the charts and the export of a round again from its files |
| `energyops-release.py` | Builds a release folder from the files known to git, the programs and the license texts of the Go modules in them |

`energyops-fixed-load.py` is started by the controller, and `energyops-vllm-lifecycle.py` runs in the model container.
Neither is meant to be called by hand.

## Meter

| Command | What it does |
| --- | --- |
| `cpca-meter -config meter.json` | Runs the meter. `-check` only validates the file |
| `cpca-observe` | Reads and checks one snapshot from a running meter |

See [Meter](meter.md).
