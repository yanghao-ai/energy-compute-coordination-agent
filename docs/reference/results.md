# Results

Every run writes its evidence into its own folder. Nothing is overwritten, and failed runs are kept too.

## Did the run pass?

`summary.json` answers this with four separate values. A run counts only if all four are `true`:

| Field | Is `true` if |
| --- | --- |
| `chainPass` | The control worked: the start was steady, every decision was carried out, and nobody else changed the Deployment |
| `sloPass` | The latency limits were met in the whole measured period and in each window of it |
| `energyValid` | Energy and tokens are known without gaps. `energyIssues` lists what is missing |
| `cleanupComplete` | The run left nothing behind: no ScaledObject, no running requests, and the lock is released |

`error` holds the reason if the run stopped early.

## The numbers

| Field in `summary.json` | Meaning |
| --- | --- |
| `energyJ` | Energy of the replicas in joules, the middle of the two limits below |
| `energyLowerJ`, `energyUpperJ` | The real value lies between these two |
| `serverOutputTokens` | Output tokens, counted by vLLM |
| `joulesPerOutputToken` | `energyJ` divided by `serverOutputTokens` |
| `fixedPoolEnergyJ` | Energy of all GPUs that belong to the experiment, used or not |
| `replicaGPUEnergy` | Lower and upper limit of the energy of each GPU while a replica held it |
| `tokenLifecycles` | Tokens of each Pod, with its first and last counter |
| `quality` | Number of requests, success and goodput rates, and 99th percentiles of the latencies in the whole measured period. `rollingPass` tells whether each window met the limits too |
| `decision`, `decisions` | What the controller decided, and why |
| `approvedAt`, `scaleRequestedAt`, `convergedAt` | When a change of the replica count was decided, requested and finished |
| `actions` | Dynamic runs: the same for every change, with the load that led to it |
| `initialReplicasSeen`, `finalReplicas`, `finalReadyReplicas` | Replica counts before, and at the end |
| `t0`, `windowStartedAt`, `windowEndedAt` | The measured period |
| `limitations` | What this result does not prove |

### Which energy counts

`energyJ` counts a GPU from the moment a Pod of the target holds it until its container is gone and its processes have
ended. The time to load a model and to shut it down is included. A GPU without a replica does not count, although an idle
GPU also needs power. Look at `fixedPoolEnergyJ` if the freed GPUs stay powered in your case.

Samples are taken every two seconds, and the tools assume that a value can be up to 12 seconds off. When a replica starts
or stops, the energy from 12 seconds before to 12 seconds after is therefore uncertain. The lower limit leaves it out, the
upper limit takes it in. If no replica starts or stops, both limits are the same.

## Files of a run

| File | Content |
| --- | --- |
| `summary.json` | The result |
| `input.json` | The exact input, with profile, limits, grant and target |
| `requests.jsonl` | One line per request: times, tokens, latency, replica, and the error if there was one |
| `formal-trace-index.jsonl` | The requests that were planned for the measured period. This is what other groups repeat |
| `trace-index.jsonl` | The same for the preparation |
| `formal-boundary.json` | Start and end of the measured period |
| `ledger.db` | SQLite database with every sample, decision and Kubernetes change, in order |
| `preflight.json` | Deployment, Pods and GPUs at the start |
| `entries/`, `exits/`, `gpu-releases/` | One file for each replica that started or stopped: its counters and the proof that its GPU is free |
| `owner.json`, `exit-owner.json` | The processes that ran the experiment, and their entry in the [lock](../guides/getting-started.md#release-the-lock-of-a-broken-run) |
| `visualization.json` | Constant load only: the data for charts |

Some groups add files:

| Group | Files |
| --- | --- |
| K, G, V, W | `native-….json`: the KEDA object, its HPA and their last state |
| G, V, W | `gpu-metric-evidence.json`, `kv-metric-evidence.json`, `power-metric-evidence.json`: the metric values that were checked |
| R | `priority-preflight.json`: the classes |
| Z | `zeus-power/`: the power limits |
| P-f | `frequency-control/`: the clocks |

Next to a folder `NAME` you find `NAME.input.json`, `NAME.progress.jsonl` (the log), `NAME.cli-result.json` (the output of
the controller) and, for dynamic load, `NAME.sources.json` (checksums of the programs and scripts). For a run from a preset
file, they are called `run.input.json`, `progress.jsonl` and so on, in `runs/preparation/NAME/`.

## Comparing groups

### Constant load

`run` with several groups writes one round folder:

| File | Content |
| --- | --- |
| `round.json` | Load, replica counts, groups and program version of this round. They cannot change any more |
| `attempts.json` | Which attempt of each group counts |
| `P/`, `F/`, … | One run each. Repeated attempts are in `attempts/` |
| `plans/` | The checked input of each group |
| `comparison.json`, `comparison-status.json` | The comparison |
| `result.json`, `visualization.json` | Everything that a chart or a report needs, in one file, and only the data for charts |
| `presentation-status.json` | Whether these two files could be written |

The printed table shows the energy and the energy per token of each group, and the difference to P.

### When are two runs comparable?

The tool prints `UNQUALIFIED` instead of a difference unless all of this is true:

- both runs passed all four criteria above;
- they used the same requests, model, image, latency limits, starting replica count and GPUs, and the same program version;
- their measured periods are equally long;
- P is not worse by more than one percentage point in the share of successful requests, nor in the share within the
  latency limits.

`boundary-qualified` means that P needs less energy even in the worst case: with its upper limit against the lower limit of
the other group.

### Changing load

Dynamic runs are compared in the [dashboard](../guides/dynamic-load.md#show-the-runs-in-the-dashboard). It marks which runs
used the same requests, and warns if their conditions differ. Compare only runs with the same requests and conditions.
`energyops-dynamic-baselines.py` also writes `comparison-through-GROUP.json`, with the criteria above.

## What a result does not show

- One round is one measurement. `formalConclusionSupported` is always `false`, because a single run is no statistical
  evidence. Repeat the experiment, also in another order.
- Only the energy of the GPUs is measured. Processors, memory, fans and cooling are not included.
- The answers are not judged. A request counts as successful if vLLM finished it and the answer is not empty. In the
  calibration it must also contain the text of `expectedContains`, if the prompt has one, and have `minOutputTokens`. The
  runs only record this, as `qualityPass` in `requests.jsonl`.
- A result is valid for this model, GPU type, workload and these limits.
