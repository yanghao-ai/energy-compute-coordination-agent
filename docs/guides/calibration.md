# Calibration

Calibration measures two things for each replica count:

- its **capacity**: how many requests per second it can serve within the latency limits;
- its **energy per output token** at each load.

The controller decides only from these measurements. Calibrate again when you change the model, the image, the GPU
type, the kind of prompts, the token limits or the latency limits.

[Getting started](getting-started.md) shows the commands. This page explains the settings in `benchmark.json`, the
results, and how to keep using a profile after the Pods have changed.

## What is measured

A **point** is one replica count at one load. The load is the total for all replicas, in requests per second.

Each point is measured three times. One repeat sends some warm-up requests, waits until all queues are empty, sends
requests at random (Poisson) intervals for 180 seconds, and waits until the last one is finished. Repeats use
different request sequences, but all replica counts get the same three.

Each repeat gets one of these results:

| Result | Meaning |
| --- | --- |
| `pass` | All latency limits were met, and the queues did not grow |
| `rejected` | A limit was missed, or the queues kept growing |
| `inconclusive` | The limits were met, but the queue data do not show clearly whether the queues grow |
| `invalid` | The measurement itself failed, for example because of a missing sample. The calibration prints the reason and stops |

The latency limits apply to the whole 180 seconds and also to every 60-second window in it. A point passes only if all
three repeats pass, and it is rejected only if all three are rejected.

## How the capacity is found

1. **One replica.** The load rises in coarse steps until it is rejected. Then the range between the highest passed and
   the lowest rejected load is halved until it is small enough.
2. **More replicas.** The search for *n* replicas starts at *n* times the result of one replica. From there it moves
   up or down in small steps until it has a passed and a rejected load next to each other. The multiple is only a
   starting point; every replica count is measured.
3. **Energy matrix.** All loads that were used in the search are now measured for the other replica counts too, unless
   the load is above their capacity. Points that already have three good repeats are not measured again.

The highest passed load is the confirmed capacity. It is a result for this workload and these limits, not the absolute
maximum of the GPU.

## Settings

All settings are in `benchmark.json`. The [configuration reference](../reference/configuration.md#benchmarkjson)
lists the remaining fields.

### `capacitySearch`

| Field | Meaning |
| --- | --- |
| `minQPS`, `maxQPS` | Hard limits. No load outside them is ever sent. `maxQPS` must be more than all replicas together can serve, otherwise the capacity stays unknown |
| `coarseStepQPS` | Size of the first steps for one replica |
| `resolutionQPS` | Largest accepted gap between the passed and the rejected load, and the step size for more replicas |
| `maxTrialsPerLayout` | Highest number of loads per replica count |
| `budgetSeconds` | Longest duration of the whole calibration |
| `strategy` | `single-replica-scaled` works as described above. `independent`, the default, searches every replica count from `minQPS` upwards |
| `exploreAroundPrediction` | Move up and down from the starting point, in steps of `resolutionQPS`. Also needs `expandBeyondPrediction`. Leave both on |
| `expansionStepQPS` | Only without `exploreAroundPrediction`: size of the steps above the expected range, 1 by default |
| `verifyAdjacent` | Also prove that a load which *n* replicas cannot serve is served by *n* + 1 |
| `reuseFrom` | Folder of an earlier, finished run whose points are taken over instead of measured again. All settings except `exploreAroundPrediction` must be the same |

### `energyMatrix`

`additionalQPS` lists more loads to measure in increasing order, for example the low load at night. They must be between
`minQPS` and `maxQPS`. The controller can only compare the energy of two replica counts at a load that was measured for both, so
include the loads you care about.

### `protocol`

| Field | Default | Meaning |
| --- | --- | --- |
| `measurementSeconds` | 180 | Duration of one repeat: at least 60, and a multiple of 30, because the queues are judged in blocks of 30 seconds |
| `repeats` | 3 | Repeats per point, at least 2 |
| `warmupRequests` | 200 | Warm-up requests before each repeat, sent one after another |
| `settleSeconds` | 30 | How long the queues must stay empty after the warm-up. Less than `drainSeconds` |
| `drainSeconds` | 60 | Longest wait for the last requests. At least `requestTimeoutSeconds` |
| `requestTimeoutSeconds` | 60 | Longest duration of one request |
| `sampleSeconds`, `maxSampleGapSeconds` | 2, 5 | Interval between two meter readings, and the longest gap that is accepted. Do not sample less often than every 3 seconds: each block of 30 seconds needs 10 readings |
| `maxReadSkewSeconds` | 2 | Longest duration of one reading |
| `maxInflight` | 4096 | Most requests at the same time |
| `maxQueue` | 128 | Most waiting requests in one replica. The example uses 1024, see [below](#if-a-measurement-is-invalid) |
| `maxSendLagMs` | 1000 | Longest delay between the planned and the real start of a request |
| `maxTemperatureC` | 80 | Stop when a GPU reaches this temperature. Raise it for GPUs that normally run near 80 °C. The calibration knows the temperature only if the exporter reports `DCGM_FI_DEV_GPU_TEMP`, as it does by default |
| `maxCells`, `maxRequestsPerCell` | 100, 100000 | Upper limits for the number of repeats, and for the requests in one repeat |

### `slo`

| Field | Default | Meaning |
| --- | --- | --- |
| `ttftP99MaxMs` | 2000 | 99th percentile of the time to the first token |
| `tpotP99MaxMs` | 100 | 99th percentile of the time per further token |
| `minCompletionRate` | 0.99 | Share of requests that must succeed |
| `minGoodputRate` | 0.95 | Share of requests that must each meet both latency limits |
| `windowSeconds`, `stepSeconds` | 60, 30 | Length of the windows, and the distance between them |
| `minRequests` | 100 | Fewest requests in a window. With 60-second windows, loads below about 2 requests per second cannot pass |

## How long it takes

```
one repeat = warmupRequests × duration of one request + settleSeconds + measurementSeconds + time to finish
one point  = repeats × one repeat
```

With 200 warm-up requests of two seconds each, one repeat takes about ten minutes and one point half an hour. Five
hours are then enough for about ten points. If that is too few:

- narrow `minQPS` and `maxQPS` to the range you expect;
- use a coarser `resolutionQPS`;
- send fewer warm-up requests, as long as the engine is warm when the measurement starts;
- raise `budgetSeconds`.

`plan` checks that `maxCells` covers the worst case. For *L* replica counts, *T* `maxTrialsPerLayout`, *A* additional
loads and *R* repeats, it must be at least `(L×T + L×(L×T + A)) × R`. `verifyAdjacent` adds `2×(L − 1) × R`.

## Which GPUs are counted

`energyScope` in each layout decides which GPUs the energy per token includes. All layouts must use the same value.

| Value | GPUs | Use it when |
| --- | --- | --- |
| `resident-active-fixed-pool` | All GPUs in `gpuUUIDs`, also those without load | Idle GPUs stay powered and loaded with the model, and you want to count them |
| `layout-gpus` | Only the GPUs of the replicas that serve | A GPU that is no longer needed is given back |

With `layout-gpus`, list exactly one GPU per replica: the one that this layout's Pod uses.

## Read the results

The files are in `runs/calibration`. Every file is listed with its SHA-256 in `checksums.json`.

| File | Content |
| --- | --- |
| `energy-matrix.csv` | Energy per output token for each load and replica count |
| `profile.json` | Capacity of each replica count, with all loads that were tried |
| `energy-profile.json` | Energy of every point, with the reason if it is not valid |
| `search.json` | The order in which the search ran |
| `NAME.json`, `NAME-trace.json` | Requests, samples and result of one repeat, and the requests that were planned. The second file contains the prompts |
| `plan.json`, `sources.json` | Settings, and the checksums of the analysis code |
| `interrupted.json` | Only if the calibration was interrupted. The results are then incomplete |

A cell in the CSV file is a number of joules per token, or one of these:

| Cell | Meaning |
| --- | --- |
| `out of capacity` | At or above the lowest rejected load |
| `capacity unconfirmed` | Between the highest passed and the lowest rejected load, or the capacity was not found |
| `SLO or queue rejected`, `inconclusive`, `invalid`, `not run` | The result of the measurement |

The status of each replica count is in `capacity` in `profile.json`:

| Status | Meaning |
| --- | --- |
| `bracket-confirmed` | Done: a passed and a rejected load, close enough to each other |
| `inconclusive` | The repeats of a load gave mixed results, and no other load is left to decide. For one replica the search ends at the first such load, and the other counts are not searched. Use other steps or a longer `measurementSeconds` |
| `search-ceiling-passed` | Even `maxQPS` passed. Raise it |
| `minimum-rejected` | Even `minQPS` was rejected. Lower it |
| `trial-budget-exhausted`, `time-budget-exhausted` | `maxTrialsPerLayout` or `budgetSeconds` was reached |
| `single-replica-unconfirmed` | Not searched, because the capacity of one replica was not found |
| `predicted-range-unconfirmed`, `predicted-range-outside-user-bounds` | Only without `exploreAroundPrediction`: the capacity is outside the expected range, or the range is outside `minQPS` and `maxQPS` |
| `invalid`, `not-run` | A measurement failed, or an earlier one stopped the calibration |

**Energy per token** is the energy of all three repeats divided by their output tokens. The energy of a repeat runs from
the empty queues before the first request to the empty queues after the last one. Warm-up is not included. Points
that did not pass have no energy value.

## If the result is incomplete

`calibrate` ends with exit code 2 if a capacity or a cell of the matrix is missing. The measured points are still good:

- `project profile` exports every replica count whose status is `bracket-confirmed` or `inconclusive`, with its highest
  passed load as the capacity. Only a calibration without any such count is refused.
- To measure again, change the settings and use new folders: a calibration never writes into an existing one. Set
  `paths.calibration` and `paths.profile` in `project.json`, for example to `runs/calibration-2` and
  `profiles/controller-2.json`.

`analyze` and `profile` recalculate everything from the raw files. They refuse to do so with a different version of the
analysis code, so keep the version of this repository that you calibrated with.

### If a measurement is invalid

An invalid measurement stops the calibration, because the following ones would probably fail too. The reason is printed
and stored under `errors` in the file of the measurement. The most common ones:

| Reason | What to do |
| --- | --- |
| `queue safety limit` | More than `maxQueue` requests were waiting: the load was far above the capacity. Raise `maxQueue`, or lower `coarseStepQPS` so that the search does not jump that far |
| `inflight or send-lag safety limit` | The load generator could not keep up. Use a machine with more free CPU, or raise the limit |
| `GPU temperature safety limit` | A GPU reached `maxTemperatureC`. Check the cooling |
| `cpca-meter refused the snapshot: …` | The meter refused three times in a row. The rest of the message is its own reason, for example an exporter that does not answer. `excessive acquisition interval` means that reading all sources took too long, often because the node is overloaded |
| `incomplete telemetry coverage or excessive sample gap` | Two samples were more than `maxSampleGapSeconds` apart. Often a result of one of the other reasons |
| `deployment must be idle before warmup`, `warmup queues did not settle within bounded drain` | Something else sends requests to the model |

## Use a profile with new Pods

A profile belongs to the Pods it was measured on. Kubernetes replaces Pods when a replica count changes, when a node
restarts or when you change the Deployment. The controller accepts new Pods only if they are proven to be equivalent.

### The same GPUs

Record a **baseline** right after the calibration, while the calibrated Pods are still running and idle:

```bash
project binding-baseline --qps 5 --replicas 2 --output state/binding-baseline.json
```

`project` is the shortcut from [getting started](getting-started.md#4-calibrate). Then set this field under
`environment` in `project.json`:

```json
"rebindingBaseline": "state/binding-baseline.json"
```

From now on, each new round compares the running Pods with this baseline. It accepts new Pods, a longer
`ENERGYOPS_EXIT_TIMEOUT_SECONDS` and a longer `terminationGracePeriodSeconds`. The node, the GPUs with their driver,
power limits and clocks, the image, the vLLM arguments and the mounted ConfigMaps must be the same.

### Other GPUs of the same type

If the node has more GPUs of the same type, replicas may move to them. This needs a baseline and a calibration with
the energy scope `layout-gpus`. All these GPUs must be in `ALLOWED_GPU_UUIDS` of the
[deployment settings](../../deploy/energyops/README.md#1-settings) and in `gpuUUIDs` in `meter.json` before the
calibration, and `nvidia-smi` must report application clocks for them.

1. Ask for a number of GPUs. This only lists the GPUs that match:

   ```bash
   project gpu-candidates --candidate-gpus 4 --qps 5 --replicas 2 --allowed-replicas 1 2
   ```

   A GPU matches if its model, memory, driver, power limit and clock settings are the same as in the calibration.
2. Check the list. The command prints the call that accepts it:

   ```bash
   project gpu-confirm --proposal FILE --accept
   ```

   This writes the settings into `project.json` and keeps a copy of the old file.

The measured energy of the old GPUs is then used for the new ones. GPUs of one type can differ by a few percent.

## Fixed loads instead of a search

To measure a list of loads only, make a copy of `benchmark.json` and replace `capacitySearch` and `energyMatrix` with
increasing loads:

```json
"qps": [5, 10, 15]
```

Set `manifestSHA256` in it to the output of `sha256sum my-project/workload/manifest.json`. Then run the file without a
project:

```bash
python3 scripts/energyops-benchmark.py plan --config my-project/loads.json
python3 scripts/energyops-benchmark.py run --config my-project/loads.json --output my-project/runs/loads --execute
```

The result is a report and cannot be exported as a controller profile.
