# KEDA baselines: K, G, V and W

These four groups show what you get from [KEDA](https://keda.sh) with one common signal each. The real KEDA and the real
Kubernetes HorizontalPodAutoscaler (HPA) make every decision. The experiment driver only creates the KEDA object, sends
the load and measures.

| Group | Signal | Replicas wanted by the HPA | Policy in `project.json` | Example |
| --- | --- | --- | --- | --- |
| **K** | Requests waiting in the vLLM queues | waiting requests ÷ `threshold`, rounded up | `nativeKeda` | [`fixed-load-queue-policy-down30.json`](../../examples/energyops/fixed-load-queue-policy-down30.json) |
| **G** | GPU utilization | sum of the utilization in percent ÷ `threshold` | `nativeGPU` | [`native-gpu-policy.json`](../../examples/energyops/native-gpu-policy.json) |
| **V** | Usage of the vLLM KV cache, mean of 30 seconds | sum of the usage (0 to 1) ÷ `threshold` | `nativeKV` | [`fixed-load-kv-policy.json`](../../examples/energyops/fixed-load-kv-policy.json) |
| **W** | GPU power, mean of 30 seconds | sum of the watts ÷ `threshold` | `nativePower` | [`fixed-load-power-policy.json`](../../examples/energyops/fixed-load-power-policy.json) |

The sum covers the replicas of the target only. The result always stays within `--allowed-replicas`.

## Prepare

1. Install [KEDA](https://keda.sh/docs/latest/deploy/) in the cluster.
2. Follow [step 5 of the deployment guide](../../deploy/energyops/README.md#5-metrics-for-keda). It sets up a small
   Prometheus. K needs nothing else; G, V and W also need the GPU metrics described there.
3. Put the policy under `environment` in `project.json`. The example already contains the one for K. For G, V or W, add
   the content of the example file:

   ```json
   "nativeGPU": {
     "sourceContract": "prometheus-gpu-utilization-v1",
     "...": "..."
   }
   ```

   Keep `nativeKeda` as well: all four policies must name the same Prometheus.

## Run

Constant load:

```bash
project run --group all --qps 5 --replicas 2 --allowed-replicas 1 2 --execute       # P, F, K
project run --group all-gpu --qps 5 --replicas 2 --allowed-replicas 1 2 --execute   # P, F, K, G
project run --group V --qps 5 --replicas 2 --allowed-replicas 1 2 --execute         # V alone, also W or G
```

`project` stands for `python3 scripts/energyops-project.py --project my-project/project.json`.

The groups of one round get the same requests and are compared with P. V and W have rounds of their own at constant
load. To compare them with P, use a [dynamic load](dynamic-load.md#4-repeat-it-with-other-groups), which can repeat the
requests of P with K, V and W.

`--allowed-replicas` must be a range without gaps, because the HPA can choose every count in it.

## What happens in a run

1. The driver creates one ScaledObject, whose minimum and maximum are both the starting replica count. KEDA creates the
   HPA from it.
2. The run waits until the metric arrives and the load is steady.
3. When the measured period starts, the driver opens the range to `--allowed-replicas`. From here on KEDA and the HPA
   decide alone.
4. At the end the driver deletes the ScaledObject and waits until the HPA is gone too. The Deployment keeps its last
   replica count.

Before anything runs, G, V and W check once that Prometheus has a current value for every Pod of the target. G and W also
check that each GPU belongs to the right Pod. W needs the values of 30 seconds, so wait a minute after you turned on the
GPU metrics. During the run, all four stop with an error if the metric is missing for too long. A run never continues on
old data.

## Policy fields

| Field | Meaning |
| --- | --- |
| `serverAddress` | Prometheus, as `http://NAME.NAMESPACE.svc:PORT`. The Service must be in the namespace of the target |
| `metricJob`, `identityJob` | Names of the Prometheus jobs for the metric, and for kube-state-metrics, which tells which Pod owns a GPU |
| `metricName`, `windowSeconds`, `scrapeSeconds` | For V and W: metric, averaging window and scrape interval. Only the values in the examples are supported |
| `threshold` | Target value per replica, see the table above |
| `pollingSeconds` | How often KEDA reads the metric |
| `upStabilizationSeconds`, `downStabilizationSeconds` | Stabilization windows of the HPA |
| `upPods`, `upPeriodSeconds` | Add at most this many Pods in this time |
| `downPods`, `downPeriodSeconds` | Remove at most this many Pods in this time |
| `metricMaxAgeSeconds` | Oldest metric value that is accepted |
| `maxPowerWatts` | W only: a reading above this value is treated as an error |

## Choose the threshold

The result of a baseline depends on its threshold, so state it with your results. The examples are starting points and
not tuned for your model:

- **K**, 1 waiting request: scales up as soon as requests start to queue. While nothing waits, the HPA goes down to the
  smallest allowed count, even if one replica is busy.
- **G**, 70 percent: a common value for GPU utilization. An LLM server often shows a high utilization at a low load, so G
  tends to keep more replicas.
- **V**, 0.7: 70 percent of the KV cache. With short requests the cache may never fill up, and V then stays at the
  smallest count.
- **W**, 250 watts: only an example. Take the mean power of one GPU at the load that one replica should carry. The
  calibration data show it: energy divided by seconds and by GPUs.

A fair comparison uses the same allowed replicas, the same load and the same latency limits for all groups. The tools
enforce this within a round.

## If a run breaks

If the driver could not delete its ScaledObject, the lock stays and the next run is refused. Look for the object:

```bash
kubectl -n energyops get scaledobject
```

It is called `fixed-load-…` and carries the run in the annotation `energyops/run-id`. Delete it once the processes of that
run have ended, wait until the HPA is gone, and then
[release the lock](getting-started.md#release-the-lock-of-a-broken-run).
