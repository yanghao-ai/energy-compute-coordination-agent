# Configuration

A project has three files, all in JSON:

| File | Read by | Content |
| --- | --- | --- |
| [`project.json`](#projectjson) | `scripts/energyops-project.py` | Where the target runs, and where files are stored |
| [`benchmark.json`](#benchmarkjson) | the calibration | What is measured, and the latency limits |
| [`meter.json`](#meterjson) | `cpca-meter` | Which Pods and GPUs the meter observes |

Copy them from [`examples/energyops`](../../examples/energyops). The load and the replica counts of a run are not in these
files; you give them on the command line.

A field with an unknown name is refused in all of `meter.json`, at the top level of the other two files, in
`experiment` of `project.json`, and in `workload`, `capacitySearch`, `energyMatrix`, `protocol` and `slo` of
`benchmark.json`. In the remaining blocks it is ignored, so check the spelling there.

## project.json

Relative paths start at the folder of `project.json`.

| Field | Meaning |
| --- | --- |
| `version` | `energyops-project-v1` |
| `benchmark` | Path of `benchmark.json` |
| `workload.source` | Your prompts, see [getting started](../guides/getting-started.md#2-create-a-project-folder) |
| `workload.tokenizer` | Folder with the tokenizer files of the model |
| `workload.output` | New folder for the frozen prompts |

### `environment`

| Field | Meaning |
| --- | --- |
| `kubeconfig`, `context` | Access to the cluster |
| `target.clusterID` | A name you choose for the cluster. It is recorded with the results |
| `target.namespace`, `target.name`, `target.uid` | The Deployment to control. Without `uid`, the one from the calibration is used |
| `service` | The Service in front of the model Pods |
| `node`, `container` | The GPU node, and the name of the vLLM container in the Pod |
| `checkpoint` | The kubelet's file with the GPU assignments, usually `/var/lib/kubelet/device-plugins/kubelet_internal_checkpoint` |
| `dcgmURL` | `/metrics` of the DCGM exporter on this node |
| `drainDirectory` | Folder on the node where a stopping replica leaves its final counters. The same as in the Deployment |
| `exitTimeoutSeconds` | The same number as `ENERGYOPS_EXIT_TIMEOUT_SECONDS` in the Deployment. At least `requestTimeoutSeconds` of `benchmark.json` |
| `meter.url`, `meter.meterID`, `meter.scopeID` | The running meter, as in `meter.json` |
| `meter.tokenEnv` | Name of the environment variable that holds the meter's token |
| `nativeKeda`, `nativeGPU`, `nativeKV`, `nativePower` | Policies of groups K, G, V and W, see [KEDA](../guides/keda.md#policy-fields) |
| `rebindingBaseline`, `profileReusePolicy` | Accept new Pods, see [calibration](../guides/calibration.md#use-a-profile-with-new-pods) |
| `gpuCandidateCount`, `gpuCandidateAuthorization`, `gpuCandidateConfirmation` | Written by `gpu-confirm`; do not edit them |

### `experiment`

| Field | Default | Meaning |
| --- | --- | --- |
| `grantSeconds` | 1800 | How long one run may control the Deployment. It must cover the preparation, the measurement, the drain time and about a minute |
| `bindingSeconds` | 86400 | How long the proof that Pods and profile match stays valid |
| `seed` | 42 | Chooses the prompts and the arrival times |
| `drainSeconds` | from the calibration | Longest wait for the last requests |
| `preparationTimeoutSeconds` | 660 | Longest time to reach a steady state |
| `readyTimeoutSeconds` | 240 | Longest time until a new replica is ready. Raise it if your model loads slowly. Group R restarts the replicas one after another and allows this time for each, in total at least 15 and at most 45 minutes |
| `warmupTimeoutSeconds` | 180 | Longest time for the warm-up requests |

### `paths`

| Field | Default | Meaning |
| --- | --- | --- |
| `state` | `state` | Internal files: bindings, inputs, copies of the program that a round uses |
| `calibration` | `runs/calibration` | Raw data of the calibration |
| `profile` | `profiles/controller.json` | The profile for the controller |
| `live` | `live.json` | Input for dynamic load, written by `bind` |
| `rounds` | `runs/experiments` | Rounds under constant load |

## benchmark.json

`capacitySearch`, `energyMatrix`, `protocol` and `slo` are explained in the
[calibration guide](../guides/calibration.md#settings).

| Field | Meaning |
| --- | --- |
| `version` | `energyops-benchmark-v1` |
| `experimentID` | A name you choose |
| `model.name` | Name under which vLLM serves the model |
| `model.revision` | Full commit hash of the weights. The path of the weights in the container must end with it, or vLLM must have it in `--revision` |
| `model.runtime`, `model.runtimeImage` | `vllm`, and the image with its digest. The Pods must run exactly this image |
| `model.tokenizerDigest` | Optional: refuse prompts that were counted with another tokenizer |
| `engine.type`, `engine.version` | `vllm` and its version. Other engines are not supported |
| `replicaBounds` | Optional check that `layouts` has one entry for each count from `min` to `max` in steps of `step` |
| `energy.source` | `cpca-meter`, the only supported source. `url`, `tokenEnv`, `meterID` and `scopeID` are as in `project.json` |
| `energy.node`, `energy.requireDurable` | Optional: also check the node, and accept only snapshots that the meter has stored |
| `qps` | Instead of `capacitySearch`: a fixed list of loads to measure. Useful for a quick look; the controller cannot use the result |
| `seed` | Chooses the prompts and the arrival times |

### `workload`

| Field | Meaning |
| --- | --- |
| `manifest`, `manifestSHA256` | The frozen prompts. The project tool fills both in |
| `task` | A name for the kind of work, for example `qa` |
| `api` | `completions` or `chat` |
| `minInputTokens`, `maxInputTokens` | Prompts outside this range are left out |
| `minOutputTokens` | A shorter answer counts as failed in the calibration |
| `maxTokens` | Longest answer |
| `contextLength` | Longest prompt plus answer. Not more than `--max-model-len` of vLLM |
| `temperature`, `ignoreEos` | Passed on to vLLM. With `ignoreEos`, every answer has the full length |
| `allowReuse` | A prompt may be sent more than once. Needed if you have fewer prompts than requests |

vLLM must run with `--no-enable-prefix-caching`, as in the example manifest. Otherwise repeated prompts would be cheaper
than new ones.

### `layouts`

One entry for each replica count to measure:

| Field | Meaning |
| --- | --- |
| `name`, `replicas` | A name you choose, and the replica count |
| `deploymentIdentity` | UID of the Deployment |
| `energyScope`, `gpuUUIDs` | The GPUs whose energy is counted, see [calibration](../guides/calibration.md#which-gpus-are-counted) |
| `endpoints[].url`, `endpoints[].identity` | Address and UID of each Pod that serves in this layout |
| `endpoints[].tokenEnv` | Optional: environment variable with the API key of vLLM. Only the calibration can send a key. The runs cannot, so vLLM must work without one |

The calibration does not scale. It keeps all Pods running and sends the requests only to the ones in the layout.

## meter.json

| Field | Meaning |
| --- | --- |
| `meterID`, `scopeID` | Names you choose. Clients must ask for the same names |
| `node` | Kubernetes name of the GPU node |
| `mode` | `per-model`: all replicas of the model. `single-endpoint`: exactly one Pod |
| `gpuUUIDs` | The GPUs to read, also those without a Pod |
| `namespace`, `selector`, `container` | How to find the model Pods, for example `app=qwen25-7b` |
| `inferencePort` | Port of vLLM in the Pod. The experiments need 8000 |
| `checkpoint` | The kubelet's file with the GPU assignments |
| `dcgmEndpoint` | `/metrics` of the DCGM exporter |
| `kubeconfig`, `context` | Access to the cluster. Leave them out if the meter runs in a Pod with a service account |
| `maxReadSkewSeconds` | Longest duration of one snapshot, 1 to 60. A slower one is refused |
| `skipTransitioning` | Leave out Pods that are starting or stopping. Set it to `true` for the experiments, because the number of replicas changes |
| `maxCounterStallSeconds` | Refuse the snapshot if an energy counter did not change for this long. 0 switches the check off |
| `energyProvider`, `energyConfig` | `dcgm`, the default. Other names are known from Aitra Meter, but do not give the energy counter that is needed here and are refused |
| `inferenceProvider`, `inferenceConfig` | `vllm`, the default, or `generic-prometheus` with the metric names in `inferenceConfig` |

Optional parts:

| Field | Meaning |
| --- | --- |
| `runID`, `evidencePath` | Store every snapshot in a SQLite file. Both or none |
| `aggregation` | Prometheus metrics compatible with Aitra Meter, see [Meter](meter.md#prometheus-metrics). Fields: `metricsAddr` (required), `windowSeconds`, `cluster`, `electricityCostPerKWh`, `gridGCO2PerKWh`, `sqlitePath`, `grpcAddr` |
| `aggregator` | Send the same reports to an Aitra Meter that runs elsewhere. Only used without `aggregation`. Fields: `address`, `windowSeconds`, `tls` |
| `helperSHA256` | SHA-256 of `energyops-vllm-lifecycle.py`. Also proves the identity of the vLLM process |
| `automatic` | Continuous collection with a request gateway, see [Meter](meter.md#automatic-collection) |

## Environment variables

| Variable | Used by | Meaning |
| --- | --- | --- |
| `CPCA_METER_TOKEN` | meter and all its clients | Password to read the meter. Required |
| `CPCA_METER_REQUEST_TOKEN` | meter, `energyops-loadgen.py` | Another password, to send request events to the meter. Optional |
| `CPCA_GATEWAY_TOKEN`, `CPCA_INFERENCE_TOKEN` | meter with `automatic` | Password for clients of the gateway, and the API key it uses for vLLM |
| `VLLM_API_TOKEN` | `energyops-loadgen.py` | API key of vLLM |
| `ENERGYOPS_DYNAMIC_DATA_FILE` | dashboard | Absolute path of the exported data |

The variables `ENERGYOPS_POD_UID`, `ENERGYOPS_TARGET_UID`, `ENERGYOPS_EXIT_DIRECTORY` and
`ENERGYOPS_EXIT_TIMEOUT_SECONDS` in the model container are set by `deploy/energyops/vllm.yaml`.

## Permissions

The tools use the rights of the kubeconfig. Everything is in the namespace of the target:

```yaml
rules:
  # All groups
  - {apiGroups: [""], resources: [pods, services, configmaps], verbs: [get, list]}
  - {apiGroups: [apps], resources: [deployments, replicasets], verbs: [get, list]}
  - {apiGroups: [apps], resources: [deployments/scale], verbs: [get, update]}
  - {apiGroups: [coordination.k8s.io], resources: [leases], verbs: [get, create, update]}
  - {apiGroups: [discovery.k8s.io], resources: [endpointslices], verbs: [get, list]}
  - {apiGroups: [autoscaling], resources: [horizontalpodautoscalers], verbs: [get, list]}
  - {apiGroups: [keda.sh], resources: [scaledobjects], verbs: [get, list]}
  # Groups K, G, V and W
  - {apiGroups: [keda.sh], resources: [scaledobjects], verbs: [create, update, delete]}
  - {apiGroups: [external.metrics.k8s.io], resources: ["*"], verbs: [get, list]}
  # energyops-enable-gpu-scrape.py --apply
  - {apiGroups: [""], resources: [configmaps], verbs: [patch]}
  - {apiGroups: [""], resources: [pods/exec], verbs: [create]}
  # Groups R and P-f: change or restore the Deployment
  - {apiGroups: [apps], resources: [deployments], verbs: [patch]}
  - {apiGroups: [coordination.k8s.io], resources: [leases], verbs: [patch]}
  - {apiGroups: [""], resources: [pods/exec], verbs: [create]}
  # energyops-k8s-capacity.py, the quick scan
  - {apiGroups: [""], resources: [endpoints], verbs: [get]}
  - {apiGroups: [apps], resources: [deployments/scale], verbs: [patch]}
```

If the Pod template uses Secrets, the tools also need `get` for them: they store a checksum of the content to notice a
change, never the content itself.

The meter only needs to list Pods. With `aggregation` it also tries to read its own node, to add labels to the metrics;
it works without this right.

On the GPU node itself the tools need root: they read the kubelet's file and the container runtime, and groups Z and P-f
change GPU settings.

## Other example files

| File | Used by |
| --- | --- |
| `dynamic-presets.json` | `energyops-run-dynamic.py`, see [dynamic load](../guides/dynamic-load.md#any-group-with-a-preset-file) |
| `fixed-load-zeus-policy.pending.json` | Group Z, see [GPU power and clocks](../guides/gpu-power.md) |
| `trace.jsonl`, `trace.schema.json` | A request file for `energyops-loadgen.py`, and its format |
| `slo-default.json` | Limits for `energyops-loadgen.py --slo-config`: latency of a good answer, the shares of successful and of good answers that are needed, and the maximum number of requests in flight |
| `calibration.yaml` | Input format of the Go package `internal/calibration`. No command reads it yet |
