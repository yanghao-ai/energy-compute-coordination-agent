# Deploying the experiment target

These manifests create the model that the experiments scale, and the metrics they need. Everything
goes into the namespace `energyops`.

| File | Content | Needed for |
| --- | --- | --- |
| `namespace.yaml` | Namespace `energyops` | everything |
| `vllm.yaml` | The target: a vLLM Deployment with one GPU per replica, and its Service | everything |
| `vllm.env.example` | Values for the placeholders in the manifests | everything |
| `dcgm-exporter.yaml` | GPU energy, power and utilization counters | everything, unless the node already has one |
| `fixed-load-keda-metrics.yaml` | A small Prometheus that KEDA queries | groups K, G, V, W |
| `observability/gpu-identity.yaml` | kube-state-metrics, to map GPUs to Pods | groups G, V, W |
| `observability/*-scrape.json` | Scrape jobs that `scripts/energyops-enable-gpu-scrape.py` adds | groups G, V, W |

## Before you start

- One Linux node with NVIDIA GPUs, the NVIDIA driver and the Kubernetes device plugin. Each replica
  gets a whole GPU; MIG and shared GPUs are not supported.
- Docker or containerd as the container runtime. With containerd, the node needs `crictl` and cgroup v2
  with the systemd driver, which is the default of kubeadm.
- `kubectl` with a user that can manage the namespace, and `envsubst` (package `gettext`).
- The [`hf` command](https://huggingface.co/docs/huggingface_hub/guides/cli) on the GPU node, to download the
  weights.
- For groups K, G, V and W: [KEDA](https://keda.sh/docs/latest/deploy/) in the cluster.

Run the commands below from the repository root. The meter and the experiment driver later run on the
GPU node itself, as root: they read the kubelet's GPU assignments, `nvidia-smi` and the container
runtime.

## 1. Settings

```bash
cp deploy/energyops/vllm.env.example deploy/energyops/vllm.env
# Edit deploy/energyops/vllm.env, then load it:
set -a; . deploy/energyops/vllm.env; set +a
```

Git ignores `vllm.env`.

## 2. Model weights

Download the exact revision to a directory on the GPU node:

```bash
hf download Qwen/Qwen2.5-7B-Instruct --revision "$MODEL_REVISION" --local-dir "$MODEL_HOST_PATH"
```

Mount this directory and not the Hugging Face cache: the files in the cache's `snapshots` directory are
links that do not resolve inside the container.

The container sees the weights as `/models/$MODEL_REVISION`. Before an experiment, the controller
checks that this path ends with the revision in `benchmark.json`, so results always belong to one exact
set of weights.

## 3. Namespace, GPU metrics and model

```bash
kubectl apply -f deploy/energyops/namespace.yaml
envsubst < deploy/energyops/dcgm-exporter.yaml | kubectl apply -f -

# The program that wraps vLLM and saves its final token counters when a replica stops.
export LIFECYCLE_CONFIGMAP="energyops-vllm-lifecycle-$(sha256sum scripts/energyops-vllm-lifecycle.py | cut -c1-12)"
kubectl -n energyops create configmap "$LIFECYCLE_CONFIGMAP" --from-file=scripts/energyops-vllm-lifecycle.py

# The Pods need the UID of their Deployment, so create the Deployment without replicas first.
REPLICAS=0 TARGET_UID=pending envsubst < deploy/energyops/vllm.yaml | kubectl apply -f -
export TARGET_UID="$(kubectl -n energyops get deployment "$DEPLOYMENT" -o jsonpath='{.metadata.uid}')"
REPLICAS=2 envsubst < deploy/energyops/vllm.yaml | kubectl apply -f -
kubectl -n energyops rollout status "deployment/$DEPLOYMENT" --timeout=30m
```

`envsubst` replaces a variable that is not set with nothing. If `kubectl` rejects a manifest, check that
the settings from step 1 are loaded.

A replica refuses to start on a GPU that is not in `ALLOWED_GPU_UUIDS` or that is already in use.

## 4. Values for the project files

The files in [`examples/energyops`](../../examples/energyops) match these manifests. These commands
print the values for their `replace-with-…` fields:

```bash
echo "$TARGET_UID"                                                            # deployment-uid
kubectl -n energyops get pods -l "app=$DEPLOYMENT" \
  -o custom-columns=POD-UID:.metadata.uid,POD-IP:.status.podIP,NODE:.spec.nodeName
kubectl -n energyops get service dcgm-exporter -o jsonpath='{.spec.clusterIP}'  # dcgm-exporter-cluster-ip
nvidia-smi --query-gpu=uuid --format=csv,noheader                             # GPU UUIDs
```

[Getting started](../../docs/guides/getting-started.md) continues from here.

## 5. Metrics for KEDA

Only groups K, G, V and W need this step.

```bash
envsubst < deploy/energyops/fixed-load-keda-metrics.yaml | kubectl apply -f -
```

This is enough for K. Groups G, V and W also need GPU metrics in the same Prometheus. The commands below
add them. They read `my-project/project.json`, so finish
[step 2 of getting started](../../docs/guides/getting-started.md#2-create-a-project-folder) first, and run
them on the GPU node, because they ask Prometheus at its cluster address.

Keep this order. Each command only checks until you repeat it with a new `--output` and `--apply`:

```bash
kubectl apply -f deploy/energyops/observability/gpu-identity.yaml
python3 scripts/energyops-enable-gpu-scrape.py --project my-project/project.json --output runs/scrape-gpu
python3 scripts/energyops-enable-gpu-scrape.py --project my-project/project.json --output runs/scrape-identity --identity
# Group W only:
python3 scripts/energyops-enable-gpu-scrape.py --project my-project/project.json --output runs/scrape-power --power
```

Wait a minute before the first run of group W. It needs the power values of 30 seconds.

## Another model

1. Change `vllm.env`, and the vLLM arguments in `vllm.yaml` that depend on the model, such as
   `--max-model-len`.
2. Change the model, the image and the token limits in `benchmark.json`. `contextLength` must not exceed
   `--max-model-len`.
3. Measure again. A profile is valid only for the model, image, GPU type and workload it was measured
   with, and the controller refuses to use it for anything else.

The image must contain vLLM 0.19.0 or 0.33.0. The program that saves the final token counters uses internal
functions of vLLM, and a replica with any other version refuses to start.

If you change `ENERGYOPS_EXIT_TIMEOUT_SECONDS`, set the same number in `exitTimeoutSeconds` in
`project.json`. `terminationGracePeriodSeconds` must be at least that number plus the request timeout.
