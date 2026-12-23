# Request priority baseline: R

Group R does not scale at all. It keeps the replica count and the GPU power fixed and uses only the priority scheduling
built into vLLM. The requests are split into two classes:

| Class | Default share | Priority sent to vLLM | Goes to |
| --- | --- | --- | --- |
| Live, for example a user waiting in a chat | 75 % | −1, served first | The replica with the fewest requests in progress |
| Batch, for example an overnight job | 25 % | 1 | Each replica in turn |

This follows option A of the
[priority routing proposal](https://github.com/vllm-project/production-stack/blob/main/proposals/priority-routing.md) of
the vLLM production stack. vLLM itself is not modified. Nothing holds requests back before they reach vLLM.

R needs vLLM with the option `--scheduling-policy priority`. So it is the only group that changes the Pod template. The
launcher replaces the model Pods before the run and restores the original template after it.

## Before you start

- Set `rebindingBaseline` in `project.json`, as in
  [step 5 of getting started](getting-started.md#5-record-the-calibrated-deployment), **before** you run `bind`. R works
  with new Pods, and the baseline proves that they run on the calibrated hardware.
- Do a [dynamic run of P](dynamic-load.md) and create the
  [replay input](dynamic-load.md#any-group-with-a-preset-file). R repeats exactly these requests.
- Decide the replica count. For a comparison with P, take the largest count that P may use, or run R once for each count.

## 1. Assign the classes

```bash
TRACE=my-project/runs/dynamic/p-1/formal-trace-index.jsonl
python3 scripts/label-workload-classes.py --trace "$TRACE" \
  --trace-sha256 "$(sha256sum "$TRACE" | cut -d' ' -f1)" --output my-project/inputs/labels.json
```

The same trace and `--seed` always give the same classes. `--batch-percent` changes the share.

## 2. Prepare the input

```bash
kubectl -n energyops get deployment qwen25-7b -o json > my-project/inputs/deployment.json
python3 scripts/energyops-prepare-priority.py --config my-project/inputs/replay.input.json \
  --labels my-project/inputs/labels.json --deployment-snapshot my-project/inputs/deployment.json \
  --replicas 2 --power-watts 400 --output my-project/inputs/priority-2
```

`--power-watts` is the current power limit of the GPUs, as shown by `nvidia-smi`. R checks it and never changes it.

The command only reads and writes local files. It creates `priority-2/input.pending.json`, the input of group R for a
[preset file](dynamic-load.md#any-group-with-a-preset-file).

## 3. Run

```bash
python3 scripts/energyops-run-dynamic.py --presets my-project/presets.json --group R --replicas 2 --check
python3 scripts/energyops-run-dynamic.py --presets my-project/presets.json --group R --replicas 2
```

> **Without `--check` this command runs at once**, and it restarts the model Pods twice.

It does the following:

1. sets the fixed replica count,
2. replaces the Pods one by one with Pods that have priority scheduling,
3. checks that the served model really accepts priorities, and binds the new Pods,
4. sends the load and measures, and
5. restores the original template and replica count, also after an error or Ctrl+C.

If the process itself was killed, it could not do step 5. First
[release the lock](getting-started.md#release-the-lock-of-a-broken-run). Then restore the Deployment with the folder that
the launcher printed as `preparation`:

```bash
python3 scripts/energyops-run-dynamic.py --recover my-project/runs/preparation/manual-r-n2-20260101T000000Z-1a2b3c4d
```

## Results

`requests.jsonl` lists the class, the priority and the replica of each request. The latency limits apply to all requests
together, as in every other group, so you can compare R with P directly. The dashboard shows how the two classes were
spread over the replicas.

At a low load both classes are served at once, and R behaves like a fixed replica count. Priorities matter only when
requests have to wait.

## Change the Deployment by hand

The launcher uses `energyops-priority-deployment.py` for steps 2 and 5. You can also call it yourself, for example to try
the change once without any load. A plan holds everything that may change:

```bash
python3 scripts/energyops-priority-deployment.py --prepare my-project/inputs/priority-2/preparation.json \
  --deployment-snapshot my-project/inputs/deployment.json --output my-project/inputs/priority-plan.json
python3 scripts/energyops-priority-deployment.py --apply my-project/inputs/priority-plan.json \
  --journal my-project/inputs/priority-journal.json --grant-seconds 1800 --execute
python3 scripts/energyops-priority-deployment.py --restore my-project/inputs/priority-plan.json \
  --journal my-project/inputs/priority-journal.json --grant-seconds 1800 --execute
```

The Deployment must already have the planned replica count. `--check-plan` checks a plan without the cluster.

By default the Pods are replaced one after another. A Pod that is still shutting down may hold its GPU for a moment while
the next one starts. If all GPUs are in use and this fails, add `--rollout-strategy Recreate` to `--prepare`. Then all
Pods stop first, and **the model is not available** until the new ones are ready.
