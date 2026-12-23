# Getting started

This guide goes from a deployed model to a first comparison: CPCA (group P) against a fixed replica count (F) and
KEDA (K), under a constant load.

Plan half a day. Most of it is the calibration, which runs unattended.

## Before you start

- You finished steps 1 to 4 of the [deployment guide](../../deploy/energyops/README.md): two replicas are ready.
  Group K also needs step 5.
- You are root on the GPU node, in the repository root. The tools read the kubelet's GPU assignments, `nvidia-smi`
  and the container runtime there.
- Nothing else uses the GPUs, and nobody else sends requests to the model.
- Go 1.26, Python 3.10 or newer and `kubectl` are installed.

## 1. Build

```bash
go build -trimpath -o bin/ ./cmd/...
python3 -m venv .venv
. .venv/bin/activate
pip install -r scripts/requirements/requirements-benchmark.txt
```

The archives on the [releases page](https://github.com/aitra-ai/energy-compute-coordination-agent/releases) already contain
the programs in `bin/`. With one of them you need no Go, and you skip the first line.

## 2. Create a project folder

```bash
mkdir -p my-project/local
cp examples/energyops/{project,benchmark,meter}.json my-project/
```

Git ignores `my-project`. Add two files:

- `my-project/local/kubeconfig`: access to the cluster. It needs the rights listed under
  [permissions](../reference/configuration.md#permissions).
- `my-project/local/prompts.json`: the prompts to send, as a JSON array.

  ```json
  [
    {"id": "1", "messages": [{"role": "user", "content": "What does an energy counter measure?"}]},
    {"id": "2",
     "prompt": "Explain in three sentences how a GPU executes a matrix multiplication and why memory bandwidth limits it."}
  ]
  ```

  Files in ShareGPT format work too; only the first question of each conversation is used. Each prompt must have 16
  to 1024 tokens. The example configuration may use a prompt more than once, so a few hundred are enough to start.

Then replace every placeholder:

```bash
grep -n "replace" my-project/*.json
```

Step 4 of the deployment guide prints the values. In addition:

- Set `workload.tokenizer` in `project.json` to the directory with the model weights. Only the small tokenizer files
  are read.
- `context` is the name of the kubeconfig context: `kubectl config current-context`.
- `kubeconfig` in `meter.json` must be an absolute path.
- Leave `manifestSHA256` in `benchmark.json` as it is. The project tool fills it in.

## 3. Start the meter

```bash
export CPCA_METER_TOKEN="$(openssl rand -hex 32)"
bin/cpca-meter -config my-project/meter.json -check
bin/cpca-meter -config my-project/meter.json
```

The meter listens on `127.0.0.1:8089`. Leave it running and open a second terminal. Set the same
`CPCA_METER_TOKEN` there, activate `.venv`, and ask for one snapshot:

```bash
bin/cpca-observe -meter-url http://127.0.0.1:8089 \
  -meter-id cpca-meter -scope qwen25-7b -node "$(hostname)"
```

`-node` is the Kubernetes name of the node, as in `meter.json`. The snapshot must show both Pods, each with its GPU.

## 4. Calibrate

```bash
project() { python3 scripts/energyops-project.py --project my-project/project.json "$@"; }

project doctor                # are all tools installed?
project prepare               # counts tokens and freezes the prompts
project plan                  # checks the benchmark; sends nothing
project calibrate --execute   # sends load, for up to five hours
project analyze               # recalculates every result from the raw files
project profile               # writes profiles/controller.json for the controller
```

`calibrate` finds the highest load that one and two replicas can serve within the latency limits. It then fills a
table with the energy per token at each load and replica count. Look at it in
`my-project/runs/calibration/energy-matrix.csv`.

[Calibration](calibration.md) explains the settings and what to do if a result is incomplete.

## 5. Record the calibrated deployment

Do this right after the calibration, **before the first run**:

```bash
project binding-baseline --qps 5 --replicas 2 --output state/binding-baseline.json
```

Then add this line to `environment` in `project.json`:

```json
"rebindingBaseline": "state/binding-baseline.json"
```

The profile belongs to the Pods it was measured on, and a run that changes the replica count replaces Pods. The
baseline proves which GPUs and settings those Pods had. With it, later runs accept new Pods of the same Deployment
on the same GPUs. If the calibrated Pods are already gone, you have to calibrate again. The same is true if the node
gets a new kernel or host name, or if the image, the arguments or the resources of the Deployment change.

## 6. Run the experiment

First without `--execute`. This checks everything and sends nothing:

```bash
project run --group all --qps 5 --replicas 2 --allowed-replicas 1 2
```

- `--qps` is the total load in requests per second.
- `--replicas` is the count at the start. It is also the highest count: P and K may choose from `--allowed-replicas`,
  which must contain it and nothing above it.
- `all` means P, F and K, one after another.

Now for real, about ten minutes per group:

```bash
project run --group all --qps 5 --replicas 2 --allowed-replicas 1 2 --execute
```

Without KEDA, run P and then F in the same round. The first command prints the name of the round:

```bash
project run --group P --qps 5 --replicas 2 --allowed-replicas 1 2 --execute
project run --group F --round runs/experiments/round-NAME --execute
```

Paths after `--round` and `--output` are relative to `my-project`.

## 7. Read the result

The last command prints a table like this one, with your numbers in the place of the dots:

```
Group | GPU energy estimate(J) [bounds] | Server output tokens | J/token estimate | SLO | Metering
P | ~... [..., ...] | ... | ~... | True | True
F | ~... [..., ...] | ... | ~... | True | True
P vs F: estimated energy reduction=...%, J/token reduction=...%, boundary-qualified=True
```

- **SLO** and **Metering** must be `True` for both groups. If not, the tool reports `UNQUALIFIED` instead of a
  difference.
- **reduction** is negative if P used more energy than the baseline.
- **boundary-qualified** means that P is better even if its energy is at the upper bound and the baseline's at the
  lower bound.
- One round is one measurement. Repeat it before you draw conclusions.

The round folder keeps all evidence. To get one file with the results:

```bash
project export --round runs/experiments/round-NAME --output result.json
```

[Results](../reference/results.md) explains all files and criteria.

## If something fails

Every run keeps its files, including failed ones. Look at `error` in the group's `summary.json` first.

| Message | Reason | What to do |
| --- | --- | --- |
| `calibration endpoint must be the bound Pod UID` | Pods were replaced after the calibration, and there is no baseline | See step 5 |
| `steady gate failed; t0 not established` | Queues or latency never became steady | Check for other traffic, or choose a lower load |
| `load-exceeds-max-replica-capacity` | No replica count passed the calibration at this load | Lower `--qps`, or calibrate with more replicas |
| `grant does not cover preparation, formal measurement, drain and cleanup` | The run would take longer than its grant | Raise `experiment.grantSeconds` in `project.json` |
| `competing target HPA` or `competing target ScaledObject` | Something else already scales this Deployment | Remove it |
| `named Lease belongs to another or unfinished run` | Another run is active, or an earlier one could not prove its cleanup | See below |
| `an unresolved exit-protocol owner remains` or `an inference experiment still owns the target exit protocol` | The same, for the second part of the lock | See below |

If a group stopped with an error, repeat it with `--retry-failed`. The files of the failed attempt stay:

```bash
project run --group F --round runs/experiments/round-NAME --execute --retry-failed
```

A group that finished but missed the latency limits is a valid result and cannot be repeated in the same round. Start a
new round.

### Release the lock of a broken run

A run that crashes or cannot prove its cleanup keeps its lock on purpose. The lock has two parts:

- the file `active.json` on the GPU node, in the folder that `drainDirectory` names in `project.json`. While it exists, a
  model Pod that stops waits for the run to confirm that no request is left, until `exitTimeoutSeconds` is over;
- a Lease in the namespace of the model.

First make sure that nothing of the run is left:

- The processes whose numbers are in the run's `owner.json` have ended.
- No ScaledObject or HorizontalPodAutoscaler points at the Deployment.
- After a run of group Z or P-f, the power limit or the clock is
  [back at its old value](gpu-power.md#if-a-run-breaks).

Then release both parts, on the GPU node:

```bash
cat DRAIN_DIRECTORY/active.json           # runID must be the broken run
rm DRAIN_DIRECTORY/active.json
kubectl -n energyops get lease            # shows the name and the run that holds it
kubectl -n energyops patch lease NAME --type merge -p '{"spec":{"holderIdentity":""}}'
```

Finally, bring the Deployment into the state you want and wait until its replicas are ready. After a run of group R, let
[the launcher do this](priority.md#3-run): R also changed the arguments of vLLM.

## What next

- [Dynamic load](dynamic-load.md): let the request rate rise and fall.
- [KEDA](keda.md), [AIBrix](aibrix.md), [request priority](priority.md), [GPU power and clocks](gpu-power.md):
  compare with more groups.
