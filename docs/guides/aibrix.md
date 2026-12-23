# AIBrix baseline: A

Group A chooses the replica count with the GPU optimizer of [AIBrix](https://github.com/vllm-project/aibrix), the
MelangeSolver. The solver looks at the length of the requests and at the measured throughput for these lengths, and finds
the cheapest number of GPUs that can serve the load.

Only the solver comes from AIBrix. It is an unmodified copy of a fixed version, see
[`NOTICE`](../../scripts/lib/energyops_aibrix_solver/NOTICE). You do not need to install AIBrix, its gateway or Redis. The
measurement of the load, the scaling and the safety checks are the same as for P. So the result shows the solver's
decision and not a complete AIBrix installation.

## How A decides

Every 15 seconds, A

1. counts the requests that arrived in the last 10 seconds,
2. takes the input and output length of the requests that finished in the last 20 seconds and rounds them up to the
   lengths you measured,
3. asks the solver for the lowest GPU cost that can serve this mix, and
4. sets that replica count, but at least the smallest allowed one. It scales down only while the queues are stable and
   the latency limits are met.

A minimizes the number of GPUs, not the energy. It does not look ahead, and it does not use the energy profile of P. The
energy is measured as in every other group.

A stops the run with an error if

- a request is longer than the largest measured length,
- the solver needs more replicas than you allow, or
- fewer than 100 requests finished in the last 20 seconds. This is the number `slo.minRequests` in `benchmark.json`. So
  the load must never fall below about 7 requests per second.

## 1. Install the solver

```bash
python3 -m venv .venv-aibrix
.venv-aibrix/bin/pip install -r scripts/requirements/requirements-aibrix.txt
```

Run every command of this page with `.venv-aibrix/bin/python3`.

## 2. Choose the request lengths

The solver needs the throughput of one replica for each combination of input and output length. To measure it, the tool
sends prompts from your dataset that have exactly the chosen input length. This lists the lengths that exist, with the
number of prompts:

```bash
python3 -c 'import collections, json
rows = (json.loads(line) for line in open("my-project/workload/dataset.jsonl"))
print(sorted(collections.Counter(row["inputTokens"] for row in rows).items()))'
```

- The largest input length must be the longest prompt of the dataset, and the largest output length must be `maxTokens`
  from `benchmark.json`. Otherwise a longer request stops the run.
- Each combination needs at least one rate that one replica can serve. Give two or three rates; the highest one that
  passes is used. No rate and no combination is estimated.
- The tool measures every combination at every rate. Two input lengths, two output lengths and two rates are eight
  measurements of three minutes each, plus the preparation.

The workload must use the `completions` API, as in the example.

## 3. Measure

Create `my-project/live.json` with [`bind`](dynamic-load.md#1-bind-the-deployment) first. Then write the plan:

```bash
.venv-aibrix/bin/python3 scripts/energyops-aibrix.py plan-profile --config my-project/live.json \
  --input-tokens 256 1023 --output-tokens 128 256 --rates 5 10 --seconds 180 \
  --output my-project/aibrix/plan.json
```

These measurements need a Deployment with exactly one replica. Set it once:

```bash
kubectl -n energyops scale deployment/qwen25-7b --replicas=1
```

Now measure each combination at each rate. Without `--execute` the command only checks:

```bash
.venv-aibrix/bin/python3 scripts/energyops-aibrix.py collect-profile --config my-project/live.json \
  --plan my-project/aibrix/plan.json --input-tokens 256 --output-tokens 128 --qps 5 \
  --output my-project/aibrix/i256-o128-q5 --execute
```

During these measurements the model must generate the full output length (`ignore_eos`). This is only for the
measurement. The runs of group A use your normal requests.

Each measurement writes `profile-cell.json` into its folder. A rate that is too high is a normal result; the import skips
it. If the rate is far too high, the measurement may stop with an error and write no `profile-cell.json`. That is no
problem either, as long as a lower rate passes. Put the results together:

```bash
.venv-aibrix/bin/python3 scripts/energyops-aibrix.py import-profile --plan my-project/aibrix/plan.json \
  --cells my-project/aibrix/i*/profile-cell.json --gpu my-gpu --output my-project/aibrix/profile.json
```

`--gpu` is only a name. `--cost` sets the price of one GPU and is 1 by default; with a single GPU type it does not change
the decision. The import checks the raw data of every measurement again. It fails if a combination has no passing rate,
or if the Deployment or the GPU type changed in between. A new model, image, dataset or latency limit needs a new profile.

## 4. Run

Constant load:

```bash
.venv-aibrix/bin/python3 scripts/energyops-aibrix.py run --config my-project/live.json \
  --profile my-project/aibrix/profile.json --qps 8 --seconds 180 --output my-project/runs/dynamic/a-1 --execute
```

To repeat the requests of a dynamic run of P, use the replay input from
[dynamic load](dynamic-load.md#any-group-with-a-preset-file) and leave out `--qps` and `--seconds`. The curve must stay
above 7 requests per second:

```bash
.venv-aibrix/bin/python3 scripts/energyops-aibrix.py run --config my-project/inputs/replay.input.json \
  --profile my-project/aibrix/profile.json --trace my-project/runs/dynamic/p-1/formal-trace-index.jsonl \
  --output my-project/inputs/aibrix
```

Without `--execute` this only checks and writes `my-project/inputs/aibrix.input.json`. That file is the input of group A
for a [preset file](dynamic-load.md#any-group-with-a-preset-file); set `python` there to the absolute path of
`.venv-aibrix/bin/python3`.

`--grant-seconds` limits the time of a run, from 900 to 7200 seconds. The default is 3600. The results have the same
format as in all other groups, see [Results](../reference/results.md).

## Try the solver without a cluster

`solve` answers what A would choose for a given load. It reads the input file of a run and a list of request lengths:

```bash
echo '[{"inputTokens": 200, "outputTokens": 100}, {"inputTokens": 900, "outputTokens": 256}]' > lengths.json
.venv-aibrix/bin/python3 scripts/energyops-aibrix.py solve --config my-project/inputs/aibrix.input.json \
  --qps 12 --records lengths.json
```
