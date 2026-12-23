# Dynamic load

In these runs the request rate rises and falls. Each policy has to follow it. The controller only sees the requests that
have arrived so far, never the planned curve.

You need a finished [calibration](calibration.md) and the baseline from step 5 of
[getting started](getting-started.md#5-record-the-calibrated-deployment). The calibration has to cover the load:
[step 2](#leave-room-for-p) shows how much capacity a curve needs.

`project` stands for `python3 scripts/energyops-project.py --project my-project/project.json`.

## 1. Bind the deployment

```bash
project bind --qps 5 --replicas 2 --allowed-replicas 1 2
```

This proves that the running Pods match the profile and writes `my-project/live.json`, the input for the next steps. It
is valid for 24 hours; `experiment.bindingSeconds` in `project.json` changes that. To bind again, delete `live.json`
first.

## 2. Describe the load

Write the curve to a JSON file, for example `my-project/stages.json`:

```json
[
  {"name": "low", "durationSeconds": 120, "startQps": 5, "endQps": 5},
  {"name": "rise", "durationSeconds": 240, "startQps": 5, "endQps": 16},
  {"name": "high", "durationSeconds": 120, "startQps": 16, "endQps": 16},
  {"name": "fall", "durationSeconds": 240, "startQps": 16, "endQps": 5}
]
```

Each stage starts at the rate where the one before it ends. `--arrival-mode` decides how the single requests are spread:

| Mode | Requests |
| --- | --- |
| `paced` (default) | Evenly spaced at the current rate |
| `poisson` | At random intervals, like independent users. Needed if you want to repeat the run with another group |
| `smoothed-poisson` | Random; while the rate changes, it also varies a little around the curve |
| `hybrid` | Evenly spaced while the rate is constant, `smoothed-poisson` while it changes |

`--preset limbo-10m-single` is a ready-made curve for `paced`: one wave from 12 to 30 requests per second in ten minutes.
`limbo-10m` has two waves and takes 24 minutes.

### Leave room for P

P stops a run when the load it expects is above the confirmed capacity of the largest allowed replica count. While the
rate rises, it expects

> measured rate + trend per second × look-ahead + 1

For the curve above and the default look-ahead of 80 seconds, that is at most 16 + 11 / 240 × 80 + 1 = 20.7 requests per
second. Random arrivals add to this, because the measured rate and its trend also change by chance. How much they add
depends on how P measures. For this curve we generated 200 request sequences and looked at the highest load that P
expects in each of them:

| Arrivals | Settings of P | Half of the sequences stay below | All stay below |
| --- | --- | --- | --- |
| `paced` | Default | 20.8 | 20.8 |
| `poisson` | Default | 53 | 73 |
| `poisson` | `--observation-mode window-mean-smoothed-trend --observation-window-seconds 60` | 21 | 25 |

So with random arrivals, use the settings in the last row, and add the square root of the highest rate to the result of the
formula. The curve above then needs a confirmed capacity of about 20.7 + 4 = 25 requests per second. If yours is lower,
choose a lower peak or a slower rise.

A curve whose highest rate plus 1 is above the capacity is refused before anything runs.

## 3. Run P

The same options are needed several times, so put them in a variable. Without `--execute` the command only checks
everything:

```bash
LOAD=(--config my-project/live.json --qps-stages my-project/stages.json --arrival-mode poisson --drain-seconds 60
  --observation-mode window-mean-smoothed-trend --observation-window-seconds 60)
python3 scripts/energyops-dynamic-load.py "${LOAD[@]}" --output my-project/runs/dynamic/check
```

If that works, run it for real with a new output folder:

```bash
python3 scripts/energyops-dynamic-load.py "${LOAD[@]}" --output my-project/runs/dynamic/p-1 --execute
```

`--grant-seconds` limits how long the run may control the Deployment. It must cover the preparation (up to 11 minutes),
the curve, the drain time and about a minute at the end. The default of 1800 seconds is enough for curves of up to 16
minutes.

The exit code is 0 if the run passed all four criteria, and 2 if it ended but missed one. `p-1/summary.json` has the
details, and [Results](../reference/results.md) explains them. Next to the folder are `p-1.input.json`, the exact
input, and `p-1.progress.jsonl`, the log.

## 4. Repeat it with other groups

A comparison is fair only if every group gets the same requests at the same times. The run of P has stored them in
`formal-trace-index.jsonl`. There are two ways to replay them.

### F, K and V in one go

```bash
python3 scripts/energyops-dynamic-baselines.py --reference-run my-project/runs/dynamic/p-1 \
  --kv-config my-project/kv.json --groups F K V --output my-project/runs/dynamic/baselines-1
```

This only checks. To run the groups one after another, add `--execute` and a new output folder. `--grant-seconds`, from
900 to 3600, applies to each group. After each group, `comparison-through-GROUP.json` compares all finished groups with P.

`kv.json` holds the policy of group V. It is needed even if you leave out V. Create it from the example, which has the
same Prometheus address as the example of `project.json`:

```bash
python3 -c 'import json; print(json.dumps({"nativeKV": json.load(open("examples/energyops/fixed-load-kv-policy.json"))}))' \
  > my-project/kv.json
```

The run of P must have passed all criteria and must come from `energyops-dynamic-load.py`, because the tool needs its
file `p-1.sources.json`. `nativeKeda` must have been in `project.json` at that time. Use the same git clone as for P: the
tool compares the sources with git to prove that the load and the measurement have not changed in between.

### Any group with a preset file

A preset file names one input file per group and starting replica count. Then one short command runs any of them.

1. Create the input that replays the requests of P, with the options from [step 3](#3-run-p). This only checks and
   writes `my-project/inputs/replay.input.json`:

   ```bash
   TRACE=my-project/runs/dynamic/p-1/formal-trace-index.jsonl
   python3 scripts/energyops-dynamic-load.py "${LOAD[@]}" \
     --formal-trace-index "$TRACE" --formal-trace-sha256 "$(sha256sum "$TRACE" | cut -d' ' -f1)" \
     --output my-project/inputs/replay
   ```

2. Make one input file for each group:

   | Group | Input file |
   | --- | --- |
   | P | `replay.input.json` itself |
   | K | A copy with `"group": "K"` |
   | W | A copy with `"group": "W"` and the policy in `nativePower`, see [KEDA](keda.md). Remove `nativeGPU` and `nativeKV` if they are in it |
   | A, R, Z | See [AIBrix](aibrix.md), [request priority](priority.md) and [GPU power and clocks](gpu-power.md) |

3. Copy `examples/energyops/dynamic-presets.json` to `my-project/presets.json`. Use absolute paths, and fill in the
   checksums with `sha256sum`. Delete the groups you do not need. The other fields are:

   | Field | Meaning |
   | --- | --- |
   | `project` | Folder in which `runs/dynamic` and `runs/preparation` are created |
   | `binary`, `formalTrace` | `bin/energyops`, and `formal-trace-index.jsonl` of the run of P |
   | `python` | The Python of the environment that the group needs |
   | `experiment.qpsStages`, `measurementSeconds`, `drainSeconds` | Number of stages, length of the curve and drain time. They must be the same in all inputs |
   | `experiment.grantSeconds` | Like `--grant-seconds` in [step 3](#3-run-p) |
   | `inputs` | One input file for each replica count at the start |
   | `initialReplicaTemplates` | Only for P: `{"1": "2"}` starts with one replica and takes everything else from the input for two |
   | `powerThreshold` | Only for W: must be the same as `threshold` in the policy. It protects you from running an old file |

4. Check a group, then run it:

   ```bash
   python3 scripts/energyops-run-dynamic.py --presets my-project/presets.json --group K --replicas 2 --check
   python3 scripts/energyops-run-dynamic.py --presets my-project/presets.json --group K --replicas 2
   ```

   > **Without `--check` this command runs at once.** It sends the load and changes the Deployment.

The results are in `runs/dynamic`, and the logs in `runs/preparation`.

## Settings of P

| Option | Default | Meaning |
| --- | --- | --- |
| `--allowed-replicas` | from `bind` | Replica counts that P may choose |
| `--replicas` | from `bind` | Replica count at the start |
| `--lookahead-seconds` | 80 | How far a rising rate is extended into the future. Set it to at least the time a new replica needs until it serves requests |
| `--observation-window-seconds` | 20 | Time over which the rate and its trend are measured. A shorter window reacts faster to a change and also to noise |
| `--observation-mode` | `linear-current` | How the window is read. `linear-current` estimates the rate at this moment and fits `paced` arrivals. `window-mean-smoothed-trend` uses the mean of the window and a trend over two windows; it is calmer and slower, and fits random arrivals |

`qpsProtectionMargin` is added to the expected rate before P compares it with the capacity. The default is 1 request per
second. There is no option for it; add the field to the block `dynamic` of an input file that you run with a preset file.

[How P decides](../../ARCHITECTURE.md#how-p-decides) describes the rules. One of them can surprise you: if no allowed
replica count covers the expected load, P stops the run with an error. It does not guess.
[Leave room for P](#leave-room-for-p) explains how to avoid that. It can also happen that the rate no longer rises while
the current replicas are too few. Then start with more replicas or use a longer look-ahead.

## Show the runs in the dashboard

```bash
python3 scripts/energyops-export-dynamic-dashboard.py --root my-project/runs/dynamic \
  --output my-project/dashboard.json --all-formal --include-power-priority
```

Run it on the machine that has the results. It checks the files at their original paths, and says which runs it left out
and why. Then start the [dashboard](../../showcase-dashboard/README.md) with `ENERGYOPS_DYNAMIC_DATA_FILE` set to the
absolute path of `dashboard.json`. It shows load, replicas, energy and latency over time, and compares up to four runs.
