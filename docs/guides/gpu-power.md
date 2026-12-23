# GPU power and clocks: Z and P-f

These two groups save energy by slowing the GPUs down instead of only removing replicas:

| Group | Replicas | GPU setting |
| --- | --- | --- |
| **Z** | Fixed | Power limit, chosen by the selector of [Zeus](https://github.com/ml-energy/zeus) |
| **P-f** | Changed by the controller | Clock of the GPU cores (SM clock), chosen from your measurements |

> **Both change settings of the real GPUs.** Run them as root, and only on GPUs that nothing else uses. The original
> setting is restored at the end, also after an error. A second process, the watchdog, restores it if the main process
> dies, hangs for more than 10 seconds or loses the lock. Nothing can restore it if the machine loses power or the
> watchdog is killed too. See [If a run breaks](#if-a-run-breaks).

You need a [dynamic run of P](dynamic-load.md) and its
[replay input](dynamic-load.md#any-group-with-a-preset-file). Install Zeus once and use this Python for every command of
this page:

```bash
python3 -m venv .venv-zeus
.venv-zeus/bin/pip install -r scripts/requirements/requirements-zeus-power.txt
```

The environment must not contain `CUDA_VISIBLE_DEVICES` or a variable that starts with `ZEUSD`. Both would change which
GPUs Zeus controls.

## Z: power limit

First you measure how long the same work takes at several power limits. For each request rate, Zeus then picks the lowest
limit that takes at most 10 percent longer than the highest limit. During the run, Z counts the requests of the last 20
seconds and sets the limit for this rate, for all GPUs of the target at once.

### 1. Measure

```bash
.venv-zeus/bin/python3 scripts/energyops-calibrate-zeus.py --config my-project/inputs/replay.input.json \
  --replicas 2 --watts 250 325 400 --qps 6 12 20 --seconds 180 --output my-project/zeus-2
.venv-zeus/bin/python3 scripts/energyops-calibrate-zeus.py --execute-plan my-project/zeus-2/plan.json --execute
```

The first command only writes the plan. The second measures every limit at every rate, here nine measurements.

- The highest value of `--watts` must be the current limit of the GPUs. The others must be allowed by the GPU; see
  `nvidia-smi -q -d POWER`.
- The last value of `--qps` must be above the highest rate of the curve, by about 20 percent: random arrivals can be
  higher for a few seconds, and Z stops the run if it has no measurement for the rate.
- Each rate plus 1 must be within the confirmed capacity of this replica count.
- The measurements use requests of their own, not those of the run that Z will repeat. `--seed` selects them.
- Every measurement has to meet the latency limits. If one fails, for example at the lowest power, the tool stops. Write
  a new plan without that value.
- To continue after an interruption, move the folder of the interrupted measurement and its `NAME.*` files away and add
  `--resume`. The finished measurements are kept.

The result is `my-project/zeus-2/measurements.json`. It is valid for this replica count only.

### 2. Create the input

```bash
python3 - <<'EOF'
import hashlib, json
from pathlib import Path

project = Path("my-project").resolve()
measurements = project / "zeus-2/measurements.json"
policy = json.loads(Path("examples/energyops/fixed-load-zeus-policy.pending.json").read_bytes())
policy["measurements"] = {"id": str(measurements), "sha256": hashlib.sha256(measurements.read_bytes()).hexdigest()}
config = json.loads((project / "inputs/replay.input.json").read_bytes())
for name in ("nativeKeda", "nativeGPU", "nativeKV", "nativePower"):
    config.pop(name, None)
config.update(group="Z", zeusPower=policy)
config["request"].update(initialReplicas=2, allowedReplicas=[2])
(project / "inputs/zeus-2.json").write_text(json.dumps(config, indent=2))
EOF
```

The numbers in the example policy belong to the method, and other values are refused: `slowdownFactor` 1.1 is the 10
percent from above, `intervalSeconds` 2 is the time between two decisions, `observationSeconds` 20 is the time over which
requests are counted, and `watchdogSeconds` 10 is the limit of the watchdog.

### 3. Run

Add `zeus-2.json` to the [preset file](dynamic-load.md#any-group-with-a-preset-file) as group Z, with the absolute path of
`.venv-zeus/bin/python3` as `python`. Then:

```bash
python3 scripts/energyops-run-dynamic.py --presets my-project/presets.json --group Z --replicas 2 --check
python3 scripts/energyops-run-dynamic.py --presets my-project/presets.json --group Z --replicas 2
```

`zeus-power/decisions.jsonl` in the result folder lists every rate and the limit chosen for it.

## P-f: replicas and clocks

P-f predicts the load like P. Then it looks up a rule that you made from your measurements: up to this rate, use so many
replicas at this clock. While the replica count changes, the clocks are automatic. It lowers a clock only while the
queues are stable and the latency limits are met.

P-f is experimental. There is no launcher for it, and you choose the rules yourself.

### 1. Measure

Repeat this for each replica count that the rules will use, with a folder for each, such as `clocks-2`:

```bash
.venv-zeus/bin/python3 scripts/energyops-calibrate-frequency.py --config my-project/inputs/replay.input.json \
  --replicas 1 --qps 4 8 --frequencies 0 1200 900 --power-watts 400 --confirm-original-sm-auto \
  --output my-project/clocks-1
.venv-zeus/bin/python3 scripts/energyops-calibrate-frequency.py --execute-plan my-project/clocks-1/plan.json --execute
```

- `--frequencies` starts with 0, which means automatic. `nvidia-smi -q -d SUPPORTED_CLOCKS` lists the others.
- `--power-watts` is the current power limit. It is checked and not changed.
- `--confirm-original-sm-auto` states that no clock is locked now, because the tool resets the clocks to automatic at the
  end.
- As for Z, each rate plus 1 must be within the confirmed capacity, and `--seed` selects the requests.
- `--short-run-budget-seconds 120 --seconds 45` makes a quick first look possible. The Deployment must then have the
  replica count of `--replicas` already, and each rate must be at least 8, because every 10 seconds need 50 requests.
- An interrupted plan cannot be continued. Prepare a new one.

`my-project/clocks-1/frequency-screening-results.json` refers to one file per measurement, with `joulesPerOutputToken`.

### 2. Create the input

Pick the best clock for each rate and write the rules into `RULES`. The rates must increase, and the replica counts must
not decrease. P-f stops the run if the load it expects is above the last rate. For the curve of the guide that is about
25 requests per second, see [Leave room for P](dynamic-load.md#leave-room-for-p).

```bash
python3 - <<'EOF'
import datetime, hashlib, json
from pathlib import Path

RULES = [(1, 4, 900), (1, 8, 1200), (2, 25, 0)]  # replicas, up to this rate, clock in MHz (0 = automatic)

def reference(path):
    return {"id": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}

project = Path("my-project").resolve()
rules = []
for replicas, qps, mhz in RULES:
    results = json.loads((project / f"clocks-{replicas}/frequency-screening-results.json").read_bytes())
    run = next(r for r in results["runs"] if (r["qps"], r["mhz"]) == (qps, mhz))
    rules.append({"replicas": replicas, "mhz": mhz, "coverageQps": qps,
                  "measurement": run["measurement"], "sourceInput": run["config"]})
profile = project / "inputs/clock-profile.json"
profile.write_text(json.dumps({"version": "energyops-sparse-sm-frequency-profile-v1",
                               "cells": [{"measurement": rule["measurement"]} for rule in rules]}))
config = json.loads((project / "inputs/replay.input.json").read_bytes())
for name in ("nativeKeda", "nativeGPU", "nativeKV", "nativePower"):
    config.pop(name, None)
config.update(group="P-f", comparisonID="clocks-1", frequencyControl={
    "profile": reference(profile), "originalAutoConfirmed": True, "sampleSeconds": 5,
    "rules": rules, "mixedDurationAuthorized": False})
config["request"].update(runID="clocks-1", initialReplicas=1, allowedReplicas=[1, 2])
config["validUntil"] = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=30)).isoformat()
(project / "inputs/clocks.json").write_text(json.dumps(config, indent=2))
EOF
```

Set `mixedDurationAuthorized` to `true` if you used the quick measurements, because their time windows are shorter.

### 3. Run

The input is valid for 30 minutes. After that, run the script of step 2 again. For the next run, change `clocks-1` in it
as well.

```bash
export PATH="$PWD/.venv-zeus/bin:$PATH"
bin/energyops fixed-load-live -input my-project/inputs/clocks.json                     # check only
bin/energyops fixed-load-live -input my-project/inputs/clocks.json \
  -output my-project/runs/dynamic/clocks-1 -execute
```

`frequency-control/sm-clocks.jsonl` in the result folder lists the clocks that the GPUs had. The dashboard does not show
runs of P-f.

## If a run breaks

The original settings are in `zeus-power/state.json` or `frequency-control/state.json` in the result folder. If the
status there is `recovery-failed`, the tool found something it did not expect, for example another process on the GPU. It
then leaves the GPU alone and keeps the lock. Restore the settings yourself:

```bash
nvidia-smi --query-gpu=uuid,power.limit,clocks.sm --format=csv
nvidia-smi -i GPU-UUID -pl 400    # the original power limit
nvidia-smi -i GPU-UUID -rgc       # automatic clocks
```

Then [release the lock](getting-started.md#release-the-lock-of-a-broken-run).
