# Meter

`cpca-meter` reads the energy counter of every GPU and the token counters of every vLLM Pod, and knows from the kubelet
which GPU belongs to which Pod. It answers with all of this in one snapshot. The controller, the calibration and the
driver get energy and tokens only from here.

The meter is strict: if a value is missing, too old or contradictory, it answers with an error and never with an
estimate. The [configuration](configuration.md#meterjson) page lists its settings.

```bash
export CPCA_METER_TOKEN="$(openssl rand -hex 32)"
bin/cpca-meter -config my-project/meter.json
```

It listens on `127.0.0.1:8089`; `-listen` changes that. The connection is not encrypted. Keep it on the node, or put a
proxy with TLS in front of it.

## Snapshot API

```bash
curl -H "Authorization: Bearer $CPCA_METER_TOKEN" http://127.0.0.1:8089/api/v1/snapshot
```

Each request reads all sources again. The answer, shortened:

```json
{
  "version": "cpca-meter-snapshot-v1",
  "meterID": "cpca-meter",
  "scopeID": "qwen25-7b",
  "node": "gpu-node-1",
  "startedAt": "2026-01-01T12:00:00.000Z",
  "completedAt": "2026-01-01T12:00:00.045Z",
  "energyJoules": {"GPU-a": 1000563.4, "GPU-b": 1000555.6},
  "temperatureC": {"GPU-a": 61, "GPU-b": 34},
  "readings": [
    {"pod": "qwen25-7b-x", "podUID": "…", "gpuUUIDs": ["GPU-a"], "ready": true,
     "outputTokens": 912345, "running": 12, "waiting": 0}
  ],
  "persisted": false,
  "digest": "sha256:…"
}
```

`energyJoules` and `outputTokens` are counters that only grow. The energy per token of a period is the difference between
two snapshots: joules divided by tokens. `digest` protects a stored snapshot against accidental changes; it is not a
signature.

`cpca-observe` reads a snapshot and checks it: identity, age, duration, and with `-require-engine-identity` or
`-max-counter-stall` even more.

### Errors

| Status | Meaning |
| --- | --- |
| 401 | Wrong or missing token |
| 503 | No valid snapshot. The text says why |

Common reasons for 503 are a DCGM exporter that does not answer or does not give its energy in millijoules, a Pod without
its own GPU, and a Pod that started or stopped during the snapshot. With `"skipTransitioning": true` the last case is only
a problem for Pods that are already serving.

## Prometheus metrics

`-metrics-addr` starts a second, separate port without a password:

```bash
bin/cpca-meter -config my-project/meter.json -metrics-addr 127.0.0.1:9101 \
  -electricity-cost-per-kwh 0.12 -grid-gco2-per-kwh 400
```

| Path | Content |
| --- | --- |
| `/metrics` | The metrics below |
| `/api/v1/namespaces?from=…&to=…&pue=1.0` | Energy, tokens and cost for each namespace, the last 30 days by default. Times in RFC 3339 |
| `/healthz` | `ok` |

The names and labels are those of [Aitra Meter](https://github.com/aitra-ai/aitra-meter), so its dashboards and alerts work
here too:

| Metric | Meaning |
| --- | --- |
| `aitra_j_per_token`, `aitra_tokens_per_joule`, `aitra_model_energy_per_1m_tokens` | Energy per token, in three forms |
| `aitra_cost_per_million_tokens_usd`, `aitra_model_cost_per_1m_tokens_usd` | Cost, if you gave a price |
| `aitra_co2_per_token_grams` | Emissions, if you gave the carbon intensity |
| `aitra_model_tokens_total` | Output tokens of each model |
| `aitra_namespace_energy_joules_total`, `aitra_namespace_tokens_total`, `aitra_tenant_cost_usd_total` | Totals for each namespace and team |
| `aitra_gpu_power_watts`, `aitra_idle_power_watts` | Mean power of the GPUs of a model, and of the GPUs without a Pod, for each node |
| `aitra_gpu_serving_utilization_ratio`, `aitra_idle_time_ratio` | Share of the time in which the node served requests, and the rest |
| `aitra_gpu_utilization_efficiency` | Output tokens per second |
| `aitra_measurement_cv`, `aitra_measurement_window_stable` | How much the energy per token varies between windows, and whether it is stable |

These values are means over 30 seconds (`-window-seconds`) and are meant for monitoring. The experiments do not use them.

The totals in `/metrics` start again at zero when the meter restarts. With `-sqlite-path`, `/api/v1/namespaces` still knows
the time before. `-grpc-addr` also accepts reports from other Aitra Meter agents. Instead of `-metrics-addr`,
`-aggregator ADDRESS` sends the reports of this meter to an Aitra Meter that runs elsewhere.

Labels and annotations on the Pods fill the labels of the metrics:

| On the Pod | Meaning |
| --- | --- |
| Label `aitra-ai.github.io/model-name` | Name under which vLLM serves the model |
| Annotations `aitra-ai.github.io/workload`, `aitra-ai.github.io/precision` | Kind of work, and number format |
| Annotations `aitra-ai.github.io/team`, `aitra-ai.github.io/cost-centre` | Who pays |

The meter reads the annotations only from Pods with this label. The example manifest does not set it.

## Stored evidence and request events

With `runID` and `evidencePath`, the meter writes every snapshot to a SQLite file before it answers. A client can insist on
that with `cpca-observe -run RUN_ID -require-durable`.

The meter can then also store when each request started and how it ended, and calculate latency and arrival rate from it:

| Endpoint | Token | Purpose |
| --- | --- | --- |
| `POST /api/v1/requests/plan` | `CPCA_METER_REQUEST_TOKEN` | Register the requests that will be sent |
| `POST /api/v1/requests/events` | `CPCA_METER_REQUEST_TOKEN` | Report the start and the result of a request |
| `POST /api/v1/requests/quality` | `CPCA_METER_TOKEN` | Success rate and latencies of a period |
| `POST /api/v1/requests/load` | `CPCA_METER_TOKEN` | Arrival rate and its trend |

`CPCA_METER_REQUEST_TOKEN` switches these endpoints on. It must be different from the other token, and the meter does not
start with it unless `runID` and `evidencePath` are set. Prompts and answers are never stored. The experiments of this
project do not need the endpoints.

`energyops-loadgen.py --meter-config FILE` uses them. It sends its requests through the gateway described below. The file
contains `meterURL`, `gatewayURL`, `meterID`, `scopeID`, `node`, `runID`, `targetUID`, `nonce` and `timeoutSeconds`.

## Automatic collection

This part is experimental, and no script of this repository uses it. With the block `automatic`, the meter reads all
sources at a fixed interval and also acts as a gateway: clients send their requests to the meter, which passes them on to
the replicas. A new replica gets requests only after its counters are stored, and a replica that stops is taken out first.

| Field in `automatic` | Meaning |
| --- | --- |
| `binding` | `scopeID` and `runID` as above, `targetUID` of the Deployment, and `nonce`, a random text for this run |
| `gatewayListen` | Address for the clients. They need `CPCA_GATEWAY_TOKEN` |
| `pollMilliseconds` | Interval, 100 to 60000 |
| `drainDirectory` | Folder with the final counters of stopped replicas |
| `exitTimeoutSeconds`, `requestTimeoutSeconds` | Limits, 1 to 3600 |
| `residencyBounds` | Assumptions for the energy of GPUs that change their owner: `maxSampleGap` and `exporterLagBound` in nanoseconds, `lagBasis` with the value `configured-upper-bound`, and `lagEvidenceDigest`, the SHA-256 of a file that explains the bound |

It also needs `runID`, `evidencePath` and `helperSHA256`. `GET /api/v1/cycle` returns the last complete reading, and
`POST /api/v1/residency/energy` the lower and upper limit of the energy between two readings.

## Other inference servers

`"inferenceProvider": "generic-prometheus"` reads any server with Prometheus counters. Give the names in `inferenceConfig`:

| Key | Default |
| --- | --- |
| `output_tokens_metric` | `inference_output_tokens_total` |
| `requests_running_metric` | `inference_requests_running` |
| `model_name_label` | `model_name` |

This works for snapshots and metrics. It is less strict than vLLM: the number of waiting requests is always 0, a missing
metric for the running requests counts as 0, and a missing model name as `unknown`. The experiments themselves need vLLM.
