# internal/meter

The code behind `cpca-meter`. How to run it and what its API returns is described in the
[meter reference](../../docs/reference/meter.md).

## Origin

It extends [Aitra Meter](https://github.com/aitra-ai/aitra-meter) at commit
[`fd7c25f`](https://github.com/aitra-ai/aitra-meter/tree/fd7c25fe94d43895e5e594ec365911a76c0ec3a2). `UPSTREAM.json` lists
which files come from there and how they differ, and `NOTICE` holds the attribution.

Files from Aitra Meter change only in their import paths. Additions go into files of their own, for example `strict.go` next
to a provider. That keeps it easy to take over later changes.

## Packages

| Package | Content |
| --- | --- |
| `meter` | Takes snapshots, finds Pods and their GPUs, serves the HTTP API |
| `contract` | Types and checks of everything that leaves the meter. No access to sensors or Kubernetes |
| `client` | HTTP client for the API |
| `evidence` | SQLite journal for snapshots and request events |
| `sources` | Identity of the vLLM process, its final counters, and the proof that a GPU is free |
| `workload` | Request events and the gateway of the automatic collection |
| `aggregation` | Metrics compatible with Aitra Meter |
| `provider` | Readers for DCGM, vLLM and others |
| `proto` | gRPC messages of Aitra Meter |

## Rules

- A missing, old or contradictory value is an error. Nothing is filled in, reused or estimated. The only exception is the
  reader `generic-prometheus`, which has no number of waiting requests and accepts servers without the other two values.
- Each GPU belongs to at most one Pod. Shared GPUs and MIG are refused.
- A snapshot reads the GPU assignments before and after the counters. If they differ, it is refused.
- Energy per token is only calculated between two snapshots with the same processes and GPUs. A counter that goes backwards
  is an error, not zero.
- The times in a snapshot say when the meter read a value. They do not prove when the exporter updated it.

## Tests

```bash
go test -race ./internal/meter/... ./cmd/cpca-meter
```

They use local HTTP servers and a fake Kubernetes client. No GPU or cluster is needed.
