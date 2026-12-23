# Changelog

This file lists what changed in each version. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
versions follow [Semantic Versioning](https://semver.org/). Before 1.0, a minor version can contain incompatible changes.

## [Unreleased]

The first public version.

### Added

- **Calibration.** Searches the request rate that each replica count can serve within your latency limits, measures the energy
  per output token for each load and replica count, and writes a profile for the controller.
- **The CPCA controller** (groups P and P-f) for constant and changing load.
- **Baselines** that serve the same requests: a fixed replica count (F), KEDA with queue length, GPU utilization, KV-cache usage
  or GPU power (K, G, V, W), the AIBrix solver (A), vLLM priority scheduling (R) and Zeus power limits (Z).
- **`cpca-meter`**, which extends [Aitra Meter](https://github.com/aitra-ai/aitra-meter) with snapshots that join the energy
  of each GPU, the tokens of each vLLM Pod and the kubelet's GPU assignments.
- **Comparisons.** Every group can repeat a recorded sequence of requests. Results are compared only if the runs are
  comparable.
- **A web dashboard** for finished runs, in English and Chinese.
- **Kubernetes manifests** for vLLM, the DCGM exporter and Prometheus, and example configurations.
