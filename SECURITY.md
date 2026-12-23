# Security policy

## Report a vulnerability

Please do not open a public issue. Use **Report a vulnerability** on the
[security page](https://github.com/aitra-ai/energy-compute-coordination-agent/security) of this repository. Only the
maintainers can read these reports.

Tell us which version you use, what an attacker could do, and how to reproduce it.

We fix a confirmed problem before we publish it, and name you in the advisory unless you do not want that.

## Supported versions

Only the latest release receives fixes.

## What to know before you run it

- **It needs root on the GPU node.** The tools read the kubelet's device assignments, talk to the container runtime and, for
  groups Z and P-f, change GPU settings. Use a node that you may use for experiments.
- **It changes a running Deployment.** Runs with `--execute` scale it, and group R also restarts it. Do not point the tools at a
  service that other people depend on. Give the kubeconfig only the
  [permissions](docs/reference/configuration.md#permissions) it needs.
- **The meter is not encrypted.** It listens on `127.0.0.1` and asks for a token. If other machines must reach it, put a proxy
  with TLS in front of it. The port for Prometheus metrics (`-metrics-addr`) and the gRPC port (`-grpc-addr`) have no
  authentication.
- **Tokens come from environment variables** and are not written to results.
- **Your prompts are stored as plain text** in the prepared dataset, in the results of a calibration (`*-trace.json`) and
  in those of the quick scans. The results of a run contain no prompts, only the texts of `expectedContains` if your
  prompts have them.
- **Results name your infrastructure**: GPU identifiers, Pod and node names, addresses and file paths. Check them before
  you publish them.
- **The dashboard has no login by default.** It listens on `127.0.0.1` only. To open it to other machines, set
  `DASHBOARD_PASSWORD` and use a proxy with TLS.
