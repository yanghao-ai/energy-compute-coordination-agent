# Roadmap

These are ideas for later versions, in no particular order. None of them has a date. The
[issues](https://github.com/aitra-ai/energy-compute-coordination-agent/issues) show what is being worked on, and the
[changelog](CHANGELOG.md) shows what is done.

## Evidence

- Publish results from real hardware together with the raw data, so that others can check them.
- Repeat a comparison several times and report how much the results vary. Today, one comparison is one sequence of runs.

## Operation

- Run the controller all the time, for example as an operator. Today it works for the length of one run.
- Prepare group P-f with a command, like the other groups. Today the guide contains a script for it.
- Tell before a dynamic run whether the load that P will expect stays within the calibrated capacity. Today you
  [calculate it](docs/guides/dynamic-load.md#leave-room-for-p) yourself.

## Hardware and software

- Read energy for each GPU from NVML, for nodes without a DCGM exporter.
- Support replicas with more than one GPU, and models that are spread over several nodes.
- Support inference servers other than vLLM in the calibration and the experiments. The meter can already read them.

## Not planned

- Monitoring of whole clusters. [Aitra Meter](https://github.com/aitra-ai/aitra-meter) does that.
- A gateway for production traffic.

To propose something, [open an issue](https://github.com/aitra-ai/energy-compute-coordination-agent/issues/new/choose) and
describe what you need it for.
