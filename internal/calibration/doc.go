// Package calibration defines the evidence contracts shared with calibration
// and a standalone library that plans capacity and efficiency measurements.
//
// The planner is offline: it neither sends load nor talks to a cluster, and no
// command uses it yet. Calibration itself runs through
// scripts/energyops-benchmark.py.
package calibration
