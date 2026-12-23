// Package energyops holds the decision rules and the run protocol of the
// Energy-Compute Coordination Agent.
//
// A run compares one group on one Deployment: P (this project's controller),
// P-f (P plus an SM clock per replica count), F (fixed replicas), K, G, V and W
// (KEDA on queue length, GPU utilization, KV cache and GPU power), A (AIBrix
// solver), R (native priority routing) and Z (Zeus power cap).
//
// Profiles, bindings, traces and grants are read from files pinned by SHA-256.
// A run holds a Lease on its target, keeps an audit ledger next to its evidence
// and refuses to continue when an input or a measurement does not check out.
package energyops
