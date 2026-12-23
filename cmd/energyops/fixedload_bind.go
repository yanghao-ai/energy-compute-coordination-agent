package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/energyops"
)

func fixedLoadBind(args []string) error {
	flags := flag.NewFlagSet("fixed-load-bind", flag.ContinueOnError)
	input := flags.String("input", "", "Proposed benchmark live grant")
	output := flags.String("output", "", "New read-only deployment binding evidence")
	capture := flags.Bool("capture-baseline", false, "Capture strict original endpoint/hardware baseline before an exit-budget rollout")
	preview := flags.Bool("preview-gpus", false, "Preview the user-requested GPU count without binding or execution")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *input == "" || *output == "" || flags.NArg() != 0 || *capture && *preview {
		return fmt.Errorf("fixed-load-bind requires -input and a new -output")
	}
	raw, err := os.ReadFile(*input)
	if err != nil {
		return err
	}
	var cfg energyops.FixedLoadLiveConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	if cfg.Kubeconfig == "" || cfg.Context == "" {
		return fmt.Errorf("binding requires explicit kubeconfig and context")
	}
	profile, err := energyops.LoadFixedLoadProfile(cfg.Profile)
	if err != nil {
		return err
	}
	restConfig, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		&clientcmd.ClientConfigLoadingRules{ExplicitPath: cfg.Kubeconfig},
		&clientcmd.ConfigOverrides{CurrentContext: cfg.Context}).ClientConfig()
	if err != nil {
		return err
	}
	restConfig.Timeout = 10 * time.Second
	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var inspection *energyops.FixedLoadBindingInspection
	if *capture || cfg.RebindingBaseline.ID != "" {
		if cfg.Driver == "" {
			return fmt.Errorf("baseline/rebinding requires the local read-only inspection adapter")
		}
		// The driver path comes from the operator's own configuration, not from remote input.
		probe := exec.CommandContext(ctx, "python3", cfg.Driver, "--inspect-binding", "--input", *input) //nolint:gosec
		probe.Stderr = os.Stderr
		raw, err := probe.Output()
		if err != nil {
			return fmt.Errorf("read-only binding inspection: %w", err)
		}
		inspection = new(energyops.FixedLoadBindingInspection)
		if err := json.Unmarshal(raw, inspection); err != nil {
			return err
		}
	}
	var evidence any
	if *preview {
		evidence, err = energyops.PreviewFixedLoadGPUCandidates(ctx, profile, cfg, client, inspection)
	} else {
		evidence, err = energyops.BindFixedLoadDeploymentInspected(ctx, profile, cfg, client, inspection, *capture)
	}
	if err != nil {
		return err
	}
	file, err := os.OpenFile(*output, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := json.NewEncoder(file).Encode(evidence); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(evidence)
}
