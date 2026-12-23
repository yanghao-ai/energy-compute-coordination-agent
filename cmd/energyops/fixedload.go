package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/energyops"
)

func fixedLoadProfile(args []string) error {
	flags := flag.NewFlagSet("fixed-load-profile", flag.ContinueOnError)
	var ref energyops.CalibrationEvidenceRef
	flags.StringVar(&ref.ID, "profile", "", "Controller profile, JSON")
	flags.StringVar(&ref.SHA256, "sha256", "", "SHA-256 of the profile")
	if err := flags.Parse(args); err != nil {
		return err
	}

	if flags.NArg() != 0 {
		return fmt.Errorf("fixed-load-profile accepts flags only")
	}
	profile, err := energyops.LoadFixedLoadProfile(ref)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(profile)
}

func fixedLoadAdmission(args []string) error {
	flags := flag.NewFlagSet("fixed-load-admit", flag.ContinueOnError)
	var ref energyops.CalibrationEvidenceRef
	flags.StringVar(&ref.ID, "profile", "", "Sealed fixed-load profile JSON")
	flags.StringVar(&ref.SHA256, "sha256", "", "Pinned SHA256 of profile")
	qps := flags.Float64("qps", 0, "Total offered QPS")
	replicas := flags.Int("replicas", 0, "Requested startup replicas")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("fixed-load-admit accepts flags only")
	}
	profile, err := energyops.LoadFixedLoadProfile(ref)
	if err != nil {
		return err
	}
	out, err := energyops.AdmitFixedLoad(profile, *qps, *replicas)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		return err
	}
	if out.Outcome != "admit" {
		return fmt.Errorf("%s: %s", out.Reason, out.Message)
	}
	return nil
}

func fixedLoadBenchmarkImport(args []string) error {
	flags := flag.NewFlagSet("fixed-load-profile-import", flag.ContinueOnError)
	var ref energyops.CalibrationEvidenceRef
	flags.StringVar(&ref.ID, "input", "", "Offline benchmark v2/v3 export")
	flags.StringVar(&ref.SHA256, "sha256", "", "Pinned SHA256 of the export")
	output := flags.String("output", "", "New sealed offline controller profile")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *output == "" {
		return fmt.Errorf("fixed-load-profile-import requires -input, -sha256 and -output")
	}
	profile, err := energyops.ImportFixedLoadBenchmark(ref)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(*output, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(profile); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"output": *output, "profileDigest": profile.Digest, "cells": len(profile.Cells), "offlineOnly": true})
}

func fixedLoadLive(args []string) error {
	flags := flag.NewFlagSet("fixed-load-live", flag.ContinueOnError)
	input := flags.String("input", "", "Strict JSON with one experimental grant and measured profile")
	output := flags.String("output", "", "New private evidence directory")
	execute := flags.Bool("execute", false, "Explicitly enable real load and named-target scale writes")
	replicas := flags.Int("replicas", 0, "Override initial replicas within the frozen grant")
	qps := flags.Float64("qps", 0, "Override fixed offered QPS; never automatically lowered")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *input == "" || flags.NArg() != 0 || *execute && *output == "" {
		return fmt.Errorf("fixed-load-live requires -input and, for -execute, a new -output")
	}
	file, err := os.Open(*input)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	var cfg energyops.FixedLoadLiveConfig
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("expected exactly one live configuration object")
	}
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "replicas":
			cfg.Request.InitialReplicas = *replicas
		case "qps":
			cfg.Request.QPS = *qps
		}
	})
	profile, err := cfg.Validate()
	if err != nil {
		return err
	}
	if !*execute {
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"sourceMode": "validation-only",
			"profileDigest": profile.Digest, "realAccess": false, "request": cfg.Request})
	}
	restConfig, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		&clientcmd.ClientConfigLoadingRules{ExplicitPath: cfg.Kubeconfig},
		&clientcmd.ConfigOverrides{CurrentContext: cfg.Context}).ClientConfig()
	if err != nil {
		return err
	}
	restConfig.Timeout = time.Duration(cfg.Request.ActionTimeout)
	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return err
	}
	driver, err := energyops.NewFixedLoadProcessDriver(cfg.Driver,
		time.Duration(cfg.Protocol.WarmupTimeout)+time.Duration(cfg.Protocol.RequestTimeout))
	if err != nil {
		return err
	}
	defer func() { _ = driver.Close() }()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	result, runErr := energyops.RunFixedLoadLive(ctx, cfg, *output, client, driver)
	encodeErr := json.NewEncoder(os.Stdout).Encode(result)
	if runErr != nil {
		return runErr
	}
	return encodeErr
}
