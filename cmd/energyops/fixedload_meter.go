package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/energyops"
)

func fixedLoadDecideMeter(args []string) error {
	return runFixedLoadDecideMeter(args, os.Stdout)
}

func runFixedLoadDecideMeter(args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("fixed-load-decide-meter", flag.ContinueOnError)
	var ref energyops.CalibrationEvidenceRef
	flags.StringVar(&ref.ID, "profile", "", "Sealed fixed-load profile JSON")
	flags.StringVar(&ref.SHA256, "sha256", "", "Pinned SHA256 of profile")
	requestPath := flags.String("request", "", "Fixed-load decision request JSON")
	evidencePath := flags.String("evidence", "", "Aitra Meter decision evidence JSON")
	qpsTolerance := flags.Float64("qps-tolerance", -1, "Optional override for relative QPS tolerance [0,1]")
	nowRaw := flags.String("now", "", "Optional RFC3339 evaluation timestamp (defaults to current UTC time)")
	outputPath := flags.String("output", "", "Optional file path to write the decision JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || ref.ID == "" || ref.SHA256 == "" || *requestPath == "" || *evidencePath == "" {
		return fmt.Errorf("fixed-load-decide-meter requires -profile, -sha256, -request and -evidence")
	}

	profile, err := energyops.LoadFixedLoadProfile(ref)
	if err != nil {
		return err
	}
	var request energyops.FixedLoadRequest
	if err := readJSONFile(*requestPath, &request); err != nil {
		return fmt.Errorf("read request: %w", err)
	}
	var evidence energyops.MeterDecisionEvidence
	if err := readJSONFile(*evidencePath, &evidence); err != nil {
		return fmt.Errorf("read meter evidence: %w", err)
	}
	if *qpsTolerance >= 0 {
		evidence.QPSRelativeTolerance = *qpsTolerance
	}

	clock := time.Now
	if *nowRaw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, *nowRaw)
		if err != nil {
			return fmt.Errorf("parse -now: %w", err)
		}
		clock = func() time.Time { return parsed.UTC() }
	}

	decision, err := energyops.DecideFixedLoadWithMeter(profile, request, evidence, clock)
	if err != nil {
		return err
	}

	encoded, err := json.MarshalIndent(decision, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if *outputPath != "" {
		file, err := os.OpenFile(*outputPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return fmt.Errorf("write output: %w", err)
		}
		defer func() { _ = file.Close() }()
		if _, err := file.Write(encoded); err != nil {
			return fmt.Errorf("write output: %w", err)
		}
	}
	_, err = stdout.Write(encoded)
	return err
}

func readJSONFile(path string, target any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, target)
}
