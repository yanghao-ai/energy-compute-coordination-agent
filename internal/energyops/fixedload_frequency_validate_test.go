package energyops

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type frequencyCase struct {
	replicas, mhz int
	qps           float64
	watts         int
	qualified     bool
}

func frequencyFixture(t *testing.T, cases ...frequencyCase) FixedLoadLiveConfig {
	t.Helper()
	root := t.TempDir()
	ref := func(name string, value any) CalibrationEvidenceRef {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		return fixedLoadRawRef(path, raw)
	}
	trace := ref("trace.jsonl", map[string]any{})
	workload := strings.Repeat("a", 64)
	c := FixedLoadLiveConfig{Group: "P-f", ComparisonID: "pf", RuntimeImage: "image",
		Manifest: CalibrationEvidenceRef{SHA256: "manifest"},
		Request: FixedLoadRequest{AllowedReplicas: []int{1, 2}, WorkloadDigest: "sha256:" + workload,
			Target: FixedLoadTarget{UID: "target"}},
		FormalTrace: &trace, Dynamic: &FixedLoadDynamicConfig{ArrivalMode: "poisson"}}
	frequency := FixedLoadFrequencyConfig{OriginalAutoConfirmed: true, SampleSeconds: 5}
	cells := []map[string]any{}
	for i, tc := range cases {
		name := string(rune('a' + i))
		clocks := FixedLoadSMClocks{MHz: tc.mhz}
		source := c
		source.Request.InitialReplicas, source.Request.QPS = tc.replicas, tc.qps
		source.ZeusCalibration = &FixedLoadZeusCalibration{SMClocks: &clocks}
		measurement := ref("measurement-"+name+".json", map[string]any{
			"version": "energyops-sm-frequency-screening-run-v1", "replicas": tc.replicas,
			"qpsMax": tc.qps, "smClocks": clocks, "chainPass": true, "cleanupComplete": true,
			"liveSLOPass": tc.qualified, "energyValid": true, "identityPass": true,
			"powerReadbackPass": true, "runtimeImage": "image", "manifestSHA256": "manifest",
			"workloadSHA256": workload, "powerWatts": tc.watts, "targetUID": "target"})
		cells = append(cells, map[string]any{"measurement": measurement})
		frequency.Rules = append(frequency.Rules, FixedLoadFrequencyRule{Replicas: tc.replicas,
			MHz: tc.mhz, CoverageQPS: tc.qps, Measurement: measurement,
			SourceInput: ref("source-"+name+".json", source)})
	}
	frequency.Profile = ref("profile.json", map[string]any{
		"version": "energyops-sparse-sm-frequency-profile-v1", "cells": cells})
	c.FrequencyControl = &frequency
	return c
}

func TestFrequencyRulesFollowMeasurementsOfAnyGPUModel(t *testing.T) {
	for name, tc := range map[string]struct {
		cases []frequencyCase
		valid bool
	}{
		"another GPU model": {[]frequencyCase{{1, 900, 10, 300, true}, {1, 0, 14, 300, true}, {2, 900, 20, 300, true}}, true},
		"single rule":       {[]frequencyCase{{2, 1050, 40, 400, true}}, true},
		"no rules":          {nil, false},
		"flat coverage":     {[]frequencyCase{{1, 900, 10, 300, true}, {1, 0, 10, 300, true}}, false},
		"fewer replicas":    {[]frequencyCase{{2, 900, 10, 300, true}, {1, 0, 14, 300, true}}, false},
		"outside the grant": {[]frequencyCase{{3, 900, 10, 300, true}}, false},
		"mixed power caps":  {[]frequencyCase{{1, 900, 10, 300, true}, {1, 0, 14, 400, true}}, false},
		"missed SLO":        {[]frequencyCase{{1, 900, 10, 300, false}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			err := frequencyFixture(t, tc.cases...).validateFrequency()
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v, got %v", tc.valid, err)
			}
		})
	}
}
