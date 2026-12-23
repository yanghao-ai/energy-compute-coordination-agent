package energyops

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func benchmarkDecisionFixture(t *testing.T) (FixedLoadProfile, FixedLoadRequest, time.Time) {
	t.Helper()
	p, r, now := fixedLoadDecisionFixture()
	root := t.TempDir()
	hash := strings.Repeat("a", 64)
	ref := func(name string) CalibrationEvidenceRef {
		return CalibrationEvidenceRef{ID: filepath.Join(root, name), SHA256: hash}
	}
	p.Version, p.GPUUUIDs = fixedLoadBenchmarkVersion, []string{"GPU-one"}
	p.RepeatsPerCell = 2
	p.Inputs.Main, p.Inputs.Boundary = ref("profile.json"), ref("energy-profile.json")
	lower1, upper1, lower2, upper2 := 25.0, 26.0, 50.0, 51.0
	p.Benchmark = &FixedLoadBenchmark{
		RunDirectory: root, Plan: ref("plan.json"), Checksums: ref("checksums.json"),
		Evidence: []CalibrationEvidenceRef{p.Inputs.Main, p.Inputs.Boundary, ref("plan.json"), ref("checksums.json")},
		Identity: json.RawMessage(`{
			"model":{"name":"alternative","revision":"test","runtime":"vllm","runtimeImage":"test-image"},
			"engine":{"type":"vllm","version":"0.19.0"},"task":"summarization",
			"request":{"task":"summarization","minInputTokens":1,"maxInputTokens":10,"minOutputTokens":1,"maxTokens":20},
			"tokenizer":{"digest":"test-tokenizer"},"slo":{"minRequests":10},
			"protocol":{"measurementSeconds":180,"repeats":2},"manifest":{"task":"summarization"}}`),
		MeasurementSeconds: 180, IncludesIdleDrain: true, ExcludesWarmup: true,
		Aggregation:  "ratio-of-sums-across-prescribed-repeats",
		EnergyBounds: "measured-point-only; no confidence or transition bounds",
		Brackets: []FixedLoadBenchmarkBracket{
			{Layout: "single", Replicas: 1, Status: "bracket-confirmed", LowerQPS: &lower1, UpperQPS: &upper1},
			{Layout: "double", Replicas: 2, Status: "bracket-confirmed", LowerQPS: &lower2, UpperQPS: &upper2}},
	}
	for n, name := range []string{"single", "double"} {
		layout := FixedLoadBenchmarkLayout{Name: name, Replicas: n + 1, DeploymentIdentity: "declared-uid",
			EnergyScope: p.Scope, GPUUUIDs: p.GPUUUIDs}
		for endpoint := 0; endpoint <= n; endpoint++ {
			layout.Endpoints = append(layout.Endpoints, FixedLoadBenchmarkEndpoint{
				URL: fmt.Sprintf("http://127.0.0.1:9/%d", endpoint), Identity: fmt.Sprintf("endpoint-%d", endpoint)})
		}
		p.Benchmark.Layouts = append(p.Benchmark.Layouts, layout)
	}
	p.Cells = p.Cells[:2]
	for i := range p.Cells {
		cell := &p.Cells[i]
		cell.Profile, cell.Source = p.Inputs.Main, p.Inputs.Boundary
		cell.TraceSHA256 = ""
		cell.BenchmarkLayout = p.Benchmark.Layouts[i].Name
		cell.BenchmarkCapacityStatus = "pass"
		window := &cell.Windows[0]
		window.AccountingSeconds = 361
		window.Energy.AverageWatts = window.Energy.Joules / window.AccountingSeconds
		for index := 0; index < 2; index++ {
			id := fmt.Sprintf("%s-t0-r%d", cell.BenchmarkLayout, index)
			trace := ref(id + "-trace.json")
			repeat := FixedLoadBenchmarkRepeat{
				ID: id, Source: ref(id + ".json"), Trace: &trace, TraceSHA256: hash,
				Status: "pass", ServicePass: true, CapacityPass: true, EnergyValid: true, TokenUsageComplete: true,
				EnergyJ: window.Energy.Joules / 2, AccountingSeconds: 180.5, OutputTokens: window.OutputTokens / 2}
			cell.Repeats = append(cell.Repeats, repeat)
			p.Benchmark.Evidence = append(p.Benchmark.Evidence, repeat.Source, trace)
		}
	}
	r.Observation.GPUUUIDs = p.GPUUUIDs
	sealBenchmarkFixture(t, &p)
	r.ProfileDigest = p.Digest
	return p, r, now
}

func sealBenchmarkFixture(t *testing.T, p *FixedLoadProfile) {
	t.Helper()
	p.Digest = ""
	var err error
	p.Digest, err = cycleDigest(*p)
	if err != nil {
		t.Fatal(err)
	}
}

func TestBenchmarkProfileUsesFormalWindowAndRepeatAccountingSeparately(t *testing.T) {
	p, request, now := benchmarkDecisionFixture(t)
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		qps    float64
		target int
		reason string
	}{
		{25, 2, "exact-load-measured-j-per-token-reference"},
		{20, 1, "smallest-capacity-covered-measured-reference"},
	} {
		request.QPS, request.Observation.QPS = tc.qps, tc.qps
		out, err := DecideFixedLoad(p, request, func() time.Time { return now })
		if err != nil || out.TargetReplicas != tc.target || out.Reason != tc.reason {
			t.Fatalf("v2 did not enter the existing decision chain: %+v %v", out, err)
		}
		if out.Candidates[0].Window.Seconds != 180 || out.Candidates[0].Window.AccountingSeconds != 361 {
			t.Fatal("repeat envelope was replaced by the formal task duration")
		}
	}
}

func TestBenchmarkProfileRejectsContradictoryContracts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(*FixedLoadProfile)
	}{
		{"aggregate contradicts repeats", func(p *FixedLoadProfile) {
			w := &p.Cells[0].Windows[0]
			w.Energy.Joules *= 2
			w.Energy.LowerJ *= 2
			w.Energy.UpperJ *= 2
			w.Energy.AverageWatts *= 2
			w.JoulesPerToken *= 2
		}},
		{"formal window mismatch", func(p *FixedLoadProfile) { p.Cells[0].Windows[0].Seconds = 210 }},
		{"mixed GPU scope", func(p *FixedLoadProfile) { p.Benchmark.Layouts[1].EnergyScope = "layout-gpus" }},
		{"unconfirmed admission", func(p *FixedLoadProfile) { p.Benchmark.Brackets[0].Status = "search-ceiling-passed" }},
		{"failed queue cannot qualify", func(p *FixedLoadProfile) { p.Cells[0].Repeats[0].CapacityPass = false }},
		{"missing usage cannot qualify", func(p *FixedLoadProfile) { p.Cells[0].Repeats[0].TokenUsageComplete = false }},
		{"missing trace", func(p *FixedLoadProfile) { p.Cells[0].Repeats[0].Trace = nil }},
		{"different same-QPS request cohort", func(p *FixedLoadProfile) {
			repeat := &p.Cells[1].Repeats[0]
			repeat.TraceSHA256 = strings.Repeat("b", 64)
			repeat.Trace.SHA256 = repeat.TraceSHA256
			for i := range p.Benchmark.Evidence {
				if p.Benchmark.Evidence[i].ID == repeat.Trace.ID {
					p.Benchmark.Evidence[i].SHA256 = repeat.TraceSHA256
				}
			}
		}},
		{"out-of-run source", func(p *FixedLoadProfile) { p.Benchmark.Evidence[0].ID = "/outside/profile.json" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _, _ := benchmarkDecisionFixture(t)
			tc.modify(&p)
			sealBenchmarkFixture(t, &p)
			if err := p.Validate(); err == nil {
				t.Fatal("contradictory v2 data was accepted after resealing")
			}
		})
	}
}

func TestBenchmarkProfileLoadsButCannotEnableLiveExecution(t *testing.T) {
	p, _, _ := benchmarkDecisionFixture(t)
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "controller-profile.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	ref := CalibrationEvidenceRef{ID: path, SHA256: fmt.Sprintf("%x", sum)}
	if _, err := LoadFixedLoadProfile(ref); err != nil {
		t.Fatal(err)
	}
	if _, err := (FixedLoadLiveConfig{Profile: ref}).Validate(); err == nil || !strings.Contains(err.Error(), "offline-only") {
		t.Fatalf("unverified benchmark deployment could enter live preparation: %v", err)
	}
}

func TestLegacyProfileCannotOptIntoRepeatAccounting(t *testing.T) {
	p, _, _ := fixedLoadDecisionFixture()
	p.Cells[0].Windows[0].AccountingSeconds = 361
	sealBenchmarkFixture(t, &p)
	if err := p.Validate(); err == nil {
		t.Fatal("legacy window semantics were silently changed")
	}
}

func useConservativeBenchmark(t *testing.T, p *FixedLoadProfile) {
	t.Helper()
	p.Version, p.Scope = fixedLoadConservativeBenchmarkVersion, "layout-gpus"
	p.GPUUUIDs = []string{"GPU-one", "GPU-two"}
	p.Benchmark.CapacityPolicy = fixedLoadConservativeCapacityPolicy
	for i := range p.Benchmark.Layouts {
		p.Benchmark.Layouts[i].EnergyScope = p.Scope
		p.Benchmark.Layouts[i].GPUUUIDs = p.GPUUUIDs[:i+1]
		p.Benchmark.Brackets[i].Status = "inconclusive"
	}
	// The original fixture has a 25-QPS double-replica cell but a 50-QPS capacity bound.
	raw, _ := json.Marshal(p.Cells[1])
	var lower FixedLoadCell
	_ = json.Unmarshal(raw, &lower)
	lower.QPS = 50
	for i := range lower.Repeats {
		repeat := &lower.Repeats[i]
		repeat.ID = fmt.Sprintf("double-bound-r%d", i)
		repeat.Source.ID = filepath.Join(p.Benchmark.RunDirectory, repeat.ID+".json")
		repeat.Trace.ID = filepath.Join(p.Benchmark.RunDirectory, repeat.ID+"-trace.json")
		p.Benchmark.Evidence = append(p.Benchmark.Evidence, repeat.Source, *repeat.Trace)
	}
	p.Cells = append(p.Cells, lower)
	sealBenchmarkFixture(t, p)
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestConservativeLayoutProfilePreservesPassingBoundsAndRejectsUnsupportedClaims(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(*FixedLoadProfile)
	}{
		{"foreign inventory GPU", func(p *FixedLoadProfile) { p.GPUUUIDs = append(p.GPUUUIDs, "GPU-other") }},
		{"missing inventory GPU", func(p *FixedLoadProfile) { p.GPUUUIDs = p.GPUUUIDs[:1] }},
		{"duplicate layout GPU", func(p *FixedLoadProfile) { p.Benchmark.Layouts[1].GPUUUIDs = []string{"GPU-one", "GPU-one"} }},
		{"wrong layout GPU count", func(p *FixedLoadProfile) { p.Benchmark.Layouts[1].GPUUUIDs = []string{"GPU-one"} }},
		{"mixed scope", func(p *FixedLoadProfile) { p.Benchmark.Layouts[1].EnergyScope = "resident-active-fixed-pool" }},
		{"upper used for admission", func(p *FixedLoadProfile) { p.CapacityReferences[1] = 26 }},
		{"unmeasured lower", func(p *FixedLoadProfile) {
			lower := 24.0
			p.Benchmark.Brackets[0].LowerQPS, p.CapacityReferences[1] = &lower, lower
		}},
		{"mixed lower repeats", func(p *FixedLoadProfile) {
			p.Cells[0].Repeats[0].CapacityPass = false
		}},
		{"safety stop lower", func(p *FixedLoadProfile) { p.Benchmark.Brackets[0].Status = "invalid" }},
		{"unknown policy", func(p *FixedLoadProfile) { p.Benchmark.CapacityPolicy = "predicted-capacity" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _, _ := benchmarkDecisionFixture(t)
			useConservativeBenchmark(t, &p)
			tc.modify(&p)
			sealBenchmarkFixture(t, &p)
			if err := p.Validate(); err == nil {
				t.Fatal("unsupported scope or capacity evidence entered the conservative contract")
			}
		})
	}
}

func TestConservativeAdmissionAndDecisionUseExactRowsOrPassingCapacityBounds(t *testing.T) {
	p, r, now := benchmarkDecisionFixture(t)
	useConservativeBenchmark(t, &p)
	r.ProfileDigest, r.Observation.GPUUUIDs = p.Digest, p.GPUUUIDs
	for _, tc := range []struct {
		qps     float64
		outcome string
		target  int
		ref     float64
	}{
		{25, "admit", 2, 25},
		{20, "admit", 1, 25},
		{5.5, "admit", 1, 25},
		{25.7, "admit", 2, 50},
		{50.5, "refuse", 2, 0},
	} {
		admission, err := AdmitFixedLoad(p, tc.qps, 2)
		if err != nil || admission.Outcome != tc.outcome {
			t.Fatalf("unexpected exact-point admission: %+v %v", admission, err)
		}
		r.QPS, r.Observation.QPS = tc.qps, tc.qps
		out, err := DecideFixedLoad(p, r, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		if out.TargetReplicas != tc.target || out.ReferenceQPS != tc.ref ||
			(tc.outcome == "refuse") != (out.Outcome == "refuse") || out.QPS != tc.qps {
			t.Fatalf("admission and decision reference policies diverged: %+v", out)
		}
	}
	r.QPS, r.Observation.QPS, r.AllowedReplicas = 5.5, 5.5, []int{2}
	out, err := DecideFixedLoad(p, r, func() time.Time { return now })
	if err != nil || out.TargetReplicas != 2 || out.ReferenceQPS != 50 || !out.Candidates[0].Eligible {
		t.Fatalf("fallback ignored allowed replicas or used another replica's boundary: %+v %v", out, err)
	}
	// A measured but invalid exact row must not be bypassed via a passing boundary.
	raw, _ := json.Marshal(p.Cells[1])
	var failed FixedLoadCell
	_ = json.Unmarshal(raw, &failed)
	failed.QPS, failed.Status, failed.BenchmarkCapacityStatus = 20, "inconclusive", "inconclusive"
	failed.MeasurementValid, failed.ServicePass, failed.NoAccumulationObserved = false, false, false
	failed.Windows, failed.InvalidReasons = nil, []string{"mixed repeat outcomes"}
	for i := range failed.Repeats {
		repeat := &failed.Repeats[i]
		repeat.ID = fmt.Sprintf("failed-exact-r%d", i)
		repeat.Source.ID = filepath.Join(p.Benchmark.RunDirectory, repeat.ID+".json")
		repeat.Trace.ID = filepath.Join(p.Benchmark.RunDirectory, repeat.ID+"-trace.json")
		repeat.Status, repeat.CapacityPass, repeat.ServicePass = "inconclusive", false, false
		p.Benchmark.Evidence = append(p.Benchmark.Evidence, repeat.Source, *repeat.Trace)
	}
	p.Cells = append(p.Cells, failed)
	sealBenchmarkFixture(t, &p)
	admission, err := AdmitFixedLoad(p, 20, 2)
	if err != nil || admission.Outcome != "refuse" || admission.Reason != "no-qualified-exact-qps-reference" {
		t.Fatalf("failed exact row bypassed: %+v %v", admission, err)
	}
	p.Cells[0].Status = "inconclusive"
	p.Cells[0].MeasurementValid, p.Cells[0].ServicePass, p.Cells[0].NoAccumulationObserved = false, false, false
	p.Cells[0].BenchmarkCapacityStatus = "inconclusive"
	p.Cells[0].Windows = nil
	p.Cells[0].InvalidReasons = []string{"mixed repeat outcomes"}
	p.Cells[0].Repeats[0].Status, p.Cells[0].Repeats[0].CapacityPass = "inconclusive", false
	p.Cells[0].Repeats[0].ServicePass = false
	delete(p.CapacityReferences, 1)
	p.Benchmark.Brackets[0].LowerQPS = nil
	sealBenchmarkFixture(t, &p)
	admission, err = AdmitFixedLoad(p, 25, 1)
	if err != nil || admission.Outcome != "admit" || admission.TargetReplicas != 2 ||
		len(admission.EligibleReplicas) != 1 || admission.EligibleReplicas[0] != 2 {
		t.Fatalf("failed exact point was not excluded from startup candidates: %+v %v", admission, err)
	}
}

func TestBenchmarkRawRepeatRetainsMeasuredLayoutGPUAccounting(t *testing.T) {
	p, _, _ := benchmarkDecisionFixture(t)
	useConservativeBenchmark(t, &p)
	cell, layout := p.Cells[0], p.Benchmark.Layouts[0]
	repeat := cell.Repeats[0]
	raw := map[string]any{
		"id": repeat.ID, "layout": cell.BenchmarkLayout, "replicas": cell.ActiveReplicas,
		"repeat": 0, "qps": cell.QPS, "status": repeat.Status, "traceSHA256": repeat.TraceSHA256,
		"servicePass": true, "capacityPass": true, "errors": []string{},
		"energy": map[string]any{"valid": true, "totalJ": repeat.EnergyJ, "durationSeconds": repeat.AccountingSeconds,
			"scope": "layout-gpus", "gpuUUIDs": []string{"GPU-one"}, "perGPUJ": map[string]float64{"GPU-one": repeat.EnergyJ}, "errors": []string{}},
		"stats": map[string]any{"totalOutputTokens": repeat.OutputTokens, "tokenUsageComplete": true},
	}
	for _, foreign := range []bool{false, true} {
		if foreign {
			raw["energy"].(map[string]any)["gpuUUIDs"] = []string{"GPU-two"}
			raw["energy"].(map[string]any)["perGPUJ"] = map[string]float64{"GPU-two": repeat.EnergyJ}
		}
		data, _ := json.Marshal(raw)
		if err := os.WriteFile(repeat.Source.ID, data, 0600); err != nil {
			t.Fatal(err)
		}
		err := verifyFixedLoadBenchmarkRepeat(cell, repeat, 0, layout, p.Version)
		if (err != nil) != foreign {
			t.Fatalf("raw GPU accounting foreign=%v: %v", foreign, err)
		}
	}
}

func TestLayoutInventoryDoesNotChargeUnallocatedGPUToLiveEnergy(t *testing.T) {
	at := time.Now().UTC()
	var samples []FixedLoadLiveSample
	for i := 0; i < 2; i++ {
		samples = append(samples, FixedLoadLiveSample{
			StartedAt: at.Add(time.Duration(i) * time.Second), At: at.Add(time.Duration(i) * time.Second),
			Pods:                 []FixedLoadLivePod{{UID: "target", GPUUUID: "GPU-one", Container: "container"}},
			EnergyJ:              map[string]float64{"GPU-one": 100 + 20*float64(i), "GPU-two": 100 + 1000*float64(i)},
			GPUAllocationsBefore: map[string]string{"GPU-one": "target"},
			GPUAllocationsAfter:  map[string]string{"GPU-one": "target"},
		})
	}
	measured, err := MeasureFixedLoadResidentEnergy(samples, []string{"GPU-one", "GPU-two"},
		CalibrationProtocol{MaxSourceAge: Duration(10 * time.Second), MaxReadSkew: Duration(2 * time.Second)})
	if err != nil || len(measured) != 1 || measured[0].GPUUUID != "GPU-one" ||
		measured[0].LowerJ != 20 || measured[0].UpperJ != 20 {
		t.Fatalf("unallocated inventory GPU leaked into target energy: %+v %v", measured, err)
	}
}
