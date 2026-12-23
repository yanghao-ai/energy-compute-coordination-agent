package energyops

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
)

const (
	fixedLoadBenchmarkVersion             = "energyops-fixed-load-reference-v2"
	fixedLoadConservativeBenchmarkVersion = "energyops-fixed-load-reference-v3"
	fixedLoadConservativeCapacityPolicy   = "confirmed-passing-lower-exact-point-v1"
)

func isFixedLoadBenchmarkVersion(version string) bool {
	return version == fixedLoadBenchmarkVersion || version == fixedLoadConservativeBenchmarkVersion
}

type FixedLoadBenchmarkRepeat struct {
	ID                 string                  `json:"id"`
	Source             CalibrationEvidenceRef  `json:"source"`
	Trace              *CalibrationEvidenceRef `json:"trace,omitempty"`
	TraceSHA256        string                  `json:"traceSHA256"`
	Status             string                  `json:"status"`
	ServicePass        bool                    `json:"servicePass"`
	CapacityPass       bool                    `json:"capacityPass"`
	EnergyValid        bool                    `json:"energyValid"`
	TokenUsageComplete bool                    `json:"tokenUsageComplete"`
	EnergyJ            float64                 `json:"energyJ"`
	AccountingSeconds  float64                 `json:"accountingSeconds"`
	OutputTokens       int64                   `json:"outputTokens"`
	Errors             []string                `json:"errors"`
	EnergyIssues       []string                `json:"energyIssues"`
}

type FixedLoadBenchmarkEndpoint struct {
	URL      string `json:"url"`
	Identity string `json:"identity"`
}

type FixedLoadBenchmarkLayout struct {
	Name               string                       `json:"name"`
	Replicas           int                          `json:"replicas"`
	DeploymentIdentity string                       `json:"deploymentIdentity"`
	EnergyScope        string                       `json:"energyScope"`
	GPUUUIDs           []string                     `json:"gpuUUIDs"`
	Endpoints          []FixedLoadBenchmarkEndpoint `json:"endpoints"`
}

type FixedLoadBenchmarkBracket struct {
	Layout   string   `json:"layout"`
	Replicas int      `json:"replicas"`
	Status   string   `json:"status"`
	LowerQPS *float64 `json:"lowerQps"`
	UpperQPS *float64 `json:"upperQps"`
}

type FixedLoadBenchmark struct {
	RunDirectory       string                      `json:"runDirectory"`
	Plan               CalibrationEvidenceRef      `json:"plan"`
	Checksums          CalibrationEvidenceRef      `json:"checksums"`
	Evidence           []CalibrationEvidenceRef    `json:"evidence"`
	Identity           json.RawMessage             `json:"identity"`
	Layouts            []FixedLoadBenchmarkLayout  `json:"layouts"`
	Brackets           []FixedLoadBenchmarkBracket `json:"brackets"`
	MeasurementSeconds int                         `json:"measurementSeconds"`
	IncludesIdleDrain  bool                        `json:"includesIdleDrain"`
	ExcludesWarmup     bool                        `json:"excludesWarmup"`
	Aggregation        string                      `json:"aggregation"`
	EnergyBounds       string                      `json:"energyBounds"`
	CapacityPolicy     string                      `json:"capacityPolicy,omitempty"`
}

func benchmarkRefMember(ref CalibrationEvidenceRef, evidence map[string]string) bool {
	return ref.ID != "" && validSHA256(ref.SHA256) && evidence[ref.ID] == ref.SHA256
}

func validateFixedLoadBenchmark(p FixedLoadProfile) error {
	b := p.Benchmark
	conservative := p.Version == fixedLoadConservativeBenchmarkVersion
	if b == nil || b.MeasurementSeconds < 60 || p.RepeatsPerCell < 2 ||
		!b.IncludesIdleDrain || !b.ExcludesWarmup ||
		b.Aggregation != "ratio-of-sums-across-prescribed-repeats" ||
		b.EnergyBounds != "measured-point-only; no confidence or transition bounds" ||
		!filepath.IsAbs(b.RunDirectory) || filepath.Clean(b.RunDirectory) != b.RunDirectory ||
		len(b.Layouts) == 0 || len(b.Brackets) != len(b.Layouts) || len(p.GPUUUIDs) == 0 {
		return fmt.Errorf("invalid offline benchmark accounting or provenance contract")
	}
	if (!conservative && (b.CapacityPolicy != "" || p.Scope != "resident-active-fixed-pool")) ||
		(conservative && (b.CapacityPolicy != fixedLoadConservativeCapacityPolicy ||
			(p.Scope != "resident-active-fixed-pool" && p.Scope != "layout-gpus"))) {
		return fmt.Errorf("unsupported benchmark energy scope or capacity policy")
	}
	evidence := map[string]string{}
	for _, ref := range b.Evidence {
		if filepath.Dir(ref.ID) != b.RunDirectory || !validSHA256(ref.SHA256) ||
			evidence[ref.ID] != "" {
			return fmt.Errorf("duplicate or out-of-run benchmark evidence")
		}
		evidence[ref.ID] = ref.SHA256
	}
	for _, ref := range []CalibrationEvidenceRef{b.Plan, b.Checksums, p.Inputs.Main, p.Inputs.Boundary} {
		if !benchmarkRefMember(ref, evidence) {
			return fmt.Errorf("unbound benchmark source")
		}
	}
	var identity struct {
		Model   struct{ Name, Revision, Runtime, RuntimeImage string }
		Engine  struct{ Type, Version string }
		Task    string
		Request struct {
			Task            string
			MinInputTokens  int
			MaxInputTokens  int
			MinOutputTokens int
			MaxTokens       int
		}
		Tokenizer struct{ Digest string }
		SLO       json.RawMessage
		Protocol  json.RawMessage
		Manifest  json.RawMessage
	}
	if json.Unmarshal(b.Identity, &identity) != nil || identity.Model.Name == "" ||
		identity.Model.Revision == "" || identity.Model.Runtime != "vllm" ||
		identity.Model.RuntimeImage == "" || identity.Engine.Type != "vllm" ||
		identity.Engine.Version == "" || identity.Task == "" || identity.Request.Task != identity.Task ||
		identity.Tokenizer.Digest == "" || len(identity.SLO) == 0 ||
		len(identity.Protocol) == 0 || len(identity.Manifest) == 0 || identity.Request.MinInputTokens < 1 ||
		identity.Request.MaxInputTokens < identity.Request.MinInputTokens ||
		identity.Request.MinOutputTokens < 1 || identity.Request.MaxTokens < identity.Request.MinOutputTokens {
		return fmt.Errorf("missing frozen benchmark model, task, tokenizer or token bounds")
	}
	layouts := map[string]FixedLoadBenchmarkLayout{}
	replicas := map[int]bool{}
	maximum := 0
	pool := map[string]bool{}
	for _, layout := range b.Layouts {
		if layout.Name == "" || layouts[layout.Name].Name != "" || replicas[layout.Replicas] ||
			layout.Replicas < 1 || layout.DeploymentIdentity == "" ||
			layout.EnergyScope != p.Scope || !sameFixedLoadPool(layout.GPUUUIDs, layout.GPUUUIDs) ||
			(p.Scope == "resident-active-fixed-pool" && !sameFixedLoadPool(layout.GPUUUIDs, p.GPUUUIDs)) ||
			(p.Scope == "layout-gpus" && len(layout.GPUUUIDs) != layout.Replicas) ||
			len(layout.Endpoints) != layout.Replicas {
			return fmt.Errorf("inconsistent benchmark layout or fixed GPU pool")
		}
		for _, gpu := range layout.GPUUUIDs {
			pool[gpu] = true
		}
		endpoints := map[string]bool{}
		for _, endpoint := range layout.Endpoints {
			if endpoint.Identity == "" || endpoint.URL == "" || endpoints[endpoint.Identity] {
				return fmt.Errorf("missing or duplicate declared benchmark endpoint")
			}
			endpoints[endpoint.Identity] = true
		}
		layouts[layout.Name], replicas[layout.Replicas] = layout, true
		maximum = max(maximum, layout.Replicas)
	}
	if maximum != p.ResidentReplicas {
		return fmt.Errorf("replica ceiling must come from layouts, not GPU count")
	}
	union := make([]string, 0, len(pool))
	for gpu := range pool {
		union = append(union, gpu)
	}
	if !sameFixedLoadPool(union, p.GPUUUIDs) {
		return fmt.Errorf("benchmark GPU inventory must equal the union of measured layouts")
	}
	confirmed := map[int]float64{}
	seenBrackets := map[string]bool{}
	for _, bracket := range b.Brackets {
		if layouts[bracket.Layout].Replicas != bracket.Replicas || seenBrackets[bracket.Layout] || bracket.Status == "" {
			return fmt.Errorf("unbound benchmark capacity bracket")
		}
		seenBrackets[bracket.Layout] = true
		if bracket.Status == "bracket-confirmed" {
			if bracket.LowerQPS == nil || bracket.UpperQPS == nil ||
				!finite(*bracket.LowerQPS) || !finite(*bracket.UpperQPS) ||
				*bracket.LowerQPS <= 0 || *bracket.UpperQPS <= *bracket.LowerQPS {
				return fmt.Errorf("invalid confirmed benchmark capacity")
			}
			confirmed[bracket.Replicas] = *bracket.LowerQPS
		} else if conservative && bracket.Status == "inconclusive" && bracket.LowerQPS != nil {
			if !finite(*bracket.LowerQPS) || *bracket.LowerQPS <= 0 ||
				bracket.UpperQPS != nil && (!finite(*bracket.UpperQPS) || *bracket.UpperQPS <= *bracket.LowerQPS) {
				return fmt.Errorf("invalid conservative benchmark capacity lower bound")
			}
			confirmed[bracket.Replicas] = *bracket.LowerQPS
		}
	}
	if !reflect.DeepEqual(confirmed, p.CapacityReferences) {
		return fmt.Errorf("benchmark capacity references differ from the permitted confirmed passing bounds")
	}
	seenCells, seenRepeats := map[string]bool{}, map[string]bool{}
	traces := map[string]string{}
	for _, cell := range p.Cells {
		key := fmt.Sprintf("%g/%d", cell.QPS, cell.ActiveReplicas)
		if !finite(cell.QPS) || cell.QPS <= 0 || seenCells[key] ||
			layouts[cell.BenchmarkLayout].Replicas != cell.ActiveReplicas ||
			cell.Profile != p.Inputs.Main || cell.Source != p.Inputs.Boundary || cell.TraceSHA256 != "" ||
			len(cell.Repeats) != p.RepeatsPerCell {
			return fmt.Errorf("unbound or duplicate benchmark operating point")
		}
		seenCells[key] = true
		qualified, service, queues := true, true, true
		joules, accounting, tokens := 0.0, 0.0, int64(0)
		for index, repeat := range cell.Repeats {
			if repeat.ID == "" || seenRepeats[repeat.ID] || !benchmarkRefMember(repeat.Source, evidence) ||
				filepath.Base(repeat.Source.ID) != repeat.ID+".json" {
				return fmt.Errorf("missing or reused benchmark repeat evidence")
			}
			seenRepeats[repeat.ID] = true
			switch repeat.Status {
			case "pass", "rejected", "inconclusive", "invalid", "not-run":
			default:
				return fmt.Errorf("unknown benchmark repeat status")
			}
			if repeat.Trace != nil {
				if !benchmarkRefMember(*repeat.Trace, evidence) || repeat.Trace.SHA256 != repeat.TraceSHA256 ||
					filepath.Base(repeat.Trace.ID) != repeat.ID+"-trace.json" {
					return fmt.Errorf("unbound benchmark repeat trace")
				}
				key := fmt.Sprintf("%g/%d", cell.QPS, index)
				if previous := traces[key]; previous != "" && previous != repeat.TraceSHA256 {
					return fmt.Errorf("same-QPS benchmark replicas used different request cohorts")
				}
				traces[key] = repeat.TraceSHA256
			} else if repeat.TraceSHA256 != "" {
				return fmt.Errorf("missing benchmark trace provenance")
			}
			service = service && repeat.ServicePass
			queues = queues && repeat.CapacityPass
			valid := repeat.Status == "pass" && repeat.ServicePass && repeat.CapacityPass &&
				repeat.EnergyValid && repeat.TokenUsageComplete && repeat.Trace != nil &&
				len(repeat.Errors) == 0 && len(repeat.EnergyIssues) == 0 &&
				finite(repeat.EnergyJ) && repeat.EnergyJ > 0 &&
				finite(repeat.AccountingSeconds) && repeat.AccountingSeconds >= float64(b.MeasurementSeconds) &&
				repeat.OutputTokens > 0 && repeat.OutputTokens <= int64(1<<63-1)-tokens
			qualified = qualified && valid
			if valid {
				joules += repeat.EnergyJ
				accounting += repeat.AccountingSeconds
				tokens += repeat.OutputTokens
			}
		}
		qualified = qualified && finite(joules) && finite(accounting) && tokens > 0 &&
			finite(joules/float64(tokens)) && joules/float64(tokens) > 0 &&
			finite(float64(tokens)/joules) && float64(tokens)/joules > 0 &&
			finite(float64(tokens)/accounting) && float64(tokens)/accounting > 0
		expectedStatus := cell.BenchmarkCapacityStatus
		switch expectedStatus {
		case "pass", "rejected", "inconclusive", "invalid", "not-run":
		default:
			return fmt.Errorf("unknown benchmark capacity-point status")
		}
		if qualified {
			if expectedStatus != "pass" {
				return fmt.Errorf("qualified point contradicts capacity classification")
			}
			expectedStatus = "pass"
		} else if expectedStatus == "pass" {
			expectedStatus = "invalid"
		}
		if cell.Status != expectedStatus || cell.MeasurementValid != qualified ||
			cell.ServicePass != service || cell.NoAccumulationObserved != queues ||
			(!qualified && (len(cell.Windows) != 0 || len(cell.InvalidReasons) == 0)) {
			return fmt.Errorf("contradictory benchmark point qualification")
		}
		if !qualified {
			continue
		}
		if len(cell.Windows) != 1 || len(cell.InvalidReasons) != 0 {
			return fmt.Errorf("benchmark repeats require one qualified aggregate")
		}
		window := cell.Windows[0]
		if window.Seconds != b.MeasurementSeconds || window.OutputTokens != tokens ||
			!nearFixedLoadValue(window.AccountingSeconds, accounting) ||
			!nearFixedLoadValue(window.Energy.Joules, joules) ||
			window.Energy.LowerJ != window.Energy.Joules || window.Energy.UpperJ != window.Energy.Joules ||
			validateFixedLoadWindow(window) != nil {
			return fmt.Errorf("benchmark energy/token aggregate differs from its repeat windows")
		}
	}
	if conservative {
		for replicas, lower := range confirmed {
			proven := false
			for _, cell := range p.Cells {
				if cell.ActiveReplicas != replicas || cell.QPS != lower || cell.BenchmarkCapacityStatus != "pass" {
					continue
				}
				proven = len(cell.Repeats) == p.RepeatsPerCell
				for _, repeat := range cell.Repeats {
					proven = proven && repeat.Status == "pass" && repeat.ServicePass && repeat.CapacityPass
				}
			}
			if !proven {
				return fmt.Errorf("capacity lower bound requires passing repeat evidence at the bound")
			}
		}
	}
	return nil
}

// ImportFixedLoadBenchmark seals a replayed export after checking its pinned source graph.
func ImportFixedLoadBenchmark(ref CalibrationEvidenceRef) (FixedLoadProfile, error) {
	var p FixedLoadProfile
	raw, err := readFixedLoadEvidence(ref, nil)
	if err != nil {
		return p, err
	}
	if err := decodeCalibrationJSON(raw, &p); err != nil {
		return p, err
	}
	if !isFixedLoadBenchmarkVersion(p.Version) || p.Digest != "" {
		return p, fmt.Errorf("expected an unsealed offline benchmark export")
	}
	if err := validateFixedLoadBenchmark(p); err != nil {
		return FixedLoadProfile{}, err
	}
	b := p.Benchmark
	for _, source := range b.Evidence {
		info, err := os.Lstat(source.ID)
		if err != nil || !info.Mode().IsRegular() {
			return FixedLoadProfile{}, fmt.Errorf("benchmark sources must be regular files")
		}
		if _, err := readFixedLoadEvidence(source, nil); err != nil {
			return FixedLoadProfile{}, err
		}
	}
	if err := verifyFixedLoadBenchmarkSources(p); err != nil {
		return FixedLoadProfile{}, err
	}
	p.Digest, err = cycleDigest(p)
	if err == nil {
		err = p.Validate()
	}
	if err != nil {
		return FixedLoadProfile{}, err
	}
	return p, nil
}

func verifyFixedLoadBenchmarkSources(p FixedLoadProfile) error {
	b := p.Benchmark
	var planned struct {
		Digest         string
		WorkloadDigest string `json:"workloadDigest"`
		Config         struct {
			Model          json.RawMessage            `json:"model"`
			Workload       json.RawMessage            `json:"workload"`
			Layouts        []FixedLoadBenchmarkLayout `json:"layouts"`
			Protocol       json.RawMessage            `json:"protocol"`
			SLO            json.RawMessage            `json:"slo"`
			CapacitySearch struct{ MaxQPS float64 }   `json:"capacitySearch"`
		} `json:"config"`
		Manifest   json.RawMessage                  `json:"manifest"`
		Boundaries struct{ Engine json.RawMessage } `json:"boundaries"`
	}
	if _, err := readFixedLoadEvidence(b.Plan, nil); err != nil {
		return err
	}
	planRaw, err := os.ReadFile(b.Plan.ID)
	var protocol struct{ MeasurementSeconds, Repeats int }
	if err != nil || json.Unmarshal(planRaw, &planned) != nil ||
		json.Unmarshal(planned.Config.Protocol, &protocol) != nil ||
		p.WorkloadDigest != "sha256:"+planned.WorkloadDigest ||
		b.MeasurementSeconds != protocol.MeasurementSeconds ||
		p.RepeatsPerCell != protocol.Repeats ||
		p.Inputs.MaxSupportedQPS != planned.Config.CapacitySearch.MaxQPS {
		return fmt.Errorf("benchmark inputs differ from the frozen measurement plan")
	}
	var request struct{ Task string }
	var manifest struct{ Tokenizer json.RawMessage }
	if json.Unmarshal(planned.Config.Workload, &request) != nil {
		return fmt.Errorf("invalid frozen benchmark request")
	}
	if json.Unmarshal(planned.Manifest, &manifest) != nil {
		return fmt.Errorf("invalid frozen benchmark manifest")
	}
	identity, err := json.Marshal(map[string]any{
		"model": planned.Config.Model, "engine": planned.Boundaries.Engine,
		"task": request.Task, "request": planned.Config.Workload, "tokenizer": manifest.Tokenizer,
		"manifest": planned.Manifest, "slo": planned.Config.SLO, "protocol": planned.Config.Protocol})
	var actual, expected any
	if err != nil || json.Unmarshal(identity, &expected) != nil ||
		json.Unmarshal(b.Identity, &actual) != nil || !reflect.DeepEqual(actual, expected) {
		return fmt.Errorf("benchmark identity differs from the frozen plan")
	}
	declared := map[string]FixedLoadBenchmarkLayout{}
	for _, layout := range planned.Config.Layouts {
		declared[layout.Name] = layout
	}
	for _, layout := range b.Layouts {
		original := declared[layout.Name]
		if original.Name != layout.Name || original.Replicas != layout.Replicas ||
			original.DeploymentIdentity != layout.DeploymentIdentity || original.EnergyScope != layout.EnergyScope ||
			!sameFixedLoadPool(original.GPUUUIDs, layout.GPUUUIDs) ||
			!reflect.DeepEqual(original.Endpoints, layout.Endpoints) {
			return fmt.Errorf("benchmark layout differs from the declared measurement plan")
		}
	}
	if len(declared) != len(b.Layouts) {
		return fmt.Errorf("benchmark export dropped a declared layout")
	}
	var checksums map[string]string
	raw, err := os.ReadFile(b.Checksums.ID)
	if err != nil || json.Unmarshal(raw, &checksums) != nil || len(checksums)+1 != len(b.Evidence) {
		return fmt.Errorf("incomplete benchmark evidence graph")
	}
	for _, source := range b.Evidence {
		if source != b.Checksums && checksums[filepath.Base(source.ID)] != source.SHA256 {
			return fmt.Errorf("benchmark evidence differs from its sealed checksums")
		}
	}
	type calibrationTrial struct {
		QPS    float64
		Status string
		Cells  []string
	}
	var capacity struct {
		Version           string
		WorkloadDigest    string
		PlanDigest        string
		EnergyCalibration json.RawMessage
		Layouts           []struct {
			Layout   FixedLoadBenchmarkLayout
			Capacity struct {
				Status string
				Lower  *float64 `json:"lowerConfirmedQPS"`
				Upper  *float64 `json:"upperConfirmedRejectedQPS"`
			}
			Trials            []calibrationTrial
			CalibrationTrials *[]calibrationTrial
		}
	}
	raw, err = os.ReadFile(p.Inputs.Main.ID)
	if err != nil || json.Unmarshal(raw, &capacity) != nil || capacity.Version != "energyops-capacity-profile-v1" ||
		p.WorkloadDigest != "sha256:"+capacity.WorkloadDigest || capacity.PlanDigest != planned.Digest ||
		len(capacity.Layouts) != len(b.Brackets) {
		return fmt.Errorf("invalid capacity-profile source")
	}
	energyRaw, err := os.ReadFile(p.Inputs.Boundary.ID)
	var energy struct {
		Version, WorkloadDigest, CapacityPlanDigest string
		Layouts                                     []struct {
			Layout FixedLoadBenchmarkLayout
			Points []struct {
				QPS                                              float64
				CapacityStatus                                   string
				CalibrationValid                                 bool
				EnergyJ, AccountingSeconds, JoulesPerOutputToken float64
				OutputTokens                                     int64
			}
		}
	}
	var embedded, standalone any
	if err != nil || json.Unmarshal(energyRaw, &energy) != nil ||
		energy.Version != "energyops-measured-energy-profile-v1" ||
		p.WorkloadDigest != "sha256:"+energy.WorkloadDigest || energy.CapacityPlanDigest != planned.Digest ||
		json.Unmarshal(capacity.EnergyCalibration, &embedded) != nil ||
		json.Unmarshal(energyRaw, &standalone) != nil || !reflect.DeepEqual(embedded, standalone) {
		return fmt.Errorf("energy profile is not bound to the same measured capacity run")
	}
	byPoint := map[string]FixedLoadCell{}
	for _, cell := range p.Cells {
		byPoint[fmt.Sprintf("%s/%g", cell.BenchmarkLayout, cell.QPS)] = cell
	}
	energyPoints := 0
	for _, layout := range energy.Layouts {
		for _, point := range layout.Points {
			cell := byPoint[fmt.Sprintf("%s/%g", layout.Layout.Name, point.QPS)]
			if cell.BenchmarkLayout == "" || cell.ActiveReplicas != layout.Layout.Replicas ||
				cell.BenchmarkCapacityStatus != point.CapacityStatus || cell.MeasurementValid != point.CalibrationValid {
				return fmt.Errorf("export qualification differs from the energy calibration")
			}
			if point.CalibrationValid {
				window := cell.Windows[0]
				if window.Energy.Joules != point.EnergyJ || window.OutputTokens != point.OutputTokens ||
					window.AccountingSeconds != point.AccountingSeconds ||
					window.JoulesPerToken != point.JoulesPerOutputToken {
					return fmt.Errorf("export aggregate differs from the energy calibration")
				}
			}
			energyPoints++
		}
	}
	if energyPoints != len(p.Cells) {
		return fmt.Errorf("energy calibration point coverage differs")
	}
	used := 0
	for i, layout := range capacity.Layouts {
		bracket := FixedLoadBenchmarkBracket{layout.Layout.Name, layout.Layout.Replicas,
			layout.Capacity.Status, layout.Capacity.Lower, layout.Capacity.Upper}
		if !reflect.DeepEqual(bracket, b.Brackets[i]) {
			return fmt.Errorf("capacity bracket differs from the sealed search")
		}
		trials := layout.Trials
		if layout.CalibrationTrials != nil {
			trials = *layout.CalibrationTrials
		}
		for _, trial := range trials {
			cell := byPoint[fmt.Sprintf("%s/%g", layout.Layout.Name, trial.QPS)]
			if cell.BenchmarkLayout == "" || cell.BenchmarkCapacityStatus != trial.Status ||
				len(cell.Repeats) != len(trial.Cells) {
				return fmt.Errorf("benchmark export added or omitted a measured point")
			}
			for repeatIndex, repeat := range cell.Repeats {
				if repeat.ID != trial.Cells[repeatIndex] {
					return fmt.Errorf("benchmark repeat differs from the search journal")
				}
				if err := verifyFixedLoadBenchmarkRepeat(cell, repeat, repeatIndex, declared[cell.BenchmarkLayout], p.Version); err != nil {
					return err
				}
			}
			used++
		}
	}
	if used != len(p.Cells) {
		return fmt.Errorf("benchmark export contains unmeasured points")
	}
	return nil
}

func verifyFixedLoadBenchmarkRepeat(cell FixedLoadCell, repeat FixedLoadBenchmarkRepeat, index int,
	layout FixedLoadBenchmarkLayout, version string) error {
	var source struct {
		ID, Layout, Status, TraceSHA256 string
		Replicas, Repeat                int
		QPS                             float64
		ServicePass, CapacityPass       bool
		Errors                          []string
		Energy                          struct {
			Valid                   bool
			TotalJ, DurationSeconds float64
			Scope                   string
			Errors                  []string
			GPUUUIDs                []string
			PerGPUJ                 map[string]float64
		}
		Stats struct {
			TotalOutputTokens  int64
			TokenUsageComplete bool
		}
	}
	raw, err := os.ReadFile(repeat.Source.ID)
	if err != nil || json.Unmarshal(raw, &source) != nil || source.ID != repeat.ID ||
		source.Layout != cell.BenchmarkLayout || source.Replicas != cell.ActiveReplicas ||
		source.QPS != cell.QPS || source.Repeat != index || source.Status != repeat.Status ||
		source.TraceSHA256 != repeat.TraceSHA256 || source.ServicePass != repeat.ServicePass ||
		source.CapacityPass != repeat.CapacityPass || source.Energy.Valid != repeat.EnergyValid ||
		source.Energy.TotalJ != repeat.EnergyJ || source.Energy.DurationSeconds != repeat.AccountingSeconds ||
		source.Stats.TotalOutputTokens != repeat.OutputTokens ||
		source.Stats.TokenUsageComplete != repeat.TokenUsageComplete ||
		!slices.Equal(source.Errors, repeat.Errors) ||
		!slices.Equal(source.Energy.Errors, repeat.EnergyIssues) ||
		(source.Energy.Valid && source.Energy.Scope != layout.EnergyScope) {
		return fmt.Errorf("benchmark repeat contradicts its pinned raw result")
	}
	if version == fixedLoadConservativeBenchmarkVersion && source.Energy.Valid {
		if !sameFixedLoadPool(source.Energy.GPUUUIDs, layout.GPUUUIDs) ||
			len(source.Energy.PerGPUJ) != len(layout.GPUUUIDs) {
			return fmt.Errorf("benchmark repeat GPU accounting differs from its measured layout")
		}
		total := 0.0
		for _, gpu := range layout.GPUUUIDs {
			joules, ok := source.Energy.PerGPUJ[gpu]
			if !ok || !finite(joules) || joules < 0 {
				return fmt.Errorf("missing or invalid per-GPU benchmark energy")
			}
			total += joules
		}
		if !nearFixedLoadValue(total, source.Energy.TotalJ) {
			return fmt.Errorf("benchmark energy total differs from its measured GPUs")
		}
	}
	return nil
}
