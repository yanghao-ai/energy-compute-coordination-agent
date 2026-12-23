package contract

import (
	"testing"
	"time"
)

func fixture(at time.Time) Snapshot {
	s := Snapshot{Version: Version, ID: at.String(), MeterID: "meter", SessionID: "session",
		ScopeID: "scope", Node: "node", Mode: "per-model", StartedAt: at,
		CompletedAt: at.Add(time.Millisecond), EnergyStartedAt: at, EnergyCompletedAt: at,
		EnergyJoules: map[string]float64{"GPU-a": 100, "GPU-b": 200},
		Readings: []Reading{{Target: Target{Namespace: "ns", Pod: "pod", PodUID: "uid",
			Container: "vllm", ProcessID: "container-1", Model: "model", GPUUUIDs: []string{"GPU-a"}},
			StartedAt: at, CompletedAt: at, OutputTokens: 10}}}
	_ = s.Seal()
	return s
}

func testLimits() Limits {
	return Limits{MeterID: "meter", ScopeID: "scope", Node: "node",
		MaxAge: time.Second, MaxReadSkew: time.Second}
}

func TestSnapshotValidation(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name   string
		change func(*Snapshot)
		seal   bool
	}{
		{"stale", func(s *Snapshot) { s.CompletedAt = now.Add(-time.Hour) }, true},
		{"identity", func(s *Snapshot) { s.MeterID = "other" }, true},
		{"scope", func(s *Snapshot) { s.ScopeID = "other" }, true},
		{"version", func(s *Snapshot) { s.Version = "other" }, true},
		{"future", func(s *Snapshot) { s.CompletedAt = now.Add(time.Hour) }, true},
		{"missing GPU", func(s *Snapshot) { delete(s.EnergyJoules, "GPU-a") }, true},
		{"engine PID without boot", func(s *Snapshot) { s.Readings[0].EnginePID = 123 }, true},
		{"engine boot without PID", func(s *Snapshot) { s.Readings[0].EngineBootID = "boot" }, true},
		{"shared GPU", func(s *Snapshot) {
			r := s.Readings[0]
			r.PodUID = "other"
			s.Readings = append(s.Readings, r)
		}, true},
		{"tampering", func(s *Snapshot) { s.Readings[0].OutputTokens++ }, false},
	}
	s := fixture(now.Add(-time.Millisecond * 10))
	if err := s.Validate(now, testLimits()); err != nil {
		t.Fatal(err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := fixture(now.Add(-time.Millisecond * 10))
			tt.change(&s)
			if tt.seal {
				_ = s.Seal()
			}
			if err := s.Validate(now, testLimits()); err == nil {
				t.Fatal("invalid evidence accepted")
			}
		})
	}
}

func TestWindowAttributionAndLifecycleRefusal(t *testing.T) {
	now := time.Now().UTC()
	begin := fixture(now)
	end := fixture(now.Add(time.Second))
	end.EnergyJoules["GPU-a"] += 20
	end.EnergyJoules["GPU-b"] += 30
	end.Readings[0].OutputTokens += 5
	_ = end.Seal()
	window, err := MeasureWindow(begin, end, testLimits(), 2*time.Second)
	if err != nil || window.EnergyJoules != 20 || window.ResidualEnergy != 30 ||
		window.OutputTokens != 5 || window.JoulesPerToken == nil || *window.JoulesPerToken != 4 {
		t.Fatalf("wrong attributed window: %+v %v", window, err)
	}
	for _, tt := range []struct {
		name   string
		change func(*Snapshot)
	}{
		{"energy reset", func(s *Snapshot) { s.EnergyJoules["GPU-a"] = 0 }},
		{"token reset", func(s *Snapshot) { s.Readings[0].OutputTokens = 0 }},
		{"process restart", func(s *Snapshot) { s.Readings[0].ProcessID = "container-2" }},
		{"engine identity changed", func(s *Snapshot) {
			s.Readings[0].EngineBootID, s.Readings[0].EnginePID = "new-boot", 456
		}},
		{"Pod replacement", func(s *Snapshot) { s.Readings[0].PodUID = "new-uid" }},
		{"unfinalized exit", func(s *Snapshot) { s.Readings = nil }},
		{"session restart", func(s *Snapshot) { s.SessionID = "new-session" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := fixture(now.Add(time.Second))
			tt.change(&s)
			_ = s.Seal()
			if _, err := MeasureWindow(begin, s, testLimits(), 2*time.Second); err == nil {
				t.Fatal("unsafe counter delta accepted")
			}
		})
	}
	end.Readings[0].OutputTokens = begin.Readings[0].OutputTokens
	_ = end.Seal()
	window, err = MeasureWindow(begin, end, testLimits(), 2*time.Second)
	if err != nil || window.JoulesPerToken != nil {
		t.Fatalf("zero-token window must not invent efficiency: %+v %v", window, err)
	}
}
