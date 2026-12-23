package calibration

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestStandaloneConfigKeepsDurationAndIdentitySeal(t *testing.T) {
	raw, err := os.ReadFile("../../examples/energyops/calibration.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var cfg CalibrationConfig
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.Protocol.Measurement.AsDuration() != 3*time.Minute {
		t.Fatal("measurement duration changed during package extraction")
	}
	seal, err := cfg.ConditionDigest()
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var copy CalibrationConfig
	if err := DecodeJSON(raw, &copy); err != nil {
		t.Fatal(err)
	}
	got, err := copy.ConditionDigest()
	if err != nil || got != seal {
		t.Fatalf("JSON roundtrip changed condition: %s %v", got, err)
	}
	copy.Identity.Model = "another-model"
	changed, err := copy.ConditionDigest()
	if err != nil || changed == seal {
		t.Fatal("model identity was not bound into calibration conditions")
	}
}

func TestStrictEvidenceDecoderStillRejectsUnboundFields(t *testing.T) {
	var ref CalibrationEvidenceRef
	for _, raw := range []string{
		`{"id":"example","sha256":"` + strings.Repeat("a", 64) + `","extra":true}`,
		`{"id":"example"} {"id":"another"}`,
	} {
		if err := DecodeJSON([]byte(raw), &ref); err == nil {
			t.Fatalf("accepted unbound evidence: %s", raw)
		}
	}
}
