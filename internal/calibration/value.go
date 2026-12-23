package calibration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration preserves YAML duration strings and numeric JSON evidence.
type Duration time.Duration

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	parsed, err := time.ParseDuration(value.Value)
	if err != nil {
		return fmt.Errorf("parse duration %q: %w", value.Value, err)
	}
	*d = Duration(parsed)
	return nil
}

func (d Duration) AsDuration() time.Duration { return time.Duration(d) }
func (d Duration) Milliseconds() int64       { return time.Duration(d).Milliseconds() }

func finite(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }

func validSHA256(value string) bool {
	raw, err := hex.DecodeString(value)
	return err == nil && len(raw) == sha256.Size && hex.EncodeToString(raw) == value
}

func cycleDigest(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("digest cycle contract: %w", err)
	}
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("sha256:%x", sum), nil
}

// DecodeJSON requires one evidence document without unknown fields.
func DecodeJSON(raw []byte, value any) error { return decodeCalibrationJSON(raw, value) }

// Decimal represents the shortest roundtrippable decimal value exactly.
func Decimal(value float64) *big.Rat { return calibrationDecimal(value) }

// IsDigest checks a lowercase SHA256 evidence seal.
func IsDigest(value string) bool { return calibrationDigest(value) }
