package energyops

import "github.com/aitra-ai/energy-compute-coordination-agent/internal/calibration"

// Keep existing CLI and persisted fixed-load contracts while isolating calibration planning.
type Duration = calibration.Duration
type CalibrationEvidenceRef = calibration.CalibrationEvidenceRef
type CalibrationProtocol = calibration.CalibrationProtocol
type CalibrationSLO = calibration.CalibrationSLO
type CalibrationLoadLimitError = calibration.CalibrationLoadLimitError

func CheckCalibrationLoadLimit(qps, maxQPS float64) error {
	return calibration.CheckCalibrationLoadLimit(qps, maxQPS)
}

func decodeCalibrationJSON(raw []byte, value any) error {
	return calibration.DecodeJSON(raw, value)
}

func calibrationDigest(value string) bool { return calibration.IsDigest(value) }
