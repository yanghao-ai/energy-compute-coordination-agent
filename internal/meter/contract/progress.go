package contract

import (
	"fmt"
	"time"
)

func (s Snapshot) validateProgress(maxStall time.Duration) error {
	if len(s.EnergyProgress) == 0 && maxStall == 0 {
		return nil
	}
	if len(s.EnergyProgress) != len(s.EnergyJoules) {
		return fmt.Errorf("incomplete GPU counter progress evidence")
	}
	for gpu := range s.EnergyJoules {
		progress, ok := s.EnergyProgress[gpu]
		if !ok || progress.FirstObservedAt.IsZero() || progress.FirstObservedAt.After(s.EnergyCompletedAt) ||
			progress.Observations == 0 || progress.Observations == 1 && progress.LastChangedAt != nil {
			return fmt.Errorf("invalid GPU counter observation history")
		}
		if progress.LastChangedAt != nil && (progress.LastChangedAt.IsZero() ||
			!progress.LastChangedAt.After(progress.FirstObservedAt) ||
			progress.LastChangedAt.After(s.EnergyCompletedAt)) {
			return fmt.Errorf("invalid GPU counter change observation")
		}
		if maxStall > 0 && (progress.LastChangedAt == nil ||
			s.EnergyCompletedAt.Sub(*progress.LastChangedAt) > maxStall) {
			return fmt.Errorf("GPU %s has no sufficiently recent observed counter advance", gpu)
		}
	}
	return nil
}
