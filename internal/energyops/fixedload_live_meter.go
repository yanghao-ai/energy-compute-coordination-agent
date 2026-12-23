package energyops

import (
	"context"
	"fmt"
	"maps"
	"os"
	"strings"
	"time"

	meterclient "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/client"
	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// FixedLoadMeterConfig binds live fixed/dynamic runs to a cpca-meter daemon
// instead of direct DCGM and vLLM scraping in the Python driver.
type FixedLoadMeterConfig struct {
	URL                   string   `json:"url"`
	TokenEnv              string   `json:"tokenEnv,omitempty"`
	MeterID               string   `json:"meterID"`
	ScopeID               string   `json:"scopeID"`
	Node                  string   `json:"node,omitempty"`
	RequireDurable        bool     `json:"requireDurable,omitempty"`
	RequireEngineIdentity bool     `json:"requireEngineIdentity,omitempty"`
	Timeout               Duration `json:"timeout,omitempty"`
}

type fixedLoadMeterObserver interface {
	Observe(context.Context) (contract.Snapshot, error)
}

func (c FixedLoadLiveConfig) validateMeter() error {
	if c.Meter == nil {
		return fmt.Errorf("meter config is required (direct DCGM/vLLM scraping fallback is disabled)")
	}
	m := c.Meter
	if strings.TrimSpace(m.URL) == "" || strings.TrimSpace(m.MeterID) == "" || strings.TrimSpace(m.ScopeID) == "" {
		return fmt.Errorf("meter config requires url, meterID and scopeID")
	}
	if m.Timeout < 0 {
		return fmt.Errorf("meter timeout must be non-negative")
	}
	return nil
}

func (c FixedLoadLiveConfig) newMeterObserver() (fixedLoadMeterObserver, error) {
	if c.Meter == nil {
		return nil, fmt.Errorf("meter config is required (direct DCGM/vLLM scraping fallback is disabled)")
	}
	if err := c.validateMeter(); err != nil {
		return nil, err
	}
	node := strings.TrimSpace(c.Meter.Node)
	if node == "" {
		node = c.Node
	}
	timeout := time.Duration(c.Meter.Timeout)
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	token := ""
	if name := strings.TrimSpace(c.Meter.TokenEnv); name != "" {
		token = os.Getenv(name)
	}
	limits := contract.Limits{
		MeterID:               c.Meter.MeterID,
		ScopeID:               c.Meter.ScopeID,
		Node:                  node,
		MaxAge:                time.Duration(c.Protocol.MaxSourceAge),
		MaxReadSkew:           time.Duration(c.Protocol.MaxReadSkew),
		RequireDurable:        c.Meter.RequireDurable,
		RequireEngineIdentity: c.Meter.RequireEngineIdentity,
	}
	client, err := meterclient.New(meterclient.Config{
		URL:     c.Meter.URL,
		Token:   token,
		Timeout: timeout,
		Limits:  limits,
	})
	if err != nil {
		return nil, err
	}
	return &retryingMeterObserver{inner: client, attempts: 3, backoff: 300 * time.Millisecond}, nil
}

type retryingMeterObserver struct {
	inner    fixedLoadMeterObserver
	attempts int
	backoff  time.Duration
}

func (r *retryingMeterObserver) Observe(ctx context.Context) (contract.Snapshot, error) {
	var lastErr error
	for i := 0; i < r.attempts; i++ {
		snap, err := r.inner.Observe(ctx)
		if err == nil {
			return snap, nil
		}
		lastErr = err
		if i+1 == r.attempts {
			break
		}
		select {
		case <-ctx.Done():
			return contract.Snapshot{}, ctx.Err()
		case <-time.After(r.backoff):
		}
	}
	return contract.Snapshot{}, lastErr
}

func applyMeterSnapshotToSample(s *FixedLoadLiveSample, snap contract.Snapshot) error {
	if s == nil {
		return fmt.Errorf("nil live sample")
	}
	if snap.ID == "" || snap.Digest == "" {
		return fmt.Errorf("meter snapshot missing id or digest")
	}
	s.EnergyJ = make(map[string]float64, len(snap.EnergyJoules))
	maps.Copy(s.EnergyJ, snap.EnergyJoules)
	s.MeterSnapshotID = snap.ID
	s.MeterSnapshotDigest = snap.Digest

	byPodUID := make(map[string]contract.Reading, len(snap.Readings))
	for _, reading := range snap.Readings {
		byPodUID[reading.PodUID] = reading
	}
	for i := range s.Pods {
		pod := &s.Pods[i]
		reading, ok := byPodUID[pod.UID]
		if !ok {
			if pod.Ready && !pod.Deleting {
				return fmt.Errorf("%w %s", errFixedLoadReadingMissing, pod.UID)
			}
			if pod.MetricError == "" {
				pod.MetricError = "pod skipped or absent in meter snapshot"
			}
			continue
		}
		pod.Running = float64(reading.Running)
		pod.Waiting = float64(reading.Waiting)
		pod.Tokens = float64(reading.OutputTokens)
		if len(reading.GPUUUIDs) == 1 && reading.GPUUUIDs[0] != "" {
			pod.GPUUUID = reading.GPUUUIDs[0]
		}
		pod.MetricError = ""
	}
	return nil
}
