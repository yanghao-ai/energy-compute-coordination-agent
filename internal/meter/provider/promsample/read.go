// Package promsample supplies strict, bounded scrapes for CPCA's Meter integration.
package promsample

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

const maxBody = 8 << 20

// Read fetches one exposition without turning missing or failed scrapes into zero.
func Read(ctx context.Context, client *http.Client, endpoint string) (map[string]*dto.MetricFamily, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("metrics HTTP status %d", resp.StatusCode)
	}
	reader := &io.LimitedReader{R: resp.Body, N: maxBody + 1}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(reader)
	if reader.N <= 0 {
		return nil, fmt.Errorf("metrics response exceeds %d bytes", maxBody)
	}
	if err != nil {
		return nil, fmt.Errorf("parse metrics: %w", err)
	}
	return families, nil
}

// Label returns one label without parsing escaped Prometheus strings by hand.
func Label(metric *dto.Metric, name string) string {
	for _, label := range metric.Label {
		if label.GetName() == name {
			return label.GetValue()
		}
	}
	return ""
}

// Value accepts finite, nonnegative scalar counters and gauges only.
func Value(metric *dto.Metric) (float64, error) {
	var value float64
	switch {
	case metric.Counter != nil:
		value = metric.Counter.GetValue()
	case metric.Gauge != nil:
		value = metric.Gauge.GetValue()
	case metric.Untyped != nil:
		value = metric.Untyped.GetValue()
	default:
		return 0, fmt.Errorf("expected a scalar metric")
	}
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return 0, fmt.Errorf("invalid nonnegative metric value")
	}
	return value, nil
}
