package vllm

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/provider/promsample"
)

// Sample is one CPCA extension snapshot of an upstream Meter vLLM provider.
type Sample struct {
	Model        string    `json:"model"`
	OutputTokens uint64    `json:"outputTokens"`
	Running      uint64    `json:"running"`
	Waiting      uint64    `json:"waiting"`
	StartedAt    time.Time `json:"startedAt"`
	CompletedAt  time.Time `json:"completedAt"`
}

// NewStrict constructs an endpoint reader without changing the legacy factory.
func NewStrict(endpoint string) *VLLMProvider {
	return &VLLMProvider{endpoint: endpoint, client: &http.Client{Timeout: 10 * time.Second}}
}

// ReadSample obtains all required scalars from one scrape, never separate requests.
func (v *VLLMProvider) ReadSample(ctx context.Context) (Sample, error) {
	out := Sample{StartedAt: time.Now().UTC()}
	families, err := promsample.Read(ctx, v.client, v.endpoint)
	if err != nil {
		return out, err
	}
	destinations := map[string]*uint64{
		metricOutputTokens: &out.OutputTokens, metricRequestsRunning: &out.Running,
		"vllm:num_requests_waiting": &out.Waiting,
	}
	for name, dest := range destinations {
		family := families[name]
		if family == nil || len(family.Metric) != 1 {
			return out, fmt.Errorf("%s requires exactly one series per endpoint", name)
		}
		metric := family.Metric[0]
		modelName := promsample.Label(metric, metricModelLabel)
		if name == metricOutputTokens && modelName == "" {
			return out, fmt.Errorf("output token counter requires model_name")
		}
		if modelName != "" {
			if out.Model != "" && out.Model != modelName {
				return out, fmt.Errorf("inference endpoint contains conflicting model identities")
			}
			out.Model = modelName
		}
		value, err := promsample.Value(metric)
		if err != nil || math.Trunc(value) != value || value > 1<<53 {
			return out, fmt.Errorf("%s requires an exact nonnegative integer", name)
		}
		*dest = uint64(value)
	}
	if out.Model == "" {
		return out, fmt.Errorf("inference snapshot requires model_name")
	}
	out.CompletedAt = time.Now().UTC()
	return out, nil
}
