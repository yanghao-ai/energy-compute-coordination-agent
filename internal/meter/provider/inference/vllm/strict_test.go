package vllm

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStrictInferenceSingleScrapeAndFailures(t *testing.T) {
	valid := "vllm:generation_tokens_total{model_name=\"model-a\"} 123\n" +
		"vllm:num_requests_running{model_name=\"model-a\"} 2\n" +
		"vllm:num_requests_waiting{model_name=\"model-a\"} 3\n"
	tests := []struct {
		name  string
		body  string
		valid bool
	}{
		{"complete", valid, true},
		{"missing queue is not zero", strings.ReplaceAll(valid, "vllm:num_requests_waiting{model_name=\"model-a\"} 3\n", ""), false},
		{"multiple token series", valid + "vllm:generation_tokens_total{model_name=\"model-b\"} 4\n", false},
		{"model mismatch", strings.ReplaceAll(valid, "running{model_name=\"model-a\"}", "running{model_name=\"model-b\"}"), false},
		{"fractional token", strings.ReplaceAll(valid, "} 123", "} 1.5"), false},
		{"nonfinite queue", strings.ReplaceAll(valid, "} 3", "} +Inf"), false},
		{"missing model", strings.ReplaceAll(valid, "{model_name=\"model-a\"}", ""), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls++
				fmt.Fprint(w, tt.body)
			}))
			defer server.Close()
			sample, err := NewStrict(server.URL).ReadSample(context.Background())
			if (err == nil) != tt.valid || calls != 1 {
				t.Fatalf("valid=%v calls=%d sample=%+v err=%v", tt.valid, calls, sample, err)
			}
			if tt.valid && (sample.OutputTokens != 123 || sample.Waiting != 3 || sample.Running != 2) {
				t.Fatalf("unexpected reading: %+v", sample)
			}
		})
	}
}
