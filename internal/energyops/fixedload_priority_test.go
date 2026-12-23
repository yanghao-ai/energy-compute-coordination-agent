package energyops

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func priorityFixture(t *testing.T) FixedLoadLiveConfig {
	t.Helper()
	root := t.TempDir()
	ref := func(name string, value any) CalibrationEvidenceRef {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		return fixedLoadRawRef(path, raw)
	}
	row := fixedLoadPriorityLabel{RequestID: "q", AtSeconds: 0.5, RequestBodySHA256: strings.Repeat("a", 64)}
	trace := ref("trace.jsonl", row)
	label := row
	label.WorkloadClass = "live"
	labels := ref("labels.json", map[string]any{
		"version": "frozen-workload-class-labels-v1", "traceSHA256": trace.SHA256,
		"requests": 1, "liveRequests": 1, "batchRequests": 0,
		"labels": []fixedLoadPriorityLabel{label}})
	return FixedLoadLiveConfig{Group: "R", ComparisonID: "priority", MaxReplicas: 4,
		Request:     FixedLoadRequest{InitialReplicas: 4, AllowedReplicas: []int{4}},
		FormalTrace: &trace, Dynamic: &FixedLoadDynamicConfig{ArrivalMode: "poisson"},
		Priority: &FixedLoadPriorityConfig{SourceContract: "vllm-native-priority-v1",
			Router: "priority-binary-threshold-v1", Labels: labels, FixedPowerWatts: 400,
			EngineTemplateSHA256: strings.Repeat("b", 64)}}
}

func TestPriorityContractRejectsMixedPoliciesAndChangedEvidence(t *testing.T) {
	valid := priorityFixture(t)
	if err := valid.validateGroup(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*FixedLoadLiveConfig){
		func(c *FixedLoadLiveConfig) { c.Group = "P" },
		func(c *FixedLoadLiveConfig) { c.Priority = nil },
		func(c *FixedLoadLiveConfig) { c.Request.AllowedReplicas = []int{1, 4} },
		func(c *FixedLoadLiveConfig) { c.NativeKeda = &FixedLoadNativeKedaConfig{} },
		func(c *FixedLoadLiveConfig) { c.ZeusPower = &FixedLoadZeusConfig{} },
		func(c *FixedLoadLiveConfig) { c.Priority.FixedPowerWatts = 0 },
		func(c *FixedLoadLiveConfig) { c.Priority.Router = "gateway-batch-waits" },
		func(c *FixedLoadLiveConfig) { c.Priority.Labels.SHA256 = strings.Repeat("c", 64) },
	} {
		c := priorityFixture(t)
		mutate(&c)
		if err := c.validateGroup(); err == nil {
			t.Fatal("invalid priority policy accepted")
		}
	}
	for _, change := range []string{"requestID", "atSeconds", "requestBodySHA256", "workloadClass"} {
		t.Run(change, func(t *testing.T) {
			c := priorityFixture(t)
			raw, _ := os.ReadFile(c.Priority.Labels.ID)
			var labels map[string]any
			if err := json.Unmarshal(raw, &labels); err != nil {
				t.Fatal(err)
			}
			row := labels["labels"].([]any)[0].(map[string]any)
			if change == "atSeconds" {
				row[change] = 0.6
			} else {
				row[change] = "changed"
			}
			raw, _ = json.Marshal(labels)
			if err := os.WriteFile(c.Priority.Labels.ID, raw, 0600); err != nil {
				t.Fatal(err)
			}
			c.Priority.Labels = fixedLoadRawRef(c.Priority.Labels.ID, raw)
			if err := c.validateGroup(); err == nil {
				t.Fatal("changed class/trace identity accepted")
			}
		})
	}
}

func TestPriorityFormalReplicasCannotChange(t *testing.T) {
	run, client, _ := preparationWaitFixture(t, "R")
	run.result.T0 = time.Now()
	d, err := client.AppsV1().Deployments("test").Get(context.Background(), "model", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	*d.Spec.Replicas = 2
	if _, err := client.AppsV1().Deployments("test").Update(context.Background(), d, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := run.sample(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "fixed group replicas changed") {
		t.Fatalf("priority formal replica mutation accepted: %v", err)
	}
}
