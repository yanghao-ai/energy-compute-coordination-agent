package sources

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

func TestRoutingAckKeepsPythonTimeSpellingAndRestoresCommittedAck(t *testing.T) {
	files, binding, point, journal, dir := finalFixture(t)
	name := filepath.Join(dir, "uid/boot/routing-ack.json")
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	stamp := time.Now().UTC().Add(-time.Second).Format("2006-01-02T15:04:05.000000+00:00")
	request := ExitRequest{helperBinding: helperOwner(binding, point), RequestedAt: stamp}
	raw, _ := json.Marshal(request)
	if err := os.WriteFile(filepath.Join(dir, "uid/boot/request.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	fence := contract.RouteFence{Binding: binding, PodUID: point.PodUID,
		ProcessID: point.ProcessID, At: time.Now().UTC()}
	if err := files.AcknowledgeRouting(context.Background(), journal, binding, point, fence); err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var ack ExitRequest
	if err := json.Unmarshal(original, &ack); err != nil || ack.RequestedAt != stamp {
		t.Fatalf("Python's verbatim request time changed: %s %v", original, err)
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	fence.At = time.Now().UTC()
	if err := files.AcknowledgeRouting(context.Background(), journal, binding, point, fence); err != nil {
		t.Fatal(err)
	}
	replayed, _ := os.ReadFile(name)
	if string(replayed) != string(original) {
		t.Fatal("crash retry changed the committed fence")
	}
}

func TestRoutingAckRefusesFailedJournal(t *testing.T) {
	files, binding, point, journal, dir := finalFixture(t)
	name := filepath.Join(dir, "uid/boot/routing-ack.json")
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	fence := contract.RouteFence{Binding: binding, PodUID: point.PodUID,
		ProcessID: point.ProcessID, At: time.Now().UTC()}
	if err := files.AcknowledgeRouting(context.Background(), journal, binding, point, fence); err == nil {
		t.Fatal("acknowledged without a durable fence")
	}
	if _, err := os.Stat(name); !os.IsNotExist(err) {
		t.Fatalf("routing ack appeared: %v", err)
	}
}
