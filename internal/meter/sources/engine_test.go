package sources

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestEngineReaderUsesRealHelperIdentityNotContainerID(t *testing.T) {
	for _, mode := range []string{"valid", "wrong-pod", "wrong-script", "missing-state"} {
		t.Run(mode, func(t *testing.T) {
			sha := strings.Repeat("b", 64)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/_energyops/state" {
					t.Error("engine identity source requested an unrelated endpoint")
				}

				value := map[string]any{"version": "energyops-vllm-exit-v1", "podUID": "uid",
					"bootID": "engine-boot", "pid": 123, "scriptSHA256": sha,
					"admissionClosed": false, "enginePaused": false, "inflight": 0}
				switch mode {
				case "wrong-pod":
					value["podUID"] = "another-pod"
				case "wrong-script":
					value["scriptSHA256"] = strings.Repeat("a", 64)
				case "missing-state":
					delete(value, "admissionClosed")
				}
				_ = json.NewEncoder(w).Encode(value)
			}))
			defer server.Close()
			state, err := (EngineReader{ScriptSHA256: sha}).Read(context.Background(), server.URL+"/metrics", "uid")
			if (err == nil) != (mode == "valid") {
				t.Fatalf("mode=%s state=%+v err=%v", mode, state, err)
			}
			if mode == "valid" && (state.BootID != "engine-boot" || state.PID != 123) {
				t.Fatalf("wrong engine identity: %+v", state)
			}
		})
	}
}

func TestEngineReaderRefusesRedirectWithInjectedHTTPClient(t *testing.T) {
	var calls atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(EngineState{Version: "energyops-vllm-exit-v1", PodUID: "uid",
			BootID: "boot", PID: 123, ScriptSHA256: strings.Repeat("b", 64)})
	}))
	defer destination.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusFound)
	}))
	defer redirect.Close()
	custom := &http.Client{}
	reader := EngineReader{ScriptSHA256: strings.Repeat("b", 64), Client: custom}
	if _, err := reader.Read(context.Background(), redirect.URL, "uid"); err == nil || calls.Load() != 0 {
		t.Fatal("injected client bypassed the pinned helper origin")
	}
	if custom.CheckRedirect != nil || custom.Timeout != 0 {
		t.Fatal("reader mutated the caller's HTTP client")
	}
}
