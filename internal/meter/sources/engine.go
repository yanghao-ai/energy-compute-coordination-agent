// Package sources implements Meter-side sources of engine and lifecycle evidence.
package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"time"
)

var sha256Text = regexp.MustCompile(`^[0-9a-f]{64}$`)
var safeIdentity = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// EngineState comes from the existing pinned-vLLM admission helper, not Pod status.
type EngineState struct {
	Version         string `json:"version"`
	PodUID          string `json:"podUID"`
	BootID          string `json:"bootID"`
	PID             int    `json:"pid"`
	ScriptSHA256    string `json:"scriptSHA256"`
	AdmissionClosed bool   `json:"admissionClosed"`
	EnginePaused    bool   `json:"enginePaused"`
	Inflight        uint64 `json:"inflight"`
}

// EngineReader validates the helper's identity on the Meter side of the boundary.
type EngineReader struct {
	ScriptSHA256 string
	Client       *http.Client
}

// Validate checks configuration without contacting a running service.
func (r EngineReader) Validate() error {
	if !sha256Text.MatchString(r.ScriptSHA256) {
		return fmt.Errorf("a pinned helper SHA-256 is required")
	}
	return nil
}

// Read obtains one live helper identity without sending any inference requests.
func (r EngineReader) Read(ctx context.Context, endpoint, podUID string) (EngineState, error) {
	var out EngineState
	if !sha256Text.MatchString(r.ScriptSHA256) || !safeIdentity.MatchString(podUID) {
		return out, fmt.Errorf("explicit helper checksum and Pod identity are required")
	}
	address, err := url.Parse(endpoint)
	if err != nil || address.Host == "" || address.User != nil ||
		address.Scheme != "http" && address.Scheme != "https" {
		return out, fmt.Errorf("invalid inference metrics origin")
	}
	address.Path, address.RawPath, address.RawQuery, address.Fragment = "/_energyops/state", "", "", ""
	client := &http.Client{Timeout: 5 * time.Second}
	if r.Client != nil {
		copy := *r.Client
		client = &copy
		if client.Timeout <= 0 || client.Timeout > 5*time.Second {
			client.Timeout = 5 * time.Second
		}
	}
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address.String(), nil)
	if err != nil {
		return out, err
	}
	response, err := client.Do(req)
	if err != nil {
		return out, err
	}
	defer response.Body.Close() //nolint:errcheck
	if response.StatusCode != http.StatusOK {
		return out, fmt.Errorf("engine identity HTTP %d", response.StatusCode)
	}
	var payload struct {
		Version         string  `json:"version"`
		PodUID          string  `json:"podUID"`
		BootID          string  `json:"bootID"`
		PID             int     `json:"pid"`
		ScriptSHA256    string  `json:"scriptSHA256"`
		AdmissionClosed *bool   `json:"admissionClosed"`
		EnginePaused    *bool   `json:"enginePaused"`
		Inflight        *uint64 `json:"inflight"`
	}
	reader := &io.LimitedReader{R: response.Body, N: 65537}
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		return out, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF || reader.N <= 0 {
		return out, fmt.Errorf("trailing or oversized engine identity")
	}
	if payload.Version != "energyops-vllm-exit-v1" || payload.PodUID != podUID ||
		!safeIdentity.MatchString(payload.BootID) || payload.PID <= 0 ||
		payload.ScriptSHA256 != r.ScriptSHA256 || payload.AdmissionClosed == nil ||
		payload.EnginePaused == nil || payload.Inflight == nil {
		return out, fmt.Errorf("engine helper identity or required state is missing")
	}
	out = EngineState{Version: payload.Version, PodUID: payload.PodUID, BootID: payload.BootID,
		PID: payload.PID, ScriptSHA256: payload.ScriptSHA256, AdmissionClosed: *payload.AdmissionClosed,
		EnginePaused: *payload.EnginePaused, Inflight: *payload.Inflight}
	return out, nil
}
