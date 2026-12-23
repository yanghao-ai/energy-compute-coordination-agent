// Package client is CPCA's Meter-only measurement dependency; it imports no collectors.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// Config contains only Meter access and validation, never DCGM or vLLM endpoints.
type Config struct {
	URL          string
	Token        string
	Timeout      time.Duration
	Limits       contract.Limits
	RequestToken string
}

// Client refuses unavailable, malformed, stale and identity-mismatched evidence.
type Client struct {
	cfg  Config
	http *http.Client
}

// New creates a bounded client that does not follow authentication redirects.
func New(cfg Config) (*Client, error) {
	endpoint, err := url.Parse(cfg.URL)
	if err != nil || endpoint.Host == "" || endpoint.User != nil ||
		endpoint.Scheme != "http" && endpoint.Scheme != "https" ||
		endpoint.RawQuery != "" || endpoint.Fragment != "" ||
		endpoint.Path != "" && endpoint.Path != "/" ||
		strings.TrimSpace(cfg.Token) == "" || strings.ContainsAny(cfg.Token, "\r\n") ||
		cfg.Timeout <= 0 || cfg.Limits.MeterID == "" || cfg.Limits.ScopeID == "" ||
		cfg.Limits.Node == "" || cfg.Limits.MaxAge <= 0 || cfg.Limits.MaxReadSkew <= 0 || cfg.Limits.MaxCounterStall < 0 {
		return nil, fmt.Errorf("explicit Meter origin, token, identity and positive time limits are required")
	}
	cfg.URL = strings.TrimRight(cfg.URL, "/")
	return &Client{cfg: cfg, http: &http.Client{Timeout: cfg.Timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		}}}, nil
}

// Observe obtains fresh Meter evidence; there is deliberately no raw-source fallback.
func (c *Client) Observe(ctx context.Context) (contract.Snapshot, error) {
	var snapshot contract.Snapshot
	if err := c.call(ctx, http.MethodGet, "/api/v1/snapshot", c.cfg.Token, nil, &snapshot); err != nil {
		return contract.Snapshot{}, err
	}
	if err := snapshot.Validate(time.Now().UTC(), c.cfg.Limits); err != nil {
		return contract.Snapshot{}, err
	}
	return snapshot, nil
}

func (c *Client) call(ctx context.Context, method, path, token string, input, output any) error {
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			return err
		}
		if len(raw) > 4<<20 {
			return fmt.Errorf("meter request exceeds size limit")
		}
		body = bytes.NewReader(raw)
	}
	if strings.TrimSpace(token) == "" || strings.ContainsAny(token, "\r\n") {
		return fmt.Errorf("measurement operation requires its configured bearer token")
	}
	req, err := http.NewRequestWithContext(ctx, method, c.cfg.URL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("meter unavailable: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode != http.StatusOK {
		// The Meter states the reason in one line, for example a source it could not read.
		reason, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("meter rejected observation: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(reason)))
	}
	reader := &io.LimitedReader{R: resp.Body, N: (4 << 20) + 1}
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(output); err != nil {
		return fmt.Errorf("decode Meter evidence: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF || reader.N <= 0 {
		return fmt.Errorf("oversized or trailing Meter evidence")
	}
	return nil
}
