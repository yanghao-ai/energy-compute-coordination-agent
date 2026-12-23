package workload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

type route struct {
	target   contract.RouteTarget
	fenced   bool
	inflight uint64
	changed  chan struct{}
}

// Gateway defaults every discovered route to closed until Meter admits it.
type Gateway struct {
	binding      contract.Binding
	token        [32]byte
	backendToken string
	http         *http.Client
	reporter     *Reporter
	mu           sync.Mutex
	routes       map[string]*route
	next         uint64
}

// NewGateway creates an inert handler; it starts no listener or inference.
func NewGateway(binding contract.Binding, token, backendToken string, timeout time.Duration, reporter *Reporter) (*Gateway, error) {
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(token) == "" || strings.ContainsAny(token+backendToken, "\r\n") || timeout <= 0 ||
		reporter != nil && (reporter.plan.Binding != binding || reporter.plan.Source != "gateway") {
		return nil, fmt.Errorf("gateway requires scoped credentials, timeout and gateway-source reporting")
	}
	return &Gateway{binding: binding, token: sha256.Sum256([]byte("Bearer " + token)), backendToken: backendToken,
		http: &http.Client{Timeout: timeout, CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		}}, reporter: reporter, routes: map[string]*route{}}, nil
}

func sameRoute(a, b contract.RouteTarget) bool {
	return a.URL == b.URL && a.Namespace == b.Namespace && a.Pod == b.Pod &&
		a.PodUID == b.PodUID && a.ProcessID == b.ProcessID && a.Container == b.Container &&
		slices.Equal(a.GPUUUIDs, b.GPUUUIDs)
}

// Fence stops new forwarding and waits for existing gateway requests to finish.
func (g *Gateway) Fence(ctx context.Context, target contract.RouteTarget) (contract.RouteFence, error) {
	address, err := url.Parse(target.URL)
	if err != nil || address.Host == "" || address.User != nil ||
		address.Scheme != "http" && address.Scheme != "https" || address.RawQuery != "" ||
		target.PodUID == "" || target.ProcessID == "" {
		return contract.RouteFence{}, fmt.Errorf("invalid discovered gateway route")
	}
	g.mu.Lock()
	current := g.routes[target.PodUID]
	if current == nil {
		target.GPUUUIDs = slices.Clone(target.GPUUUIDs)
		current = &route{target: target, fenced: true, changed: make(chan struct{})}
		g.routes[target.PodUID] = current
	}
	if !sameRoute(current.target, target) {
		g.mu.Unlock()
		return contract.RouteFence{}, fmt.Errorf("route process/allocation changed")
	}
	current.fenced = true
	for current.inflight != 0 {
		changed := current.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return contract.RouteFence{}, ctx.Err()
		case <-changed:
		}
		g.mu.Lock()
	}
	g.mu.Unlock()
	return contract.RouteFence{Binding: g.binding, PodUID: target.PodUID, ProcessID: target.ProcessID,
		At: time.Now().UTC()}, nil
}

// Admit is called only after Meter's entry/baseline and ownership commits.
func (g *Gateway) Admit(ctx context.Context, target contract.RouteTarget) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	current := g.routes[target.PodUID]
	if current == nil || !sameRoute(current.target, target) {
		return fmt.Errorf("cannot admit an unfenced or changed target")
	}
	current.fenced = false
	return nil
}

func (g *Gateway) take() (*route, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	var ids []string
	for uid, current := range g.routes {
		if !current.fenced {
			ids = append(ids, uid)
		}
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("no Meter-admitted backend")
	}
	slices.Sort(ids)
	selected := g.routes[ids[g.next%uint64(len(ids))]]
	g.next++
	selected.inflight++
	return selected, nil
}

func (g *Gateway) release(selected *route) {
	g.mu.Lock()
	defer g.mu.Unlock()
	selected.inflight--
	close(selected.changed)
	selected.changed = make(chan struct{})
}

// ServeHTTP accepts inference only; helper, metrics and control paths are excluded.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	actual := sha256.Sum256([]byte(r.Header.Get("Authorization")))
	if subtle.ConstantTimeCompare(g.token[:], actual[:]) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodPost || r.URL.RawQuery != "" ||
		r.URL.Path != "/v1/completions" && r.URL.Path != "/v1/chat/completions" {
		http.Error(w, "inference route only", http.StatusNotFound)
		return
	}
	id, start := r.Header.Get("X-CPCA-Request-ID"), time.Now()
	if g.reporter != nil {
		if r.Header.Get("X-CPCA-Trace-ID") != g.reporter.plan.TraceID {
			http.Error(w, "trace mismatch", http.StatusBadRequest)
			return
		}
		if err := g.reporter.Begin(r.Context(), id, start); err != nil {
			http.Error(w, "Meter arrival unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	result := streamResult{}
	var operationErr error
	var selected *route
	defer func() {
		if selected != nil {
			defer g.release(selected)
		}
		if g.reporter != nil {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
			defer cancel()
			err := g.reporter.Complete(ctx, id, time.Now(), operationErr == nil && result.Success,
				result.TTFT, result.TPOT, result.Tokens)
			// A failed acknowledgement remains pending for explicit Flush; no local quality fallback.
			_ = err
		}
	}()
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if err != nil {
		operationErr = err
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	selected, err = g.take()
	if err != nil {
		operationErr = err
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	address, _ := url.Parse(selected.target.URL)
	address.Path, address.RawPath = r.URL.Path, ""
	request, err := http.NewRequestWithContext(r.Context(), http.MethodPost, address.String(), bytes.NewReader(raw))
	if err != nil {
		operationErr = err
		return
	}
	request.Header.Set("Content-Type", "application/json")
	if g.backendToken != "" {
		request.Header.Set("Authorization", "Bearer "+g.backendToken)
	}
	response, err := g.http.Do(request)
	if err != nil {
		operationErr = err
		http.Error(w, "backend unavailable", http.StatusBadGateway)
		return
	}
	defer response.Body.Close() //nolint:errcheck
	if response.StatusCode != http.StatusOK {
		operationErr = errors.New("backend rejected inference")
		http.Error(w, "backend rejected inference", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	result, operationErr = forwardStream(response.Body, w, func() {
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
	}, start)
}
