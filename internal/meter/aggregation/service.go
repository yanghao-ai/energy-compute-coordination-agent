package aggregation

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	measurementv1 "github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/proto/measurement/v1"
)

const (
	minServingTokens       = 30
	joulesPerKWh           = 3_600_000.0
	maxCVHistory           = 100
	maxServingRatioHistory = 120
	cvStabilityThreshold   = 0.03
	upstreamFixedWindowSec = 30.0
)

// Metadata holds resolved Kubernetes attribution for a (node, model) pair.
type Metadata struct {
	Namespace  string
	Workload   string
	Precision  string
	Team       string
	CostCentre string
	Hardware   string
}

// MetadataResolver resolves Pod/Node Aitra attribution metadata (best-effort).
type MetadataResolver interface {
	Resolve(ctx context.Context, node, model string) Metadata
}

// KubernetesResolver implements upstream Aitra Meter attribution via K8s API.
type KubernetesResolver struct {
	Client           kubernetes.Interface
	DefaultNamespace string
}

func (r KubernetesResolver) Resolve(ctx context.Context, node, model string) Metadata {
	meta := Metadata{
		Namespace: "unknown",
		Workload:  "unknown",
		Precision: "unknown",
		Hardware:  "unknown",
	}
	if r.Client == nil {
		return meta
	}
	if n, err := r.Client.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{}); err == nil && n != nil {
		if tier := n.Labels["aitra-ai.github.io/gpu-tier"]; tier != "" {
			meta.Hardware = strings.ToLower(tier)
		}
	}
	pods, err := r.Client.CoreV1().Pods(r.DefaultNamespace).List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + node,
		LabelSelector: "aitra-ai.github.io/model-name=" + model,
	})
	if err == nil && len(pods.Items) > 0 {
		pod := pods.Items[0]
		meta.Namespace = pod.Namespace
		if v := pod.Annotations["aitra-ai.github.io/workload"]; v != "" {
			meta.Workload = v
		}
		if v := pod.Annotations["aitra-ai.github.io/precision"]; v != "" {
			meta.Precision = v
		}
		meta.Team = pod.Annotations["aitra-ai.github.io/team"]
		meta.CostCentre = pod.Annotations["aitra-ai.github.io/cost-centre"]
	} else if r.DefaultNamespace != "" {
		meta.Namespace = r.DefaultNamespace
	}
	return meta
}

// Config configures the built-in Aitra Meter aggregation service.
type Config struct {
	Cluster               string
	ElectricityCostPerKWh float64
	GridGCO2PerKWh        float64
	CostSource            string
	CarbonSource          string
	Resolver              MetadataResolver
	Store                 Store
}

type seriesKey struct {
	namespace string
	model     string
	workload  string
	precision string
	hardware  string
}

type modelEfficiency struct {
	jPerToken      float64
	tokensPerJoule float64
	costPer1M      float64
	co2PerToken    float64
	energyPer1M    float64
	gpuUtilEff     float64
}

type tenantKey struct {
	namespace  string
	team       string
	costCentre string
}

type nodeModelKey struct {
	node  string
	model string
}

// Service implements upstream Aitra Meter aggregation-service semantics natively.
type Service struct {
	measurementv1.UnimplementedMeasurementServiceServer
	cfg   Config
	store Store

	mu             sync.Mutex
	seenWindows    map[string]struct{}
	gpuPowerWatts  map[nodeModelKey]float64
	idlePowerWatts map[string]float64
	servingHist    map[string][]bool
	cvHist         map[nodeModelKey][]float64
	latestCV       map[nodeModelKey]float64
	latestStable   map[nodeModelKey]bool
	efficiency     map[seriesKey]modelEfficiency
	modelTokens    map[seriesKey]uint64
	nsEnergy       map[string]float64
	nsTokens       map[string]uint64
	tenantCost     map[tenantKey]float64
}

// NewService constructs a built-in Aitra Meter aggregation service.
func NewService(cfg Config) *Service {
	if cfg.CostSource == "" {
		cfg.CostSource = "manual"
	}
	if cfg.CarbonSource == "" {
		cfg.CarbonSource = "manual"
	}
	st := cfg.Store
	if st == nil {
		st = NewMemoryStore()
	}
	return &Service{
		cfg:            cfg,
		store:          st,
		seenWindows:    map[string]struct{}{},
		gpuPowerWatts:  map[nodeModelKey]float64{},
		idlePowerWatts: map[string]float64{},
		servingHist:    map[string][]bool{},
		cvHist:         map[nodeModelKey][]float64{},
		latestCV:       map[nodeModelKey]float64{},
		latestStable:   map[nodeModelKey]bool{},
		efficiency:     map[seriesKey]modelEfficiency{},
		modelTokens:    map[seriesKey]uint64{},
		nsEnergy:       map[string]float64{},
		nsTokens:       map[string]uint64{},
		tenantCost:     map[tenantKey]float64{},
	}
}

// InProcessClient returns a MeasurementServiceClient that invokes this Service
// directly in-process without a network hop.
func (s *Service) InProcessClient() measurementv1.MeasurementServiceClient {
	return inProcessClient{svc: s}
}

type inProcessClient struct {
	svc *Service
}

func (c inProcessClient) ReportWindow(ctx context.Context, in *measurementv1.WindowReport, _ ...grpc.CallOption) (*measurementv1.WindowAck, error) {
	return c.svc.ReportWindow(ctx, in)
}

// ReportWindow processes one WindowReport following upstream Aitra Meter
// three-tier classification (_idle / silent <30 tokens / serving >=30 tokens).
func (s *Service) ReportWindow(ctx context.Context, req *measurementv1.WindowReport) (*measurementv1.WindowAck, error) {
	if req == nil || req.Node == "" || req.ModelName == "" {
		return &measurementv1.WindowAck{Accepted: false}, nil
	}

	s.mu.Lock()
	if req.WindowId != "" {
		if _, dup := s.seenWindows[req.WindowId]; dup {
			s.mu.Unlock()
			return &measurementv1.WindowAck{Accepted: false}, nil
		}
		if len(s.seenWindows) > 10000 {
			s.seenWindows = map[string]struct{}{}
		}
		s.seenWindows[req.WindowId] = struct{}{}
	}

	// 1. Residual _idle report: update idle power only, do not store, accepted=false.
	if req.ModelName == measurementv1.ResidualModelName {
		s.idlePowerWatts[req.Node] = req.PowerWatts
		s.gpuPowerWatts[nodeModelKey{node: req.Node, model: "idle"}] = req.PowerWatts
		s.mu.Unlock()
		return &measurementv1.WindowAck{Accepted: false}, nil
	}
	s.mu.Unlock()

	// Resolve K8s attribution outside lock (best-effort).
	meta := Metadata{Namespace: "unknown", Workload: "unknown", Precision: "unknown", Hardware: "unknown"}
	if s.cfg.Resolver != nil {
		meta = s.cfg.Resolver.Resolve(ctx, req.Node, req.ModelName)
	}
	if meta.Namespace == "" {
		meta.Namespace = "unknown"
	}
	if meta.Workload == "" {
		meta.Workload = "unknown"
	}
	if meta.Precision == "" {
		meta.Precision = "unknown"
	}
	if meta.Hardware == "" {
		meta.Hardware = "unknown"
	}

	sKey := seriesKey{
		namespace: meta.Namespace,
		model:     req.ModelName,
		workload:  meta.Workload,
		precision: meta.Precision,
		hardware:  meta.Hardware,
	}
	nmKey := nodeModelKey{node: req.Node, model: req.ModelName}

	s.mu.Lock()
	s.gpuPowerWatts[nmKey] = req.PowerWatts

	// 2. Silent window (< 30 output tokens): zero efficiency gauges, record power, not stored.
	if req.OutputTokens < minServingTokens {
		s.appendServingLocked(req.Node, false)
		s.efficiency[sKey] = modelEfficiency{}
		s.mu.Unlock()
		return &measurementv1.WindowAck{Accepted: false}, nil
	}

	// 3. Serving window (>= 30 output tokens): compute J/token, derived metrics, CV, store.
	s.appendServingLocked(req.Node, true)
	jpt := 0.0
	tpj := 0.0
	if req.EnergyJoules > 0 {
		jpt = req.EnergyJoules / float64(req.OutputTokens)
		if jpt > 0 {
			tpj = 1.0 / jpt
		}
	}
	costPer1M := 0.0
	windowCostUSD := 0.0
	if s.cfg.ElectricityCostPerKWh > 0 {
		costPer1M = (jpt / joulesPerKWh) * s.cfg.ElectricityCostPerKWh * 1_000_000.0
		windowCostUSD = (req.EnergyJoules / joulesPerKWh) * s.cfg.ElectricityCostPerKWh
	}
	co2PerToken := 0.0
	if s.cfg.GridGCO2PerKWh > 0 {
		co2PerToken = (jpt / joulesPerKWh) * s.cfg.GridGCO2PerKWh
	}

	cv, stable := s.updateCVLocked(nmKey, jpt)
	s.latestCV[nmKey] = cv
	s.latestStable[nmKey] = stable

	s.efficiency[sKey] = modelEfficiency{
		jPerToken:      jpt,
		tokensPerJoule: tpj,
		costPer1M:      costPer1M,
		co2PerToken:    co2PerToken,
		energyPer1M:    jpt * 1_000_000.0,
		gpuUtilEff:     float64(req.OutputTokens) / upstreamFixedWindowSec,
	}
	s.modelTokens[sKey] += req.OutputTokens
	s.nsEnergy[meta.Namespace] += req.EnergyJoules
	s.nsTokens[meta.Namespace] += req.OutputTokens
	if s.cfg.ElectricityCostPerKWh > 0 {
		tKey := tenantKey{namespace: meta.Namespace, team: meta.Team, costCentre: meta.CostCentre}
		s.tenantCost[tKey] += windowCostUSD
	}
	s.mu.Unlock()

	ts := req.TimestampUnixMs
	if ts <= 0 {
		ts = time.Now().UTC().UnixMilli()
	}
	_ = s.store.WriteWindow(ctx, WindowRecord{
		WindowID:        req.WindowId,
		TimestampUnixMs: ts,
		Node:            req.Node,
		Namespace:       meta.Namespace,
		Model:           req.ModelName,
		Workload:        meta.Workload,
		Precision:       meta.Precision,
		Team:            meta.Team,
		CostCentre:      meta.CostCentre,
		Hardware:        meta.Hardware,
		EnergyJoules:    req.EnergyJoules,
		OutputTokens:    req.OutputTokens,
		PowerWatts:      req.PowerWatts,
		JPerToken:       jpt,
		CostUSD:         windowCostUSD,
		CV:              cv,
		Stable:          stable,
	})
	return &measurementv1.WindowAck{Accepted: true}, nil
}

func (s *Service) appendServingLocked(node string, serving bool) {
	hist := append(s.servingHist[node], serving)
	if len(hist) > maxServingRatioHistory {
		hist = hist[len(hist)-maxServingRatioHistory:]
	}
	s.servingHist[node] = hist
}

func (s *Service) updateCVLocked(key nodeModelKey, jpt float64) (float64, bool) {
	if jpt > 0 {
		hist := append(s.cvHist[key], jpt)
		if len(hist) > maxCVHistory {
			hist = hist[len(hist)-maxCVHistory:]
		}
		s.cvHist[key] = hist
	}
	hist := s.cvHist[key]
	if len(hist) < 2 {
		return 0, true
	}
	var sum float64
	for _, v := range hist {
		sum += v
	}
	mean := sum / float64(len(hist))
	if mean <= 0 {
		return 0, true
	}
	var sq float64
	for _, v := range hist {
		d := v - mean
		sq += d * d
	}
	cv := math.Sqrt(sq/float64(len(hist))) / mean
	return cv, cv < cvStabilityThreshold
}

// Handler serves /metrics (aitra_* Prometheus exposition), /api/v1/namespaces, and /healthz.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/api/v1/namespaces", s.handleNamespaces)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}

func (s *Service) handleNamespaces(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	from := now.Add(-30 * 24 * time.Hour)
	to := now
	pue := 1.0
	q := r.URL.Query()
	if raw := q.Get("from"); raw != "" {
		if parsed, err := time.Parse(time.RFC3339, raw); err == nil {
			from = parsed
		}
	}
	if raw := q.Get("to"); raw != "" {
		if parsed, err := time.Parse(time.RFC3339, raw); err == nil {
			to = parsed
		}
	}
	if raw := q.Get("pue"); raw != "" {
		if parsed, err := strconv.ParseFloat(raw, 64); err == nil && parsed > 0 {
			pue = parsed
		}
	}
	items, err := s.store.QueryNamespaces(r.Context(), from, to, pue)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"namespaces": items})
}

func (s *Service) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	var b strings.Builder

	s.mu.Lock()
	defer s.mu.Unlock()

	writeMetric := func(name, labels string, val float64) {
		fmt.Fprintf(&b, "%s{%s} %s\n", name, labels, strconv.FormatFloat(val, 'g', -1, 64))
	}

	// Sort keys for deterministic exposition.
	sKeys := make([]seriesKey, 0, len(s.efficiency))
	for k := range s.efficiency {
		sKeys = append(sKeys, k)
	}
	sort.Slice(sKeys, func(i, j int) bool {
		return sKeys[i].namespace+sKeys[i].model < sKeys[j].namespace+sKeys[j].model
	})

	for _, k := range sKeys {
		e := s.efficiency[k]
		base := fmt.Sprintf("hardware=%q,model=%q,namespace=%q,workload=%q", k.hardware, k.model, k.namespace, k.workload)
		writeMetric("aitra_j_per_token",
			fmt.Sprintf("attribution_method=\"direct\",calibration_tier=\"uncalibrated\",hardware=%q,model=%q,namespace=%q,precision=%q,workload=%q",
				k.hardware, k.model, k.namespace, k.precision, k.workload), e.jPerToken)
		writeMetric("aitra_tokens_per_joule", base, e.tokensPerJoule)
		writeMetric("aitra_model_energy_per_1m_tokens", base, e.energyPer1M)
		writeMetric("aitra_gpu_utilization_efficiency", base, e.gpuUtilEff)
		if s.cfg.ElectricityCostPerKWh > 0 {
			writeMetric("aitra_cost_per_million_tokens_usd",
				fmt.Sprintf("cost_source=%q,%s", s.cfg.CostSource, base), e.costPer1M)
			writeMetric("aitra_model_cost_per_1m_tokens_usd", base, e.costPer1M)
		}
		if s.cfg.GridGCO2PerKWh > 0 {
			writeMetric("aitra_co2_per_token_grams",
				fmt.Sprintf("carbon_source=%q,%s", s.cfg.CarbonSource, base), e.co2PerToken)
		}
		if tok, ok := s.modelTokens[k]; ok {
			writeMetric("aitra_model_tokens_total", base, float64(tok))
		}
	}

	for k, watts := range s.gpuPowerWatts {
		writeMetric("aitra_gpu_power_watts", fmt.Sprintf("gpu_id=%q,node=%q", k.model, k.node), watts)
	}
	for node, watts := range s.idlePowerWatts {
		writeMetric("aitra_idle_power_watts", fmt.Sprintf("node=%q", node), watts)
	}
	for node, hist := range s.servingHist {
		if len(hist) == 0 {
			continue
		}
		serving := 0
		for _, v := range hist {
			if v {
				serving++
			}
		}
		ratio := float64(serving) / float64(len(hist))
		writeMetric("aitra_gpu_serving_utilization_ratio", fmt.Sprintf("node=%q", node), ratio)
		writeMetric("aitra_idle_time_ratio", fmt.Sprintf("node=%q", node), 1.0-ratio)
	}
	for k, cv := range s.latestCV {
		writeMetric("aitra_measurement_cv", fmt.Sprintf("model_name=%q,node=%q", k.model, k.node), cv)
		stVal := 0.0
		if s.latestStable[k] {
			stVal = 1.0
		}
		writeMetric("aitra_measurement_window_stable", fmt.Sprintf("model_name=%q,node=%q", k.model, k.node), stVal)
	}
	for ns, ej := range s.nsEnergy {
		writeMetric("aitra_namespace_energy_joules_total", fmt.Sprintf("attribution_method=\"direct\",namespace=%q", ns), ej)
	}
	for ns, tok := range s.nsTokens {
		writeMetric("aitra_namespace_tokens_total", fmt.Sprintf("namespace=%q", ns), float64(tok))
	}
	for k, cost := range s.tenantCost {
		writeMetric("aitra_tenant_cost_usd_total",
			fmt.Sprintf("cost_center=%q,namespace=%q,team=%q", k.costCentre, k.namespace, k.team), cost)
	}

	_, _ = w.Write([]byte(b.String()))
}
