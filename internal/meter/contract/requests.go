package contract

import (
	"fmt"
	"math"
	"slices"
	"time"
)

// ScheduledRequest identifies a frozen arrival without storing prompts or responses.
type ScheduledRequest struct {
	ID        string  `json:"id"`
	AtSeconds float64 `json:"atSeconds"`
}

// RequestPlan defines the denominator; emitted events must not define expected load.
type RequestPlan struct {
	Binding
	Source   string             `json:"source"`
	TraceID  string             `json:"traceID"`
	OriginAt time.Time          `json:"originAt"`
	Requests []ScheduledRequest `json:"requests"`
}

// RequestEvent distinguishes client/gateway timings from server-side counters.
type RequestEvent struct {
	Binding
	Source           string    `json:"source"`
	TraceID          string    `json:"traceID"`
	Kind             string    `json:"kind"`
	RequestID        string    `json:"requestID"`
	At               time.Time `json:"at"`
	OfferedAtSeconds float64   `json:"offeredAtSeconds"`
	Success          bool      `json:"success"`
	TTFTMS           *float64  `json:"ttftMs"`
	TPOTMS           *float64  `json:"tpotMs"`
	OutputTokens     uint64    `json:"outputTokens"`
}

// ID distinguishes arrival and completion while deduplicating retries.
func (e RequestEvent) ID() string { return e.TraceID + "/" + e.RequestID + "/" + e.Kind }

func mathInvalid(v float64) bool { return math.IsNaN(v) || math.IsInf(v, 0) }

func nonnegative(v float64) bool { return !mathInvalid(v) && v >= 0 }

// Validate checks a complete schedule before it can become a measurement denominator.
func (p RequestPlan) Validate() error {
	if err := p.Binding.Validate(); err != nil {
		return err
	}
	if p.Source != "client" && p.Source != "gateway" || !digestText(p.TraceID) ||
		p.OriginAt.IsZero() || len(p.Requests) == 0 {
		return fmt.Errorf("explicit client/gateway source and frozen request plan are required")
	}
	ids := map[string]bool{}
	previous := -1.0
	for _, request := range p.Requests {
		if request.ID == "" || ids[request.ID] || !nonnegative(request.AtSeconds) || request.AtSeconds < previous {
			return fmt.Errorf("request plan contains duplicate, invalid or unordered arrivals")
		}
		ids[request.ID], previous = true, request.AtSeconds
	}
	return nil
}

// RequestData is reconstructed exclusively from registered and acknowledged events.
type RequestData struct {
	Plan     RequestPlan
	Arrivals map[string]RequestEvent
	Results  map[string]RequestEvent
}

// ReplayRequests rejects mixed timing sources, unknown requests and changed outcomes.
func ReplayRequests(plan RequestPlan, events []RequestEvent, now time.Time) (RequestData, error) {
	out := RequestData{Plan: plan, Arrivals: map[string]RequestEvent{}, Results: map[string]RequestEvent{}}
	if err := plan.Validate(); err != nil {
		return out, err
	}
	scheduled := map[string]float64{}
	for _, request := range plan.Requests {
		scheduled[request.ID] = request.AtSeconds
	}
	for _, event := range events {
		_, known := scheduled[event.RequestID]
		if !known || event.Binding != plan.Binding || event.Source != plan.Source ||
			event.TraceID != plan.TraceID || !nonnegative(event.OfferedAtSeconds) ||
			event.At.Before(plan.OriginAt) || event.At.After(now) ||
			event.OfferedAtSeconds > event.At.Sub(plan.OriginAt).Seconds()+1e-6 {
			return out, fmt.Errorf("request event has unknown, future or mismatched provenance")
		}
		switch event.Kind {
		case "arrival":
			if event.Success || event.TTFTMS != nil || event.TPOTMS != nil || event.OutputTokens != 0 {
				return out, fmt.Errorf("arrival event must not contain a completion outcome")
			}
			if previous, ok := out.Arrivals[event.RequestID]; ok && !sameRequestEvent(previous, event) {
				return out, fmt.Errorf("acknowledged request arrival changed")
			}
			out.Arrivals[event.RequestID] = event
		case "result":
			arrival, exists := out.Arrivals[event.RequestID]
			if !exists || event.At.Before(arrival.At) || event.OfferedAtSeconds != arrival.OfferedAtSeconds {
				return out, fmt.Errorf("request result lacks its acknowledged arrival")
			}
			elapsedMS := event.At.Sub(plan.OriginAt).Seconds()*1000 - event.OfferedAtSeconds*1000
			if event.Success && (event.OutputTokens == 0 || event.TTFTMS == nil ||
				!nonnegative(*event.TTFTMS) || *event.TTFTMS > elapsedMS+1 ||
				event.OutputTokens > 1 && (event.TPOTMS == nil || !nonnegative(*event.TPOTMS)) ||
				event.OutputTokens == 1 && event.TPOTMS != nil) {
				return out, fmt.Errorf("successful request has incomplete or invalid client/gateway timings")
			}
			if event.TTFTMS != nil && !nonnegative(*event.TTFTMS) ||
				event.TPOTMS != nil && !nonnegative(*event.TPOTMS) {
				return out, fmt.Errorf("invalid request latency")
			}
			if previous, ok := out.Results[event.RequestID]; ok && !sameRequestEvent(previous, event) {
				return out, fmt.Errorf("acknowledged request result changed")
			}
			out.Results[event.RequestID] = event
		default:
			return out, fmt.Errorf("unsupported request event kind")
		}
	}
	return out, nil
}

func sameRequestEvent(a, b RequestEvent) bool {
	equal := func(x, y *float64) bool {
		return x == nil && y == nil || x != nil && y != nil && *x == *y
	}
	return a.Binding == b.Binding && a.Source == b.Source && a.TraceID == b.TraceID &&
		a.Kind == b.Kind && a.RequestID == b.RequestID && a.At.Equal(b.At) &&
		a.OfferedAtSeconds == b.OfferedAtSeconds && a.Success == b.Success &&
		equal(a.TTFTMS, b.TTFTMS) && equal(a.TPOTMS, b.TPOTMS) && a.OutputTokens == b.OutputTokens
}

// SLO retains request-level and rolling-window gates, not just marginal quantiles.
type SLO struct {
	TTFTP99MaxMS      float64 `json:"ttftP99MaxMs"`
	TPOTP99MaxMS      float64 `json:"tpotP99MaxMs"`
	MinCompletionRate float64 `json:"minCompletionRate"`
	MinGoodputRate    float64 `json:"minGoodputRate"`
	MaxSendLagMS      float64 `json:"maxSendLagMs"`
	MinRequests       int     `json:"minRequests"`
	WindowSeconds     float64 `json:"windowSeconds"`
	StepSeconds       float64 `json:"stepSeconds"`
}

// Quality is a scheduled-arrival cohort; absent successes do not imply zero latency.
type Quality struct {
	Source             string   `json:"source"`
	TraceID            string   `json:"traceID"`
	BeginSeconds       float64  `json:"beginSeconds"`
	EndSeconds         float64  `json:"endSeconds"`
	Expected           int      `json:"expected"`
	Completed          int      `json:"completed"`
	Pending            int      `json:"pending"`
	SuccessRate        float64  `json:"successRate"`
	GoodputRate        float64  `json:"goodputRate"`
	TTFTP99MS          *float64 `json:"ttftP99Ms"`
	TPOTP99MS          *float64 `json:"tpotP99Ms"`
	MaxSendLagMS       float64  `json:"maxSendLagMs"`
	ClientOutputTokens uint64   `json:"clientOutputTokens"`
	Pass               bool     `json:"pass"`
	RollingPass        bool     `json:"rollingPass"`
	RollingChecked     int      `json:"rollingChecked"`
}

func percentile99(values []float64) *float64 {
	if len(values) == 0 {
		return nil
	}
	slices.Sort(values)
	value := values[int(math.Ceil(float64(len(values))*0.99))-1]
	return &value
}

func (d RequestData) cohort(begin, end float64, slo SLO) (Quality, error) {
	out := Quality{Source: d.Plan.Source, TraceID: d.Plan.TraceID, BeginSeconds: begin, EndSeconds: end}
	var ttfts, tpots []float64
	successes, good := 0, 0
	for _, request := range d.Plan.Requests {
		if request.AtSeconds < begin || request.AtSeconds >= end {
			continue
		}
		out.Expected++
		arrival, arrived := d.Arrivals[request.ID]
		if arrived {
			out.MaxSendLagMS = max(out.MaxSendLagMS, max(0, arrival.OfferedAtSeconds-request.AtSeconds)*1000)
		}
		result, completed := d.Results[request.ID]
		if !completed {
			continue
		}
		out.Completed++
		if ^uint64(0)-out.ClientOutputTokens < result.OutputTokens {
			return out, fmt.Errorf("request token diagnostic overflow")
		}
		out.ClientOutputTokens += result.OutputTokens
		if !result.Success {
			continue
		}
		successes++
		ttfts = append(ttfts, *result.TTFTMS)
		if result.TPOTMS != nil {
			tpots = append(tpots, *result.TPOTMS)
		}
		if *result.TTFTMS <= slo.TTFTP99MaxMS &&
			(result.TPOTMS == nil || *result.TPOTMS <= slo.TPOTP99MaxMS) {
			good++
		}
	}
	out.Pending = out.Expected - out.Completed
	if out.Expected > 0 {
		out.SuccessRate = float64(successes) / float64(out.Expected)
		out.GoodputRate = float64(good) / float64(out.Expected)
	}
	out.TTFTP99MS, out.TPOTP99MS = percentile99(ttfts), percentile99(tpots)
	out.Pass = out.Expected >= slo.MinRequests && out.Pending == 0 &&
		out.SuccessRate >= slo.MinCompletionRate && out.GoodputRate >= slo.MinGoodputRate &&
		out.TTFTP99MS != nil && *out.TTFTP99MS <= slo.TTFTP99MaxMS &&
		(out.TPOTP99MS == nil || *out.TPOTP99MS <= slo.TPOTP99MaxMS) &&
		out.MaxSendLagMS <= slo.MaxSendLagMS
	return out, nil
}

// EvaluateQuality matches the existing nearest-rank client cohort semantics.
func (d RequestData) EvaluateQuality(begin, end float64, now time.Time, slo SLO) (Quality, error) {
	for _, value := range []float64{slo.TTFTP99MaxMS, slo.TPOTP99MaxMS, slo.MinCompletionRate,
		slo.MinGoodputRate, slo.MaxSendLagMS, slo.WindowSeconds, slo.StepSeconds, begin, end} {
		if !nonnegative(value) {
			return Quality{}, fmt.Errorf("invalid quality window or SLO")
		}
	}
	if end <= begin || end > now.Sub(d.Plan.OriginAt).Seconds()+1e-6 || slo.MinRequests <= 0 ||
		slo.MinCompletionRate > 1 || slo.MinGoodputRate > 1 || slo.WindowSeconds <= 0 || slo.StepSeconds <= 0 {
		return Quality{}, fmt.Errorf("quality requires a past window and explicit SLO gates")
	}
	if math.Ceil((end-begin)/slo.StepSeconds) > 10000 {
		return Quality{}, fmt.Errorf("quality query exceeds rolling-window limit")
	}
	out, err := d.cohort(begin, end, slo)
	if err != nil {
		return out, err
	}
	out.RollingPass = true
	for i := 0; ; i++ {
		left := begin + float64(i)*slo.StepSeconds
		if left+slo.WindowSeconds > end+1e-6 {
			break
		}
		window, err := d.cohort(left, left+slo.WindowSeconds, slo)
		if err != nil {
			return out, err
		}
		out.RollingPass = out.RollingPass && window.Pass
		out.RollingChecked++
	}
	out.RollingPass = out.RollingPass && out.RollingChecked > 0
	return out, nil
}

// LoadObservation uses only acknowledged actual arrivals, never future schedule rates.
type LoadObservation struct {
	Source               string  `json:"source"`
	ObservedQPS          float64 `json:"observedQps"`
	ObservedQPSSlope     float64 `json:"observedQpsSlope"`
	LoadObservationValid bool    `json:"loadObservationValid"`
}

// ObserveLoad preserves CPCA's existing four-bin and smoothed-trend definitions.
func (d RequestData) ObserveLoad(nowSeconds, window float64, mode string) (LoadObservation, error) {
	out := LoadObservation{Source: d.Plan.Source}
	if !nonnegative(nowSeconds) || !nonnegative(window) || nowSeconds > 1e9 || window > 1e9 || window == 0 ||
		mode != "linear-current" && mode != "window-mean-smoothed-trend" && mode != "arrival-count-v1" {
		return out, fmt.Errorf("invalid arrival observation window or mode")
	}
	if mode == "window-mean-smoothed-trend" && (window < 5 || math.Mod(window, 5) != 0) {
		return out, fmt.Errorf("smoothed-trend window must be a positive multiple of five seconds")
	}
	history := window
	if mode == "window-mean-smoothed-trend" {
		history *= 2
	}
	if nowSeconds < history {
		return out, nil
	}
	var arrivals []float64
	for _, event := range d.Arrivals {
		if event.OfferedAtSeconds < nowSeconds && event.OfferedAtSeconds >= nowSeconds-history {
			arrivals = append(arrivals, event.OfferedAtSeconds)
		}
	}
	slices.Sort(arrivals)
	count := func(left, right float64) float64 {
		first, _ := slices.BinarySearch(arrivals, left)
		last, _ := slices.BinarySearch(arrivals, right)
		return float64(last - first)
	}
	if mode == "arrival-count-v1" {
		out.ObservedQPS, out.LoadObservationValid = count(nowSeconds-window, nowSeconds)/window, true
		return out, nil
	}
	var xs, rates []float64
	if mode == "linear-current" {
		width := window / 4
		for i := range 4 {
			xs = append(xs, (-3.5+float64(i))*width)
			left := nowSeconds - window + float64(i)*width
			rates = append(rates, count(left, left+width)/width)
		}
	} else {
		for x := -window; x <= 0; x += 5 {
			xs = append(xs, x)
			rates = append(rates, count(nowSeconds+x-window, nowSeconds+x)/window)
		}
	}
	var xmean, mean float64
	for i := range xs {
		xmean += xs[i] / float64(len(xs))
		mean += rates[i] / float64(len(rates))
	}
	var numerator, denominator float64
	for i := range xs {
		numerator += (xs[i] - xmean) * (rates[i] - mean)
		denominator += (xs[i] - xmean) * (xs[i] - xmean)
	}
	out.ObservedQPSSlope = numerator / denominator
	out.ObservedQPS = max(0, mean-out.ObservedQPSSlope*xmean)
	if mode == "window-mean-smoothed-trend" {
		out.ObservedQPS = count(nowSeconds-window, nowSeconds) / window
	}
	out.LoadObservationValid = true
	return out, nil
}
