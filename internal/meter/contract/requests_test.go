package contract

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

func requestFixture() (RequestPlan, []RequestEvent, time.Time) {
	origin := time.Now().UTC().Add(-time.Minute)
	plan := RequestPlan{Binding: Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"},
		Source: "client", TraceID: strings.Repeat("a", 64), OriginAt: origin}
	var events []RequestEvent
	for i := range 4 {
		id := fmt.Sprintf("request-%d", i)
		at := float64(i)
		plan.Requests = append(plan.Requests, ScheduledRequest{ID: id, AtSeconds: at})
		arrival := RequestEvent{Binding: plan.Binding, Source: plan.Source, TraceID: plan.TraceID,
			Kind: "arrival", RequestID: id, At: origin.Add(time.Duration(i) * time.Second), OfferedAtSeconds: at}
		events = append(events, arrival)
		if i == 3 {
			continue
		}
		result := arrival
		result.Kind, result.At = "result", arrival.At.Add(time.Second/2)
		if i < 2 {
			ttft, tpot := 100+float64(i)*200, 10.0
			result.Success, result.TTFTMS, result.TPOTMS, result.OutputTokens = true, &ttft, &tpot, 3
		}
		events = append(events, result)
	}
	return plan, events, time.Now().UTC()
}

func qualitySLO() SLO {
	return SLO{TTFTP99MaxMS: 200, TPOTP99MaxMS: 100, MinCompletionRate: 1,
		MinGoodputRate: 1, MaxSendLagMS: 100, MinRequests: 1, WindowSeconds: 2, StepSeconds: 1}
}

func TestRequestCohortPreservesFailuresPendingAndNearestRankP99(t *testing.T) {
	plan, events, now := requestFixture()
	data, err := ReplayRequests(plan, events, now)
	if err != nil {
		t.Fatal(err)
	}
	quality, err := data.EvaluateQuality(0, 4, now, qualitySLO())
	if err != nil || quality.Expected != 4 || quality.Completed != 3 || quality.Pending != 1 ||
		quality.SuccessRate != 0.5 || quality.GoodputRate != 0.25 ||
		quality.TTFTP99MS == nil || *quality.TTFTP99MS != 300 ||
		quality.Pass || quality.RollingPass || quality.RollingChecked != 3 {
		t.Fatalf("cohort semantics changed: %+v %v", quality, err)
	}
	// A recorded failed request stays in the denominator, even without timings.
	quality, err = data.EvaluateQuality(2, 3, now, qualitySLO())
	if err != nil || quality.Pending != 0 || quality.TTFTP99MS != nil || quality.Pass {
		t.Fatalf("failure was disguised as zero latency or pending: %+v %v", quality, err)
	}
}

func TestRequestEvidenceRefusesMismatchedOrChangedEvents(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(RequestPlan, []RequestEvent) []RequestEvent
	}{
		{"wrong source", func(_ RequestPlan, events []RequestEvent) []RequestEvent {
			events[1].Source = "gateway"
			return events
		}},
		{"unknown request", func(_ RequestPlan, events []RequestEvent) []RequestEvent {
			events[1].RequestID = "unregistered"
			return events
		}},
		{"missing arrival", func(_ RequestPlan, events []RequestEvent) []RequestEvent { return events[1:] }},
		{"changed result", func(_ RequestPlan, events []RequestEvent) []RequestEvent {
			changed := events[1]
			changed.Success = false
			return append(events, changed)
		}},
		{"future event", func(_ RequestPlan, events []RequestEvent) []RequestEvent {
			events[1].At = time.Now().Add(time.Hour)
			return events
		}},
		{"missing TPOT", func(_ RequestPlan, events []RequestEvent) []RequestEvent {
			events[1].TPOTMS = nil
			return events
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			plan, events, now := requestFixture()
			if _, err := ReplayRequests(plan, tt.change(plan, events), now); err == nil {
				t.Fatal("invalid request evidence accepted")
			}
		})
	}
}

func TestSingleTokenRequestsDoNotInventTPOT(t *testing.T) {
	plan, events, now := requestFixture()
	plan.Requests = plan.Requests[:1]
	events = events[:2]
	events[1].OutputTokens, events[1].TPOTMS = 1, nil
	data, err := ReplayRequests(plan, events, now)
	if err != nil {
		t.Fatal(err)
	}
	slo := qualitySLO()
	slo.WindowSeconds = 1
	quality, err := data.EvaluateQuality(0, 1, now, slo)
	if err != nil || quality.TPOTP99MS != nil || !quality.Pass || !quality.RollingPass {
		t.Fatalf("single-token request semantics changed: %+v %v", quality, err)
	}
}

func TestArrivalObservationUsesActualEventsNotFutureSchedule(t *testing.T) {
	origin := time.Now().UTC().Add(-time.Minute)
	plan := RequestPlan{Binding: Binding{ScopeID: "scope", RunID: "run", TargetUID: "target", Nonce: "nonce"},
		Source: "client", TraceID: strings.Repeat("a", 64), OriginAt: origin}
	var events []RequestEvent
	for block := range 4 {
		for i := range (block + 1) * 5 {
			at := float64(block*5) + (float64(i)+0.5)/float64(block+1)
			id := fmt.Sprintf("%d-%d", block, i)
			plan.Requests = append(plan.Requests, ScheduledRequest{ID: id, AtSeconds: at})
			events = append(events, RequestEvent{Binding: plan.Binding, Source: plan.Source,
				TraceID: plan.TraceID, Kind: "arrival", RequestID: id,
				At: origin.Add(time.Duration(at * float64(time.Second))), OfferedAtSeconds: at})
		}
	}
	// A scheduled request with no actual emission must not count as observed demand.
	plan.Requests = append(plan.Requests, ScheduledRequest{ID: "never-sent", AtSeconds: 30})
	data, err := ReplayRequests(plan, events, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	load, err := data.ObserveLoad(20, 20, "linear-current")
	if err != nil || math.Abs(load.ObservedQPS-4.5) > 1e-9 ||
		math.Abs(load.ObservedQPSSlope-0.2) > 1e-9 || !load.LoadObservationValid {
		t.Fatalf("linear-current semantics changed: %+v %v", load, err)
	}
	load, err = data.ObserveLoad(19, 20, "linear-current")
	if err != nil || load.LoadObservationValid {
		t.Fatalf("incomplete history must be invalid: %+v %v", load, err)
	}
	load, err = data.ObserveLoad(40, 20, "arrival-count-v1")
	if err != nil || load.ObservedQPS != 0 {
		t.Fatalf("future schedule leaked into observation: %+v %v", load, err)
	}
}
