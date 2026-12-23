package meter

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// HandlerOptions separates request-event emitters from read-only measurement consumers.
type HandlerOptions struct {
	RequestToken string
	Automatic    *Automatic
}

// Handler exposes authenticated snapshots; it has no scaling or load-generation API.
func Handler(meter *Meter, token string, options ...HandlerOptions) (http.Handler, error) {
	if meter == nil || strings.TrimSpace(token) == "" || strings.ContainsAny(token, "\r\n") {
		return nil, fmt.Errorf("meter and a nonempty bearer token are required")
	}
	if len(options) > 1 {
		return nil, fmt.Errorf("at most one handler option set is supported")
	}
	requestToken := ""
	var automatic *Automatic
	if len(options) == 1 {
		requestToken = options[0].RequestToken
		automatic = options[0].Automatic
	}
	if automatic != nil && automatic.meter != meter {
		return nil, fmt.Errorf("automatic collector belongs to another Meter")
	}
	if requestToken != "" && (requestToken == token || strings.TrimSpace(requestToken) == "" ||
		strings.ContainsAny(requestToken, "\r\n") || meter.cfg.Journal == nil) {
		return nil, fmt.Errorf("request ingestion requires a distinct emitter token and durable journal")
	}
	mux := http.NewServeMux()
	if automatic != nil {
		mux.HandleFunc("/api/v1/cycle", authenticated(token, http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
			cycle, err := automatic.Latest(r.Context())
			if err != nil {
				http.Error(w, "Meter cycle unavailable: "+err.Error(), http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(cycle)
		}))
		mux.HandleFunc("/api/v1/residency/energy", authenticated(token, http.MethodPost, jsonHandler(automatic.energy)))
	}
	mux.HandleFunc("/api/v1/snapshot", authenticated(token, http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		snapshot, err := meter.Capture(r.Context())
		if err != nil {
			http.Error(w, "Meter acquisition unavailable: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snapshot)
	}))
	if meter.cfg.Journal != nil {
		for _, kind := range []string{"quality", "load"} {
			mux.HandleFunc("/api/v1/requests/"+kind, authenticated(token, http.MethodPost,
				jsonHandler(func(ctx context.Context, query contract.RequestQuery) (contract.RequestMeasurement, error) {
					return meter.requestMeasurement(ctx, query, kind)
				})))
		}
	}
	if requestToken != "" {
		mux.HandleFunc("/api/v1/requests/plan", authenticated(requestToken, http.MethodPost,
			jsonHandler(meter.registerPlan)))
		mux.HandleFunc("/api/v1/requests/events", authenticated(requestToken, http.MethodPost,
			jsonHandler(meter.recordRequests)))
	}
	return mux, nil
}

func authenticated(token, method string, next http.HandlerFunc) http.HandlerFunc {
	expected := sha256.Sum256([]byte("Bearer " + token))
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		actual := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(expected[:], actual[:]) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != method {
			w.Header().Set("Allow", method)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		next(w, r)
	}
}

func jsonHandler[I, O any](operation func(context.Context, I) (O, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var input I
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil {
			http.Error(w, "invalid measurement request", http.StatusBadRequest)
			return
		}
		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			http.Error(w, "trailing measurement request", http.StatusBadRequest)
			return
		}
		out, err := operation(r.Context(), input)
		if err != nil {
			http.Error(w, "measurement operation refused: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}
}
