// Package httpapi is the HTTP surface.
//
// It decodes a request, calls the service that owns it, and writes the
// response. It owns status codes, error bodies and middleware, and it makes
// no decisions about what the request means.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/Farber98/challenge-notifications/internal/delivery"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// maxBodyBytes caps a request body at 1 MiB.
const maxBodyBytes = 1 << 20

// dbTimeout bounds a read of the durable state, so a database that stalls
// cannot hold the request open. It is the bound the ingest path uses.
const dbTimeout = 2 * time.Second

// Devices registers and removes device tokens.
type Devices interface {
	Register(ctx context.Context, userID, token, platform string) (store.Device, error)
	Remove(ctx context.Context, token string) error
}

// Events accepts an event and stores it.
type Events interface {
	Accept(ctx context.Context, event store.Event) error
}

// Confirmations records the gateway's delivery confirmations.
type Confirmations interface {
	Confirm(ctx context.Context, c delivery.Confirmation) (bool, error)
}

// Traces answers what happened to one event.
type Traces interface {
	Trace(ctx context.Context, eventID string) (store.EventTrace, error)
}

// Metrics counts the requests the surface answers and serves the exposition.
type Metrics interface {
	Request(method, route string, status int, d time.Duration)
	Handler() http.Handler
}

// Server is the HTTP surface.
type Server struct {
	devices       Devices
	events        Events
	confirmations Confirmations
	traces        Traces
	metrics       Metrics
	exposition    http.Handler
	log           *slog.Logger
}

// New builds the server.
func New(devices Devices, events Events, confirmations Confirmations, traces Traces, metrics Metrics, log *slog.Logger) *Server {
	return &Server{
		devices:       devices,
		events:        events,
		confirmations: confirmations,
		traces:        traces,
		metrics:       metrics,
		exposition:    metrics.Handler(),
		log:           log,
	}
}

// Handler returns the router with the routes and the middleware attached.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /notify", s.acceptEvent)
	mux.HandleFunc("POST /devices", s.registerDevice)
	mux.HandleFunc("DELETE /devices/{token}", s.removeDevice)
	mux.HandleFunc("POST "+ConfirmPath, s.confirmDelivery)
	mux.HandleFunc("GET /events/{event_id}", s.traceEvent)
	mux.Handle("GET /metrics", s.exposition)
	// The log sits outside the recoverer, so a panicking request still gets a
	// line, and the status it shows is the 500 the recoverer answered.
	return s.accessLog(s.recoverer(mux))
}

// recoverer turns a panic in a handler into a 500.
func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				s.log.ErrorContext(r.Context(), "panic in the handler", "error", v)
				writeError(w, http.StatusInternalServerError, "internal_error", "something went wrong")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// accessLog writes one line per request and counts it.
func (s *Server) accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(recorder, r)
		duration := time.Since(started)
		s.log.InfoContext(r.Context(), "request",
			"method", r.Method,
			"route", r.Pattern,
			"status", recorder.status,
			"duration_ms", duration.Milliseconds(),
		)
		// A request that matched no route carries no method: the method is
		// the client's own text, and a new one makes a new series.
		route, method := r.Pattern, r.Method
		if route == "" {
			route, method = "unmatched", ""
		}
		s.metrics.Request(method, route, recorder.status, duration)
	})
}

// statusRecorder remembers the status code the handler wrote.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// readBody reads a request body under the cap. It answers 400 itself when
// the body cannot be read, and reports false.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeError(w, http.StatusBadRequest, "invalid_request",
				"the request body is larger than 1 MiB")
		} else {
			writeError(w, http.StatusBadRequest, "invalid_request",
				"the body could not be read")
		}
		return nil, false
	}
	return body, true
}

// errorBody is the one shape errors take.
type errorBody struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

// writeError writes an error in the one shape.
func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody{Error: code, Message: message})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// The status line is already committed, so a failed write cannot be
	// reported to the client, and the access log already has the request.
	_ = json.NewEncoder(w).Encode(body)
}
