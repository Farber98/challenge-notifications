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

// dbTimeout bounds a call to the durable state, so a database that stalls
// cannot hold the request open or the ingest connection it waits for. It is
// the bound the device path and the trace use.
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
		defer func(ctx context.Context) {
			if v := recover(); v != nil {
				s.log.ErrorContext(ctx, "panic in the handler", "error", v, "route", r.Pattern)
				writeError(w, http.StatusInternalServerError, "internal_error", "something went wrong")
			}
		}(r.Context())
		next.ServeHTTP(w, r)
	})
}

// accessLog writes one line per request and counts it.
func (s *Server) accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		// The holder carries the event the request named from its handler to
		// this line. The context is immutable, so the holder in it is a
		// pointer the handler writes to.
		holder := &eventHolder{}
		ctx := context.WithValue(r.Context(), eventHolderKey{}, holder)
		// The router sets the pattern on the request it is given, and the
		// request it is given is the copy that carries the holder.
		req := r.WithContext(ctx)
		next.ServeHTTP(recorder, req)
		duration := time.Since(started)
		// A request that matched no route has no pattern: the route is
		// "unmatched", and the metric carries no method, because the method
		// is the client's own text and a new one makes a new series.
		route, method := req.Pattern, r.Method
		if route == "" {
			route, method = "unmatched", ""
		}
		attrs := []any{
			"method", r.Method,
			"route", route,
			"status", recorder.status,
			"duration_ms", duration.Milliseconds(),
		}
		// The event the request named, when it named one.
		if holder.eventID != "" {
			attrs = append(attrs, "event_id", holder.eventID)
		}
		s.log.InfoContext(ctx, "request", attrs...)
		s.metrics.Request(method, route, recorder.status, duration)
	})
}

// eventHolder carries the event a request named from its handler to the
// access line.
type eventHolder struct{ eventID string }

// eventHolderKey is the context key of the holder.
type eventHolderKey struct{}

// nameEvent records the event a request was about, so the access line can
// name it.
func nameEvent(ctx context.Context, eventID string) {
	if holder, ok := ctx.Value(eventHolderKey{}).(*eventHolder); ok {
		holder.eventID = eventID
	}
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
