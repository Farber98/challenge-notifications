// Package observability holds the service's counters and histograms.
//
// It owns the metric definitions and the registry. Each capability declares
// the small interface it bumps, so a unit test can fake it.
package observability

import (
	"database/sql"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// PushOutcome is what the provider answered to a push.
type PushOutcome string

const (
	PushDelivered   PushOutcome = "delivered"
	PushRateLimited PushOutcome = "rate_limited"
	PushServerError PushOutcome = "server_error"
	PushExpired     PushOutcome = "expired"
	PushRejected    PushOutcome = "rejected"
	PushUnknown     PushOutcome = "unknown"
)

// RetryReason is why a push was tried again.
type RetryReason string

const (
	RetryServerError RetryReason = "server_error"
	RetryRateLimited RetryReason = "rate_limited"
	RetryUnknown     RetryReason = "unknown"
)

// The request and the push durations share one bucket set: a request is
// bounded by the ingest deadline and a push by the gateway's timeout.
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// The latency of a pair and the wait it made in the queue reach further: a
// pair waits for the events in front of it, so the scale runs to minutes.
var queueBuckets = []float64{0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800}

// Metrics holds the service's counters and histograms, and the logger the
// sampler warns with.
type Metrics struct {
	registry *prometheus.Registry
	log      *slog.Logger

	requests    *prometheus.CounterVec
	requestTime *prometheus.HistogramVec
	noTarget    prometheus.Counter
	pushes      *prometheus.CounterVec
	pushTime    *prometheus.HistogramVec
	inFlight    prometheus.Gauge
	retries     *prometheus.CounterVec
	queueDepth  prometheus.Gauge
	oldest      prometheus.Gauge
	latency     prometheus.Histogram
	wait        prometheus.Histogram
}

// New builds the metrics and the registry that holds them.
//
// The registry is built per instance, so a test's series count starts empty.
// A pool that is nil gets no statistics collector.
func New(ingestDB, deliveryDB *sql.DB, log *slog.Logger) *Metrics {
	registry := prometheus.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	if ingestDB != nil {
		registry.MustRegister(collectors.NewDBStatsCollector(ingestDB, "ingest"))
	}
	if deliveryDB != nil {
		registry.MustRegister(collectors.NewDBStatsCollector(deliveryDB, "delivery"))
	}

	m := &Metrics{
		registry: registry,
		log:      log,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "The requests the surface answered.",
		}, []string{"method", "route", "status"}),
		requestTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "The time a request took, from the request to the answer.",
			Buckets: durationBuckets,
		}, []string{"method", "route"}),
		noTarget: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "events_without_target_total",
			Help: "The events that reached nobody.",
		}),
		pushes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "delivery_push_total",
			Help: "The pushes, by what came back.",
		}, []string{"outcome"}),
		pushTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "delivery_push_duration_seconds",
			Help:    "The time the gateway took to answer a push.",
			Buckets: durationBuckets,
		}, []string{"outcome"}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "delivery_pushes_in_flight",
			Help: "The pushes open to the gateway now.",
		}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "delivery_retries_total",
			Help: "The retries scheduled, by reason.",
		}, []string{"reason"}),
		queueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "delivery_queue_depth",
			Help: "The delivery rows still open.",
		}),
		oldest: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "delivery_oldest_open_seconds",
			Help: "The age of the oldest delivery row still open.",
		}),
		latency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "delivery_latency_seconds",
			Help:    "The time from a pair's acceptance to the provider's answer.",
			Buckets: queueBuckets,
		}),
		wait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "delivery_queue_wait_seconds",
			Help:    "The time a pair waited before a worker took it.",
			Buckets: queueBuckets,
		}),
	}
	registry.MustRegister(m.requests, m.requestTime, m.noTarget, m.pushes,
		m.pushTime, m.inFlight, m.retries, m.queueDepth, m.oldest, m.latency,
		m.wait)
	return m
}

// Request counts one request the surface answered. The duration is the whole
// request: the handler, the store writes inside it and the answer.
func (m *Metrics) Request(method, route string, status int, d time.Duration) {
	m.requests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
	m.requestTime.WithLabelValues(method, route).Observe(d.Seconds())
}

// NoTarget counts an event that was stored and reached nobody. A repeat of an
// event is not stored and is not counted.
func (m *Metrics) NoTarget() {
	m.noTarget.Inc()
}

// Push counts one push to the gateway and the time it took to answer. The
// duration is the gateway round trip: it starts at the push and ends at the
// answer, and the timeout bounds it. A pair that is tried again is counted
// once per attempt.
func (m *Metrics) Push(outcome PushOutcome, d time.Duration) {
	m.pushes.WithLabelValues(string(outcome)).Inc()
	m.pushTime.WithLabelValues(string(outcome)).Observe(d.Seconds())
}

// Retry counts a retry that was scheduled. A delivery that is delivered,
// expired or out of budget counts none. A rate-limited push counts one, and
// the retry budget does not apply to it.
func (m *Metrics) Retry(reason RetryReason) {
	m.retries.WithLabelValues(string(reason)).Inc()
}

// InFlight opens or closes a push: +1 while it is open, -1 once it is done.
func (m *Metrics) InFlight(delta int) {
	m.inFlight.Add(float64(delta))
}

// Depth sets the number of rows still open. A read that fails keeps the last
// number.
func (m *Metrics) Depth(n int) {
	m.queueDepth.Set(float64(n))
}

// Oldest sets the age of the oldest row still open. A read that fails keeps
// the last number.
func (m *Metrics) Oldest(d time.Duration) {
	m.oldest.Set(d.Seconds())
}

// Latency counts the time a pair took from its acceptance to the provider's
// answer: the age the claim carried plus the time the provider took.
//
// One pair counts once: a pair that is tried again is counted at the answer
// that landed it. The pairs that never landed are counted by the push counter
// and are not here.
func (m *Metrics) Latency(d time.Duration) {
	m.latency.Observe(d.Seconds())
}

// Wait counts how long a pair waited before a worker took it.
func (m *Metrics) Wait(d time.Duration) {
	m.wait.Observe(d.Seconds())
}

// Handler serves the exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}
