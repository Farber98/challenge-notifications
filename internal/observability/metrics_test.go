package observability_test

import (
	"database/sql"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Farber98/challenge-notifications/internal/observability"
)

// The pools' statistics reach the exposition, so an operator sees the
// pool's state where the rest of the service's state is.
func TestThePoolsStatisticsReachTheExposition(t *testing.T) {
	t.Parallel()
	// The pool is never dialled: the collector reads the pool's own
	// counters, not the database.
	db, err := sql.Open("pgx", "postgres://teton:teton@localhost:5432/teton?sslmode=disable")
	if err != nil {
		t.Fatalf("opening the pool: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(8)

	m := observability.New(db, db, quietLogger())

	body := exposition(t, m)
	if got := value(t, body, `go_sql_max_open_connections{db_name="ingest"}`); got != 8 {
		t.Errorf("the ingest pool's ceiling = %v, want 8", got)
	}
	if got := value(t, body, `go_sql_max_open_connections{db_name="delivery"}`); got != 8 {
		t.Errorf("the delivery pool's ceiling = %v, want 8", got)
	}
}

// The request's counter rises, with the route and the status as the labels.
func TestTheRequestCounterRises(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.Request("POST", "POST /notify", http.StatusAccepted, 10*time.Millisecond)

	got := value(t, exposition(t, m),
		`http_requests_total{method="POST",route="POST /notify",status="202"}`)
	if got != 1 {
		t.Errorf("the counter = %v, want 1", got)
	}
}

// The request's duration reaches the histogram.
func TestTheRequestHistogramObserves(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.Request("POST", "POST /notify", http.StatusAccepted, 250*time.Millisecond)

	body := exposition(t, m)
	if got := value(t, body, `http_request_duration_seconds_count{method="POST",route="POST /notify"}`); got != 1 {
		t.Errorf("the count = %v, want 1", got)
	}
	if got := value(t, body, `http_request_duration_seconds_sum{method="POST",route="POST /notify"}`); got != 0.25 {
		t.Errorf("the sum = %v, want 0.25", got)
	}
}

// The event that reached nobody is counted.
func TestTheNoTargetCounterRises(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.NoTarget()

	if got := value(t, exposition(t, m), "events_without_target_total"); got != 1 {
		t.Errorf("the counter = %v, want 1", got)
	}
}

// The push's outcome is counted, with the outcome as the label.
func TestThePushCounterRises(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.Push(observability.PushDelivered, 10*time.Millisecond)

	if got := value(t, exposition(t, m), `delivery_push_total{outcome="delivered"}`); got != 1 {
		t.Errorf("the counter = %v, want 1", got)
	}
}

// The push's outcomes are the label values the contract names: a value that
// changes breaks every query that reads it.
func TestThePushOutcomesAreTheValuesTheContractNames(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	for _, outcome := range []observability.PushOutcome{
		observability.PushDelivered,
		observability.PushRateLimited,
		observability.PushServerError,
		observability.PushExpired,
		observability.PushRejected,
		observability.PushUnknown,
	} {
		m.Push(outcome, time.Millisecond)
	}

	body := exposition(t, m)
	for _, want := range []string{"delivered", "rate_limited", "server_error", "expired", "rejected", "unknown"} {
		if got := value(t, body, `delivery_push_total{outcome="`+want+`"}`); got != 1 {
			t.Errorf("the counter for %q = %v, want 1", want, got)
		}
	}
}

// The retry reasons are the label values the contract names: a value that
// changes breaks every query that reads it.
func TestTheRetryReasonsAreTheValuesTheContractNames(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	for _, reason := range []observability.RetryReason{
		observability.RetryServerError,
		observability.RetryRateLimited,
		observability.RetryUnknown,
	} {
		m.Retry(reason)
	}

	body := exposition(t, m)
	for _, want := range []string{"server_error", "rate_limited", "unknown"} {
		if got := value(t, body, `delivery_retries_total{reason="`+want+`"}`); got != 1 {
			t.Errorf("the counter for %q = %v, want 1", want, got)
		}
	}
}

// The push's duration reaches the histogram.
func TestThePushHistogramObserves(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.Push(observability.PushRateLimited, 2*time.Second)

	body := exposition(t, m)
	if got := value(t, body, `delivery_push_duration_seconds_count{outcome="rate_limited"}`); got != 1 {
		t.Errorf("the count = %v, want 1", got)
	}
	if got := value(t, body, `delivery_push_duration_seconds_sum{outcome="rate_limited"}`); got != 2 {
		t.Errorf("the sum = %v, want 2", got)
	}
}

// The pushes in flight are counted.
func TestTheInFlightGaugeCounts(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.InFlight(1)

	if got := value(t, exposition(t, m), "delivery_pushes_in_flight"); got != 1 {
		t.Errorf("the gauge = %v, want the one open push", got)
	}
}

// The retry is counted, with the reason as the label.
func TestTheRetryCounterRises(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.Retry(observability.RetryRateLimited)

	if got := value(t, exposition(t, m), `delivery_retries_total{reason="rate_limited"}`); got != 1 {
		t.Errorf("the counter = %v, want 1", got)
	}
}

// The depth gauge carries the number of open rows.
func TestTheDepthGaugeCarriesTheOpenRows(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.Depth(7)

	if got := value(t, exposition(t, m), "delivery_queue_depth"); got != 7 {
		t.Errorf("the gauge = %v, want 7", got)
	}
}

// The gauge of the oldest row carries its age.
func TestTheOldestGaugeCarriesTheAge(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.Oldest(90 * time.Second)

	if got := value(t, exposition(t, m), "delivery_oldest_open_seconds"); got != 90 {
		t.Errorf("the gauge = %v, want 90", got)
	}
}

// The histogram of the waits observes.
func TestTheWaitHistogramObserves(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.Wait(2 * time.Second)

	body := exposition(t, m)
	if got := value(t, body, "delivery_queue_wait_seconds_count"); got != 1 {
		t.Errorf("the count = %v, want 1", got)
	}
	if got := value(t, body, "delivery_queue_wait_seconds_sum"); got != 2 {
		t.Errorf("the sum = %v, want 2", got)
	}
}

// The latency reaches the histogram.
func TestTheLatencyHistogramObserves(t *testing.T) {
	t.Parallel()
	m := observability.New(nil, nil, quietLogger())

	m.Latency(30 * time.Second)

	body := exposition(t, m)
	if got := value(t, body, "delivery_latency_seconds_count"); got != 1 {
		t.Errorf("the count = %v, want 1", got)
	}
	if got := value(t, body, "delivery_latency_seconds_sum"); got != 30 {
		t.Errorf("the sum = %v, want 30", got)
	}
}

// exposition reads what the metrics would serve.
func exposition(t *testing.T, m *observability.Metrics) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	m.Handler().ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	return recorder.Body.String()
}

// value reads one metric out of the exposition.
func value(t *testing.T, body, name string) float64 {
	t.Helper()
	for line := range strings.SplitSeq(body, "\n") {
		if !strings.HasPrefix(line, name+" ") && !strings.HasPrefix(line, name+"{") {
			continue
		}
		fields := strings.Fields(line)
		got, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			t.Fatalf("the value of %s is %q: %v", name, fields[len(fields)-1], err)
		}
		return got
	}
	t.Fatalf("the exposition has no %s:\n%s", name, body)
	return 0
}

// quietLogger keeps the test output clean.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
