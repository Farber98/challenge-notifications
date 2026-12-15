//go:build integration

package httpapi_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/delivery"
	"github.com/Farber98/challenge-notifications/internal/deviceregistry"
	"github.com/Farber98/challenge-notifications/internal/httpapi"
	"github.com/Farber98/challenge-notifications/internal/ingestion"
	"github.com/Farber98/challenge-notifications/internal/observability"
	"github.com/Farber98/challenge-notifications/internal/store"
	"github.com/Farber98/challenge-notifications/internal/testdb"
)

// A run against the provider shows the delivered counter rising with the
// delivered pushes, and the queue depth falling to zero.
func TestTheDeliveredCounterRisesAndTheDepthFallsToZero(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	logger := quietLogger()
	metrics := observability.New(db, db, logger)
	// The push waits for the test, so the row is in flight while it looks.
	provider := &fakeGateway{release: make(chan struct{})}
	service := delivery.New(repository, provider, metrics, 1, 16, logger)
	server := httpapi.New(deviceregistry.New(repository, logger),
		ingestion.New(repository, metrics, logger), service, repository, metrics, logger)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)
	go metrics.SampleQueue(ctx, repository, 10*time.Millisecond)

	mustRegister(t, repository, "user_1", "tok_a")
	postEvent(server, eventBody("evt_1", "user_1", firstTitle))

	// The worker claimed the row and is in the push, so the queue holds it.
	waitFor(t, "the queue depth to be read", func() bool {
		return strings.Contains(metricsBody(t, server), "delivery_queue_depth 1\n")
	})

	// The push goes out and the row is delivered.
	close(provider.release)
	waitFor(t, "the delivery to be counted", func() bool {
		return strings.Contains(metricsBody(t, server), `delivery_push_total{outcome="delivered"} 1`+"\n")
	})
	waitFor(t, "the queue to drain", func() bool {
		return strings.Contains(metricsBody(t, server), "delivery_queue_depth 0\n")
	})
}

// The number of series does not grow with the run: a thousand events leave
// the endpoint with one series per class, not one per event.
func TestTheSeriesCountDoesNotGrowWithTheRun(t *testing.T) {
	t.Parallel()
	db := testdb.New(t)
	repository := store.New(db)
	server := newServerOver(repository)

	// The first read counts itself, so the baseline holds its series too.
	metricsBody(t, server)
	// The first event brings the request's series into being.
	postEvent(server, eventBody("evt_0", "user_1", firstTitle))
	// The trace's path carries the event id, so the route label has to be
	// the pattern: the trace's own series is in the baseline.
	traceEvent(server, "evt_0")
	before := series(t, metricsBody(t, server))
	for i := 1; i < 1000; i++ {
		postEvent(server, eventBody(fmt.Sprintf("evt_%d", i), "user_1", firstTitle))
		traceEvent(server, fmt.Sprintf("evt_%d", i))
	}
	after := series(t, metricsBody(t, server))

	if !slices.Equal(before, after) {
		t.Errorf("the series are %v, want %v", after, before)
	}
}

// traceEvent asks what happened to one event.
func traceEvent(server *httpapi.Server, eventID string) {
	server.Handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/events/"+eventID, nil))
}

// metricsBody reads what the metrics endpoint answers.
func metricsBody(t *testing.T, server *httpapi.Server) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	return recorder.Body.String()
}

// series lists the series the service's own metrics carry.
func series(t *testing.T, body string) []string {
	t.Helper()
	seen := map[string]bool{}
	for line := range strings.SplitSeq(body, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		series, _, _ := strings.Cut(line, " ")
		name, labels, _ := strings.Cut(series, "{")
		// A histogram carries one line per bucket, one for the sum and
		// one for the count: they are the same series.
		name = strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(name, "_bucket"), "_sum"), "_count")
		// The bucket label goes with them.
		if i := strings.Index(labels, `,le="`); i >= 0 {
			labels = labels[:i] + "}"
		}
		if !strings.HasPrefix(name, "http_") && !strings.HasPrefix(name, "delivery_") &&
			!strings.HasPrefix(name, "events_") {
			continue
		}
		seen[name+labels] = true
	}
	out := make([]string, 0, len(seen))
	for key := range seen {
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}

// waitFor polls until the condition holds or the bound runs out.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("%s did not happen in time", what)
}
