package ingestion_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Farber98/challenge-notifications/internal/ingestion"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// fakeStore answers with a result and records what the service asked for.
type fakeStore struct {
	event       store.Event
	result      store.AcceptResult
	called      bool
	hasDeadline bool
	deadline    time.Time
	err         error
}

func (f *fakeStore) AcceptEvent(ctx context.Context, ev store.Event) (store.AcceptResult, error) {
	f.called = true
	f.event = ev
	f.deadline, f.hasDeadline = ctx.Deadline()
	if f.err != nil {
		return store.AcceptResult{}, f.err
	}
	return f.result, nil
}

// fakeMetrics counts the events that reached nobody.
type fakeMetrics struct {
	noTarget int
}

func (f *fakeMetrics) NoTarget() {
	f.noTarget++
}

// An event with no event id or no recipient is refused, and nothing is
// written.
func TestAcceptRequiresAnEventIDAndARecipient(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		eventID   string
		recipient string
	}{
		{"no event id", "", "user_1"},
		{"no recipient", "evt_1", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeStore{}
			service := ingestion.New(fake, &fakeMetrics{}, quietLogger())

			err := service.Accept(t.Context(), store.Event{
				EventID:         tc.eventID,
				RecipientUserID: tc.recipient,
			})
			if !errors.Is(err, ingestion.ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if fake.called {
				t.Error("the store was called, want nothing written")
			}
		})
	}
}

// A priority of high keeps the high lane.
func TestAcceptKeepsTheHighLane(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	service := ingestion.New(fake, &fakeMetrics{}, quietLogger())

	if err := service.Accept(t.Context(), event(store.PriorityHigh)); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if fake.event.Priority != store.PriorityHigh {
		t.Errorf("priority = %q, want %q", fake.event.Priority, store.PriorityHigh)
	}
}

// A priority the API names takes its own lane and is not reported: the log
// says nothing about a value we know.
func TestAcceptKeepsAKnownPriorityQuietly(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		priority string
	}{
		{"normal", store.PriorityNormal},
		{"absent", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var lines bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&lines, nil))
			fake := &fakeStore{}
			service := ingestion.New(fake, &fakeMetrics{}, logger)

			if err := service.Accept(t.Context(), event(tc.priority)); err != nil {
				t.Fatalf("Accept: %v", err)
			}
			if fake.event.Priority != store.PriorityNormal {
				t.Errorf("priority = %q, want %q", fake.event.Priority, store.PriorityNormal)
			}
			if strings.Contains(lines.String(), `"msg":"unknown priority"`) {
				t.Errorf("a known priority was reported:\n%s", lines.String())
			}
		})
	}
}

// An unknown priority takes the normal lane, and a warning names the event
// and the priority.
func TestAcceptNormalisesAnUnknownPriority(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	fake := &fakeStore{}
	service := ingestion.New(fake, &fakeMetrics{}, logger)

	if err := service.Accept(t.Context(), event("urgent")); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if fake.event.Priority != store.PriorityNormal {
		t.Errorf("priority = %q, want %q", fake.event.Priority, store.PriorityNormal)
	}
	warning := logLine(t, lines.String(), "unknown priority")
	for _, field := range []string{`"event_id":"evt_1"`, `"priority":"urgent"`} {
		if !strings.Contains(warning, field) {
			t.Errorf("the warning has no %s:\n%s", field, warning)
		}
	}
}

// An event with no target is reported: the warning names the event and the
// recipient, so an event nobody can receive is visible.
func TestAcceptReportsAnEventWithNoTarget(t *testing.T) {
	t.Parallel()
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, nil))
	fake := &fakeStore{result: store.AcceptResult{Stored: true, Targets: 0}}
	service := ingestion.New(fake, &fakeMetrics{}, logger)

	if err := service.Accept(t.Context(), event(store.PriorityNormal)); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	warning := logLine(t, lines.String(), "event with no target")
	for _, field := range []string{`"level":"WARN"`, `"event_id":"evt_1"`, `"recipient_user_id":"user_1"`} {
		if !strings.Contains(warning, field) {
			t.Errorf("the warning has no %s:\n%s", field, warning)
		}
	}
}

// Only an event that was stored and had no target is reported: an event with
// a target is not news, and a repeat is the event we already have.
func TestAcceptReportsOnlyAnEventThatWasStoredWithNoTarget(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		result store.AcceptResult
	}{
		{"an event with a target", store.AcceptResult{Stored: true, Targets: 2}},
		{"a repeat", store.AcceptResult{Stored: false, Targets: 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var lines bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&lines, nil))
			fake := &fakeStore{result: tc.result}
			service := ingestion.New(fake, &fakeMetrics{}, logger)

			if err := service.Accept(t.Context(), event(store.PriorityNormal)); err != nil {
				t.Fatalf("Accept: %v", err)
			}
			if strings.Contains(lines.String(), `"msg":"event with no target"`) {
				t.Errorf("%s was reported:\n%s", tc.name, lines.String())
			}
		})
	}
}

// The event that reached nobody is counted, so the operator sees how many of
// them there are.
func TestAcceptCountsAnEventWithNoTarget(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{result: store.AcceptResult{Stored: true, Targets: 0}}
	metrics := &fakeMetrics{}
	service := ingestion.New(fake, metrics, quietLogger())

	if err := service.Accept(t.Context(), event(store.PriorityNormal)); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if metrics.noTarget != 1 {
		t.Errorf("no target = %d, want one", metrics.noTarget)
	}
}

// The store call carries the ingestion deadline, so a database that stalls
// cannot hold the request open.
func TestAcceptGivesTheStoreADeadline(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{}
	service := ingestion.New(fake, &fakeMetrics{}, quietLogger())

	if err := service.Accept(t.Context(), event(store.PriorityNormal)); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if !fake.hasDeadline {
		t.Fatal("the store call had no deadline")
	}
	// The deadline is 2s, not a token one: a deadline too short would fail
	// every real store call.
	left := time.Until(fake.deadline)
	if left <= 500*time.Millisecond || left > 2*time.Second {
		t.Errorf("the deadline is %v away, want it within 2s", left)
	}
}

// A store that fails stays a failure: the caller is told the store's own
// error, so it knows the event did not land.
func TestAStoreFailureStaysAFailure(t *testing.T) {
	t.Parallel()
	fake := &fakeStore{err: errors.New("the database is down")}
	service := ingestion.New(fake, &fakeMetrics{}, quietLogger())

	err := service.Accept(t.Context(), event(store.PriorityNormal))
	if err == nil {
		t.Fatal("Accept returned no error, want the store's")
	}
	if !errors.Is(err, fake.err) {
		t.Errorf("err = %v, want the store's failure", err)
	}
}

// event is an event the ingestion accepts, with the given priority.
func event(priority string) store.Event {
	return store.Event{
		EventID:         "evt_1",
		RecipientUserID: "user_1",
		Title:           "Fall detected, Room 14",
		Body:            "Mrs. Hansen, please check immediately",
		Priority:        priority,
		OccurredAt:      "2026-05-23T18:53:49Z",
	}
}

// logLine returns the line the logger wrote for one message.
func logLine(t *testing.T, lines, message string) string {
	t.Helper()
	for line := range strings.SplitSeq(lines, "\n") {
		if strings.Contains(line, `"msg":"`+message+`"`) {
			return line
		}
	}
	t.Fatalf("the log has no %q line:\n%s", message, lines)
	return ""
}

// quietLogger keeps the service's log lines out of the test output.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
