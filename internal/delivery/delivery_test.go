package delivery_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Farber98/challenge-notifications/internal/delivery"
	"github.com/Farber98/challenge-notifications/internal/gateway"
	"github.com/Farber98/challenge-notifications/internal/observability"
	"github.com/Farber98/challenge-notifications/internal/store"
)

// The push carries what the claimed row holds, so the phone gets the event.
func TestThePushBodyCarriesTheClaimedRow(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	dispatch(t, service, st)

	pushes := gw.pushes()
	if len(pushes) != 1 {
		t.Fatalf("pushes = %d, want one", len(pushes))
	}
	want := gateway.Push{
		DeviceToken: "tok_a",
		Platform:    "ios",
		EventID:     "evt_1",
		Title:       "Fall detected, Room 14",
		Body:        "Mrs. Hansen, please check immediately",
		Priority:    "high",
	}
	if pushes[0] != want {
		t.Errorf("the body = %+v, want %+v", pushes[0], want)
	}
}

// A push the gateway accepts leaves the row delivered.
func TestAPushThatAnswers202IsRecordedAsDelivered(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryDelivered {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
	}
	if statusOf(got) != http.StatusAccepted {
		t.Errorf("last status = %d, want %d", statusOf(got), http.StatusAccepted)
	}
}

// The worker stops claiming when the context ends.
func TestTheWorkerStopsClaimingWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			service.Run(ctx)
			close(done)
		}()

		<-st.records
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("the worker did not stop when the context ended")
		}
	})
}

// A worker keeps claiming after a claim that found nothing: an empty queue
// is not the end of the work.
func TestTheWorkerKeepsClaimingAfterAnEmptyClaim(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore()
		gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.Run(ctx)

		// the worker polls an empty queue, and the work arrives after that
		waitForClaims(t, st, 1)
		st.give(claimed("evt_1", "tok_a", 1))

		select {
		case got := <-st.records:
			if got.state != store.DeliveryDelivered {
				t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the worker did not pick up the row that arrived after an empty claim")
		}
	})
}

// A worker waits for its batch before it claims again: the barrier is what
// bounds the pushes in flight.
func TestAWorkerWaitsForItsBatchBeforeItClaimsAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		release := make(chan struct{})
		gw := &fakeGateway{release: release}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.Run(ctx)

		waitForPushes(t, gw, 1)
		// The push is under way and unanswered, so the worker cannot claim again.
		time.Sleep(150 * time.Millisecond)
		if count := st.claimCount(); count != 1 {
			t.Errorf("the worker claimed %d times while its push was in flight, want one", count)
		}
		close(release)
	})
}

// The rows of a batch go out at the same time: the batch is how many pushes
// one worker holds open.
func TestTheBatchGoesOutTogether(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1), claimed("evt_2", "tok_b", 1))
	release := make(chan struct{})
	gw := &fakeGateway{release: release}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	// Both pushes are under way before either one is answered: a batch that
	// went out one row at a time would hold the second until the first
	// landed.
	waitForPushes(t, gw, 2)
	close(release)
}

// The service runs the worker count it was given: the workers are the
// in-flight ceiling.
func TestTheServiceRunsTheWorkerCountItWasGiven(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1), claimed("evt_2", "tok_b", 1), claimed("evt_3", "tok_c", 1))
	release := make(chan struct{})
	gw := &fakeGateway{release: release}

	service := delivery.New(st, gw, &fakeMetrics{}, 3, 1, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	// The batch is one row, so each worker takes a row of its own.
	waitForPushes(t, gw, 3)
	close(release)
}

// The retry delay doubles with each attempt and stops at the cap.
func TestTheRetryDelayDoublesAndStopsAtTheCap(t *testing.T) {
	t.Parallel()
	cases := []struct {
		attempts int
		want     time.Duration
	}{
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{3, 800 * time.Millisecond},
		{6, 5 * time.Second},
	}
	for _, c := range cases {
		t.Run(strconv.Itoa(c.attempts), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				st := newFakeStore(claimed("evt_1", "tok_a", c.attempts))
				gw := &fakeGateway{answers: []answer{{status: http.StatusInternalServerError}}}

				service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
				started := time.Now()
				got := dispatch(t, service, st)

				if got.state != store.DeliveryPending {
					t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
				}
				// The clock in a bubble is the service's own, so the wait is
				// the backoff and nothing else.
				waited := got.at.Sub(started)
				if waited != c.want {
					t.Errorf("the next attempt is %s away, want %s", waited, c.want)
				}
			})
		})
	}
}

// A gateway error leaves the row pending, with the status the gateway gave.
func TestAFailedPushIsRecordedAsPendingWithItsStatus(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusInternalServerError}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	started := time.Now()
	got := dispatch(t, service, st)

	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
	if statusOf(got) != http.StatusInternalServerError {
		t.Errorf("last status = %d, want %d", statusOf(got), http.StatusInternalServerError)
	}
	if !got.at.After(started) {
		t.Errorf("the next attempt is at %s, want it in the future", got.at)
	}
}

// A gateway that is unavailable is retried like a gateway that failed.
func TestAServiceUnavailableIsRetriedLikeAServerError(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusServiceUnavailable}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
	if statusOf(got) != http.StatusServiceUnavailable {
		t.Errorf("last status = %d, want %d", statusOf(got), http.StatusServiceUnavailable)
	}
}

// A push we got no answer for leaves the row pending with the status at 0,
// and is not tried again until the provider's window has closed: the client
// giving up and the connection breaking look the same from here.
func TestAPushThatGotNoAnswerIsNotTriedAgainUntilTheProvidersWindow(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
	}{
		// The error a real client returns: the deadline wrapped in the
		// client's own error.
		{"the client gave up", &url.Error{
			Op:  "Post",
			URL: "http://gateway/push",
			Err: context.DeadlineExceeded,
		}},
		{"the connection broke", errors.New("the connection was refused")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			st := newFakeStore(claimed("evt_1", "tok_a", 1))
			gw := &fakeGateway{answers: []answer{{err: c.err}}}

			service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
			started := time.Now()
			got := dispatch(t, service, st)

			if got.state != store.DeliveryPending {
				t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
			}
			if got.status == nil {
				t.Errorf("last status is none, want 0: no response arrived")
			} else if *got.status != 0 {
				t.Errorf("last status = %d, want 0: no response arrived", *got.status)
			}
			if waited := got.at.Sub(started); waited < gateway.Window {
				t.Errorf("the next attempt is %s away, want the provider's window of %s",
					waited, gateway.Window)
			}
		})
	}
}

// The window runs from the push, so a push that took a second is not tried
// again until the window has closed from the push's start.
func TestTheWindowRunsFromThePushAndNotFromTheMomentWeGaveUp(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		gw := &fakeGateway{answers: []answer{{err: errors.New("the connection broke"), delay: time.Second}}}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		started := time.Now()
		got := dispatch(t, service, st)

		// The clock in a bubble is the service's own, so the window is
		// measured from the push's start and nothing else.
		if waited := got.at.Sub(started); waited != gateway.Window {
			t.Errorf("the next attempt is %s away, want the window from the push's start", waited)
		}
	})
}

// The worker claims the number of rows it was given.
func TestTheWorkerClaimsTheBatchItWasGiven(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 64, quietLogger())
	dispatch(t, service, st)

	if got := st.claimedLimit(); got != 64 {
		t.Errorf("the claim asked for %d rows, want the batch it was given", got)
	}
}

// The outcome write gets its own budget: a push that used the whole push
// budget must still be able to write its row.
func TestTheOutcomeWriteGetsItsOwnBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		gw := &fakeGateway{answers: []answer{{err: context.DeadlineExceeded, delay: time.Second}}}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		got := dispatch(t, service, st)

		if got.deadline.IsZero() {
			t.Fatal("the row was not recorded")
		}
		if left := time.Until(got.deadline); left != 10*time.Second {
			t.Errorf("the write had %s left, want a full budget", left)
		}
	})
}

// A delivery that runs out of attempts is logged at error level, naming the
// event and the device: the notification was lost.
func TestADeliveryThatRunsOutOfAttemptsIsLoggedAtErrorLevel(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 10))
	gw := &fakeGateway{answers: []answer{{status: http.StatusInternalServerError}}}
	logs := &logCapture{}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))
	dispatch(t, service, st)

	line := logs.String()
	if !strings.Contains(line, `"level":"ERROR"`) {
		t.Errorf("the log = %s, want an error level", line)
	}
	if !strings.Contains(line, `"event_id":"evt_1"`) || !strings.Contains(line, `"token":"tok_a"`) {
		t.Errorf("the log = %s, want the event and the device named", line)
	}
}

// A rate-limited push waits for the delay the gateway asked for.
func TestARateLimitedPushIsScheduledAfterTheGatewaysDelay(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		gw := &fakeGateway{answers: []answer{{status: http.StatusTooManyRequests, retry: time.Second}}}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		started := time.Now()
		got := dispatch(t, service, st)

		if got.state != store.DeliveryPending {
			t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
		}
		waited := got.at.Sub(started)
		if waited != time.Second {
			t.Errorf("the next attempt is %s away, want the gateway's second", waited)
		}
	})
}

// A rate-limited push with no delay of its own falls back to the backoff.
func TestARateLimitedPushWithoutADelayFallsBackToTheBackoff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		gw := &fakeGateway{answers: []answer{{status: http.StatusTooManyRequests}}}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		started := time.Now()
		got := dispatch(t, service, st)

		waited := got.at.Sub(started)
		if waited != 200*time.Millisecond {
			t.Errorf("the next attempt is %s away, want the backoff", waited)
		}
	})
}

// A rate-limited push is retried past the budget: the gateway asked us to
// wait, not to give up.
func TestARateLimitedPushIsRetriedPastTheBudget(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 10))
	gw := &fakeGateway{answers: []answer{{status: http.StatusTooManyRequests, retry: time.Second}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
}

// A rate-limited push is recorded with the status the gateway gave.
func TestARateLimitedPushIsRecordedWithItsStatus(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusTooManyRequests, retry: time.Second}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if statusOf(got) != http.StatusTooManyRequests {
		t.Errorf("last status = %d, want %d", statusOf(got), http.StatusTooManyRequests)
	}
}

// The attempt that spends the budget fails the delivery; the one before it
// does not.
func TestTheAttemptThatSpendsTheBudgetFailsTheDelivery(t *testing.T) {
	t.Parallel()
	cases := []struct {
		attempts int
		want     store.DeliveryState
	}{
		{9, store.DeliveryPending},
		{10, store.DeliveryFailed},
	}
	for _, c := range cases {
		t.Run(string(c.want), func(t *testing.T) {
			t.Parallel()
			st := newFakeStore(claimed("evt_1", "tok_a", c.attempts))
			gw := &fakeGateway{answers: []answer{{status: http.StatusInternalServerError}}}

			service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
			got := dispatch(t, service, st)

			if got.state != c.want {
				t.Errorf("state = %q, want %q", got.state, c.want)
			}
		})
	}
}

// A pair whose first attempt got no answer is delivered by the second.
func TestAPairWhoseFirstAttemptGotNoAnswerIsDeliveredByTheSecond(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1), claimed("evt_1", "tok_a", 2))
	gw := &fakeGateway{answers: []answer{
		{err: context.DeadlineExceeded},
		{status: http.StatusAccepted},
	}}

	// A batch of one, so the two attempts happen one after the other: the
	// fake store has no gate, and a bigger batch would push the same pair
	// twice at once.
	service := delivery.New(st, gw, &fakeMetrics{}, 1, 1, quietLogger())
	// One worker, so the two attempts happen one after the other: the fake
	// store has no gate, and a bigger batch would push the same pair twice
	// at once.
	got := dispatches(t, service, st, 2)
	if got[0].state != store.DeliveryPending {
		t.Errorf("the first attempt left %q, want %q", got[0].state, store.DeliveryPending)
	}
	if got[1].state != store.DeliveryDelivered {
		t.Errorf("the second attempt left %q, want %q", got[1].state, store.DeliveryDelivered)
	}
}

// A request the gateway refuses is a terminal failure: sending it again gets
// the same answer.
func TestABadRequestFailsTheDelivery(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusBadRequest}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryFailed {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryFailed)
	}
}

// A refused request is recorded with the status the gateway gave.
func TestABadRequestIsRecordedWithItsStatus(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusBadRequest}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if statusOf(got) != http.StatusBadRequest {
		t.Errorf("last status = %d, want %d", statusOf(got), http.StatusBadRequest)
	}
}

// A refused request is logged at error level, naming the event and the
// device: the request was ours.
func TestARefusedRequestIsLoggedAtErrorLevel(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusBadRequest}}}
	logs := &logCapture{}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))
	dispatch(t, service, st)

	line := logs.String()
	if !strings.Contains(line, `"level":"ERROR"`) {
		t.Errorf("the log = %s, want an error level", line)
	}
	if !strings.Contains(line, `"event_id":"evt_1"`) || !strings.Contains(line, `"token":"tok_a"`) {
		t.Errorf("the log = %s, want the event and the device named", line)
	}
}

// A gone token is a device transition: the device leaves the fan-out and the
// row is not written as a delivery outcome.
func TestAGoneAnswerExpiresTheDeviceAndRecordsNothing(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusGone}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	select {
	case token := <-st.expired:
		if token != "tok_a" {
			t.Errorf("the expired token = %q, want tok_a", token)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the device was not expired")
	}

	select {
	case got := <-st.records:
		t.Errorf("the row was recorded as %q, want nothing recorded", got.state)
	case <-time.After(100 * time.Millisecond):
	}
}

// A claim that fails once is claimed again.
func TestAClaimThatFailsOnceIsClaimedAgain(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	st.failClaim = 1
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	got := dispatch(t, service, st)

	if got.state != store.DeliveryDelivered {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
	}
}

// A record that fails twice is written on the third try: the row is not
// abandoned while the store is failing.
func TestARecordThatFailsTwiceIsWrittenOnTheThirdTry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		st.failRecord = 2
		gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		got := dispatch(t, service, st)

		if got.state != store.DeliveryDelivered {
			t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
		}
	})
}

// A failed outcome write names the event and the device: the write holds the
// row, and the row is the only record of what the failure cost.
func TestAFailedOutcomeWriteNamesThePair(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		st.failRecord = 1
		gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}
		logs := &logCapture{}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))
		dispatch(t, service, st)

		line := waitForLog(t, logs, "recording a delivery outcome")
		if !strings.Contains(line, `"event_id":"evt_1"`) || !strings.Contains(line, `"token":"tok_a"`) {
			t.Errorf("the log = %s, want the event and the device named", line)
		}
	})
}

// The write waits between attempts, and waits longer each time: the store is
// asked less often the longer it is down.
func TestTheOutcomeWriteWaitsBetweenItsAttempts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		st.failRecord = 2
		gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		dispatch(t, service, st)

		writes := st.writeTimes()
		if len(writes) != 3 {
			t.Fatalf("the store was asked %d times, want three", len(writes))
		}
		// The first wait is one backoff, the second is two. The clock in a
		// bubble is the service's own, so the waits are exact.
		first := writes[1].Sub(writes[0])
		second := writes[2].Sub(writes[1])
		if first != 200*time.Millisecond {
			t.Errorf("the first retry came %s after the first attempt, want %s", first, 200*time.Millisecond)
		}
		if second != 400*time.Millisecond {
			t.Errorf("the second retry came %s after the first, want %s", second, 400*time.Millisecond)
		}
	})
}

// An expiry that fails once is retried.
func TestAnExpiryThatFailsOnceIsRetried(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		st.failExpire = 1
		gw := &fakeGateway{answers: []answer{{status: http.StatusGone}}}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.Run(ctx)

		select {
		case token := <-st.expired:
			if token != "tok_a" {
				t.Errorf("the expired token = %q, want tok_a", token)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the device was not expired")
		}
	})
}

// The expiry write carries a deadline of its own, so a database that stalls
// gives the connection back.
func TestTheExpiryWriteCarriesADeadlineOfItsOwn(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusGone}}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	select {
	case <-st.expired:
	case <-time.After(2 * time.Second):
		t.Fatal("the device was not expired")
	}

	if left := time.Until(st.expireDeadline()); left <= 0 {
		t.Errorf("the expiry had %s left, want a deadline of its own", left)
	}
}

// A failed expiry names the event and the device: the token stays in service
// until the write lands, and the pair it is about has to be findable.
func TestAFailedExpiryNamesThePair(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	st.failExpire = 1
	gw := &fakeGateway{answers: []answer{{status: http.StatusGone}}}
	logs := &logCapture{}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	line := waitForLog(t, logs, "expiring a device")
	if !strings.Contains(line, `"event_id":"evt_1"`) || !strings.Contains(line, `"token":"tok_a"`) {
		t.Errorf("the log = %s, want the event and the device named", line)
	}
}

// A delivery that moved on is logged at warning level, naming the event and
// the device.
func TestADeliveryThatMovedOnIsLogged(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	st.movedOn = true
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}
	logs := &logCapture{}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	line := waitForLog(t, logs, "moved on")
	if !strings.Contains(line, `"level":"WARN"`) {
		t.Errorf("the log = %s, want a warning level", line)
	}
	if !strings.Contains(line, `"event_id":"evt_1"`) || !strings.Contains(line, `"token":"tok_a"`) {
		t.Errorf("the log = %s, want the event and the device named", line)
	}
}

// A confirmation writes the row and is logged at info level as a delivery
// confirmation, naming the event and the device and whether it wrote one.
func TestAConfirmationWritesTheRowAndIsLoggedNamingTheEventAndTheDevice(t *testing.T) {
	t.Parallel()
	logs := &logCapture{}
	service := delivery.New(newFakeStore(), &fakeGateway{}, &fakeMetrics{}, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))

	wrote, err := service.Confirm(t.Context(), delivery.Confirmation{
		EventID:     "evt_1",
		Token:       "tok_a",
		DeliveredAt: time.Unix(100, 0),
		Status:      delivery.StatusDelivered,
	})
	if err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if !wrote {
		t.Errorf("wrote = false, want true: the store wrote the row")
	}

	line := logs.String()
	if !strings.Contains(line, `"msg":"delivery confirmation"`) {
		t.Errorf("the log = %s, want the confirmation's own line", line)
	}
	if !strings.Contains(line, `"level":"INFO"`) {
		t.Errorf("the log = %s, want an info level", line)
	}
	if !strings.Contains(line, `"event_id":"evt_1"`) || !strings.Contains(line, `"token":"tok_a"`) {
		t.Errorf("the log = %s, want the event and the device named", line)
	}
	if !strings.Contains(line, `"wrote":true`) {
		t.Errorf("the log = %s, want the fact that the row was written", line)
	}
}

// A confirmation that is not a delivery writes nothing: a timestamp named
// delivered_at on a delivery that did not happen is a lie.
func TestAConfirmationThatIsNotDeliveredWritesNothing(t *testing.T) {
	t.Parallel()
	fake := newFakeStore()
	service := delivery.New(fake, &fakeGateway{}, &fakeMetrics{}, 1, 16, slog.New(slog.NewJSONHandler(io.Discard, nil)))

	wrote, err := service.Confirm(t.Context(), delivery.Confirmation{
		EventID:     "evt_1",
		Token:       "tok_a",
		DeliveredAt: time.Unix(100, 0),
		Status:      "failed",
	})
	if err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if wrote {
		t.Error("wrote = true, want false: the delivery did not happen")
	}
	if len(fake.confirmed) != 0 {
		t.Errorf("the store was asked %d times, want none: the delivery did not happen", len(fake.confirmed))
	}
}

// The confirmation write outlives the request that carried it: the provider
// sends the callback once and nothing retries it, so a write that dies with
// the request loses the evidence for good.
func TestTheConfirmationWriteOutlivesTheRequestThatCarriedIt(t *testing.T) {
	t.Parallel()
	fake := newFakeStore()
	service := delivery.New(fake, &fakeGateway{}, &fakeMetrics{}, 1, 16, quietLogger())

	// The caller goes away before the write lands.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	wrote, err := service.Confirm(ctx, delivery.Confirmation{
		EventID:     "evt_1",
		Token:       "tok_a",
		DeliveredAt: time.Unix(100, 0),
		Status:      delivery.StatusDelivered,
	})
	if err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if !wrote {
		t.Error("wrote = false, want true: the write outlived the request")
	}
	if len(fake.confirmed) != 1 {
		t.Errorf("the store was asked %d times, want one", len(fake.confirmed))
	}
}

// The confirmation write carries a deadline of its own, so it cannot hold a
// connection forever.
func TestTheConfirmationWriteCarriesADeadlineOfItsOwn(t *testing.T) {
	t.Parallel()
	fake := newFakeStore()
	service := delivery.New(fake, &fakeGateway{}, &fakeMetrics{}, 1, 16, quietLogger())

	// The request carries no deadline of its own, so the write's deadline
	// is the service's.
	if _, err := service.Confirm(t.Context(), delivery.Confirmation{
		EventID:     "evt_1",
		Token:       "tok_a",
		DeliveredAt: time.Unix(100, 0),
		Status:      delivery.StatusDelivered,
	}); err != nil {
		t.Fatalf("Confirm: %v", err)
	}

	if len(fake.confirmed) != 1 {
		t.Fatalf("the store was asked %d times, want one", len(fake.confirmed))
	}
	left := time.Until(fake.confirmed[0].deadline)
	if left <= 0 {
		t.Errorf("the write had %s left, want a deadline of its own", left)
	}
}

// The claim carries a deadline of its own, so a database that stalls gives
// the connection back instead of holding it until the service stops.
func TestTheClaimCarriesADeadlineOfItsOwn(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	service := delivery.New(st, &fakeGateway{}, &fakeMetrics{}, 1, 16, quietLogger())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	waitForClaims(t, st, 1)

	if left := time.Until(st.claimDeadline()); left <= 0 {
		t.Errorf("the claim had %s left, want a deadline of its own", left)
	}
}

// A push in flight when the worker is cancelled still records its outcome.
func TestAPushInFlightWhenTheWorkerIsCancelledStillRecordsItsOutcome(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		gw := &fakeGateway{
			answers: []answer{{status: http.StatusAccepted, delay: time.Second}},
			started: make(chan struct{}, 1),
		}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.Run(ctx)

		// Wait for the push to be under way, then stop the worker under it.
		select {
		case <-gw.started:
		case <-time.After(2 * time.Second):
			t.Fatal("the push never started")
		}
		cancel()

		select {
		case got := <-st.records:
			if got.state != store.DeliveryDelivered {
				t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the outcome was not recorded")
		}
	})
}

// The rows a crash left open are read from the store.
func TestTheOpenRowsAreReadFromTheStore(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	st.open = []store.SendingDelivery{{EventID: "evt_1", Token: "tok_a", Attempts: 1}}
	gw := &fakeGateway{}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	got, err := service.Open(t.Context())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if len(got) != 1 || got[0].EventID != "evt_1" {
		t.Errorf("open = %+v, want the row the store holds", got)
	}
}

// A row the provider accepted becomes delivered, and it is not sent again.
func TestARowTheLedgerReportsAsAcceptedBecomesDelivered(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	st.open = []store.SendingDelivery{{EventID: "evt_1", Token: "tok_a", Attempts: 1}}
	gw := &fakeGateway{attempts: []gateway.Attempt{
		{EventID: "evt_1", Token: "tok_a", Status: http.StatusAccepted},
	}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	if err := service.Recover(t.Context(), st.open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	got := nextRecord(t, st)
	if got.state != store.DeliveryDelivered {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryDelivered)
	}
	if statusOf(got) != http.StatusAccepted {
		t.Errorf("last status = %d, want %d: the provider accepted it",
			statusOf(got), http.StatusAccepted)
	}
}

// The recovery sends nothing: the pairs the provider already took are the
// workers' to leave alone.
func TestTheRecoverySendsNothing(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	st.open = []store.SendingDelivery{{EventID: "evt_1", Token: "tok_a", Attempts: 1}}
	gw := &fakeGateway{attempts: []gateway.Attempt{
		{EventID: "evt_1", Token: "tok_a", Status: http.StatusAccepted},
	}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	if err := service.Recover(t.Context(), st.open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	if got := gw.pushes(); len(got) != 0 {
		t.Errorf("the recovery sent %d pushes, want none", len(got))
	}
}

// The recovery says how many rows it resumed, delivered and failed, and a row
// it failed is logged at error level, naming the pair.
func TestTheRecoverySaysWhatItSettled(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	st.open = []store.SendingDelivery{
		{EventID: "evt_1", Token: "tok_a", Attempts: 1},
		{EventID: "evt_2", Token: "tok_b", Attempts: 1},
		{EventID: "evt_3", Token: "tok_c", Attempts: 10},
	}
	gw := &fakeGateway{attempts: []gateway.Attempt{
		{EventID: "evt_1", Token: "tok_a", Status: http.StatusAccepted},
	}}
	logs := &logCapture{}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, slog.New(slog.NewJSONHandler(logs, nil)))
	if err := service.Recover(t.Context(), st.open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	summary := waitForLog(t, logs, "resolving the deliveries a crash left open")
	for _, want := range []string{`"rows":3`, `"resumed":1`, `"delivered":1`, `"failed":1`} {
		if !strings.Contains(summary, want) {
			t.Errorf("the summary = %s, want %s", summary, want)
		}
	}
	failed := waitForLog(t, logs, "a delivery ran out of attempts")
	if !strings.Contains(failed, `"event_id":"evt_3"`) || !strings.Contains(failed, `"token":"tok_c"`) {
		t.Errorf("the failed row = %s, want the event and the device named", failed)
	}
}

// A row the provider did not accept goes back to pending, and it keeps the
// status of its last attempt.
func TestARowTheProviderDidNotAcceptKeepsItsLastStatus(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	st.open = []store.SendingDelivery{{EventID: "evt_1", Token: "tok_a", Attempts: 1, LastStatus: store.Status(500)}}
	gw := &fakeGateway{}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	if err := service.Recover(t.Context(), st.open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	got := nextRecord(t, st)
	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
	if statusOf(got) != 500 {
		t.Errorf("last status = %d, want 500: the status of its last attempt", statusOf(got))
	}
}

// An attempt the provider logged without answering it is not an acceptance.
func TestAnAttemptTheProviderHeldIsNotAnAcceptance(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	st.open = []store.SendingDelivery{{EventID: "evt_1", Token: "tok_a", Attempts: 1}}
	gw := &fakeGateway{attempts: []gateway.Attempt{
		{EventID: "evt_1", Token: "tok_a", Status: 0},
	}}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	if err := service.Recover(t.Context(), st.open, 0); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	got := nextRecord(t, st)
	if got.state != store.DeliveryPending {
		t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
	}
}

// A clean start has no open rows, so the recovery does not wait for the
// provider and does not ask it.
func TestARecoveryWithNoOpenRowsDoesNotAskTheLedger(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	gw := &fakeGateway{}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	if err := service.Recover(t.Context(), nil, 50*time.Millisecond); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if got := gw.askCount(); got != 0 {
		t.Errorf("the ledger was asked %d times, want none", got)
	}
}

// A write that fails is retried, not dropped: a row left in sending holds
// its recipient.
func TestARecoveryRetriesAWriteThatFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore()
		st.open = []store.SendingDelivery{{EventID: "evt_1", Token: "tok_a", Attempts: 1}}
		st.failRecord = 1
		gw := &fakeGateway{}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		if err := service.Recover(t.Context(), st.open, 0); err != nil {
			t.Fatalf("Recover: %v", err)
		}

		got := nextRecord(t, st)
		if got.state != store.DeliveryPending {
			t.Errorf("state = %q, want %q", got.state, store.DeliveryPending)
		}
	})
}

// The recovery stops writing when the context ends: a write that cannot land
// must not spin after the service is asked to stop.
func TestTheRecoveryStopsWritingWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore()
		st.open = []store.SendingDelivery{{EventID: "evt_1", Token: "tok_a", Attempts: 1}}
		st.failRecord = 1 << 30
		gw := &fakeGateway{}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- service.Recover(ctx, st.open, 0) }()

		// The ledger is read before the write, so the recovery is inside the
		// write when the context ends.
		for range 200 {
			if gw.askCount() >= 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if gw.askCount() < 1 {
			t.Fatal("the recovery never read the ledger")
		}
		cancel()

		select {
		case err := <-done:
			if err != nil {
				t.Errorf("err = %v, want nothing: the row waits for the next start", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the recovery did not stop when the context ended")
		}
	})
}

// The recovery waits out the provider's in-flight window before it asks, so
// a push the provider took and has not written down is not sent again.
func TestTheRecoveryWaitsBeforeItAsksTheLedger(t *testing.T) {
	t.Parallel()
	st := newFakeStore()
	st.open = []store.SendingDelivery{{EventID: "evt_1", Token: "tok_a", Attempts: 1}}
	gw := &fakeGateway{}

	service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
	const settle = 50 * time.Millisecond
	started := time.Now()
	if err := service.Recover(t.Context(), st.open, settle); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if waited := gw.askedAt().Sub(started); waited < settle {
		t.Errorf("the ledger was asked after %s, want the wait of %s", waited, settle)
	}
}

// A ledger that cannot be reached is retried, and the row is left alone: an
// unreadable log must not read as "the provider took nothing".
func TestRecoveryRetriesWhileTheLedgerIsUnreachable(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore()
		st.open = []store.SendingDelivery{{EventID: "evt_1", Token: "tok_a", Attempts: 1}}
		gw := &fakeGateway{ledgerErr: errLedger}

		service := delivery.New(st, gw, &fakeMetrics{}, 1, 16, quietLogger())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- service.Recover(ctx, st.open, 0) }()

		for range 200 {
			if gw.askCount() >= 2 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want the context ended", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the recovery did not stop when the context ended")
		}

		select {
		case got := <-st.records:
			t.Errorf("the row was written as %q, want nothing written", got.state)
		default:
		}
	})
}

// fakeMetrics records what the delivery told the metrics.
type fakeMetrics struct {
	mu        sync.Mutex
	pushes    []observability.PushOutcome
	durations []time.Duration
	reasons   []observability.RetryReason
	inFlight  int
	latency   []time.Duration
	told      []time.Time
	wait      []time.Duration
}

func (f *fakeMetrics) Push(outcome observability.PushOutcome, d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pushes = append(f.pushes, outcome)
	f.durations = append(f.durations, d)
}

func (f *fakeMetrics) Retry(reason observability.RetryReason) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reasons = append(f.reasons, reason)
}

func (f *fakeMetrics) InFlight(delta int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inFlight += delta
}

func (f *fakeMetrics) Latency(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.latency = append(f.latency, d)
	f.told = append(f.told, time.Now())
}

func (f *fakeMetrics) Wait(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.wait = append(f.wait, d)
}

// counted returns what the metrics were told, without the lock held.
func (f *fakeMetrics) counted() (pushes []observability.PushOutcome, durations []time.Duration, reasons []observability.RetryReason, inFlight int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.pushes), slices.Clone(f.durations), slices.Clone(f.reasons), f.inFlight
}

// latencies returns the latencies the metrics were told, without the lock
// held.
func (f *fakeMetrics) latencies() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.latency)
}

// latencyTimes returns when the metrics were told the latencies, without the
// lock held.
func (f *fakeMetrics) latencyTimes() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.told)
}

// waits returns the waits the metrics were told, without the lock held.
func (f *fakeMetrics) waits() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.wait)
}

// The push's outcome reaches the metrics: the one the provider's answer
// names.
func TestThePushTellsTheMetricsItsOutcome(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		answer  answer
		want    observability.PushOutcome
		expired bool
	}{
		{"the provider accepted it", answer{status: http.StatusAccepted}, observability.PushDelivered, false},
		{"the provider refused the token", answer{status: http.StatusGone}, observability.PushExpired, true},
		{"the provider rate limited it", answer{status: http.StatusTooManyRequests}, observability.PushRateLimited, false},
		{"the provider refused the request", answer{status: http.StatusBadRequest}, observability.PushRejected, false},
		{"the provider failed", answer{status: http.StatusServiceUnavailable}, observability.PushServerError, false},
		{"the provider did not answer", answer{err: errors.New("the connection broke")}, observability.PushUnknown, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := newFakeStore(claimed("evt_1", "tok_a", 1))
			gw := &fakeGateway{answers: []answer{tc.answer}}
			metrics := &fakeMetrics{}

			service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
			if tc.expired {
				expire(t, service, st)
			} else {
				dispatch(t, service, st)
			}

			pushes, _, _, _ := metrics.counted()
			if len(pushes) != 1 {
				t.Fatalf("pushes = %d, want one", len(pushes))
			}
			if pushes[0] != tc.want {
				t.Errorf("the outcome = %q, want %q", pushes[0], tc.want)
			}
		})
	}
}

// The push's duration reaches the metrics: the time the provider took, not
// the time the pair waited.
func TestThePushTellsTheMetricsItsDuration(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		// The provider takes its time, so the duration has to cover it.
		gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted, delay: 5 * time.Millisecond}}}
		metrics := &fakeMetrics{}

		service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
		dispatch(t, service, st)

		_, durations, _, _ := metrics.counted()
		if len(durations) != 1 {
			t.Fatalf("durations = %d, want one", len(durations))
		}
		if durations[0] != 5*time.Millisecond || durations[0] >= waited {
			t.Errorf("the duration = %v, want the time the provider took, not the %v the pair waited",
				durations[0], waited)
		}
	})
}

// The pair's latency reaches the metrics: the time from the acceptance to
// the provider's answer.
func TestTheLatencyReachesTheMetrics(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}
	metrics := &fakeMetrics{}

	service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
	dispatch(t, service, st)

	latencies := metrics.latencies()
	if len(latencies) != 1 {
		t.Fatalf("latencies = %d, want one", len(latencies))
	}
	if latencies[0] < waited {
		t.Errorf("the latency = %v, want at least the %v the pair waited", latencies[0], waited)
	}
}

// The latency is counted at the provider's answer, not after the row is
// written: the write is our bookkeeping, not the notification's latency.
func TestTheLatencyIsCountedBeforeTheRowIsWritten(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}
	metrics := &fakeMetrics{}

	service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
	dispatch(t, service, st)

	told := metrics.latencyTimes()
	if len(told) != 1 {
		t.Fatalf("latencies = %d, want one", len(told))
	}
	writes := st.writeTimes()
	if len(writes) != 1 {
		t.Fatalf("writes = %d, want one", len(writes))
	}
	if told[0].After(writes[0]) {
		t.Errorf("the latency was counted after the row was written")
	}
}

// A pair the provider did not take gets no latency: it never landed.
func TestOnlyALandedPairTellsItsLatency(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{err: errors.New("the connection broke")}}}
	metrics := &fakeMetrics{}

	service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
	dispatch(t, service, st)

	if latencies := metrics.latencies(); len(latencies) != 0 {
		t.Errorf("latencies = %d, want none: the pair never landed", len(latencies))
	}
}

// The wait reaches the metrics: the time the pair sat in the queue before a
// worker took it.
func TestTheWaitReachesTheMetrics(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 1))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}
	metrics := &fakeMetrics{}

	service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
	dispatch(t, service, st)

	waits := metrics.waits()
	if len(waits) != 1 {
		t.Fatalf("waits = %d, want one", len(waits))
	}
	if waits[0] != waited {
		t.Errorf("the wait = %v, want the %v the pair sat in the queue", waits[0], waited)
	}
}

// A pair that is tried again tells no wait: its age carries the earlier
// attempts.
func TestOnlyAFirstAttemptTellsTheWait(t *testing.T) {
	t.Parallel()
	st := newFakeStore(claimed("evt_1", "tok_a", 2))
	gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted}}}
	metrics := &fakeMetrics{}

	service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
	dispatch(t, service, st)

	if waits := metrics.waits(); len(waits) != 0 {
		t.Errorf("waits = %d, want none: the pair was tried again", len(waits))
	}
}

// The retry reaches the metrics with the reason it was tried again.
func TestTheRetryTellsTheMetricsItsReason(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		answer answer
		want   observability.RetryReason
	}{
		{"the provider failed", answer{status: http.StatusServiceUnavailable}, observability.RetryServerError},
		{"the provider rate limited it", answer{status: http.StatusTooManyRequests}, observability.RetryRateLimited},
		{"the provider did not answer", answer{err: errors.New("the connection broke")}, observability.RetryUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := newFakeStore(claimed("evt_1", "tok_a", 1))
			gw := &fakeGateway{answers: []answer{tc.answer}}
			metrics := &fakeMetrics{}

			service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
			dispatch(t, service, st)

			_, _, reasons, _ := metrics.counted()
			if len(reasons) != 1 {
				t.Fatalf("reasons = %d, want one", len(reasons))
			}
			if reasons[0] != tc.want {
				t.Errorf("the reason = %q, want %q", reasons[0], tc.want)
			}
		})
	}
}

// Only a retry that was scheduled is counted: a push that is not tried again
// counts none.
func TestOnlyAScheduledRetryIsCounted(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		attempts int
		answer   answer
	}{
		{"the provider accepted it", 1, answer{status: http.StatusAccepted}},
		{"the provider refused the request", 1, answer{status: http.StatusBadRequest}},
		{"the delivery spent its budget", 10, answer{status: http.StatusServiceUnavailable}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := newFakeStore(claimed("evt_1", "tok_a", tc.attempts))
			gw := &fakeGateway{answers: []answer{tc.answer}}
			metrics := &fakeMetrics{}

			service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
			dispatch(t, service, st)

			_, _, reasons, _ := metrics.counted()
			if len(reasons) != 0 {
				t.Errorf("reasons = %d, want none: the push is not tried again", len(reasons))
			}
		})
	}
}

// The pushes in flight are counted while they are open.
func TestThePushesInFlightAreCounted(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := newFakeStore(claimed("evt_1", "tok_a", 1))
		gw := &fakeGateway{answers: []answer{{status: http.StatusAccepted, delay: 50 * time.Millisecond}},
			started: make(chan struct{}, 1)}
		metrics := &fakeMetrics{}

		service := delivery.New(st, gw, metrics, 1, 16, quietLogger())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.Run(ctx)

		<-gw.started
		_, _, _, inFlight := metrics.counted()
		if inFlight != 1 {
			t.Errorf("in flight = %d, want the one open push", inFlight)
		}

		nextRecord(t, st)
		_, _, _, inFlight = metrics.counted()
		if inFlight != 0 {
			t.Errorf("in flight = %d, want none once the push is done", inFlight)
		}
	})
}

// expire runs the service until it expires the device.
func expire(t *testing.T, service *delivery.Service, st *fakeStore) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	select {
	case <-st.expired:
	case <-time.After(2 * time.Second):
		t.Fatal("the device was not expired")
	}
}

// dispatch runs the service until it records one outcome.
func dispatch(t *testing.T, service *delivery.Service, st *fakeStore) record {
	t.Helper()
	return dispatches(t, service, st, 1)[0]
}

// dispatches runs the service until it records n outcomes.
func dispatches(t *testing.T, service *delivery.Service, st *fakeStore, n int) []record {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go service.Run(ctx)

	out := make([]record, 0, n)
	for len(out) < n {
		select {
		case got := <-st.records:
			out = append(out, got)
		case <-time.After(2 * time.Second):
			t.Fatalf("the service recorded %d outcomes, want %d", len(out), n)
		}
	}
	return out
}

// nextRecord waits for the outcome the store was asked to write.
func nextRecord(t *testing.T, st *fakeStore) record {
	t.Helper()
	select {
	case got := <-st.records:
		return got
	case <-time.After(2 * time.Second):
		t.Fatal("the row was not written in time")
		return record{}
	}
}

// record is one outcome the store was asked to write.
type record struct {
	eventID  string
	token    string
	state    store.DeliveryState
	at       time.Time
	status   *int
	deadline time.Time
}

// statusOf is the provider's status a write carried, and zero when it
// carried none. It is for the claims that do not care which.
func statusOf(r record) int {
	if r.status == nil {
		return 0
	}
	return *r.status
}

// errStore is the failure the fake store hands out.
var errStore = errors.New("the store is unavailable")

// errLedger is the failure the fake provider's log hands out.
var errLedger = errors.New("the provider's log is unreachable")

// fakeStore is the store the delivery package sees.
type fakeStore struct {
	mu               sync.Mutex
	queue            []store.ClaimedDelivery
	open             []store.SendingDelivery
	claims           int
	limit            int
	failClaim        int
	failRecord       int
	failExpire       int
	movedOn          bool
	records          chan record
	expired          chan string
	confirmed        []confirmation
	confirmErr       error
	confirmFail      int
	writes           []time.Time
	claimDeadlineAt  time.Time
	expireDeadlineAt time.Time
}

func newFakeStore(queue ...store.ClaimedDelivery) *fakeStore {
	return &fakeStore{
		queue:   queue,
		records: make(chan record, 16),
		expired: make(chan string, 16),
	}
}

func (f *fakeStore) Claim(ctx context.Context, limit int) ([]store.ClaimedDelivery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claims++
	f.claimDeadlineAt = deadline
	f.limit = limit
	if f.failClaim > 0 {
		f.failClaim--
		return nil, errStore
	}
	if len(f.queue) == 0 {
		return nil, nil
	}
	n := min(limit, len(f.queue))
	out := f.queue[:n]
	f.queue = f.queue[n:]
	return out, nil
}

func (f *fakeStore) Record(ctx context.Context, eventID, token string, state store.DeliveryState, at time.Time, lastStatus *int) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	f.mu.Lock()
	movedOn := f.movedOn
	fail := f.failRecord > 0
	if fail {
		f.failRecord--
	}
	f.writes = append(f.writes, time.Now())
	f.mu.Unlock()
	if fail {
		return false, errStore
	}
	if movedOn {
		return false, nil
	}
	deadline, _ := ctx.Deadline()
	f.records <- record{eventID: eventID, token: token, state: state, at: at, status: lastStatus, deadline: deadline}
	return true, nil
}

func (f *fakeStore) ExpireDevice(ctx context.Context, eventID, token string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	f.mu.Lock()
	fail := f.failExpire > 0
	if fail {
		f.failExpire--
	}
	f.expireDeadlineAt = deadline
	f.mu.Unlock()
	if fail {
		return errStore
	}
	f.expired <- token
	return nil
}

// ListSending returns the rows a crash left open.
func (f *fakeStore) ListSending(ctx context.Context) ([]store.SendingDelivery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.open, nil
}

// Confirm records what the delivery service was asked to confirm.
func (f *fakeStore) Confirm(ctx context.Context, eventID, token string, deliveredAt time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if f.confirmErr != nil {
		return false, f.confirmErr
	}
	f.mu.Lock()
	fail := f.confirmFail > 0
	if fail {
		f.confirmFail--
	}
	f.mu.Unlock()
	if fail {
		return false, errStore
	}
	deadline, _ := ctx.Deadline()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.confirmed = append(f.confirmed, confirmation{eventID: eventID, token: token, at: deliveredAt, deadline: deadline})
	return true, nil
}

// A confirmation that fails once is written on the next attempt: the
// provider's callback is the last we hear about a pair, and it comes once.
func TestAConfirmationThatFailsOnceIsWrittenOnTheNextAttempt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := newFakeStore()
		fake.confirmFail = 1
		service := delivery.New(fake, &fakeGateway{}, &fakeMetrics{}, 1, 16, quietLogger())

		wrote, err := service.Confirm(t.Context(), delivery.Confirmation{
			EventID:     "evt_1",
			Token:       "tok_a",
			DeliveredAt: time.Unix(100, 0),
			Status:      delivery.StatusDelivered,
		})
		if err != nil {
			t.Fatalf("Confirm: %v", err)
		}
		if !wrote {
			t.Error("wrote = false, want true: the row was written on the second attempt")
		}
		if len(fake.confirmed) != 1 {
			t.Errorf("the store recorded %d confirmations, want one", len(fake.confirmed))
		}
	})
}

// A confirmation that cannot be written comes back as a failure: the store
// said no, and the service says so.
func TestAConfirmationThatCannotBeWrittenIsAFailure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := newFakeStore()
		fake.confirmErr = errors.New("the database is down")
		service := delivery.New(fake, &fakeGateway{}, &fakeMetrics{}, 1, 16, slog.New(slog.NewJSONHandler(io.Discard, nil)))

		wrote, err := service.Confirm(t.Context(), delivery.Confirmation{
			EventID:     "evt_1",
			Token:       "tok_a",
			DeliveredAt: time.Unix(100, 0),
			Status:      delivery.StatusDelivered,
		})
		if err == nil {
			t.Fatal("Confirm returned no error, want the store's failure")
		}
		if wrote {
			t.Error("wrote = true, want false: the row was not written")
		}
	})
}

// confirmation is one confirmation the fake store was asked to record.
type confirmation struct {
	eventID  string
	token    string
	at       time.Time
	deadline time.Time
}

// give adds a row to the queue, so a test can hand work to a worker that
// already found the queue empty.
func (f *fakeStore) give(row store.ClaimedDelivery) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queue = append(f.queue, row)
}

func (f *fakeStore) claimCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claims
}

// claimDeadline is the deadline the last claim carried.
func (f *fakeStore) claimDeadline() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claimDeadlineAt
}

// expireDeadline is the deadline the last expiry carried.
func (f *fakeStore) expireDeadline() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.expireDeadlineAt
}

// writeTimes are the moments the store was asked to write an outcome.
func (f *fakeStore) writeTimes() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.writes)
}

func (f *fakeStore) claimedLimit() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limit
}

// answer is one scripted gateway answer.
type answer struct {
	status int
	retry  time.Duration
	err    error
	delay  time.Duration
}

// fakeGateway is the push gateway the delivery package sees.
type fakeGateway struct {
	mu        sync.Mutex
	answers   []answer
	sent      []gateway.Push
	attempts  []gateway.Attempt
	ledgerErr error
	asked     time.Time
	asks      int
	started   chan struct{}
	// release holds a push open, so the test can watch the service while the
	// push is under way.
	release chan struct{}
}

func (f *fakeGateway) Push(ctx context.Context, p gateway.Push) (gateway.Result, error) {
	f.mu.Lock()
	f.sent = append(f.sent, p)
	// An empty list of answers accepts the push.
	a := answer{status: http.StatusAccepted}
	if len(f.answers) > 0 {
		a = f.answers[0]
		f.answers = f.answers[1:]
	}
	f.mu.Unlock()
	f.signalStarted()

	if err := f.wait(ctx); err != nil {
		return gateway.Result{}, err
	}
	if a.delay > 0 {
		time.Sleep(a.delay)
	}
	if err := ctx.Err(); err != nil {
		return gateway.Result{}, err
	}
	return gateway.Result{Status: a.status, RetryAfter: a.retry}, a.err
}

// wait holds the push open until the gate is released.
func (f *fakeGateway) wait(ctx context.Context) error {
	if f.release == nil {
		return nil
	}
	select {
	case <-f.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// signalStarted says the push is under way.
func (f *fakeGateway) signalStarted() {
	if f.started == nil {
		return
	}
	select {
	case f.started <- struct{}{}:
	default:
	}
}

func (f *fakeGateway) pushes() []gateway.Push {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sent)
}

// Attempts returns the provider's log, and records when it was asked.
func (f *fakeGateway) Attempts(ctx context.Context) ([]gateway.Attempt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asks++
	f.asked = time.Now()
	if f.ledgerErr != nil {
		return nil, f.ledgerErr
	}
	return f.attempts, nil
}

// askedAt is when the ledger was asked.
func (f *fakeGateway) askedAt() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.asked
}

// askCount is how many times the ledger was asked.
func (f *fakeGateway) askCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.asks
}

// waitForClaims waits until the store has been asked for work at least n
// times.
func waitForClaims(t *testing.T, st *fakeStore, n int) {
	t.Helper()
	for range 200 {
		if st.claimCount() >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the store was asked for work %d times, want %d", st.claimCount(), n)
}

// waitForPushes waits until the gateway has taken that many pushes.
func waitForPushes(t *testing.T, gw *fakeGateway, n int) {
	t.Helper()
	for range 200 {
		if len(gw.pushes()) >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the pushes under way = %d, want %d", len(gw.pushes()), n)
}

// claimed is a delivery row a worker was handed.
// waited is how long the fake's claimed rows have waited for a worker.
const waited = 2 * time.Second

func claimed(eventID, token string, attempts int) store.ClaimedDelivery {
	return store.ClaimedDelivery{
		EventID:  eventID,
		Token:    token,
		Attempts: attempts,
		Title:    "Fall detected, Room 14",
		Body:     "Mrs. Hansen, please check immediately",
		Priority: "high",
		Platform: "ios",
		Age:      waited,
	}
}

// quietLogger keeps the test output clean.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// logCapture collects the lines a service logs, and can be read while the
// service is still writing.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *logCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *logCapture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// waitForLog waits for the capture to hold a phrase, and returns the line
// that holds it.
func waitForLog(t *testing.T, logs *logCapture, phrase string) string {
	t.Helper()
	for range 200 {
		for line := range strings.SplitSeq(logs.String(), "\n") {
			if strings.Contains(line, phrase) {
				return line
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the log never held %q: %s", phrase, logs.String())
	return ""
}
