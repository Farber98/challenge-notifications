// Package gateway talks to the push gateway.
//
// The client speaks HTTP and nothing else: it reports the status it got and
// the delay the gateway asked for. What either of them means belongs to the
// delivery package.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Timeout is how long a push may take before we give up on it. It is under
// the thirty seconds the gateway holds a dropped request, so a drop is ours
// to retry rather than the gateway's to finish.
const Timeout = 10 * time.Second

// idleConnections is the idle pool kept per host, sized for the default
// in-flight count. It is a floor for reuse, not a ceiling on concurrency.
const idleConnections = 2048

// Push is the body of one push.
type Push struct {
	DeviceToken string `json:"device_token"`
	Platform    string `json:"platform"`
	EventID     string `json:"event_id"`
	Title       string `json:"title"`
	Body        string `json:"body"`
	Priority    string `json:"priority"`
}

// Result is what the gateway answered.
type Result struct {
	Status     int
	RetryAfter time.Duration
}

// Client is the push gateway client.
type Client struct {
	baseURL string
	http    *http.Client
}

// New builds a client.
func New(baseURL string, timeout time.Duration) *Client {
	// The default transport knows things a hand-built one does not: the
	// proxy from the environment, HTTP/2 and the dial timeout.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The default keeps two idle connections per host, which would reopen
	// one for nearly every push. The global cap is the smaller one, so both
	// have to move.
	transport.MaxIdleConns = idleConnections
	transport.MaxIdleConnsPerHost = idleConnections

	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: timeout, Transport: transport},
	}
}

// Push sends one push and reports what the gateway answered.
func (c *Client) Push(ctx context.Context, p Push) (Result, error) {
	body, err := json.Marshal(p)
	if err != nil {
		return Result{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/push", bytes.NewReader(body))
	if err != nil {
		return Result{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return Result{}, err
	}
	defer resp.Body.Close()
	// The body is drained so the connection goes back to the pool. A failure
	// costs the connection, not the answer: the status is already ours, and
	// reporting no answer would retry a push the provider already took.
	_, _ = io.Copy(io.Discard, resp.Body)

	res := Result{Status: resp.StatusCode}
	if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds > 0 {
		res.RetryAfter = time.Duration(seconds) * time.Second
	}
	return res, nil
}
