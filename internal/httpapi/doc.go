// Package httpapi is the HTTP surface.
//
// It decodes a request, calls one service, and writes the response. It owns
// status codes, error bodies and middleware, and it makes no decisions about
// what the request means.
package httpapi
