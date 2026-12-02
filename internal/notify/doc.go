// Package notify takes an accepted event and turns it into durable work.
//
// It validates the event, decides whether it is new, freezes the set of
// devices it targets, and writes everything down before the caller is told
// the event was accepted. It never sends a push.
package notify
