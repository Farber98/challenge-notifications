// Package delivery gets an accepted event onto the user's devices.
//
// It claims work, sends pushes, reads what the gateway answered, and decides
// what to do when the answer is a failure, a rate limit, or nothing at all.
package delivery
