package hqtt

import "errors"

var (
	// ErrClosed is returned by a server or transport that has been closed.
	ErrClosed = errors.New("hqtt: closed")
	// ErrNotStarted is returned when a transport is asked to send before
	// Start subscribed its inbox. Sending first would publish a request whose
	// answer nobody is listening for.
	ErrNotStarted = errors.New("hqtt: transport not started")
	// ErrTimeout is returned when no response arrives before the configured
	// timeout. It is the only failure mode a network error could not have
	// produced, so callers can tell "the peer is gone" from "the peer is slow".
	ErrTimeout = errors.New("hqtt: response timeout")
	// ErrBodyTooLarge is returned for a body over the configured limit. Bodies
	// are buffered whole on both ends, so the limit is a memory bound.
	ErrBodyTooLarge = errors.New("hqtt: body too large")
)
