package hqtt

import (
	"encoding/json"
	"fmt"
)

// Request is the envelope a gateway publishes to ask the server to run one
// HTTP handler.
//
// Body is a []byte, which encoding/json writes as a base64 string. MQTT carries
// raw bytes and an HTTP body may be arbitrary binary, so base64 inside JSON is
// the one representation both ends can read back without inventing a framing
// protocol.
//
// Headers is a map of lists, not a map of strings: Set-Cookie and friends are
// repeated headers, and collapsing them into one comma-joined value silently
// corrupts cookies.
type Request struct {
	// ID identifies the exchange. The response carries it back unchanged, and
	// the server uses it to run a duplicate delivery only once.
	ID string `json:"id"`
	// Inbox is the requester's reply mailbox; the response is published to
	// {prefix}/resp/{inbox}/{id}.
	Inbox string `json:"inbox"`
	// Method is the HTTP method, for example "POST".
	Method string `json:"method"`
	// Path is the decoded request path, for example "/api/v1/notify".
	Path string `json:"path"`
	// RawPath keeps the encoded form when it differs from Path, so paths that
	// contain %2F still route the way the sender meant.
	RawPath string `json:"raw_path,omitempty"`
	// Query is the raw query string, which preserves order and repeated keys.
	Query string `json:"query,omitempty"`
	// Scheme and Host let handlers build absolute URLs. They are synthetic:
	// nothing was dialled.
	Scheme string `json:"scheme,omitempty"`
	Host   string `json:"host,omitempty"`
	// RemoteAddr is the caller's address as the requester knows it. The broker
	// hides it from the server, so it is carried explicitly.
	RemoteAddr string `json:"remote_addr,omitempty"`
	// DeadlineUnixMilli is when the requester gives up. The server refuses a
	// request that is already past it instead of running a handler for an
	// answer nobody is waiting for.
	DeadlineUnixMilli int64 `json:"deadline_unix_ms,omitempty"`
	// Headers are the request headers, hop-by-hop ones removed by the sender.
	Headers map[string][]string `json:"headers,omitempty"`
	// Body is the complete request body.
	Body []byte `json:"body,omitempty"`
}

// Response is the envelope the server publishes back to the requester's inbox.
//
// A response is always a complete HTTP response: there is no streaming, so a
// handler that flushes gets a no-op and its output arrives as one body.
type Response struct {
	// ID is the request ID, echoed.
	ID string `json:"id"`
	// Status is the HTTP status code.
	Status int `json:"status"`
	// Headers are the response headers.
	Headers map[string][]string `json:"headers,omitempty"`
	// Body is the complete response body.
	Body []byte `json:"body,omitempty"`
	// Error explains why the server could not answer normally (an expired
	// request, an oversized body, a panicking handler). The status code is
	// still set, so callers can treat it like any other HTTP response.
	Error string `json:"error,omitempty"`
}

// Event is a fire-and-forget envelope published to {prefix}/event/{type}.
//
// Nothing waits for it: the publisher does not subscribe to a reply topic, so
// the server just runs the matching handler. This is the shape for the
// report/notify traffic that dominates a bridge.
type Event struct {
	ID            string          `json:"id,omitempty"`
	Type          string          `json:"type"`
	Source        string          `json:"source,omitempty"`
	TimeUnixMilli int64           `json:"time_unix_ms,omitempty"`
	Data          json.RawMessage `json:"data,omitempty"`
}

// Bind decodes the event payload into v.
func (e *Event) Bind(v any) error {
	if len(e.Data) == 0 {
		return nil
	}
	if err := json.Unmarshal(e.Data, v); err != nil {
		return fmt.Errorf("hqtt: decode event data: %w", err)
	}
	return nil
}
