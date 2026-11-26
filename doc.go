// Package hqtt carries HTTP requests and responses over MQTT so a server
// behind NAT can still be called by a gateway.
//
// # Shape
//
// Both ends connect to the same broker. The server wraps an ordinary
// http.Handler; the gateway wraps an http.Client:
//
//	srv, err := hqtt.Serve(ctx, broker, "factory/device-42", engine)
//	device, err := hqtt.OpenClient(ctx, broker, "factory/device-42")
//	err = device.PostJSON(ctx, "/api/v1/notify", notice, &reply)
//
// The gateway publishes to {prefix}/req/{METHOD}/{path}; the server rebuilds an
// *http.Request, runs the handler, and publishes {prefix}/resp/{inbox}/{id}
// back. Fire-and-forget reports go to {prefix}/event/{type} and never wait for
// an answer.
//
// # What the host owns
//
// Nothing here dials a broker, reconnects, or manages a session. The host builds
// an mqttclient.Client (package paho adapts eclipse/paho.mqtt.golang), connects
// it, and closes it. Close on a Server or Client only unsubscribes.
//
// # Delivery
//
// QoS is fixed at 1: three publishes and three subscriptions, all at-least-once.
// A duplicate request is executed once inside one server process, within
// IdempotencyTTL. That is the whole guarantee: no exactly-once, no
// deduplication across restarts or across server replicas, and a caller timeout
// does not mean the handler did not run. Outbound POSTs are never retried with a
// new ID.
//
// # What is not supported
//
// Streaming and chunked bodies, SSE, WebSocket upgrades, HTTP-level
// Content-Encoding, bodies over MaxBody, and IP-based authorisation. Every body
// is buffered whole in memory. Requests are plain request/response.
//
// # Wire format
//
// Each payload is a four byte frame header plus content: "HQJ1" for plain JSON
// envelopes (small ones) and "HQZ1" for zstd-compressed JSON. Envelope bodies
// are base64, because an HTTP body may be arbitrary binary while JSON is text.
// The header lets the receiver tell framing apart and turns a codec mismatch
// into ErrCodecMismatch instead of an unreadable parse error.
//
// See README.md for topics, envelope fields, capacity knobs and examples.
package hqtt
