package hqtt

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/PaienNate/hqtt/mqttclient"
)

// headerBridgeError carries a server-side rejection reason back to the caller.
// It is a header rather than a Go error so the caller still sees a normal
// *http.Response with a status code.
const headerBridgeError = "X-Hqtt-Error"

// deadlineGrace lets the server keep working a little past the caller's own
// budget.
//
// The envelope deadline exists to drop stale requests after a reconnect, where
// seconds are at stake — not to race the caller's timer. Setting both from the
// same instant made every slow call a coin flip: whichever fired first decided
// between "504 from the server" and "ErrTimeout from the caller". A small grace
// removes the race without weakening the stale-request guard.
const deadlineGrace = 250 * time.Millisecond

// TransportConfig configures the gateway end of the bridge.
type TransportConfig struct {
	// Prefix is the topic root both ends share. Empty means DefaultPrefix.
	Prefix string
	// Inbox is this process's reply mailbox, one topic level. Empty means a
	// random one per process; set it explicitly if replies must survive a
	// restart or if you want stable topics to watch.
	Inbox string
	// Codec converts envelopes to MQTT payloads. Nil means a ZstdCodec, which
	// must then match the codec on the other end.
	Codec Codec
	// Timeout bounds one request/response exchange. Zero means 10s. On expiry
	// RoundTrip returns ErrTimeout; the peer may still finish the call, and the
	// deadline carried in the envelope is this plus a small grace.
	Timeout time.Duration
	// MaxBody caps request and response bodies in bytes. Zero means 1 MiB.
	MaxBody int
	// Logger receives operational logs. Default discards them.
	Logger *slog.Logger
	// OnError receives errors that cannot be returned to a caller.
	OnError func(error)
}

// Transport is an http.RoundTripper that carries HTTP over MQTT.
//
// Callers keep using http.Client and notice nothing but the latency: the
// transport serialises the request into an envelope, publishes it, and waits for
// the matching response on its inbox.
//
// One subscription is made at Start for the whole process. Responses are
// demultiplexed by request ID in the envelope, so no per-call SUBSCRIBE or
// UNSUBSCRIBE round trip is paid — that would cost more than the call itself.
type Transport struct {
	cfg    TransportConfig
	client mqttclient.Client
	log    *slog.Logger

	// pending maps a request ID to the channel its response is delivered on.
	pending sync.Map

	mu      sync.Mutex
	unsub   mqttclient.UnsubscribeFunc
	started bool
	closed  bool
}

// NewTransport builds a transport around an MQTT client the host owns and has
// already connected. Call Start before issuing requests.
func NewTransport(client mqttclient.Client, cfg TransportConfig) (*Transport, error) {
	if client == nil {
		return nil, errors.New("hqtt: nil mqtt client")
	}

	prefix, err := normalizePrefix(cfg.Prefix)
	if err != nil {
		return nil, err
	}
	cfg.Prefix = prefix

	if cfg.Inbox == "" {
		// A random inbox per process keeps two gateways apart without
		// configuration; a shared one would make them steal each other's
		// replies.
		cfg.Inbox = "auto-" + newID()[:12]
	}
	if err := validateSegment("inbox", cfg.Inbox); err != nil {
		return nil, err
	}

	if cfg.Codec == nil {
		codec, err := NewZstdCodec(0, 0)
		if err != nil {
			return nil, err
		}
		cfg.Codec = codec
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultTransportTimeout
	}
	if cfg.MaxBody <= 0 {
		cfg.MaxBody = defaultMaxBody
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	return &Transport{cfg: cfg, client: client, log: logger}, nil
}

// Inbox reports the reply mailbox this transport listens on, so it can be
// logged or matched against broker ACLs.
func (t *Transport) Inbox() string { return t.cfg.Inbox }

// Start subscribes the inbox. It is safe to call more than once.
func (t *Transport) Start(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrClosed
	}
	if t.started {
		return nil
	}

	filter := ResponseFilter(t.cfg.Prefix, t.cfg.Inbox)
	unsub, err := t.client.Subscribe(ctx, filter, mqttclient.AtLeastOnce, t.onResponse)
	if err != nil {
		return fmt.Errorf("hqtt: subscribe %s: %w", filter, err)
	}
	t.unsub = unsub
	t.started = true
	return nil
}

// Close unsubscribes the inbox. Requests still waiting run into their timeout,
// because a response that arrives after Close has nowhere to go.
func (t *Transport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	unsub := t.unsub
	t.unsub = nil
	t.started = false
	t.mu.Unlock()

	if unsub != nil {
		unsub()
	}
	return nil
}

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("hqtt: request has no URL")
	}

	// The RoundTripper contract requires the body to be closed whatever
	// happens, so it is read and closed first.
	body, err := readRequestBody(req, t.cfg.MaxBody)
	if err != nil {
		return nil, err
	}

	if !t.isStarted() {
		return nil, ErrNotStarted
	}

	id := newID()
	timeout := t.cfg.Timeout
	env := &Request{
		ID:                id,
		Inbox:             t.cfg.Inbox,
		Method:            req.Method,
		Path:              requestPath(req.URL),
		RawPath:           requestRawPath(req.URL),
		Query:             req.URL.RawQuery,
		Scheme:            req.URL.Scheme,
		Host:              req.URL.Host,
		DeadlineUnixMilli: time.Now().Add(timeout + deadlineGrace).UnixMilli(),
		Headers:           outboundHeaders(req.Header),
		Body:              body,
	}

	wire, err := t.cfg.Codec.Encode(env)
	if err != nil {
		return nil, fmt.Errorf("hqtt: encode request: %w", err)
	}

	// Registered before publishing: the response can arrive before Publish
	// returns on a fast local broker.
	ch := make(chan *Response, 1)
	t.pending.Store(id, ch)
	defer t.pending.Delete(id)

	ctx := req.Context()
	topic := RequestTopic(t.cfg.Prefix, req.Method, env.Path)
	if err := t.client.Publish(ctx, topic, mqttclient.AtLeastOnce, wire); err != nil {
		return nil, fmt.Errorf("hqtt: publish %s: %w", topic, err)
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case resp := <-ch:
		return buildResponse(req, resp)
	case <-timer.C:
		return nil, fmt.Errorf("%w after %s: %s %s", ErrTimeout, timeout, req.Method, env.Path)
	case <-ctx.Done():
		return nil, fmt.Errorf("hqtt: %s %s: %w", req.Method, env.Path, ctx.Err())
	}
}

// PublishEvent sends a fire-and-forget event. Nothing is awaited, so the call
// returns as soon as the broker accepted the publish.
func (t *Transport) PublishEvent(ctx context.Context, eventType string, payload any) error {
	if err := validateSegment("event type", eventType); err != nil {
		return err
	}

	var raw json.RawMessage
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("hqtt: marshal event payload: %w", err)
		}
		raw = data
	}

	ev := &Event{
		ID:            newID(),
		Type:          eventType,
		Source:        t.cfg.Inbox,
		TimeUnixMilli: time.Now().UnixMilli(),
		Data:          raw,
	}
	wire, err := t.cfg.Codec.Encode(ev)
	if err != nil {
		return fmt.Errorf("hqtt: encode event: %w", err)
	}

	topic := EventTopic(t.cfg.Prefix, eventType)
	if err := t.client.Publish(ctx, topic, mqttclient.AtLeastOnce, wire); err != nil {
		return fmt.Errorf("hqtt: publish %s: %w", topic, err)
	}
	return nil
}

// onResponse delivers a response to the request that is waiting for it.
func (t *Transport) onResponse(msg mqttclient.Message) {
	// Copy first: the adapter may recycle the buffer as soon as this returns,
	// and decoding a large envelope off the reader goroutine keeps the MQTT
	// client from stalling behind it.
	payload := append([]byte(nil), msg.Payload...)
	go t.handleResponse(msg.Topic, payload)
}

func (t *Transport) handleResponse(topic string, payload []byte) {
	var env Response
	if err := t.cfg.Codec.Decode(payload, &env); err != nil {
		t.report(fmt.Errorf("hqtt: decode response on %s: %w", topic, err))
		return
	}

	value, ok := t.pending.Load(env.ID)
	if !ok {
		// Either the exchange already settled and this is a QoS 1 duplicate, or
		// the caller timed out. Either way there is nothing to answer.
		t.log.Debug("hqtt: dropping response for an unknown exchange", "id", env.ID)
		return
	}
	ch, ok := value.(chan *Response)
	if !ok {
		return
	}
	// Buffered and non-blocking: a duplicate cannot stall the reader goroutine.
	select {
	case ch <- &env:
	default:
	}
}

func (t *Transport) report(err error) {
	if err == nil {
		return
	}
	if t.cfg.OnError != nil {
		t.cfg.OnError(err)
		return
	}
	t.log.Warn("hqtt: transport", "err", err)
}

func (t *Transport) isStarted() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.started && !t.closed
}

// ResponseError returns the server-side rejection reason carried by a response,
// or "" for a normal answer.
func ResponseError(resp *http.Response) string {
	if resp == nil {
		return ""
	}
	return resp.Header.Get(headerBridgeError)
}

// readRequestBody reads and closes a request body within the configured limit.
func readRequestBody(req *http.Request, limit int) ([]byte, error) {
	if req.Body == nil {
		return nil, nil
	}
	defer req.Body.Close()

	body, err := io.ReadAll(io.LimitReader(req.Body, int64(limit)+1))
	if err != nil {
		return nil, fmt.Errorf("hqtt: read request body: %w", err)
	}
	if len(body) > limit {
		return nil, fmt.Errorf("%w: %s %s sent more than %d bytes", ErrBodyTooLarge, req.Method, req.URL.Path, limit)
	}
	return body, nil
}

// buildResponse turns a response envelope into an *http.Response.
//
// A server-side rejection is a normal response with a status code, not a Go
// error: callers keep branching on status codes. Only the absence of any answer
// (timeout, cancellation, publish failure) is an error.
func buildResponse(req *http.Request, env *Response) (*http.Response, error) {
	status := env.Status
	if status == 0 {
		status = http.StatusBadGateway
	}

	hdr := make(http.Header, len(env.Headers)+1)
	for name, values := range env.Headers {
		hdr[name] = append([]string(nil), values...)
	}
	if env.Error != "" {
		hdr.Set(headerBridgeError, env.Error)
	}
	hdr.Del("Transfer-Encoding")
	hdr.Set("Content-Length", fmt.Sprint(len(env.Body)))

	return &http.Response{
		Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
		StatusCode:    status,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        hdr,
		Body:          io.NopCloser(bytes.NewReader(env.Body)),
		ContentLength: int64(len(env.Body)),
		Request:       req,
	}, nil
}

// outboundHeaders copies request headers without the ones that describe a TCP
// connection rather than the request. Accept-Encoding goes too: the bridge
// compresses the envelope and never an HTTP body, so a compressed response would
// be bytes nobody decompresses.
func outboundHeaders(in http.Header) map[string][]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string][]string, len(in))
	for name, values := range in {
		if len(values) == 0 {
			continue
		}
		out[name] = append([]string(nil), values...)
	}
	hdr := http.Header(out)
	stripHopByHop(hdr)
	hdr.Del("Accept-Encoding")
	if len(hdr) == 0 {
		return nil
	}
	return hdr
}

func requestPath(u *url.URL) string {
	if u.Path == "" {
		return "/"
	}
	return u.Path
}

func requestRawPath(u *url.URL) string {
	// Go only fills RawPath when the encoded form differs from the decoded one.
	if u.RawPath == "" || u.RawPath == u.Path {
		return ""
	}
	return u.RawPath
}

// newID returns a random 128 bit request identifier.
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand does not fail in practice; an ID is still better than no
		// request at all, so fall back to a time-based one.
		return fmt.Sprintf("t%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}
