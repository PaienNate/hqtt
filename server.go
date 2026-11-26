package hqtt

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PaienNate/hqtt/mqttclient"
)

const (
	defaultMaxBody          = 1 << 20 // 1 MiB
	defaultRemoteAddr       = "10.0.0.1:0"
	defaultScheme           = "https"
	defaultIdempotencyTTL   = 60 * time.Second
	defaultTransportTimeout = 10 * time.Second
)

// ServerConfig configures the server end of the bridge: the side that owns the
// HTTP handlers and has no publicly reachable address.
type ServerConfig struct {
	// Prefix is the topic root both ends share. Empty means DefaultPrefix.
	Prefix string
	// Handler serves every reconstructed request. Required. Any http.Handler
	// works, a *gin.Engine included; handlers need no changes.
	Handler http.Handler
	// Codec converts envelopes to MQTT payloads. Nil means a ZstdCodec, which
	// must then match the codec on the other end.
	Codec Codec
	// MaxBody caps request and response bodies in bytes. Zero means 1 MiB.
	// Bodies are buffered whole, so this is a memory bound.
	MaxBody int
	// IdempotencyTTL is how long a settled response is remembered so a
	// retransmit is answered instead of re-executed. Zero means 60s; a negative
	// value disables the result cache and keeps only in-flight coalescing.
	IdempotencyTTL time.Duration
	// MaxConcurrent caps concurrent handler executions. Zero means unlimited.
	MaxConcurrent int
	// RemoteAddr is the peer address handlers see, because the broker hides the
	// caller's. The request envelope overrides it when it carries one. Default
	// "10.0.0.1:0": parseable, so gin's ClientIP and friends behave instead of
	// returning "".
	RemoteAddr string
	// Scheme is the URL scheme handlers see. Default "https".
	Scheme string
	// Logger receives operational logs. Default discards them.
	Logger *slog.Logger
	// OnError receives errors that cannot be returned to the caller (a payload
	// that would not decode, a panicking handler). Default logs at warn.
	OnError func(error)
}

// EventHandler serves one fire-and-forget event.
type EventHandler func(Event)

// Server runs HTTP handlers for requests published through the broker.
//
// It subscribes once to {prefix}/req/# and {prefix}/event/#. Nothing about it is
// per-call: there is no subscribe/unsubscribe round trip to pay for, which is
// what keeps request/response cheap.
type Server struct {
	cfg    ServerConfig
	client mqttclient.Client
	idem   *idemCache
	sem    chan struct{}
	log    *slog.Logger

	mu      sync.Mutex
	unsubs  []mqttclient.UnsubscribeFunc
	started bool
	closed  bool

	eventsMu sync.RWMutex
	events   map[string]EventHandler
}

// NewServer builds a server around an MQTT client the host owns and has already
// connected. The bridge never dials, reconnects or manages sessions.
//
// Call Start to subscribe, and Close to unsubscribe.
func NewServer(client mqttclient.Client, cfg ServerConfig) (*Server, error) {
	if client == nil {
		return nil, errors.New("hqtt: nil mqtt client")
	}
	if cfg.Handler == nil {
		return nil, errors.New("hqtt: nil handler")
	}

	prefix, err := normalizePrefix(cfg.Prefix)
	if err != nil {
		return nil, err
	}
	cfg.Prefix = prefix

	if cfg.Codec == nil {
		codec, err := NewZstdCodec(0, 0)
		if err != nil {
			return nil, err
		}
		cfg.Codec = codec
	}
	if cfg.MaxBody <= 0 {
		cfg.MaxBody = defaultMaxBody
	}
	if cfg.RemoteAddr == "" {
		cfg.RemoteAddr = defaultRemoteAddr
	}
	if cfg.Scheme == "" {
		cfg.Scheme = defaultScheme
	}
	if cfg.IdempotencyTTL == 0 {
		cfg.IdempotencyTTL = defaultIdempotencyTTL
	}
	if cfg.IdempotencyTTL < 0 {
		cfg.IdempotencyTTL = 0
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	s := &Server{
		cfg:    cfg,
		client: client,
		idem:   newIdemCache(cfg.IdempotencyTTL, defaultIdemEntries),
		log:    logger,
		events: make(map[string]EventHandler),
	}
	if cfg.MaxConcurrent > 0 {
		s.sem = make(chan struct{}, cfg.MaxConcurrent)
	}
	return s, nil
}

// Start subscribes the server to its request and event topics. It is safe to
// call more than once.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if s.started {
		return nil
	}

	reqFilter := RequestFilter(s.cfg.Prefix)
	reqUnsub, err := s.client.Subscribe(ctx, reqFilter, mqttclient.AtLeastOnce, s.onRequest)
	if err != nil {
		return fmt.Errorf("hqtt: subscribe %s: %w", reqFilter, err)
	}
	evFilter := EventFilter(s.cfg.Prefix)
	evUnsub, err := s.client.Subscribe(ctx, evFilter, mqttclient.AtLeastOnce, s.onEvent)
	if err != nil {
		reqUnsub()
		return fmt.Errorf("hqtt: subscribe %s: %w", evFilter, err)
	}

	s.unsubs = []mqttclient.UnsubscribeFunc{reqUnsub, evUnsub}
	s.started = true
	return nil
}

// Close unsubscribes. It does not touch the MQTT client, which belongs to the
// host.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	unsubs := s.unsubs
	s.unsubs = nil
	s.started = false
	s.mu.Unlock()

	for _, unsub := range unsubs {
		unsub()
	}
	return nil
}

// OnEvent registers the handler for one event type. Events of an unregistered
// type are dropped, which is what "fire and forget" means for the sender.
func (s *Server) OnEvent(eventType string, fn EventHandler) error {
	if err := validateSegment("event type", eventType); err != nil {
		return err
	}
	if fn == nil {
		return errors.New("hqtt: nil event handler")
	}
	s.eventsMu.Lock()
	defer s.eventsMu.Unlock()
	s.events[eventType] = fn
	return nil
}

// onRequest dispatches one published request off the adapter's goroutine.
//
// Nothing may run inline here: paho delivers every message from one reader
// goroutine, so a slow handler called there would stall the whole MQTT client —
// other messages, responses, keepalives and all. The semaphore in serve bounds
// how many handlers actually run at once.
func (s *Server) onRequest(msg mqttclient.Message) {
	// The adapter owns this slice and may recycle it as soon as this returns
	// (paho reuses its read buffer), so it is copied before the work moves to
	// another goroutine.
	payload := append([]byte(nil), msg.Payload...)
	go s.handleRequest(msg.Topic, payload)
}

// handleRequest turns one published request into one handler call and one
// published response.
func (s *Server) handleRequest(topic string, payload []byte) {
	var env Request
	if err := s.cfg.Codec.Decode(payload, &env); err != nil {
		s.report(fmt.Errorf("hqtt: decode request on %s: %w", topic, err))
		return
	}
	if env.ID == "" {
		s.report(fmt.Errorf("hqtt: request on %s has no id", topic))
		return
	}
	if err := validateSegment("inbox", env.Inbox); err != nil {
		s.report(fmt.Errorf("hqtt: request %s: %w", env.ID, err))
		return
	}

	// A QoS 1 request can be delivered more than once. Run the handler once and
	// answer every delivery with the same bytes, including a redelivery that
	// arrives while the handler is still running.
	wire, err := s.idem.Do(env.ID, func() ([]byte, error) {
		return s.encodeResponse(s.serve(&env))
	})
	if err != nil {
		s.report(fmt.Errorf("hqtt: request %s: %w", env.ID, err))
		return
	}
	if wire == nil {
		// The handler aborted; net/http would have dropped the connection, so
		// nothing is sent and the caller times out.
		return
	}

	respTopic := ResponseTopic(s.cfg.Prefix, env.Inbox, env.ID)
	// The caller's context is gone by now, so the publish gets a fresh one. A
	// cancelled request that already ran has to be answered or the caller waits
	// for a timeout it could have had immediately.
	if err := s.client.Publish(context.Background(), respTopic, mqttclient.AtLeastOnce, wire); err != nil {
		s.report(fmt.Errorf("hqtt: publish response to %s: %w", respTopic, err))
	}
}

// onEvent dispatches one fire-and-forget event off the adapter's goroutine.
func (s *Server) onEvent(msg mqttclient.Message) {
	payload := append([]byte(nil), msg.Payload...)
	go s.handleEvent(msg.Topic, payload)
}

func (s *Server) handleEvent(topic string, payload []byte) {
	var ev Event
	if err := s.cfg.Codec.Decode(payload, &ev); err != nil {
		s.report(fmt.Errorf("hqtt: decode event on %s: %w", topic, err))
		return
	}
	if ev.Type == "" {
		if rest, ok := strings.CutPrefix(topic, s.cfg.Prefix+"/event/"); ok {
			ev.Type = rest
		}
	}

	s.eventsMu.RLock()
	fn := s.events[ev.Type]
	s.eventsMu.RUnlock()
	if fn == nil {
		s.log.Debug("hqtt: no handler for event", "type", ev.Type, "topic", topic)
		return
	}

	defer func() {
		if r := recover(); r != nil {
			s.report(fmt.Errorf("hqtt: event handler panic on %q: %v", ev.Type, r))
		}
	}()
	fn(ev)
}

// encodeResponse serialises a response, or returns nil bytes when there is
// nothing to send.
func (s *Server) encodeResponse(resp *Response) ([]byte, error) {
	if resp == nil {
		return nil, nil
	}
	wire, err := s.cfg.Codec.Encode(resp)
	if err != nil {
		return nil, fmt.Errorf("encode response: %w", err)
	}
	return wire, nil
}

// serve rebuilds the HTTP request, runs the handler and captures the response.
// A nil return means nothing must be published.
func (s *Server) serve(env *Request) *Response {
	reject := func(status int, format string, args ...any) *Response {
		reason := fmt.Sprintf(format, args...)
		s.log.Warn("hqtt: request rejected",
			"id", env.ID, "method", env.Method, "path", env.Path, "reason", reason)
		return &Response{ID: env.ID, Status: status, Error: reason}
	}

	if len(env.Body) > s.cfg.MaxBody {
		return reject(http.StatusRequestEntityTooLarge,
			"body of %d bytes exceeds the %d byte limit", len(env.Body), s.cfg.MaxBody)
	}

	ctx := withRequestID(context.Background(), env.ID)
	if env.DeadlineUnixMilli > 0 {
		deadline := time.UnixMilli(env.DeadlineUnixMilli)
		// Running a handler whose answer nobody is waiting for is how stale
		// requests become duplicate side effects after a reconnect.
		if !time.Now().Before(deadline) {
			return reject(http.StatusGatewayTimeout, "deadline passed before the request could be handled")
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}

	req, err := s.buildRequest(ctx, env)
	if err != nil {
		return reject(http.StatusBadRequest, "cannot rebuild the request: %v", err)
	}

	if s.sem != nil {
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		case <-ctx.Done():
			return reject(http.StatusGatewayTimeout, "server busy: %v", ctx.Err())
		}
	}

	w := newBufferedWriter()
	s.runHandler(req, w)

	status, hdr, body, flushes, aborted := w.result()
	if aborted {
		return nil
	}
	if flushes > 0 {
		s.log.Debug("hqtt: handler flushed a buffered response",
			"id", env.ID, "flushes", flushes)
	}
	if len(body) > s.cfg.MaxBody {
		return reject(http.StatusInternalServerError,
			"response body of %d bytes exceeds the %d byte limit", len(body), s.cfg.MaxBody)
	}

	switch {
	case status == http.StatusNoContent || status == http.StatusNotModified:
		hdr.Del("Content-Length")
		body = nil
	case len(body) == 0:
		hdr.Del("Content-Length")
	default:
		hdr.Set("Content-Length", strconv.Itoa(len(body)))
	}
	hdr.Del("Transfer-Encoding")

	return &Response{ID: env.ID, Status: status, Headers: hdr, Body: body}
}

// runHandler calls the wrapped handler, converting a panic into a 500 the way
// net/http would have, and honouring http.ErrAbortHandler by sending nothing.
func (s *Server) runHandler(req *http.Request, w *bufferedWriter) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		if err, ok := r.(error); ok && errors.Is(err, http.ErrAbortHandler) {
			w.abort()
			return
		}
		s.report(fmt.Errorf("hqtt: handler panic on %s %s: %v", req.Method, req.URL.Path, r))
		w.reset()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"handler panic"}`))
	}()

	s.cfg.Handler.ServeHTTP(w, req)
}

// buildRequest rebuilds an *http.Request from an envelope.
func (s *Server) buildRequest(ctx context.Context, env *Request) (*http.Request, error) {
	if env.Method == "" {
		return nil, errors.New("missing method")
	}

	path := env.Path
	if path == "" && env.RawPath != "" {
		decoded, err := url.PathUnescape(env.RawPath)
		if err != nil {
			return nil, fmt.Errorf("unescape raw path %q: %w", env.RawPath, err)
		}
		path = decoded
	}
	if path == "" {
		return nil, errors.New("missing path")
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	scheme := env.Scheme
	if scheme == "" {
		scheme = s.cfg.Scheme
	}
	host := env.Host
	if host == "" {
		host = "hqtt.local"
	}

	target := &url.URL{
		Scheme:   scheme,
		Host:     host,
		Path:     path,
		RawQuery: env.Query,
	}
	// Keep the encoded form only when it agrees with the decoded path; a
	// mismatched pair would let a sender route one path and serve another.
	if env.RawPath != "" {
		if decoded, err := url.PathUnescape(env.RawPath); err == nil && decoded == path {
			target.RawPath = env.RawPath
		}
	}

	hdr := make(http.Header, len(env.Headers))
	for k, values := range env.Headers {
		for _, v := range values {
			hdr.Add(k, v)
		}
	}
	stripHopByHop(hdr)
	// The bridge compresses the envelope, never the HTTP body: a handler that
	// gzipped its output would hand the caller bytes nobody decompresses.
	hdr.Del("Accept-Encoding")

	var body io.ReadCloser = http.NoBody
	if len(env.Body) > 0 {
		body = io.NopCloser(bytes.NewReader(env.Body))
	}

	remote := env.RemoteAddr
	if remote == "" {
		remote = s.cfg.RemoteAddr
	}

	req := &http.Request{
		Method:        env.Method,
		URL:           target,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        hdr,
		Body:          body,
		ContentLength: int64(len(env.Body)),
		Host:          host,
		RemoteAddr:    remote,
		// RequestURI must stay empty for a client-side request; handlers that
		// log it read URL.RequestURI() instead.
		RequestURI: "",
		TLS:        &tls.ConnectionState{},
	}
	return req.WithContext(ctx), nil
}

func (s *Server) report(err error) {
	if err == nil {
		return
	}
	if s.cfg.OnError != nil {
		s.cfg.OnError(err)
		return
	}
	s.log.Warn("hqtt: server", "err", err)
}

// hopByHopHeaders are connection-scoped and meaningless once a request is
// rebuilt from a message.
var hopByHopHeaders = []string{
	"Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Proxy-Connection",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
	"Content-Length",
}

func stripHopByHop(hdr http.Header) {
	// Headers named by Connection are hop-by-hop too.
	for _, value := range hdr.Values("Connection") {
		for _, name := range strings.Split(value, ",") {
			if name = strings.TrimSpace(name); name != "" {
				hdr.Del(name)
			}
		}
	}
	for _, name := range hopByHopHeaders {
		hdr.Del(name)
	}
}
