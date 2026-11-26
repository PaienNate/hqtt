package hqtt_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PaienNate/hqtt"
	"github.com/PaienNate/hqtt/internal/testbroker"
	"github.com/PaienNate/hqtt/mqttclient"
)

const (
	testPrefix = "test"
	testInbox  = "gw-test"
)

// bridgeOpts lets a test adjust either end before construction.
type bridgeOpts struct {
	server    hqtt.ServerConfig
	transport hqtt.TransportConfig
	broker    *testbroker.Broker
}

type testBridge struct {
	broker  *testbroker.Broker
	server  *hqtt.Server
	tr      *hqtt.Transport
	client  *http.Client
	handler http.Handler
}

// newTestBridge wires a handler to an http.Client through the in-process broker.
func newTestBridge(t *testing.T, handler http.Handler, tune func(*bridgeOpts)) *testBridge {
	t.Helper()

	broker := testbroker.NewBroker()
	t.Cleanup(broker.Close)

	opts := &bridgeOpts{server: hqtt.ServerConfig{Prefix: testPrefix, Handler: handler},
		transport: hqtt.TransportConfig{Prefix: testPrefix, Inbox: testInbox, Timeout: 5 * time.Second},
		broker:    broker}
	if tune != nil {
		tune(opts)
	}

	server, err := hqtt.NewServer(broker, opts.server)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("server.Start: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })

	transport, err := hqtt.NewTransport(broker, opts.transport)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	if err := transport.Start(context.Background()); err != nil {
		t.Fatalf("transport.Start: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	return &testBridge{
		broker:  broker,
		server:  server,
		tr:      transport,
		client:  &http.Client{Transport: transport},
		handler: handler,
	}
}

func (b *testBridge) do(t *testing.T, method, path string, body []byte, hdr map[string]string) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, "https://bridge.local"+path, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := b.client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, got
}

func TestRoundTripMatrix(t *testing.T) {
	allBytes := make([]byte, 256)
	for i := range allBytes {
		allBytes[i] = byte(i)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/json", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Custom", "one")
		w.Header().Add("X-Custom", "two")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/empty", func(w http.ResponseWriter, _ *http.Request) {})
	mux.HandleFunc("/nocontent", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/notmodified", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotModified)
	})
	mux.HandleFunc("/cookies", func(w http.ResponseWriter, _ *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: "a", Value: "1"})
		http.SetCookie(w, &http.Cookie{Name: "b", Value: "2"})
	})
	mux.HandleFunc("/binary", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(allBytes)
	})
	mux.HandleFunc("/boom", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/json", http.StatusFound)
	})

	bridge := newTestBridge(t, mux, nil)

	t.Run("json", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/json", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		if string(body) != `{"ok":true}` {
			t.Fatalf("body = %q", body)
		}
		if got := resp.Header.Get("Content-Type"); got != "application/json" {
			t.Fatalf("content-type = %q", got)
		}
		if got := resp.Header.Values("X-Custom"); len(got) != 2 || got[0] != "one" || got[1] != "two" {
			t.Fatalf("repeated header lost: %v", got)
		}
	})

	t.Run("empty body", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/empty", nil, nil)
		if resp.StatusCode != http.StatusOK || len(body) != 0 {
			t.Fatalf("status = %d body = %q", resp.StatusCode, body)
		}
		if resp.ContentLength != 0 {
			t.Fatalf("ContentLength = %d, want 0", resp.ContentLength)
		}
	})

	t.Run("204", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodDelete, "/nocontent", nil, nil)
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Fatalf("204 carried a body: %q", body)
		}
	})

	t.Run("304", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/notmodified", nil, nil)
		if resp.StatusCode != http.StatusNotModified {
			t.Fatalf("status = %d, want 304", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Fatalf("304 carried a body: %q", body)
		}
	})

	t.Run("repeated set-cookie", func(t *testing.T) {
		resp, _ := bridge.do(t, http.MethodGet, "/cookies", nil, nil)
		cookies := resp.Cookies()
		if len(cookies) != 2 {
			t.Fatalf("got %d cookies, want 2: %v", len(cookies), resp.Header.Values("Set-Cookie"))
		}
	})

	t.Run("binary body", func(t *testing.T) {
		_, body := bridge.do(t, http.MethodGet, "/binary", nil, nil)
		if !bytes.Equal(body, allBytes) {
			t.Fatalf("binary body corrupted: got %d bytes, want %d", len(body), len(allBytes))
		}
	})

	t.Run("500", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/boom", nil, nil)
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", resp.StatusCode)
		}
		if !strings.Contains(string(body), "boom") {
			t.Fatalf("body = %q", body)
		}
	})

	t.Run("follows redirect", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/redirect", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200 after redirect", resp.StatusCode)
		}
		if string(body) != `{"ok":true}` {
			t.Fatalf("body = %q", body)
		}
	})

	t.Run("404 from the mux", func(t *testing.T) {
		resp, body := bridge.do(t, http.MethodGet, "/nope", nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", resp.StatusCode)
		}
		if len(body) == 0 {
			t.Fatal("404 body is empty")
		}
	})
}

// echoPayload is what the reconstruction handler answers with.
type echoPayload struct {
	Method     string              `json:"method"`
	Path       string              `json:"path"`
	RawQuery   string              `json:"raw_query"`
	Host       string              `json:"host"`
	Scheme     string              `json:"scheme"`
	RemoteAddr string              `json:"remote_addr"`
	RequestID  string              `json:"request_id"`
	Auth       string              `json:"auth"`
	Headers    map[string][]string `json:"headers"`
	Body       string              `json:"body"`
}

func TestRequestReconstruction(t *testing.T) {
	var seenContentLength atomic.Int64

	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/notify", func(w http.ResponseWriter, r *http.Request) {
		seenContentLength.Store(r.ContentLength)
		body, _ := io.ReadAll(r.Body)
		payload := echoPayload{
			Method:     r.Method,
			Path:       r.URL.Path,
			RawQuery:   r.URL.RawQuery,
			Host:       r.Host,
			Scheme:     r.URL.Scheme,
			RemoteAddr: r.RemoteAddr,
			RequestID:  hqtt.RequestID(r.Context()),
			Auth:       r.Header.Get("Authorization"),
			Headers:    r.Header,
			Body:       string(body),
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	})

	bridge := newTestBridge(t, mux, nil)

	body := []byte(`{"msg":"hello 世界"}`)
	resp, raw := bridge.do(t, http.MethodPost, "/api/v1/notify?b=2&a=1", body, map[string]string{
		"Authorization":   "Bearer token-123",
		"Content-Type":    "application/json",
		"Accept-Encoding": "gzip",
	})

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}

	var echo echoPayload
	if err := json.Unmarshal(raw, &echo); err != nil {
		t.Fatalf("decode echo: %v (%s)", err, raw)
	}

	checks := []struct {
		name string
		got  string
		want string
	}{
		{"method", echo.Method, http.MethodPost},
		{"path", echo.Path, "/api/v1/notify"},
		{"raw query", echo.RawQuery, "b=2&a=1"},
		{"scheme", echo.Scheme, "https"},
		{"host", echo.Host, "bridge.local"},
		{"authorization", echo.Auth, "Bearer token-123"},
		{"body", echo.Body, string(body)},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %q, want %q", c.name, c.got, c.want)
		}
	}

	if echo.RequestID == "" {
		t.Error("handler saw no request ID in its context")
	}
	if echo.RemoteAddr == "" {
		t.Error("handler saw an empty RemoteAddr; gin's ClientIP would fall over")
	}
	if got := seenContentLength.Load(); got != int64(len(body)) {
		t.Errorf("ContentLength = %d, want %d", got, len(body))
	}
	if _, ok := echo.Headers["Accept-Encoding"]; ok {
		t.Error("Accept-Encoding reached the handler; the bridge never compresses a body")
	}
	if got := echo.Headers["Content-Type"]; len(got) != 1 || got[0] != "application/json" {
		t.Errorf("Content-Type = %v", got)
	}
}

func TestBodyTooLarge(t *testing.T) {
	bridge := newTestBridge(t, http.NotFoundHandler(), func(o *bridgeOpts) {
		o.transport.MaxBody = 64
	})

	req, err := http.NewRequest(http.MethodPost, "https://bridge.local/big", bytes.NewReader(make([]byte, 128)))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := bridge.client.Do(req)
	if err == nil {
		resp.Body.Close()
		t.Fatalf("expected an error, got status %d", resp.StatusCode)
	}
	if !errors.Is(err, hqtt.ErrBodyTooLarge) {
		t.Fatalf("error = %v, want ErrBodyTooLarge", err)
	}
}

func TestIdempotentInFlightDuplicates(t *testing.T) {
	var calls atomic.Int64

	mux := http.NewServeMux()
	mux.HandleFunc("/pay", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		// Keep the handler busy so both duplicate deliveries overlap.
		time.Sleep(80 * time.Millisecond)
		_, _ = w.Write([]byte("charged"))
	})

	bridge := newTestBridge(t, mux, func(o *bridgeOpts) {
		o.server.IdempotencyTTL = time.Minute
	})
	// The broker hands every matching subscription two copies, like QoS 1
	// retransmission.
	bridge.broker.SetDeliveries(2)

	resp, body := bridge.do(t, http.MethodPost, "/pay", []byte("{}"), nil)
	if resp.StatusCode != http.StatusOK || string(body) != "charged" {
		t.Fatalf("status = %d body = %q", resp.StatusCode, body)
	}
	// Give the duplicate delivery time to finish before asserting.
	time.Sleep(200 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler ran %d times, want 1: duplicate delivery was not coalesced", got)
	}
}

func TestIdempotentLateDuplicateUsesCache(t *testing.T) {
	var calls atomic.Int64

	mux := http.NewServeMux()
	mux.HandleFunc("/notify", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte("done"))
	})

	// A JSON codec lets the test publish a hand-made envelope.
	bridge := newTestBridge(t, mux, func(o *bridgeOpts) {
		o.server.Codec = hqtt.JSONCodec{}
		o.server.IdempotencyTTL = time.Minute
	})

	codec := hqtt.JSONCodec{}
	inbox := "gw-raw"
	responses := make(chan hqtt.Response, 2)
	unsub, err := bridge.broker.Subscribe(context.Background(), hqtt.ResponseFilter(testPrefix, inbox),
		mqttclient.AtLeastOnce, func(msg mqttclient.Message) {
			var resp hqtt.Response
			if err := codec.Decode(msg.Payload, &resp); err != nil {
				return
			}
			responses <- resp
		})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer unsub()

	publish := func() {
		t.Helper()
		env := hqtt.Request{
			ID:                "fixed-id",
			Inbox:             inbox,
			Method:            http.MethodPost,
			Path:              "/notify",
			Headers:           map[string][]string{"Content-Type": {"application/json"}},
			Body:              []byte(`{"n":1}`),
			DeadlineUnixMilli: time.Now().Add(5 * time.Second).UnixMilli(),
		}
		wire, err := codec.Encode(&env)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if err := bridge.broker.Publish(context.Background(),
			hqtt.RequestTopic(testPrefix, http.MethodPost, "/notify"), mqttclient.AtLeastOnce, wire); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	publish()
	if resp := <-responses; resp.Status != http.StatusOK || string(resp.Body) != "done" {
		t.Fatalf("first response: status = %d body = %q", resp.Status, resp.Body)
	}

	// A retransmit after the exchange settled must be answered from the cache.
	publish()
	if resp := <-responses; resp.Status != http.StatusOK || string(resp.Body) != "done" {
		t.Fatalf("second response: status = %d body = %q", resp.Status, resp.Body)
	}

	if got := calls.Load(); got != 1 {
		t.Fatalf("handler ran %d times, want 1", got)
	}
}

func TestExpiredRequestIsNotExecuted(t *testing.T) {
	var calls atomic.Int64

	mux := http.NewServeMux()
	mux.HandleFunc("/late", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte("ran"))
	})

	bridge := newTestBridge(t, mux, func(o *bridgeOpts) {
		o.server.Codec = hqtt.JSONCodec{}
	})

	codec := hqtt.JSONCodec{}
	responses := make(chan hqtt.Response, 1)
	unsub, err := bridge.broker.Subscribe(context.Background(), hqtt.ResponseFilter(testPrefix, "gw-late"),
		mqttclient.AtLeastOnce, func(msg mqttclient.Message) {
			var resp hqtt.Response
			if err := codec.Decode(msg.Payload, &resp); err != nil {
				return
			}
			responses <- resp
		})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer unsub()

	env := hqtt.Request{
		ID:                "stale-id",
		Inbox:             "gw-late",
		Method:            http.MethodPost,
		Path:              "/late",
		DeadlineUnixMilli: time.Now().Add(-time.Minute).UnixMilli(),
	}
	wire, err := codec.Encode(&env)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if err := bridge.broker.Publish(context.Background(),
		hqtt.RequestTopic(testPrefix, http.MethodPost, "/late"), mqttclient.AtLeastOnce, wire); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case resp := <-responses:
		if resp.Status != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504", resp.Status)
		}
		if resp.Error == "" {
			t.Fatal("rejection carried no reason")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no response for the expired request")
	}

	if got := calls.Load(); got != 0 {
		t.Fatalf("handler ran %d times for an expired request, want 0", got)
	}
}

func TestTimeout(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})

	bridge := newTestBridge(t, handler, func(o *bridgeOpts) {
		o.transport.Timeout = 150 * time.Millisecond
	})

	start := time.Now()
	_, err := bridge.client.Get("https://bridge.local/slow")
	if err == nil {
		t.Fatal("expected a timeout error")
	}
	if !errors.Is(err, hqtt.ErrTimeout) {
		t.Fatalf("error = %v, want ErrTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("timeout took %s, want about 150ms", elapsed)
	}
}

func TestContextCancellation(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})

	bridge := newTestBridge(t, handler, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://bridge.local/slow", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bridge.client.Do(req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
}

func TestPanickingHandlerBecomes500(t *testing.T) {
	handler := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("business logic blew up")
	})

	bridge := newTestBridge(t, handler, nil)

	resp, body := bridge.do(t, http.MethodGet, "/panic", nil, nil)
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", resp.StatusCode)
	}
	if !strings.Contains(string(body), "handler panic") {
		t.Fatalf("body = %q", body)
	}
}

func TestAbortedHandlerSendsNothing(t *testing.T) {
	handler := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	})

	bridge := newTestBridge(t, handler, func(o *bridgeOpts) {
		o.transport.Timeout = 200 * time.Millisecond
	})

	// net/http aborts without answering, so the caller sees a timeout rather
	// than a fabricated response.
	if _, err := bridge.client.Get("https://bridge.local/abort"); !errors.Is(err, hqtt.ErrTimeout) {
		t.Fatalf("error = %v, want ErrTimeout", err)
	}
}

func TestEnvelopeCompression(t *testing.T) {
	payload := bytes.Repeat([]byte("abcdefgh"), 4096) // 32 KiB of compressible text

	mux := http.NewServeMux()
	mux.HandleFunc("/big", func(w http.ResponseWriter, r *http.Request) {
		got, _ := io.ReadAll(r.Body)
		_, _ = w.Write(got)
	})

	bridge := newTestBridge(t, mux, nil)

	resp, body := bridge.do(t, http.MethodPost, "/big", payload, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if !bytes.Equal(body, payload) {
		t.Fatalf("round trip changed the body: got %d bytes, want %d", len(body), len(payload))
	}

	_, wireBytes := bridge.broker.Stats()
	rawBytes := 2 * len(payload) // the request and the echo
	if wireBytes >= rawBytes {
		t.Fatalf("broker carried %d bytes for %d raw bytes; the envelope was not compressed", wireBytes, rawBytes)
	}
	t.Logf("32 KiB request+response travelled as %d bytes (%.1f%% of raw)", wireBytes, float64(wireBytes)*100/float64(rawBytes))
}

func TestEvents(t *testing.T) {
	type alarm struct {
		Level string `json:"level"`
		Text  string `json:"text"`
	}

	received := make(chan alarm, 1)
	bridge := newTestBridge(t, http.NotFoundHandler(), nil)

	if err := bridge.server.OnEvent("alarm", func(ev hqtt.Event) {
		var payload alarm
		if err := ev.Bind(&payload); err != nil {
			t.Errorf("bind event: %v", err)
			return
		}
		received <- payload
	}); err != nil {
		t.Fatalf("OnEvent: %v", err)
	}

	if err := bridge.tr.PublishEvent(context.Background(), "alarm", alarm{Level: "high", Text: "disk full"}); err != nil {
		t.Fatalf("PublishEvent: %v", err)
	}

	select {
	case got := <-received:
		if got.Level != "high" || got.Text != "disk full" {
			t.Fatalf("event payload = %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("event never arrived")
	}
}

func TestConcurrentRequests(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_, _ = w.Write(body)
	})

	bridge := newTestBridge(t, mux, nil)

	const workers, each = 16, 4
	var wg sync.WaitGroup
	errs := make(chan error, workers*each)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				body := []byte(fmt.Sprintf(`{"worker":%d,"i":%d}`, worker, i))
				req, err := http.NewRequest(http.MethodPost, "https://bridge.local/echo", bytes.NewReader(body))
				if err != nil {
					errs <- err
					return
				}
				resp, err := bridge.client.Do(req)
				if err != nil {
					errs <- err
					return
				}
				got, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil {
					errs <- err
					return
				}
				if !bytes.Equal(got, body) {
					errs <- fmt.Errorf("worker %d: body = %q, want %q", worker, got, body)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestCloseUnsubscribes(t *testing.T) {
	bridge := newTestBridge(t, http.NotFoundHandler(), nil)

	before := bridge.broker.Subscribers()
	if before < 3 { // server req + server event + transport inbox
		t.Fatalf("subscribers = %d, want at least 3", before)
	}

	if err := bridge.tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := bridge.broker.Subscribers(); got != before-1 {
		t.Fatalf("subscribers = %d after Close, want %d", got, before-1)
	}

	req, err := http.NewRequest(http.MethodGet, "https://bridge.local/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bridge.client.Do(req); !errors.Is(err, hqtt.ErrNotStarted) {
		t.Fatalf("error = %v, want ErrNotStarted", err)
	}
}

// TestMatchesPlainHTTPServer is the fidelity test that matters most: the same
// mux answers the same requests with the same status, body and Location, whether
// it is reached over TCP or over the bridge. It deliberately compares against
// net/http instead of hardcoding expectations, so it keeps holding across Go
// versions that change mux behaviour (the trailing-slash redirect of pre-1.22
// disappeared, for one).
func TestMatchesPlainHTTPServer(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/a/b", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Handler", "ab")
		_, _ = w.Write([]byte("ab"))
	})
	mux.HandleFunc("/sub/", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("sub"))
	})

	plain := httptest.NewServer(mux)
	defer plain.Close()

	bridge := newTestBridge(t, mux, nil)

	// Redirects are not followed: the test compares the raw answer.
	rawClient := func(transport http.RoundTripper) *http.Client {
		return &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	directClient := rawClient(plain.Client().Transport)
	bridgeClient := rawClient(bridge.tr)

	grab := func(t *testing.T, client *http.Client, url, method string) (int, string, string) {
		t.Helper()
		req, err := http.NewRequest(method, url, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, url, err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		return resp.StatusCode, string(body), resp.Header.Get("Location")
	}

	cases := []struct{ method, path string }{
		{http.MethodGet, "/a/b"},
		{http.MethodGet, "/a/b/"},
		{http.MethodGet, "/sub"},
		{http.MethodGet, "/sub/"},
		{http.MethodGet, "/nope"},
		{http.MethodPost, "/a/b"},
	}

	for _, c := range cases {
		t.Run(c.method+" "+c.path, func(t *testing.T) {
			wantStatus, wantBody, wantLocation := grab(t, directClient, plain.URL+c.path, c.method)
			gotStatus, gotBody, gotLocation := grab(t, bridgeClient, "https://bridge.local"+c.path, c.method)

			if gotStatus != wantStatus {
				t.Errorf("status = %d, plain HTTP gives %d", gotStatus, wantStatus)
			}
			if gotBody != wantBody {
				t.Errorf("body = %q, plain HTTP gives %q", gotBody, wantBody)
			}
			if gotLocation != wantLocation {
				t.Errorf("Location = %q, plain HTTP gives %q", gotLocation, wantLocation)
			}
		})
	}
}
func BenchmarkRoundTrip(b *testing.B) {
	mux := http.NewServeMux()
	mux.HandleFunc("/ping", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"pong":true}`))
	})

	broker := testbroker.NewBroker()
	defer broker.Close()

	server, err := hqtt.NewServer(broker, hqtt.ServerConfig{Prefix: testPrefix, Handler: mux})
	if err != nil {
		b.Fatal(err)
	}
	if err := server.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	defer server.Close()

	transport, err := hqtt.NewTransport(broker, hqtt.TransportConfig{
		Prefix: testPrefix, Inbox: testInbox, Timeout: 5 * time.Second,
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := transport.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	defer transport.Close()

	client := &http.Client{Transport: transport}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Get("https://bridge.local/ping")
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

func BenchmarkCodec(b *testing.B) {
	codec, err := hqtt.NewZstdCodec(0, 0)
	if err != nil {
		b.Fatal(err)
	}
	env := &hqtt.Response{
		ID:      "abc",
		Status:  200,
		Headers: map[string][]string{"Content-Type": {"application/json"}},
		Body:    bytes.Repeat([]byte(`{"key":"value"}`), 64), // ~1 KiB
	}
	wire, err := codec.Encode(env)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("1 KiB envelope: %d bytes on the wire", len(wire))

	b.ReportAllocs()
	b.Run("encode", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := codec.Encode(env); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decode", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var out hqtt.Response
			if err := codec.Decode(wire, &out); err != nil {
				b.Fatal(err)
			}
		}
	})
}
