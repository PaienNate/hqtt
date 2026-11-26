package hqtt

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/PaienNate/hqtt/mqttclient"
)

type publication struct {
	topic   string
	payload []byte
}

// recordingClient is an MQTT client whose subscription callbacks a test can call
// itself, the way paho does: synchronously, from its single reader goroutine.
type recordingClient struct {
	mu       sync.Mutex
	handlers map[string]mqttclient.Handler
	pubs     chan publication
}

func newRecordingClient() *recordingClient {
	return &recordingClient{
		handlers: make(map[string]mqttclient.Handler),
		pubs:     make(chan publication, 16),
	}
}

func (c *recordingClient) Publish(_ context.Context, topic string, _ mqttclient.QoS, payload []byte) error {
	select {
	case c.pubs <- publication{topic: topic, payload: payload}:
	default:
	}
	return nil
}

func (c *recordingClient) Subscribe(_ context.Context, filter string, _ mqttclient.QoS, fn mqttclient.Handler) (mqttclient.UnsubscribeFunc, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers[filter] = fn
	return func() {}, nil
}

func (c *recordingClient) handlerFor(t *testing.T, filter string) mqttclient.Handler {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	fn, ok := c.handlers[filter]
	if !ok {
		t.Fatalf("no subscription for %q", filter)
	}
	return fn
}

// TestDispatchDoesNotBlockTheReader guards the one contract every MQTT adapter
// depends on: the subscription callback must return immediately, because paho
// delivers all messages from a single goroutine. A handler running there would
// stall the whole client — other requests, responses and keepalives included.
func TestDispatchDoesNotBlockTheReader(t *testing.T) {
	release := make(chan struct{})
	blocking := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.WriteHeader(http.StatusOK)
	})
	client := newRecordingClient()
	server := mustStartServer(t, client, blocking)
	defer server.Close()

	if err := server.OnEvent("alarm", func(Event) { <-release }); err != nil {
		t.Fatalf("OnEvent: %v", err)
	}

	reqWire := mustEncode(t, server, &Request{
		ID: "id-1", Inbox: "inbox", Method: http.MethodGet, Path: "/slow",
		DeadlineUnixMilli: time.Now().Add(time.Minute).UnixMilli(),
	})
	evWire := mustEncode(t, server, &Event{ID: "id-2", Type: "alarm"})

	for name, call := range map[string]func(){
		"request": func() {
			fn := client.handlerFor(t, RequestFilter("t"))
			fn(mqttclient.Message{Topic: RequestTopic("t", http.MethodGet, "/slow"), Payload: reqWire})
		},
		"event": func() {
			fn := client.handlerFor(t, EventFilter("t"))
			fn(mqttclient.Message{Topic: EventTopic("t", "alarm"), Payload: evWire})
		},
	} {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			call()
			if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
				t.Fatalf("delivery callback took %s; the handler ran on the reader goroutine", elapsed)
			}
		})
	}

	close(release)
}

// TestPayloadIsCopiedOffTheReaderBuffer covers the other half of the adapter
// contract: paho recycles the read buffer as soon as the callback returns, so a
// bridge that decodes it on another goroutine without copying would read
// whatever arrived next. The race detector reports it, and the reused buffer
// below makes it fail loudly even without -race.
func TestPayloadIsCopiedOffTheReaderBuffer(t *testing.T) {
	client := newRecordingClient()
	server := mustStartServer(t, client, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()

	wire := mustEncode(t, server, &Request{
		ID: "id-1", Inbox: "inbox", Method: http.MethodGet, Path: "/x",
		DeadlineUnixMilli: time.Now().Add(time.Minute).UnixMilli(),
	})

	// One buffer, handed over and then rewritten the way an adapter would.
	buf := make([]byte, len(wire))
	copy(buf, wire)

	fn := client.handlerFor(t, RequestFilter("t"))
	fn(mqttclient.Message{Topic: RequestTopic("t", http.MethodGet, "/x"), Payload: buf})
	for i := range buf {
		buf[i] = 0xEE
	}

	select {
	case pub := <-client.pubs:
		var resp Response
		if err := server.cfg.Codec.Decode(pub.payload, &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.Status != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.Status)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no response was published: the request payload was decoded after the adapter recycled it")
	}
}

func mustStartServer(t *testing.T, client mqttclient.Client, handler http.Handler) *Server {
	t.Helper()
	server, err := NewServer(client, ServerConfig{Prefix: "t", Handler: handler})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return server
}

func mustEncode(t *testing.T, server *Server, v any) []byte {
	t.Helper()
	wire, err := server.cfg.Codec.Encode(v)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return wire
}
