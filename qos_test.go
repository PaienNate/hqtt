package hqtt_test

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PaienNate/hqtt"
	"github.com/PaienNate/hqtt/internal/testbroker"
	"github.com/PaienNate/hqtt/mqttclient"
)

// qosProbe records the QoS of every publish and subscribe the bridge performs.
// The test then asserts what the adapter was actually handed, rather than what
// some constant happens to say.
type qosProbe struct {
	*testbroker.Broker
	mu    sync.Mutex
	calls map[string][]mqttclient.QoS
}

func newQoSProbe() *qosProbe {
	return &qosProbe{
		Broker: testbroker.NewBroker(),
		calls:  make(map[string][]mqttclient.QoS),
	}
}

func (p *qosProbe) record(op, topic string, q mqttclient.QoS) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Every exchange gets a fresh request ID on the response topic; normalise it
	// so the key stays stable across calls.
	if op == "pub" && strings.HasPrefix(topic, "q/resp/gw/") {
		topic = "q/resp/gw/{id}"
	}
	key := op + " " + topic
	p.calls[key] = append(p.calls[key], q)
}

func (p *qosProbe) Publish(ctx context.Context, topic string, q mqttclient.QoS, data []byte) error {
	p.record("pub", topic, q)
	return p.Broker.Publish(ctx, topic, q, data)
}

func (p *qosProbe) Subscribe(ctx context.Context, filter string, q mqttclient.QoS, fn mqttclient.Handler) (mqttclient.UnsubscribeFunc, error) {
	p.record("sub", filter, q)
	return p.Broker.Subscribe(ctx, filter, q, fn)
}

// TestFixedQoS1 pushes one request and one event through the bridge and checks
// all six MQTT operations: three subscriptions and three publications, each at
// QoS 1.
//
// The level is fixed by design rather than configurable, so a failure here means
// the delivery guarantee itself changed. It also pins that an event produces no
// response — only the request/response pair does.
func TestFixedQoS1(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	probe := newQoSProbe()
	defer probe.Close()

	server, err := hqtt.NewServer(probe, hqtt.ServerConfig{
		Prefix:  "q",
		Handler: http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	delivered := make(chan struct{}, 1)
	if err := server.OnEvent("alarm", func(hqtt.Event) { delivered <- struct{}{} }); err != nil {
		t.Fatal(err)
	}
	if err := server.Start(ctx); err != nil {
		t.Fatal(err)
	}

	transport, err := hqtt.NewTransport(probe, hqtt.TransportConfig{
		Prefix: "q",
		Inbox:  "gw",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	if err := transport.Start(ctx); err != nil {
		t.Fatal(err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://device/ping", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	if err := transport.PublishEvent(ctx, "alarm", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-delivered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	probe.mu.Lock()
	defer probe.mu.Unlock()

	// Exactly six operations: anything else means an extra publish (a stray
	// response for the event) or a missing subscription.
	if len(probe.calls) != 6 {
		t.Errorf("unexpected broker calls: %v", probe.calls)
	}

	want := []string{
		"sub q/req/#",
		"sub q/event/#",
		"sub q/resp/gw/#",
		"pub q/req/GET/%2Fping",
		"pub q/resp/gw/{id}",
		"pub q/event/alarm",
	}
	for _, key := range want {
		got := probe.calls[key]
		if len(got) != 1 || got[0] != mqttclient.AtLeastOnce {
			t.Errorf("%s: QoS %v, want [qos1]", key, got)
		}
	}
}
