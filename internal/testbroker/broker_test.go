package testbroker_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/PaienNate/hqtt/internal/testbroker"
	"github.com/PaienNate/hqtt/mqttclient"
)

func TestMatchFilter(t *testing.T) {
	cases := []struct {
		filter string
		topic  string
		want   bool
	}{
		{"a/b", "a/b", true},
		{"a/b", "a/c", false},
		{"a/b", "a/b/c", false},
		{"a/+", "a/b", true},
		{"a/+", "a/b/c", false},
		{"a/+", "a", false},
		{"a/#", "a", true},
		{"a/#", "a/b/c", true},
		{"#", "a/b", true},
		{"+/+", "a/b", true},
		{"+/+", "a", false},
		// The bridge's own topics.
		{"bridge/req/#", "bridge/req/POST/%2Fapi%2Fv1", true},
		{"bridge/resp/gw-1/#", "bridge/resp/gw-1/abc", true},
		{"bridge/resp/gw-1/#", "bridge/resp/gw-2/abc", false},
	}
	for _, c := range cases {
		if got := testbroker.MatchFilter(c.filter, c.topic); got != c.want {
			t.Errorf("MatchFilter(%q, %q) = %v, want %v", c.filter, c.topic, got, c.want)
		}
	}
}

// collect subscribes and returns a channel of received payloads.
func collect(t *testing.T, b *testbroker.Broker, filter string) (<-chan string, mqttclient.UnsubscribeFunc) {
	t.Helper()
	out := make(chan string, 8)
	unsub, err := b.Subscribe(context.Background(), filter, mqttclient.AtLeastOnce, func(msg mqttclient.Message) {
		out <- string(msg.Payload)
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	return out, unsub
}

func TestPublishSubscribe(t *testing.T) {
	b := testbroker.NewBroker()
	defer b.Close()

	matching, unsub := collect(t, b, "topic/#")
	defer unsub()
	other, unsubOther := collect(t, b, "elsewhere/#")
	defer unsubOther()

	if err := b.Publish(context.Background(), "topic/a", mqttclient.AtLeastOnce, []byte("hello")); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case got := <-matching:
		if got != "hello" {
			t.Fatalf("payload = %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("matching subscriber got nothing")
	}

	select {
	case got := <-other:
		t.Fatalf("non-matching subscriber got %q", got)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestDuplicateDeliveries(t *testing.T) {
	b := testbroker.NewBroker()
	defer b.Close()
	b.SetDeliveries(2)

	var mu sync.Mutex
	count := 0
	unsub, err := b.Subscribe(context.Background(), "t", mqttclient.AtLeastOnce, func(mqttclient.Message) {
		mu.Lock()
		count++
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer unsub()

	if err := b.Publish(context.Background(), "t", mqttclient.AtLeastOnce, []byte("x")); err != nil {
		t.Fatalf("publish: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		got := count
		mu.Unlock()
		if got == 2 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	t.Fatalf("handler ran %d times, want 2", count)
}

func TestUnsubscribeStopsDelivery(t *testing.T) {
	b := testbroker.NewBroker()
	defer b.Close()

	received := make(chan string, 4)
	unsub, err := b.Subscribe(context.Background(), "t", mqttclient.AtLeastOnce, func(msg mqttclient.Message) {
		received <- string(msg.Payload)
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	unsub()
	unsub() // idempotent

	if got := b.Subscribers(); got != 0 {
		t.Fatalf("subscribers = %d, want 0", got)
	}
	if err := b.Publish(context.Background(), "t", mqttclient.AtLeastOnce, []byte("x")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	select {
	case got := <-received:
		t.Fatalf("unsubscribed handler got %q", got)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestStatsAndClose(t *testing.T) {
	b := testbroker.NewBroker()
	unsub, err := b.Subscribe(context.Background(), "t/#", mqttclient.AtLeastOnce, func(mqttclient.Message) {})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	if err := b.Publish(context.Background(), "t/a", mqttclient.AtLeastOnce, []byte("12345")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := b.Publish(context.Background(), "t/b", mqttclient.AtLeastOnce, []byte("67")); err != nil {
		t.Fatalf("publish: %v", err)
	}

	messages, bytes := b.Stats()
	if messages != 2 || bytes != 7 {
		t.Fatalf("stats = (%d, %d), want (2, 7)", messages, bytes)
	}

	b.Close()
	unsub()
	if err := b.Publish(context.Background(), "t/c", mqttclient.AtLeastOnce, nil); err != testbroker.ErrClosed {
		t.Fatalf("error after Close = %v, want ErrClosed", err)
	}
	if _, err := b.Subscribe(context.Background(), "t/#", mqttclient.AtLeastOnce, func(mqttclient.Message) {}); err != testbroker.ErrClosed {
		t.Fatalf("subscribe after Close = %v, want ErrClosed", err)
	}
}

func TestPublishHonoursContext(t *testing.T) {
	b := testbroker.NewBroker()
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := b.Publish(ctx, "t", mqttclient.AtLeastOnce, nil); err == nil {
		t.Fatal("expected a context error")
	}
}
