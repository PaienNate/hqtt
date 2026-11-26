package hqtt_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/PaienNate/hqtt"
	"github.com/PaienNate/hqtt/internal/testbroker"
	"github.com/PaienNate/hqtt/mqttclient"
	"github.com/gin-gonic/gin"
)

type refuseSubscription struct {
	*testbroker.Broker
	err error
}

func (b refuseSubscription) Subscribe(ctx context.Context, filter string, q mqttclient.QoS, fn mqttclient.Handler) (mqttclient.UnsubscribeFunc, error) {
	if strings.HasSuffix(filter, "/event/#") || strings.Contains(filter, "/resp/") {
		return nil, b.err
	}
	return b.Broker.Subscribe(ctx, filter, q, fn)
}

func TestConvenienceLifecycle(t *testing.T) {
	b := testbroker.NewBroker()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	fail := errors.New("subscription denied")
	broken := refuseSubscription{b, fail}
	if s, err := hqtt.Serve(ctx, broken, "s", http.NewServeMux()); s != nil || !errors.Is(err, fail) {
		t.Fatalf("server rollback: %v %v", s, err)
	}
	if c, err := hqtt.OpenClient(ctx, broken, "s"); c != nil || !errors.Is(err, fail) {
		t.Fatalf("client start: %v %v", c, err)
	}
	if n := b.Subscribers(); n != 0 {
		t.Fatalf("subscriptions after failure: %d", n)
	}
	engine := gin.New()
	engine.GET("/ready", func(c *gin.Context) { c.Status(201) })
	start, done := context.WithCancel(ctx)
	defer done()
	s, err := hqtt.Serve(start, b, "s", engine)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := hqtt.OpenClient(start, b, "s")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	done()
	if c.HTTP() != c.HTTP() {
		t.Fatal("HTTP returned a new client")
	}
	req, err := http.NewRequestWithContext(ctx, "GET", "http://device/ready", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.HTTP().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 201 {
		t.Fatal(resp.Status)
	}
	for i := 0; i < 2; i++ {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if n := b.Subscribers(); n != 0 {
		t.Fatalf("subscriptions after close: %d", n)
	}
	if err := b.Publish(ctx, "host/traffic", mqttclient.AtLeastOnce, nil); err != nil {
		t.Fatal(err)
	}
}
