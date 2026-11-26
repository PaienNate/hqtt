package hqtt

import (
	"context"
	"net/http"

	"github.com/PaienNate/hqtt/mqttclient"
)

// Serve starts serving h under prefix and returns after its subscriptions are
// ready. Close the returned Server to unsubscribe, not to disconnect broker.
// For custom configuration or event registration before start, use NewServer.
func Serve(ctx context.Context, broker mqttclient.Client, prefix string, h http.Handler) (*Server, error) {
	s, err := NewServer(broker, ServerConfig{Prefix: prefix, Handler: h})
	if err != nil {
		return nil, err
	}
	if err := s.Start(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// Client is a reusable HTTP client for one MQTT service prefix.
type Client struct {
	transport *Transport
	http      *http.Client
}

// OpenClient subscribes a private reply inbox before returning. ctx is for
// startup only. Use NewTransport for a stable inbox or non-default settings.
func OpenClient(ctx context.Context, broker mqttclient.Client, prefix string) (*Client, error) {
	t, err := NewTransport(broker, TransportConfig{Prefix: prefix})
	if err != nil {
		return nil, err
	}
	if err := t.Start(ctx); err != nil {
		return nil, err
	}
	return &Client{transport: t, http: &http.Client{Transport: t}}, nil
}

// HTTP returns the same standard client used by the JSON helpers.
func (c *Client) HTTP() *http.Client { return c.http }

// Close unsubscribes the inbox without closing the host's MQTT connection.
func (c *Client) Close() error { return c.transport.Close() }
