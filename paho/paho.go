// Package paho adapts eclipse/paho.mqtt.golang to mqttclient.Client.
//
// The host still owns the connection: it builds and connects the paho client,
// sets its reconnect and session options, and closes it. This package only
// translates the two methods hqtt needs, so nothing about dialling,
// keepalive or resubscription hides in here.
package paho

import (
	"context"
	"errors"
	"fmt"
	"sync"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/PaienNate/hqtt/mqttclient"
)

// Client adapts a connected paho client to mqttclient.Client.
type Client struct {
	c pahomqtt.Client
}

// Wrap returns an adapter around an already connected paho client.
func Wrap(c pahomqtt.Client) *Client {
	return &Client{c: c}
}

// Publish implements mqttclient.Publisher.
//
// Waiting for the token means waiting for the broker's acknowledgement, which is
// what QoS 1 promises. A cancelled ctx stops the wait, not the message: paho may
// still deliver it, which is exactly why callers must not treat a timeout as
// "the peer did not act".
func (p *Client) Publish(ctx context.Context, topic string, qos mqttclient.QoS, payload []byte) error {
	if p == nil || p.c == nil {
		return errors.New("paho: nil client")
	}
	return wait(ctx, p.c.Publish(topic, byte(qos), false, payload), "publish "+topic)
}

// Subscribe implements mqttclient.Subscriber.
//
// It fails when the broker grants a lower QoS than requested or refuses the
// filter, because a silently downgraded subscription is how a bridge ends up
// promising QoS 1 it does not have.
func (p *Client) Subscribe(ctx context.Context, filter string, qos mqttclient.QoS, fn mqttclient.Handler) (mqttclient.UnsubscribeFunc, error) {
	if p == nil || p.c == nil {
		return nil, errors.New("paho: nil client")
	}
	if fn == nil {
		return nil, errors.New("paho: nil handler")
	}

	tok := p.c.Subscribe(filter, byte(qos), func(_ pahomqtt.Client, m pahomqtt.Message) {
		// paho reuses its read buffer as soon as this callback returns, so the
		// payload is copied before it leaves this goroutine.
		fn(mqttclient.Message{Topic: m.Topic(), Payload: append([]byte(nil), m.Payload()...)})
	})
	if err := wait(ctx, tok, "subscribe "+filter); err != nil {
		return nil, err
	}

	if st, ok := tok.(*pahomqtt.SubscribeToken); ok {
		for grantedTopic, granted := range st.Result() {
			if granted > byte(mqttclient.ExactlyOnce) {
				return nil, fmt.Errorf("paho: broker refused subscription %q (code %#x)", grantedTopic, granted)
			}
			if granted < byte(qos) {
				return nil, fmt.Errorf("paho: broker granted QoS %d for %q, wanted %d", granted, grantedTopic, qos)
			}
		}
	}

	var once sync.Once
	return func() { once.Do(func() { p.c.Unsubscribe(filter).Wait() }) }, nil
}

// wait blocks until the paho token settles or ctx is done.
func wait(ctx context.Context, tok pahomqtt.Token, what string) error {
	select {
	case <-tok.Done():
		if err := tok.Error(); err != nil {
			return fmt.Errorf("paho: %s: %w", what, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("paho: %s: %w", what, ctx.Err())
	}
}
