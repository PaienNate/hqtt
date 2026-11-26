// Package testbroker is an in-process MQTT broker good enough to test, benchmark and
// demo a bridge: real topic filter semantics, no network, no Docker.
//
// It is not a general purpose broker. It ignores sessions, retained messages,
// will messages and keepalives, and QoS only affects duplicate count (see
// SetDeliveries), which is exactly the surface hqtt relies on.
package testbroker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PaienNate/hqtt/mqttclient"
)

// ErrClosed is returned by a broker that has been closed.
var ErrClosed = errors.New("testbroker: broker closed")

// Broker is an in-process broker. It implements mqttclient.Client, so both ends
// of a bridge in the same process can share one value.
type Broker struct {
	mu         sync.RWMutex
	subs       []*subscription
	closed     bool
	latency    time.Duration
	deliveries int

	published atomic.Int64
	bytes     atomic.Int64
}

type subscription struct {
	filter string
	qos    mqttclient.QoS
	fn     mqttclient.Handler
	active atomic.Bool
}

// NewBroker returns an empty broker.
func NewBroker() *Broker {
	return &Broker{}
}

// SetLatency makes delivery wait before invoking a handler, to emulate a
// broker hop. It only affects messages published after the call.
func (b *Broker) SetLatency(d time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.latency = d
}

// SetDeliveries sets how many times each matching subscription receives a
// message, with 1 (the default) meaning once. Values above 1 emulate the
// at-least-once duplicate delivery of QoS 1, which is how the bridge's
// idempotency is tested.
func (b *Broker) SetDeliveries(n int) {
	if n < 1 {
		n = 1
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.deliveries = n
}

// Stats reports how many messages the broker has forwarded and how many payload
// bytes they carried. Compressed payloads make the second number much smaller
// than the raw bodies, which is how the demo shows the effect of the envelope
// codec.
func (b *Broker) Stats() (messages int, payloadBytes int) {
	return int(b.published.Load()), int(b.bytes.Load())
}

// Close stops the broker. Subscriptions become silent and further Publish calls
// return ErrClosed.
func (b *Broker) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	for _, s := range b.subs {
		s.active.Store(false)
	}
	b.subs = nil
}

// Publish implements mqttclient.Publisher.
func (b *Broker) Publish(ctx context.Context, topic string, qos mqttclient.QoS, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	var targets []*subscription
	for _, s := range b.subs {
		if s.active.Load() && MatchFilter(s.filter, topic) {
			targets = append(targets, s)
		}
	}
	deliveries := b.deliveries
	if deliveries < 1 {
		deliveries = 1
	}
	latency := b.latency
	b.published.Add(1)
	b.bytes.Add(int64(len(payload)))
	b.mu.Unlock()

	for _, s := range targets {
		for i := 0; i < deliveries; i++ {
			// Copy per delivery: a real broker serialises the payload once
			// per outgoing message and handlers may keep it.
			msg := mqttclient.Message{Topic: topic, Payload: append([]byte(nil), payload...)}
			go func(fn mqttclient.Handler, active *atomic.Bool) {
				if latency > 0 {
					time.Sleep(latency)
				}
				if !active.Load() {
					return
				}
				fn(msg)
			}(s.fn, &s.active)
		}
	}
	return nil
}

// Subscribe implements mqttclient.Subscriber.
func (b *Broker) Subscribe(ctx context.Context, filter string, qos mqttclient.QoS, fn mqttclient.Handler) (mqttclient.UnsubscribeFunc, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if fn == nil {
		return nil, errors.New("testbroker: nil handler")
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	s := &subscription{filter: filter, qos: qos, fn: fn}
	s.active.Store(true)
	b.subs = append(b.subs, s)

	var once sync.Once
	return func() {
		once.Do(func() {
			s.active.Store(false)
			b.mu.Lock()
			defer b.mu.Unlock()
			for i, cur := range b.subs {
				if cur == s {
					b.subs = append(b.subs[:i], b.subs[i+1:]...)
					break
				}
			}
		})
	}, nil
}

// Subscribers reports the number of live subscriptions, which tests use to
// assert that Close unsubscribed.
func (b *Broker) Subscribers() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	n := 0
	for _, s := range b.subs {
		if s.active.Load() {
			n++
		}
	}
	return n
}

// MatchFilter reports whether topic matches an MQTT topic filter. "+" matches
// exactly one level, "#" matches the remaining levels including none ("a/#"
// matches "a").
func MatchFilter(filter, topic string) bool {
	f := strings.Split(filter, "/")
	t := strings.Split(topic, "/")
	for i, level := range f {
		switch level {
		case "#":
			// '#' is only valid as the last level and swallows the rest.
			return i == len(f)-1
		case "+":
			if i >= len(t) {
				return false
			}
		default:
			if i >= len(t) || t[i] != level {
				return false
			}
		}
	}
	return len(f) == len(t)
}
