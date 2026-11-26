// Package mqttclient is the leaf interface package hqtt is written
// against.
//
// The bridge never dials a broker, never reconnects and never manages
// sessions: a host builds an MQTT client with whatever library it already uses,
// adapts it to these two interfaces and hands it over. Keeping the surface this
// small is also what makes the bridge testable without a broker — see package
// mem for an in-process implementation.
package mqttclient

import "context"

// QoS is an MQTT quality-of-service level.
type QoS byte

const (
	// AtMostOnce is QoS 0: fire and forget, a message may be lost.
	AtMostOnce QoS = 0
	// AtLeastOnce is QoS 1: at least one delivery, duplicates are possible.
	AtLeastOnce QoS = 1
	// ExactlyOnce is QoS 2: exactly one delivery, at the cost of an extra
	// round trip.
	ExactlyOnce QoS = 2
)

// String implements fmt.Stringer.
func (q QoS) String() string {
	switch q {
	case AtMostOnce:
		return "qos0"
	case AtLeastOnce:
		return "qos1"
	case ExactlyOnce:
		return "qos2"
	}
	return "qos-invalid"
}

// Message is one received PUBLISH.
type Message struct {
	// Topic is the topic the message arrived on, never empty.
	Topic string
	// Payload is the message body. The slice is owned by the caller of the
	// Handler and may be reused after it returns, so a Handler that keeps it
	// must copy it.
	Payload []byte
}

// Handler receives every message matching a subscription filter. Adapters call
// it on their own reader goroutine, so it must not block; hqtt copies the
// payload and hands the work to its own goroutine before doing anything else.
type Handler func(Message)

// UnsubscribeFunc stops a subscription. Calling it more than once does
// nothing.
type UnsubscribeFunc func()

// Publisher publishes to a topic.
type Publisher interface {
	Publish(ctx context.Context, topic string, qos QoS, payload []byte) error
}

// Subscriber subscribes to a topic filter; "+" matches one level and "#"
// matches the rest of the topic.
type Subscriber interface {
	Subscribe(ctx context.Context, filter string, qos QoS, fn Handler) (UnsubscribeFunc, error)
}

// Client is a publisher and a subscriber, which is what both ends of the
// bridge need.
type Client interface {
	Publisher
	Subscriber
}
