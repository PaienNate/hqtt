package hqtt

import (
	"fmt"
	"net/url"
	"strings"
)

// DefaultPrefix is the topic root used when a config leaves Prefix empty.
const DefaultPrefix = "hqtt"

// Topic layout:
//
//	{prefix}/req/{METHOD}/{escaped-path}   gateway -> server
//	{prefix}/resp/{inbox}/{reqID}          server  -> gateway
//	{prefix}/event/{type}                  either direction, fire and forget
//
// A request topic carries method and path so that anyone watching the broker can
// route and meter traffic without decoding payloads. The envelope carries them
// too and is authoritative; the topic is transport metadata.
//
// Responses go to one inbox topic per gateway process, subscribed once, and are
// demultiplexed by reqID in the envelope. Subscribing per request would add a
// SUBSCRIBE and an UNSUBSCRIBE round trip to every single call, which costs more
// than the call itself.

// RequestTopic is the topic a request for method and path is published to.
func RequestTopic(prefix, method, path string) string {
	return prefix + "/req/" + strings.ToUpper(method) + "/" + escapeTopicPath(path)
}

// RequestFilter is the one filter the server subscribes to.
func RequestFilter(prefix string) string {
	return prefix + "/req/#"
}

// ResponseTopic is where the server publishes the answer to id for inbox.
func ResponseTopic(prefix, inbox, id string) string {
	return prefix + "/resp/" + inbox + "/" + id
}

// ResponseFilter is the filter a gateway subscribes to once at start-up.
func ResponseFilter(prefix, inbox string) string {
	return prefix + "/resp/" + inbox + "/#"
}

// EventTopic is where fire-and-forget events of one type go.
func EventTopic(prefix, eventType string) string {
	return prefix + "/event/" + eventType
}

// EventFilter is the filter the server subscribes to once at start-up.
func EventFilter(prefix string) string {
	return prefix + "/event/#"
}

// escapeTopicPath turns a request path into exactly one MQTT topic level.
//
// url.PathEscape leaves "+" alone, but "+" is a wildcard in a topic level, so it
// is escaped afterwards. "#" and every other reserved byte is already escaped by
// PathEscape.
func escapeTopicPath(path string) string {
	return strings.ReplaceAll(url.PathEscape(path), "+", "%2B")
}

// unescapeTopicPath reverses escapeTopicPath.
func unescapeTopicPath(level string) (string, error) {
	p, err := url.PathUnescape(level)
	if err != nil {
		return "", fmt.Errorf("hqtt: unescape topic path %q: %w", level, err)
	}
	return p, nil
}

// normalizePrefix trims a topic root and rejects wildcards in it, because a
// prefix that matches more than its own traffic would bridge unrelated systems.
func normalizePrefix(prefix string) (string, error) {
	p := strings.Trim(strings.TrimSpace(prefix), "/")
	if p == "" {
		return DefaultPrefix, nil
	}
	if strings.ContainsAny(p, "+#") {
		return "", fmt.Errorf("hqtt: prefix %q must not contain the MQTT wildcards '+' or '#'", prefix)
	}
	return p, nil
}

// validateSegment checks a value that must occupy exactly one topic level.
func validateSegment(name, value string) error {
	switch {
	case value == "":
		return fmt.Errorf("hqtt: %s is empty", name)
	case strings.ContainsAny(value, "/+#"):
		return fmt.Errorf("hqtt: %s %q must be a single topic level without '/', '+' or '#'", name, value)
	}
	return nil
}
