package hqtt

import "context"

// requestIDKey carries the bridge's request ID in a handler's request context.
type requestIDKey struct{}

// RequestID returns the bridge request ID of the exchange a handler is serving,
// or "" when the request did not arrive through the bridge.
//
// It is the same value the requester logged, which is what makes one call
// traceable across two processes and a broker.
func RequestID(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// withRequestID attaches the request ID to ctx.
func withRequestID(ctx context.Context, id string) context.Context {
	if id == "" {
		return ctx
	}
	return context.WithValue(ctx, requestIDKey{}, id)
}
