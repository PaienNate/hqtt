package hqtt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PaienNate/hqtt/internal/testbroker"
	"github.com/PaienNate/hqtt/mqttclient"
)

// TestPrefixRouting pins what "prefix selects the service" means: two servers
// with different prefixes serve the same HTTP path, and a client reaches exactly
// one of them. A prefix nobody serves gets no answer at all.
func TestPrefixRouting(t *testing.T) {
	broker := testbroker.NewBroker()
	defer broker.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	prefixes := []string{"device/a", "device/b"}
	var calls [2]atomic.Int32

	for i, prefix := range prefixes {
		// Each handler answers with its own prefix, so a reply identifies the
		// server that produced it.
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls[i].Add(1)
			_ = json.NewEncoder(w).Encode(prefix + r.URL.Path)
		})
		server, err := Serve(ctx, broker, prefix, handler)
		if err != nil {
			t.Fatal(err)
		}
		defer server.Close()
	}

	for _, prefix := range prefixes {
		client, err := OpenClient(ctx, broker, prefix)
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()

		var got string
		if err := client.GetJSON(ctx, "/status", &got); err != nil {
			t.Fatalf("%s: %v", prefix, err)
		}
		if want := prefix + "/status"; got != want {
			t.Fatalf("%s: answered %q, want %q", prefix, got, want)
		}
	}

	// A prefix with no server must stay silent, not fall back to another one.
	orphan, err := OpenClient(ctx, broker, "missing")
	if err != nil {
		t.Fatal(err)
	}
	defer orphan.Close()

	short, stop := context.WithTimeout(ctx, 40*time.Millisecond)
	defer stop()
	if err := orphan.GetJSON(short, "/status", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unserved prefix answered: %v", err)
	}

	for i := range calls {
		if n := calls[i].Load(); n != 1 {
			t.Fatalf("%s handled %d requests, want 1", prefixes[i], n)
		}
	}
}

// TestConcurrentInboxCorrelation is the delivery-accounting test: 32 calls are in
// flight across two inboxes, with a test broker that decides the order responses
// arrive in.
//
// It asserts that a response only ever completes the call it belongs to, that
// cancelling one call does not disturb the others, and that a late or duplicated
// response is dropped instead of waking a different call.
func TestConcurrentInboxCorrelation(t *testing.T) {
	const calls = 32

	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()

	broker := testbroker.NewBroker()
	defer broker.Close()
	codec := JSONCodec{}

	// Stand in for the server: capture request envelopes, answer them by hand.
	incoming := make(chan []byte, calls)
	unsub, err := broker.Subscribe(ctx, RequestFilter("t"), mqttclient.AtLeastOnce,
		func(m mqttclient.Message) { incoming <- m.Payload })
	if err != nil {
		t.Fatal(err)
	}
	defer unsub()

	// Two gateways, one call alternating between them, so responses have to be
	// routed by inbox as well as by request ID.
	var transports [2]*Transport
	for i := range transports {
		tr, err := NewTransport(broker, TransportConfig{
			Prefix: "t",
			Inbox:  fmt.Sprintf("gw%d", i),
			Codec:  codec,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := tr.Start(ctx); err != nil {
			t.Fatal(err)
		}
		transports[i] = tr
		defer tr.Close()
	}

	type outcome struct {
		body   string
		status int
		err    error
	}
	var results [calls]chan outcome
	var requests [calls]Request

	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()

	for i := range results {
		callCtx := ctx
		if i == 0 {
			callCtx = firstCtx // the one call that gets cancelled
		}
		req, err := http.NewRequestWithContext(callCtx, http.MethodGet,
			fmt.Sprintf("http://device/%d", i), nil)
		if err != nil {
			t.Fatal(err)
		}

		results[i] = make(chan outcome, 1)
		go func() {
			resp, err := transports[i%2].RoundTrip(req)
			if err != nil {
				results[i] <- outcome{err: err}
				return
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			results[i] <- outcome{string(body), resp.StatusCode, err}
		}()

		// Wait for the envelope so the call is provably in flight before the
		// next one starts.
		select {
		case data := <-incoming:
			if err := codec.Decode(data, &requests[i]); err != nil {
				t.Fatal(err)
			}
			if requests[i].Inbox != transports[i%2].Inbox() {
				t.Fatalf("call %d was published to inbox %q, want %q",
					i, requests[i].Inbox, transports[i%2].Inbox())
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	await := func(i int) outcome {
		t.Helper()
		select {
		case got := <-results[i]:
			return got
		case <-ctx.Done():
			t.Fatalf("call %d never settled: %v", i, ctx.Err())
			return outcome{}
		}
	}
	respond := func(i int) {
		t.Helper()
		req := requests[i]
		// The status encodes the call index so a mis-routed response is visible
		// rather than merely "some 200".
		wire, err := codec.Encode(Response{
			ID:     req.ID,
			Status: 200 + i%2,
			Body:   []byte(req.Path),
		})
		if err != nil {
			t.Fatal(err)
		}
		topic := ResponseTopic("t", req.Inbox, req.ID)
		if err := broker.Publish(ctx, topic, mqttclient.AtLeastOnce, wire); err != nil {
			t.Fatal(err)
		}
	}

	// The cancelled call settles as cancelled; a response that arrives afterwards
	// has nobody to wake.
	cancelFirst()
	if got := await(0); !errors.Is(got.err, context.Canceled) {
		t.Fatalf("cancelled call = %+v, want context.Canceled", got)
	}
	respond(0)

	// Answer everything else in reverse order, each twice: the first response
	// completes the call, the duplicate must be discarded.
	for i := calls - 1; i > 0; i-- {
		respond(i)
		got := await(i)
		if got.err != nil || got.status != 200+i%2 || got.body != "/"+strconv.Itoa(i) {
			t.Fatalf("call %d got %+v, want status %d body %q", i, got, 200+i%2, "/"+strconv.Itoa(i))
		}
		respond(i) // duplicate
	}

	// Nothing may be left waiting: a leaked entry would mean a future response
	// could still be delivered into a dead call.
	for _, tr := range transports {
		tr.pending.Range(func(key, _ any) bool {
			t.Errorf("%s retained a pending call %v", tr.Inbox(), key)
			return false
		})
	}
}
