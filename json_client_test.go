package hqtt_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/PaienNate/hqtt"
	"github.com/PaienNate/hqtt/internal/testbroker"
)

// TestConvenienceJSON covers the contract of GetJSON/PostJSON: path and query
// travel untouched, bodies are encoded and decoded, and every failure mode is
// distinguishable by the caller.
func TestConvenienceJSON(t *testing.T) {
	broker := testbroker.NewBroker()
	defer broker.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/a/b":
			// Echo the request URI so the test can prove %2F and repeated query
			// keys survived the round trip.
			_ = json.NewEncoder(w).Encode(r.URL.RequestURI())
		case "/echo":
			if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
				http.Error(w, "wrong method/headers", http.StatusBadRequest)
				return
			}
			_, _ = io.Copy(w, r.Body)
		case "/empty":
			w.WriteHeader(http.StatusNoContent)
		case "/zero":
			w.WriteHeader(http.StatusOK)
		case "/bad":
			fmt.Fprint(w, "not JSON")
		case "/redirect":
			http.Redirect(w, r, "/empty", http.StatusFound)
		default:
			http.Error(w, "missing", http.StatusNotFound)
		}
	})

	server, err := hqtt.Serve(ctx, broker, "test", handler)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	client, err := hqtt.OpenClient(ctx, broker, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	t.Run("path and query survive", func(t *testing.T) {
		const path = "/a%2Fb?k=1&k=2&q=x%2By"
		var got string
		if err := client.GetJSON(ctx, path, &got); err != nil {
			t.Fatalf("GetJSON: %v", err)
		}
		if got != path {
			t.Fatalf("round trip changed the path: %q", got)
		}
	})

	t.Run("post encodes and decodes", func(t *testing.T) {
		in := struct{ Text string }{"hello 世界"}
		var out struct{ Text string }
		if err := client.PostJSON(ctx, "/echo", in, &out); err != nil {
			t.Fatalf("PostJSON: %v", err)
		}
		if in != out {
			t.Fatalf("body changed: sent %+v, got %+v", in, out)
		}
	})

	t.Run("unencodable request is rejected locally", func(t *testing.T) {
		if err := client.PostJSON(ctx, "/echo", make(chan bool), nil); err == nil {
			t.Fatal("a channel was marshalled without error")
		}
	})

	t.Run("empty successes leave out untouched", func(t *testing.T) {
		for _, path := range []string{"/empty", "/zero", "/redirect"} {
			got := "unchanged"
			if err := client.GetJSON(ctx, path, &got); err != nil {
				t.Fatalf("%s: %v", path, err)
			}
			if got != "unchanged" {
				t.Fatalf("%s: decoded into out despite having no body: %q", path, got)
			}
		}
	})

	t.Run("invalid JSON is an error when out is set", func(t *testing.T) {
		if err := client.GetJSON(ctx, "/bad", nil); err != nil {
			t.Fatalf("nil out should discard the body: %v", err)
		}
		var got string
		if err := client.GetJSON(ctx, "/bad", &got); err == nil {
			t.Fatal("invalid JSON was accepted")
		}
	})

	t.Run("non-2xx is an HTTPError and leaves out untouched", func(t *testing.T) {
		got := "unchanged"
		err := client.GetJSON(ctx, "/missing", &got)
		var httpErr *hqtt.HTTPError
		if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusNotFound {
			t.Fatalf("error = %v, want HTTPError 404", err)
		}
		if got != "unchanged" {
			t.Fatalf("error body was decoded into out: %q", got)
		}
	})

	t.Run("only /path?query is accepted", func(t *testing.T) {
		// A host would look like "another service"; a fragment cannot be sent.
		// These must fail locally instead of reaching the broker.
		invalid := []string{"", "ping", "https://elsewhere/", "//elsewhere/ping", "/ping#", "/ping?x=y#z", "/%zz"}
		for _, path := range invalid {
			err := client.GetJSON(ctx, path, nil)
			var httpErr *hqtt.HTTPError
			if err == nil || errors.As(err, &httpErr) {
				t.Errorf("invalid path %q reached the server (%v)", path, err)
			}
		}
	})

	t.Run("cancellation keeps its identity", func(t *testing.T) {
		canceled, stop := context.WithCancel(ctx)
		stop()
		if err := client.GetJSON(canceled, "/echo", nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	})
}

// bodyProbe reports whether the caller closed the response body.
type bodyProbe struct {
	io.Reader
	closed bool
}

func (b *bodyProbe) Close() error {
	b.closed = true
	return nil
}

// stubTransport answers every request with one prepared response.
type stubTransport func(*http.Request) (*http.Response, error)

func (fn stubTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

// TestConvenienceJSONClosesBody checks the promise that the JSON helpers always
// close the body, including on the paths that never read it (nil out, 204, an
// error status).
func TestConvenienceJSONClosesBody(t *testing.T) {
	broker := testbroker.NewBroker()
	defer broker.Close()

	client, err := hqtt.OpenClient(context.Background(), broker, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	for _, status := range []int{http.StatusOK, http.StatusNoContent, http.StatusNotFound} {
		for _, out := range []any{nil, new(string)} {
			probe := &bodyProbe{Reader: strings.NewReader("bad JSON")}
			client.HTTP().Transport = stubTransport(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: status, Body: probe}, nil
			})

			_ = client.GetJSON(context.Background(), "/x", out)

			if !probe.closed {
				t.Fatalf("body left open: status %d, out %T", status, out)
			}
		}
	}
}

// TestConvenienceEvent pins the fire-and-forget path: one message, no response,
// and a closed client refuses to send.
func TestConvenienceEvent(t *testing.T) {
	broker := testbroker.NewBroker()
	defer broker.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	server, err := hqtt.Serve(ctx, broker, "test", http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	events := make(chan hqtt.Event, 1)
	if err := server.OnEvent("alarm", func(ev hqtt.Event) { events <- ev }); err != nil {
		t.Fatal(err)
	}

	client, err := hqtt.OpenClient(ctx, broker, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if err := client.PublishEvent(ctx, "alarm", "hot"); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-events:
		var got string
		if err := ev.Bind(&got); err != nil {
			t.Fatalf("bind: %v", err)
		}
		if got != "hot" {
			t.Fatalf("payload = %q, want hot", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// One publish, and nothing came back: an event never gets a response.
	if messages, _ := broker.Stats(); messages != 1 {
		t.Fatalf("event produced %d messages, want 1", messages)
	}

	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.PublishEvent(ctx, "alarm", nil); !errors.Is(err, hqtt.ErrClosed) {
		t.Fatalf("event after Close = %v, want ErrClosed", err)
	}
}
