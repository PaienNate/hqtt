package hqtt_test

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/PaienNate/hqtt"
)

// mapper answers with the path the handler was routed to, which is how the
// escaped-path test checks that %2F and %2B survive the topic encoding.
func mapper() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.URL.Path)
	})
}

func TestCodecRoundTrip(t *testing.T) {
	bodies := map[string][]byte{
		"empty": nil,
		"small": []byte(`{"ok":true}`),
		"binary": func() []byte {
			b := make([]byte, 256)
			for i := range b {
				b[i] = byte(i)
			}
			return b
		}(),
		"incompressible": func() []byte {
			b := make([]byte, 4096)
			x := uint32(2463534242)
			for i := range b {
				x ^= x << 13
				x ^= x >> 17
				x ^= x << 5
				b[i] = byte(x)
			}
			return b
		}(),
		"large text": bytes.Repeat([]byte("the quick brown fox "), 2000),
	}

	jsonCodec := hqtt.JSONCodec{}
	zstdCodec, err := hqtt.NewZstdCodec(0, 0)
	if err != nil {
		t.Fatalf("NewZstdCodec: %v", err)
	}

	for name, body := range bodies {
		env := &hqtt.Response{ID: "id-" + name, Status: 200, Body: body}

		t.Run(name+"/json", func(t *testing.T) {
			wire, err := jsonCodec.Encode(env)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			if !bytes.HasPrefix(wire, []byte("HQJ1")) {
				t.Fatalf("framing = %q, want HQJ1", wire[:4])
			}
			var got hqtt.Response
			if err := jsonCodec.Decode(wire, &got); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if got.ID != env.ID || !bytes.Equal(got.Body, env.Body) {
				t.Fatalf("round trip changed the envelope")
			}
		})

		t.Run(name+"/zstd", func(t *testing.T) {
			wire, err := zstdCodec.Encode(env)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			var got hqtt.Response
			if err := zstdCodec.Decode(wire, &got); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if got.ID != env.ID || !bytes.Equal(got.Body, env.Body) {
				t.Fatalf("round trip changed the envelope")
			}
		})
	}
}

func TestCodecCompressesOnlyWhenWorthIt(t *testing.T) {
	codec, err := hqtt.NewZstdCodec(0, 0) // 512 byte threshold
	if err != nil {
		t.Fatalf("NewZstdCodec: %v", err)
	}

	small, err := codec.Encode(&hqtt.Response{ID: "a", Status: 200, Body: []byte("tiny")})
	if err != nil {
		t.Fatalf("encode small: %v", err)
	}
	if !bytes.HasPrefix(small, []byte("HQJ1")) {
		t.Fatalf("small envelope framing = %q, want uncompressed HQJ1", small[:4])
	}

	large, err := codec.Encode(&hqtt.Response{ID: "b", Status: 200, Body: bytes.Repeat([]byte("x"), 4096)})
	if err != nil {
		t.Fatalf("encode large: %v", err)
	}
	if !bytes.HasPrefix(large, []byte("HQZ1")) {
		t.Fatalf("large envelope framing = %q, want compressed HQZ1", large[:4])
	}
	if len(large) >= 4096 {
		t.Fatalf("compressed envelope is %d bytes, no better than raw", len(large))
	}
}

func TestCodecMismatch(t *testing.T) {
	jsonCodec := hqtt.JSONCodec{}
	zstdCodec, err := hqtt.NewZstdCodec(0, 0)
	if err != nil {
		t.Fatalf("NewZstdCodec: %v", err)
	}

	bigEnoughToCompress, err := zstdCodec.Encode(&hqtt.Response{ID: "x", Body: bytes.Repeat([]byte("y"), 4096)})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	var out hqtt.Response
	if err := jsonCodec.Decode(bigEnoughToCompress, &out); !errors.Is(err, hqtt.ErrCodecMismatch) {
		t.Fatalf("error = %v, want ErrCodecMismatch", err)
	}

	if err := zstdCodec.Decode([]byte("not-a-frame"), &out); !errors.Is(err, hqtt.ErrCodecMismatch) {
		t.Fatalf("error = %v, want ErrCodecMismatch", err)
	}
}

func TestCodecRejectsOversizedEnvelope(t *testing.T) {
	encoder, err := hqtt.NewZstdCodec(0, 0)
	if err != nil {
		t.Fatalf("NewZstdCodec: %v", err)
	}
	// The same limit doubled as a decompression bound: the encoder writes a
	// frame the capped decoder must refuse rather than expand.
	decoder, err := hqtt.NewZstdCodec(0, 1024)
	if err != nil {
		t.Fatalf("NewZstdCodec: %v", err)
	}

	wire, err := encoder.Encode(&hqtt.Response{ID: "big", Body: bytes.Repeat([]byte("z"), 64<<10)})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	var out hqtt.Response
	err = decoder.Decode(wire, &out)
	if err == nil {
		t.Fatal("decoded an envelope past the MaxDecoded limit")
	}
	if !strings.Contains(err.Error(), "limit") {
		t.Fatalf("error = %v, want a size limit error", err)
	}
}

func TestTopicLayout(t *testing.T) {
	const prefix = "tenant-a/bridge"

	cases := []struct {
		path string
		want string
	}{
		{"/api/v1/notify", "tenant-a/bridge/req/POST/%2Fapi%2Fv1%2Fnotify"},
		{"/", "tenant-a/bridge/req/POST/%2F"},
		{"/a+b", "tenant-a/bridge/req/POST/%2Fa%2Bb"}, // '+' is a wildcard in a topic level
		{"/path/with/slashes", "tenant-a/bridge/req/POST/%2Fpath%2Fwith%2Fslashes"},
	}
	for _, c := range cases {
		if got := hqtt.RequestTopic(prefix, "post", c.path); got != c.want {
			t.Errorf("RequestTopic(%q) = %q, want %q", c.path, got, c.want)
		}
	}

	if got := hqtt.RequestFilter(prefix); got != "tenant-a/bridge/req/#" {
		t.Errorf("RequestFilter = %q", got)
	}
	if got := hqtt.ResponseTopic(prefix, "gw-1", "id-1"); got != "tenant-a/bridge/resp/gw-1/id-1" {
		t.Errorf("ResponseTopic = %q", got)
	}
	if got := hqtt.ResponseFilter(prefix, "gw-1"); got != "tenant-a/bridge/resp/gw-1/#" {
		t.Errorf("ResponseFilter = %q", got)
	}
	if got := hqtt.EventTopic(prefix, "alarm"); got != "tenant-a/bridge/event/alarm" {
		t.Errorf("EventTopic = %q", got)
	}
}

func TestEscapedPathRoundTrip(t *testing.T) {
	// A client builds a request whose path arrives percent-encoded; the bridge
	// must deliver the decoded path to the mux and keep routing honest.
	bridge := newTestBridge(t, mapper(), nil)

	resp, body := bridge.do(t, "GET", "/a%20b/c%2Bd", nil, nil)
	if resp.StatusCode != 200 || string(body) != "/a b/c+d" {
		t.Fatalf("status = %d body = %q; want the decoded path", resp.StatusCode, body)
	}
}
