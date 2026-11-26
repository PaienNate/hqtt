package hqtt

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"

	"github.com/klauspost/compress/zstd"
)

// ErrCodecMismatch reports a payload this codec cannot read, which in practice
// means the two ends are configured differently. It is deliberately distinct
// from a JSON error so a rollout with one side upgraded fails with an obvious
// message instead of "invalid character '\x28' looking for beginning of value".
var ErrCodecMismatch = errors.New("hqtt: payload codec mismatch")

// Codec turns envelopes into MQTT payload bytes and back. Implementations are
// called from many goroutines and must be safe for concurrent use.
//
// Compression lives here, on the whole envelope, and never in the HTTP layer:
// the bridge has no HTTP transport left to negotiate Content-Encoding on, and a
// handler that gzips its own body would hand the caller bytes nobody
// decompresses.
type Codec interface {
	Encode(v any) ([]byte, error)
	Decode(data []byte, v any) error
}

// Payload framing. The four byte magic lets the receiver tell a compressed
// envelope from an uncompressed one (and from a payload produced by a different
// codec) before it tries to decompress anything.
var (
	magicJSON = []byte("HQJ1")
	magicZstd = []byte("HQZ1")
)

const (
	defaultMinCompress = 512
	defaultMaxDecoded  = 8 << 20 // 8 MiB
	// minimumDecoderMemory is the smallest window zstd.WithDecoderMaxMemory
	// accepts.
	minimumDecoderMemory = 1 << 20
)

// ZstdCodec is the default codec: JSON, compressed with zstd for envelopes at
// or above MinSize.
//
// Small envelopes are stored as plain JSON on purpose — a zstd frame costs a
// dozen bytes, so compressing a 200 byte response makes it bigger.
type ZstdCodec struct {
	// MinSize is the smallest JSON envelope worth compressing. Zero means 512.
	MinSize int
	// MaxDecoded caps the decompressed envelope size, which doubles as the
	// defence against a decompression bomb. Zero means 8 MiB.
	MaxDecoded int

	enc *zstd.Encoder
	dec *zstd.Decoder
}

// NewZstdCodec returns a zstd codec. Zero or negative arguments select the
// defaults (512 byte threshold, 8 MiB cap).
func NewZstdCodec(minSize, maxDecoded int) (*ZstdCodec, error) {
	c := &ZstdCodec{MinSize: minSize, MaxDecoded: maxDecoded}
	if c.MinSize <= 0 {
		c.MinSize = defaultMinCompress
	}
	if c.MaxDecoded <= 0 {
		c.MaxDecoded = defaultMaxDecoded
	}

	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1),
	)
	if err != nil {
		return nil, fmt.Errorf("hqtt: zstd encoder: %w", err)
	}
	c.enc = enc

	mem := uint64(c.MaxDecoded)
	if mem < minimumDecoderMemory {
		mem = minimumDecoderMemory
	}
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(runtime.GOMAXPROCS(0)),
		zstd.WithDecoderMaxMemory(mem),
	)
	if err != nil {
		enc.Close()
		return nil, fmt.Errorf("hqtt: zstd decoder: %w", err)
	}
	c.dec = dec
	return c, nil
}

// Encode implements Codec.
func (c *ZstdCodec) Encode(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("hqtt: marshal envelope: %w", err)
	}
	if len(raw) < c.MinSize {
		out := make([]byte, len(magicJSON)+len(raw))
		copy(out, magicJSON)
		copy(out[len(magicJSON):], raw)
		return out, nil
	}
	// Headroom for incompressible input: a frame adds a little over the input
	// size, and EncodeAll allocates an internal buffer when dst is too small.
	out := make([]byte, len(magicZstd), len(magicZstd)+len(raw)+len(raw)/64)
	copy(out, magicZstd)
	return c.enc.EncodeAll(raw, out), nil
}

// Decode implements Codec.
func (c *ZstdCodec) Decode(data []byte, v any) error {
	if len(data) < len(magicJSON) {
		return fmt.Errorf("%w: %d byte payload is too short", ErrCodecMismatch, len(data))
	}
	switch {
	case bytes.HasPrefix(data, magicJSON):
		return c.unmarshal(data[len(magicJSON):], v)
	case bytes.HasPrefix(data, magicZstd):
		raw, err := c.dec.DecodeAll(data[len(magicZstd):], nil)
		if err != nil {
			return fmt.Errorf("hqtt: zstd decode: %w", err)
		}
		return c.unmarshal(raw, v)
	default:
		return fmt.Errorf("%w: unknown framing %q (both ends must use the same Codec)",
			ErrCodecMismatch, string(data[:len(magicJSON)]))
	}
}

func (c *ZstdCodec) unmarshal(raw []byte, v any) error {
	if c.MaxDecoded > 0 && len(raw) > c.MaxDecoded {
		return fmt.Errorf("hqtt: envelope of %d bytes exceeds the %d byte limit", len(raw), c.MaxDecoded)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return fmt.Errorf("hqtt: unmarshal envelope: %w", err)
	}
	return nil
}

// JSONCodec is the uncompressed codec. It is the readable choice when payloads
// need to be inspected on the wire, and the safe floor of a staged rollout: it
// still refuses zstd payloads rather than guessing, so a half-upgraded pair
// fails loudly.
type JSONCodec struct{}

// Encode implements Codec.
func (JSONCodec) Encode(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("hqtt: marshal envelope: %w", err)
	}
	out := make([]byte, len(magicJSON)+len(raw))
	copy(out, magicJSON)
	copy(out[len(magicJSON):], raw)
	return out, nil
}

// Decode implements Codec.
func (JSONCodec) Decode(data []byte, v any) error {
	if !bytes.HasPrefix(data, magicJSON) {
		return fmt.Errorf("%w: expected %q framing (the peer is probably compressing)", ErrCodecMismatch, string(magicJSON))
	}
	if err := json.Unmarshal(data[len(magicJSON):], v); err != nil {
		return fmt.Errorf("hqtt: unmarshal envelope: %w", err)
	}
	return nil
}
