package hqtt

import (
	"bufio"
	"bytes"
	"net"
	"net/http"
	"sync"
)

// bufferedWriter is the http.ResponseWriter handed to the wrapped handler.
//
// Everything is buffered because an MQTT payload is one packet: there is nowhere
// to stream to. It also implements the optional interfaces frameworks type
// assert for. That is not cosmetic — gin 1.9 and earlier assert Flush, Hijack
// and CloseNotify without an ok check, so a bare http.ResponseWriter panics the
// moment a handler streams. gin 1.10 and later check first, but implementing
// them keeps the bridge version-proof either way.
type bufferedWriter struct {
	mu          sync.Mutex
	hdr         http.Header
	status      int
	body        bytes.Buffer
	wroteHeader bool
	flushes     int
	aborted     bool
}

func newBufferedWriter() *bufferedWriter {
	return &bufferedWriter{hdr: make(http.Header), status: http.StatusOK}
}

// Header implements http.ResponseWriter.
func (w *bufferedWriter) Header() http.Header {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.hdr
}

// WriteHeader implements http.ResponseWriter.
func (w *bufferedWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writeHeaderLocked(code)
}

func (w *bufferedWriter) writeHeaderLocked(code int) {
	if code < 100 || code > 999 {
		// net/http panics here; a bridge must not take the process down for a
		// handler bug, so the status is ignored and the panic is reported.
		return
	}
	if w.wroteHeader {
		// Also what net/http does: the first status wins.
		return
	}
	w.wroteHeader = true
	w.status = code
}

// Write implements http.ResponseWriter.
func (w *bufferedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.wroteHeader {
		w.writeHeaderLocked(http.StatusOK)
	}
	return w.body.Write(p)
}

// WriteString lets handlers and frameworks skip a copy.
func (w *bufferedWriter) WriteString(s string) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.wroteHeader {
		w.writeHeaderLocked(http.StatusOK)
	}
	return w.body.WriteString(s)
}

// Flush implements http.Flusher as a no-op: the response leaves as one packet
// when the handler returns, so there is nothing to push out early.
func (w *bufferedWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.flushes++
	if !w.wroteHeader {
		w.writeHeaderLocked(http.StatusOK)
	}
}

// Hijack implements http.Hijacker. A hijacked connection cannot cross an MQTT
// topic, so protocol upgrades fail fast instead of appearing to work.
func (w *bufferedWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return nil, nil, http.ErrNotSupported
}

// CloseNotify implements the deprecated http.CloseNotifier. It returns a
// channel that never fires; cancellation surfaces through the request context
// instead.
func (w *bufferedWriter) CloseNotify() <-chan bool {
	return make(chan bool)
}

// Push implements http.Pusher. HTTP/2 server push has no meaning here.
func (w *bufferedWriter) Push(string, *http.PushOptions) error {
	return http.ErrNotSupported
}

// abort marks the response as abandoned, mirroring a handler that panics with
// http.ErrAbortHandler: net/http drops the connection without answering, and
// here the caller is left to time out rather than sent a fabricated reply.
func (w *bufferedWriter) abort() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.aborted = true
}

// reset discards whatever the failed handler wrote so the recovery path can
// answer with a clean 500.
func (w *bufferedWriter) reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.body.Reset()
	w.hdr = make(http.Header)
	w.status = http.StatusOK
	w.wroteHeader = false
}

// result reports what the handler produced. Headers are a deep copy, so a
// handler that keeps mutating its http.Header after returning cannot race with
// serialisation.
func (w *bufferedWriter) result() (status int, hdr http.Header, body []byte, flushes int, aborted bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	hdr = make(http.Header, len(w.hdr))
	for k, vs := range w.hdr {
		hdr[k] = append([]string(nil), vs...)
	}
	body = append([]byte(nil), w.body.Bytes()...)
	return w.status, hdr, body, w.flushes, w.aborted
}
