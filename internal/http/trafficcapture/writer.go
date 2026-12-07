package trafficcapture

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

// responseWriter is the response writer capture hands the handler. It records
// the final status, and whether the handler took the connection (Hijack) or
// turned on full duplex (EnableFullDuplex): after either, the request body is
// no longer capture's to read. It has no Unwrap, so every way to the writer
// underneath -- a type assertion, http.ResponseController -- goes through it
// and is seen; in its place it carries the http.ResponseController methods
// itself, and wrapResponseWriter gives it the optional interfaces the writer
// underneath has, and only those.
type responseWriter struct {
	w          http.ResponseWriter
	status     atomic.Int32
	hijacked   atomic.Bool
	fullDuplex atomic.Bool
}

// wrapResponseWriter wraps w for capture, returning the writer to hand the
// handler and the record of what it did. The writer offers what w offers of
// http.Flusher, http.Hijacker, io.ReaderFrom and http.Pusher, in the
// combinations net/http's own writers have: HTTP/1 flushes, hijacks and
// copies from a reader; HTTP/2 flushes and pushes.
func wrapResponseWriter(w http.ResponseWriter) (http.ResponseWriter, *responseWriter) {
	base := &responseWriter{w: w}
	_, flusher := w.(http.Flusher)
	_, hijacker := w.(http.Hijacker)
	_, readerFrom := w.(io.ReaderFrom)
	_, pusher := w.(http.Pusher)
	switch {
	case flusher && hijacker && readerFrom:
		return &http1ResponseWriter{flushingResponseWriter{base}}, base
	case flusher && pusher:
		return &http2ResponseWriter{flushingResponseWriter{base}}, base
	case flusher:
		return &flushingResponseWriter{base}, base
	}
	return base, base
}

// Status is the final status the handler sent, 0 when it sent none.
func (rw *responseWriter) Status() int { return int(rw.status.Load()) }

// keepsBody reports whether the request body is still the server's to read:
// the handler neither took the connection nor read and wrote at once.
func (rw *responseWriter) keepsBody() bool {
	return !rw.hijacked.Load() && !rw.fullDuplex.Load()
}

func (rw *responseWriter) Header() http.Header { return rw.w.Header() }

// WriteHeader records the first final status: an informational one other
// than 101 Switching Protocols precedes the final response.
func (rw *responseWriter) WriteHeader(code int) {
	if code >= 200 || code == http.StatusSwitchingProtocols {
		rw.status.CompareAndSwap(0, int32(code))
	}
	rw.w.WriteHeader(code)
}

func (rw *responseWriter) Write(p []byte) (int, error) {
	rw.status.CompareAndSwap(0, http.StatusOK)
	return rw.w.Write(p)
}

func (rw *responseWriter) SetReadDeadline(deadline time.Time) error {
	return http.NewResponseController(rw.w).SetReadDeadline(deadline)
}

func (rw *responseWriter) SetWriteDeadline(deadline time.Time) error {
	return http.NewResponseController(rw.w).SetWriteDeadline(deadline)
}

func (rw *responseWriter) EnableFullDuplex() error {
	err := http.NewResponseController(rw.w).EnableFullDuplex()
	if err == nil {
		rw.fullDuplex.Store(true)
	}
	return err
}

// flushingResponseWriter is a responseWriter over a writer that flushes.
// FlushError, which http.ResponseController prefers, reports a flush that
// failed.
type flushingResponseWriter struct{ *responseWriter }

func (rw flushingResponseWriter) Flush() { _ = rw.FlushError() }

func (rw flushingResponseWriter) FlushError() error {
	rw.status.CompareAndSwap(0, http.StatusOK)
	return http.NewResponseController(rw.w).Flush()
}

// http1ResponseWriter is a responseWriter over an HTTP/1 writer.
type http1ResponseWriter struct{ flushingResponseWriter }

func (rw *http1ResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buf, err := rw.w.(http.Hijacker).Hijack()
	if err == nil {
		rw.hijacked.Store(true)
	}
	return conn, buf, err
}

func (rw *http1ResponseWriter) ReadFrom(src io.Reader) (int64, error) {
	rw.status.CompareAndSwap(0, http.StatusOK)
	return rw.w.(io.ReaderFrom).ReadFrom(src)
}

// http2ResponseWriter is a responseWriter over an HTTP/2 writer.
type http2ResponseWriter struct{ flushingResponseWriter }

func (rw *http2ResponseWriter) Push(target string, opts *http.PushOptions) error {
	return rw.w.(http.Pusher).Push(target, opts)
}
