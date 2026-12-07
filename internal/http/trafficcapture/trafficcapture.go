// Package trafficcapture records requests in a replay-compatible JSONL format.
//
// Capture never reads a request body ahead of the handler. It records the
// bytes the server reads: whatever a handler reads through the body it is
// handed, or, for a handler that reads the whole body itself under its own
// admission (the DAV server, see AdoptBody), the buffer that handler read. So
// capture neither invites a body the handler refuses with a 100 Continue
// (RFC 9110 §10.1.1) nor holds one in memory outside the limits the handler
// enforces.
//
// A declared body the handler leaves unread -- a request refused 401 before
// its body matters, a redirect -- is read after the handler returns only as
// far as net/http reads it anyway before it answers: over HTTP/1.1, when the
// response keeps the connection open, the client is not waiting for 100
// Continue, and less than unreadBodyCaptureBytes of it is left. The bytes
// capture holds of such bodies are bounded together by
// unreadBodyCaptureBudget. A body of unknown length is never read for: what
// net/http reads of one after capture would be its own allowance on top of
// capture's. A body still unread after that -- a refusal closed the
// connection over it, it was too long or of unknown length, or the bound was
// reached -- is recorded with body_unread and what was read of it.
package trafficcapture

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultMaxBodyBytes is the maximum request body prefix captured by default.
const DefaultMaxBodyBytes int64 = 10 * 1024 * 1024

// unreadBodyCaptureBytes is the most of a body the handler left unread that
// capture reads after the handler returns: net/http's own limit on what it
// reads of such a body before answering (maxPostHandlerReadBytes), past which
// it closes the connection instead. Capture so reads no byte net/http would
// not have read and discarded.
const unreadBodyCaptureBytes int64 = 256 << 10

// unreadBodyCaptureBudget bounds the bytes capture holds at once of bodies it
// read itself after their handlers. A body that finds no room is left unread
// rather than waited for, so capture never delays a response for memory.
const unreadBodyCaptureBudget int64 = 16 << 20

// maxRetainedLineBytes is the largest encoded record whose buffer capture
// keeps for the next one.
const maxRetainedLineBytes = 1 << 20

// Options configures request traffic capture.
type Options struct {
	Writer       io.Writer
	MaxBodyBytes int64
	OnError      func(error)
}

// Record is one captured request in the replay-compatible JSONL format.
type Record struct {
	OffsetMS      int64             `json:"offset_ms"`
	Method        string            `json:"method"`
	Path          string            `json:"path"`
	Headers       map[string]string `json:"headers,omitempty"`
	Body          string            `json:"body,omitempty"`
	BodyTruncated bool              `json:"body_truncated,omitempty"`
	// BodyUnread marks a request whose body neither the server nor capture
	// read to its end -- the server refused it over a closed connection, or
	// the body was longer than capture reads of one the server left -- so
	// Body holds only what was read.
	BodyUnread    bool   `json:"body_unread,omitempty"`
	BodyReadError string `json:"body_read_error,omitempty"`
	IP            string `json:"ip,omitempty"`
	ExpectStatus  int    `json:"expect_status"`
}

type recorder struct {
	mu           sync.Mutex
	writer       io.Writer
	line         bytes.Buffer
	encoder      *json.Encoder
	maxBodyBytes int64
	onError      func(error)
	startedAt    time.Time
	// unreadHeld is the bytes reserved for bodies capture reads itself, out
	// of unreadBodyCaptureBudget.
	unreadHeld atomic.Int64
}

// Middleware captures requests when Writer is non-nil.
func Middleware(opts Options) func(http.Handler) http.Handler {
	if opts.Writer == nil {
		return func(next http.Handler) http.Handler {
			return next
		}
	}
	return newRecorder(opts).middleware
}

// newRecorder is the recorder Middleware captures with; opts.Writer is set.
func newRecorder(opts Options) *recorder {
	maxBodyBytes := opts.MaxBodyBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = DefaultMaxBodyBytes
	}
	capture := &recorder{
		writer:       opts.Writer,
		maxBodyBytes: maxBodyBytes,
		onError:      opts.OnError,
		startedAt:    time.Now(),
	}
	capture.encoder = json.NewEncoder(&capture.line)
	capture.encoder.SetEscapeHTML(false)
	return capture
}

func (c *recorder) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		offset := time.Since(c.startedAt).Milliseconds()
		body := &requestBody{maxBytes: c.maxBodyBytes}
		// The body's bytes are given back -- an adopted buffer to its owner,
		// capture's own reads to unreadBodyCaptureBudget -- once the record
		// is encoded, or when the handler panics.
		defer body.done()
		// A body is tracked even when its declared length is zero: over
		// HTTP/2 such a stream may still be open, and the handler that
		// reads it to its end reports what it found. Capture itself reads
		// none of it; one no handler read counts as read to its declared
		// end (unreadLimit).
		if r.Body != nil && r.Body != http.NoBody {
			body.present = true
			body.src = r.Body
			r.Body = &captureBody{ReadCloser: r.Body, capture: body}
		}
		record := Record{
			OffsetMS: offset,
			Method:   r.Method,
			Path:     sanitizedRequestPath(r.URL),
			Headers:  sanitizedHeaders(r.Header),
			IP:       remoteIP(r.RemoteAddr),
		}

		handed, ww := wrapResponseWriter(w)
		next.ServeHTTP(handed, r)
		record.ExpectStatus = ww.Status()
		if record.ExpectStatus == 0 {
			record.ExpectStatus = http.StatusOK
		}
		// A hijacked connection belongs to whoever took it, and a full
		// duplex handler's body is its own: capture reads nothing more of
		// either.
		if ww.keepsBody() {
			c.readUnreadBody(r, ww.Header(), body)
		}
		c.write(&record, body)
	})
}

// readUnreadBody reads what is left of a declared body the handler did not
// read to its end, as far as net/http reads such a body itself before
// answering: over HTTP/1.1 with the connection kept open, a body whose client
// is not waiting for 100 Continue, with less than unreadBodyCaptureBytes
// left. A refusal that closes the connection -- as the DAV server's do, for a
// client that may be withholding its body, and as net/http does after any
// CONNECT whatever its headers say -- is never read for, nor is a body for
// which unreadBodyCaptureBudget has no room. Whether the handler read the
// whole body is settled first, whatever the protocol.
func (c *recorder) readUnreadBody(r *http.Request, header http.Header, body *requestBody) {
	limit, toEnd := body.unreadLimit(r.ContentLength)
	if limit <= 0 || r.ProtoMajor != 1 || r.ProtoMinor < 1 || r.Close || r.Method == http.MethodConnect ||
		hasToken(header.Get("Connection"), "close") || hasToken(r.Header.Get("Expect"), "100-continue") {
		return
	}
	if !c.reserveUnread(limit) {
		return
	}
	// The reservation is given back by body.done, which runs even when the
	// read below panics.
	body.setUnreadRelease(func() { c.unreadHeld.Add(-limit) })
	body.readRest(limit, toEnd)
}

// reserveUnread takes n bytes of unreadBodyCaptureBudget, or reports false
// when they are not free.
func (c *recorder) reserveUnread(n int64) bool {
	for {
		held := c.unreadHeld.Load()
		if held+n > unreadBodyCaptureBudget {
			return false
		}
		if c.unreadHeld.CompareAndSwap(held, held+n) {
			return true
		}
	}
}

// write encodes record, with what capture has of its body, and appends it to
// the capture file. The body is copied into the record and encoded only under
// the lock, so of the records waiting to be written none holds a second copy
// of its body, and the body's bytes are given back once the line holding them
// is encoded, before the write a slow capture file makes wait.
func (c *recorder) write(record *Record, body *requestBody) {
	c.mu.Lock()
	body.fill(record)
	c.line.Reset()
	err := c.encoder.Encode(record)
	record.Body = ""
	body.done()
	if err == nil {
		_, err = c.writer.Write(c.line.Bytes())
	}
	if c.line.Cap() > maxRetainedLineBytes {
		c.line = bytes.Buffer{}
	}
	c.mu.Unlock()
	if err != nil && c.onError != nil {
		c.onError(fmt.Errorf("write traffic capture: %w", err))
	}
}

// hasToken reports whether the comma-separated header value carries token,
// compared case-insensitively.
func hasToken(value, token string) bool {
	for field := range strings.SplitSeq(value, ",") {
		if strings.EqualFold(strings.TrimSpace(field), token) {
			return true
		}
	}
	return false
}

// requestBody is what capture has seen of one request's body: the prefix of
// up to maxBytes the handler read, or the buffer it adopted, and what capture
// read of the rest after the handler.
type requestBody struct {
	mu        sync.Mutex
	maxBytes  int64
	present   bool
	src       io.Reader
	data      []byte
	read      int64
	truncated bool
	sawEOF    bool
	adopted   bool
	readErr   error
	release   func()
	// unreadRelease gives back what readRest reserved.
	unreadRelease func()
}

// keep records bytes a handler read through the capture body. Its copy is
// bounded by maxBytes per request, and made only of bytes the handler itself
// chose to read under its own limits.
func (b *requestBody) keep(p []byte, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.read += int64(len(p))
	if room := b.maxBytes - int64(len(b.data)); room > 0 {
		b.data = append(b.data, p[:min(int64(len(p)), room)]...)
		if int64(len(p)) > room {
			b.truncated = true
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	switch {
	case errors.Is(err, io.EOF):
		b.sawEOF = true
	case err != nil && b.readErr == nil:
		b.readErr = err
	}
}

// adopt records data, the whole body a handler read past capture, without
// copying it.
func (b *requestBody) adopt(data []byte, err error, release func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.adopted = true
	b.read = int64(len(data))
	b.truncated = int64(len(data)) > b.maxBytes
	b.data = data[:min(int64(len(data)), b.maxBytes)]
	b.sawEOF = err == nil
	b.readErr = err
	b.release = release
}

// unreadLimit is how much of a declared body capture may read after the
// handler, given its contentLength, and whether that reaches its end; 0 when
// there is nothing it may read: the handler read the body to its end, or
// stopped at an error or a body it adopted, the length is unknown, more is
// left than net/http would read, or the record has no room left. A declared
// body the handler read all of without being told of its end is marked read
// to its end.
func (b *requestBody) unreadLimit(contentLength int64) (int64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.present || b.sawEOF || b.adopted || b.readErr != nil || b.truncated || contentLength < 0 {
		return 0, false
	}
	remaining := contentLength - b.read
	if remaining <= 0 {
		b.sawEOF = true
		return 0, false
	}
	if remaining >= unreadBodyCaptureBytes {
		return 0, false
	}
	if room := b.maxBytes - int64(len(b.data)); room < remaining {
		return room, false
	}
	return remaining, true
}

// setUnreadRelease records how done gives back what readUnreadBody reserved.
func (b *requestBody) setUnreadRelease(release func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.unreadRelease = release
}

// readRest reads up to limit more bytes of the body into the record. toEnd is
// set when limit is all that is left of it: the body is then read to its end
// once all of limit arrives, cleanly. A body that breaks off first -- a
// client gone mid-body, io.ErrUnexpectedEOF -- or a read that fails is left
// unread at what arrived; the error is capture's, not the server's, so it is
// not recorded. With toEnd unset the record fills to its limit and the body
// is marked truncated.
func (b *requestBody) readRest(limit int64, toEnd bool) {
	buf := make([]byte, limit)
	var n int
	var err error
	for n < len(buf) && err == nil {
		var m int
		m, err = b.src.Read(buf[n:])
		n += m
	}
	clean := err == nil || errors.Is(err, io.EOF)
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.data) == 0 {
		b.data = buf[:n]
	} else {
		b.data = append(b.data, buf[:n]...)
	}
	b.read += int64(n)
	if n == len(buf) && clean {
		if toEnd {
			b.sawEOF = true
		} else {
			b.truncated = true
		}
	}
}

func (b *requestBody) fill(record *Record) {
	b.mu.Lock()
	defer b.mu.Unlock()
	record.Body = string(b.data)
	record.BodyTruncated = b.truncated
	record.BodyUnread = b.present && !b.sawEOF && !b.truncated
	if b.readErr != nil {
		record.BodyReadError = b.readErr.Error()
	}
}

// done drops the body, hands an adopted buffer back to its owner and gives
// back what capture reserved to read the body itself. It is idempotent.
func (b *requestBody) done() {
	b.mu.Lock()
	release, unreadRelease := b.release, b.unreadRelease
	b.data, b.release, b.unreadRelease = nil, nil, nil
	b.mu.Unlock()
	if release != nil {
		release()
	}
	if unreadRelease != nil {
		unreadRelease()
	}
}

// captureBody is the request body a captured request's handler reads: the
// original, with what is read of it recorded.
type captureBody struct {
	io.ReadCloser
	capture *requestBody
}

func (b *captureBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.capture.keep(p[:n], err)
	return n, err
}

// BodyRecorder hands capture the whole body a handler read itself: data is
// what was read, err the error that ended the read early, if one did. Capture
// keeps data, uncopied, until it has encoded the request's record, and then
// calls release, if it is not nil, so a handler that accounts for the memory
// its buffer holds can keep accounting for it until capture holds none of it.
// release is called even when the handler panics.
type BodyRecorder func(data []byte, err error, release func())

// AdoptBody lets a handler that buffers the whole request body itself -- the
// DAV server reads it under its admission limit -- read it without capture
// copying it as it goes. When body is one capture installed it returns the
// body under it, for the handler to read directly, and the BodyRecorder to
// hand capture what was read; otherwise it returns body and a nil recorder.
func AdoptBody(body io.ReadCloser) (io.ReadCloser, BodyRecorder) {
	captured, ok := body.(*captureBody)
	if !ok {
		return body, nil
	}
	return captured.ReadCloser, captured.capture.adopt
}

func sanitizedHeaders(headers http.Header) map[string]string {
	if len(headers) == 0 {
		return nil
	}

	result := make(map[string]string, len(headers))
	for name, values := range headers {
		value := strings.Join(values, ", ")
		switch strings.ToLower(name) {
		case "authorization":
			value = sanitizedAuthorization(value)
		case "cookie", "proxy-authorization", "x-api-key", "x-auth-token", "x-csrf-token":
			value = "[REDACTED]"
		}
		result[name] = value
	}
	return result
}

func sanitizedAuthorization(value string) string {
	fields := strings.Fields(value)
	if len(fields) > 0 && strings.EqualFold(fields[0], "Basic") {
		return "Basic ${CALCARD_DAV_BASIC_AUTH}"
	}
	return "[REDACTED]"
}

func sanitizedRequestPath(requestURL *url.URL) string {
	if requestURL == nil {
		return ""
	}

	requestPath := requestURL.EscapedPath()
	if requestPath == "" {
		requestPath = "/"
	}
	if requestURL.RawQuery == "" {
		return requestPath
	}

	query := requestURL.Query()
	redacted := false
	for name, values := range query {
		if !sensitiveQueryParameter(name) {
			continue
		}
		for i := range values {
			values[i] = "[REDACTED]"
		}
		query[name] = values
		redacted = true
	}
	if !redacted {
		return requestPath + "?" + requestURL.RawQuery
	}
	return requestPath + "?" + query.Encode()
}

func sensitiveQueryParameter(name string) bool {
	switch strings.ToLower(name) {
	case "access_token", "api_key", "apikey", "auth", "authorization", "client_secret", "code",
		"password", "refresh_token", "secret", "session", "session_id", "token":
		return true
	default:
		return false
	}
}

func remoteIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err == nil {
		return host
	}
	return strings.Trim(remoteAddr, "[]")
}
