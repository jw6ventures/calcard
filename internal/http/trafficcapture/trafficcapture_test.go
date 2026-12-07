package trafficcapture

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMiddlewareCapturesRequestAndRestoresBody(t *testing.T) {
	var output bytes.Buffer
	var handledBody string
	handler := Middleware(Options{
		Writer:       &output,
		MaxBodyBytes: 4,
	})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("handler body read error = %v", err)
		}
		handledBody = string(body)
		w.WriteHeader(http.StatusMultiStatus)
	}))

	req := httptest.NewRequest("REPORT", "https://calcard.example/dav/calendars/1/?token=secret&view=sync", strings.NewReader("abcdefgh"))
	req.RemoteAddr = "192.0.2.10:12345"
	req.Header.Set("Authorization", "Basic dXNlcjpwYXNz")
	req.Header.Set("Cookie", "session=secret")
	req.Header.Set("Content-Type", "application/xml")
	req.Header.Add("X-Test", "one")
	req.Header.Add("X-Test", "two")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if handledBody != "abcdefgh" {
		t.Fatalf("handler body = %q, want complete restored body", handledBody)
	}

	var captured Record
	if err := json.Unmarshal(output.Bytes(), &captured); err != nil {
		t.Fatalf("captured JSON = %q: %v", output.String(), err)
	}
	if captured.Method != "REPORT" {
		t.Fatalf("method = %q, want REPORT", captured.Method)
	}
	if captured.Path != "/dav/calendars/1/?token=%5BREDACTED%5D&view=sync" {
		t.Fatalf("path = %q", captured.Path)
	}
	if captured.Body != "abcd" || !captured.BodyTruncated {
		t.Fatalf("body = %q, truncated = %v", captured.Body, captured.BodyTruncated)
	}
	if captured.Headers["Authorization"] != "Basic ${CALCARD_DAV_BASIC_AUTH}" {
		t.Fatalf("Authorization = %q", captured.Headers["Authorization"])
	}
	if captured.Headers["Cookie"] != "[REDACTED]" {
		t.Fatalf("Cookie = %q", captured.Headers["Cookie"])
	}
	if captured.Headers["Content-Type"] != "application/xml" {
		t.Fatalf("Content-Type = %q", captured.Headers["Content-Type"])
	}
	if captured.Headers["X-Test"] != "one, two" {
		t.Fatalf("X-Test = %q", captured.Headers["X-Test"])
	}
	if captured.IP != "192.0.2.10" {
		t.Fatalf("IP = %q", captured.IP)
	}
	if captured.ExpectStatus != http.StatusMultiStatus {
		t.Fatalf("expect_status = %d", captured.ExpectStatus)
	}
	if captured.OffsetMS < 0 {
		t.Fatalf("offset_ms = %d", captured.OffsetMS)
	}
}

func TestSanitizedAuthorizationRedactsDigestCredentials(t *testing.T) {
	value := `Digest username="user@example.com", realm="CalCard DAV", nonce="signed-nonce", uri="/dav/", response="credential-response", cnonce="client-secret"`
	got := sanitizedAuthorization(value)
	if got != "[REDACTED]" {
		t.Fatalf("sanitizedAuthorization() = %q, want complete redaction", got)
	}
	for _, secret := range []string{"user@example.com", "signed-nonce", "credential-response", "client-secret"} {
		if strings.Contains(got, secret) {
			t.Fatalf("sanitized authorization leaked %q: %q", secret, got)
		}
	}
}

func TestMiddlewareSerializesConcurrentRequestsAsJSONLines(t *testing.T) {
	var output bytes.Buffer
	handler := Middleware(Options{Writer: &output})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	const requestCount = 25
	var wg sync.WaitGroup
	for i := 0; i < requestCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/dav/", nil)
			handler.ServeHTTP(httptest.NewRecorder(), req)
		}()
	}
	wg.Wait()

	scanner := bufio.NewScanner(bytes.NewReader(output.Bytes()))
	lines := 0
	for scanner.Scan() {
		lines++
		var captured Record
		if err := json.Unmarshal(scanner.Bytes(), &captured); err != nil {
			t.Fatalf("line %d is invalid JSON: %q: %v", lines, scanner.Text(), err)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan capture: %v", err)
	}
	if lines != requestCount {
		t.Fatalf("captured lines = %d, want %d", lines, requestCount)
	}
}

func TestMiddlewareReportsCaptureWriteErrorsWithoutFailingRequest(t *testing.T) {
	writeErr := errors.New("disk full")
	var reported error
	handler := Middleware(Options{
		Writer: errorWriter{err: writeErr},
		OnError: func(err error) {
			reported = err
		},
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/dav/", nil))

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
	if !errors.Is(reported, writeErr) {
		t.Fatalf("reported error = %v, want %v", reported, writeErr)
	}
}

type errorWriter struct {
	err error
}

func (w errorWriter) Write([]byte) (int, error) {
	return 0, w.err
}

// countingReader serves size bytes and counts how many were read.
type countingReader struct {
	remaining int
	read      int
}

func (r *countingReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	n := min(len(p), r.remaining)
	r.remaining -= n
	r.read += n
	return n, nil
}

// Capture reads no body ahead of the handler. A declared body the handler
// leaves unread is read after it only as net/http would read it before
// answering: over HTTP/1.1 with the connection kept open, not for a client
// waiting for 100 Continue, and not when more of it is left than net/http
// reads. A body of unknown length is never read for, since net/http would
// read its own allowance of it after capture. Otherwise the record marks the
// body unread.
func TestMiddlewareReadsAnUnreadBodyOnlyAsNetHTTPWould(t *testing.T) {
	for _, tt := range []struct {
		name          string
		method        string
		size          int
		contentLength int64
		expect        string
		closeResponse bool
		wantRead      bool
	}{
		{name: "declared, kept open", size: 1000, contentLength: 1000, wantRead: true},
		{name: "chunked, kept open", size: 1000, contentLength: -1},
		{name: "refused over a closed connection", size: 1000, contentLength: 1000, closeResponse: true},
		{name: "client waiting for 100 Continue", size: 1000, contentLength: 1000, expect: "100-continue"},
		{name: "declared past what net/http reads", size: int(unreadBodyCaptureBytes), contentLength: unreadBodyCaptureBytes},
		// net/http never reuses a connection after a CONNECT, whatever the
		// response's headers say, so it reads none of its body.
		{name: "CONNECT", method: http.MethodConnect, size: 1000, contentLength: 1000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer
			handler := Middleware(Options{Writer: &output})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.closeResponse {
					w.Header().Set("Connection", "close")
				}
				w.WriteHeader(http.StatusUnauthorized)
			}))
			body := &countingReader{remaining: tt.size}
			method := tt.method
			if method == "" {
				method = "PROPFIND"
			}
			req := httptest.NewRequest(method, "/dav/", body)
			req.ContentLength = tt.contentLength
			if tt.expect != "" {
				req.Header.Set("Expect", tt.expect)
			}
			handler.ServeHTTP(httptest.NewRecorder(), req)

			var captured Record
			if err := json.Unmarshal(output.Bytes(), &captured); err != nil {
				t.Fatalf("captured JSON = %q: %v", output.String(), err)
			}
			if captured.ExpectStatus != http.StatusUnauthorized {
				t.Fatalf("record = %+v, want the 401", captured)
			}
			if tt.wantRead {
				if len(captured.Body) != tt.size || captured.BodyUnread || captured.BodyReadError != "" {
					t.Fatalf("record holds %d body bytes (unread %v, error %q), want all %d", len(captured.Body), captured.BodyUnread, captured.BodyReadError, tt.size)
				}
				return
			}
			if body.read != 0 {
				t.Fatalf("capture read %d bytes of a body net/http would not read", body.read)
			}
			if captured.Body != "" || !captured.BodyUnread {
				t.Fatalf("record = %+v, want an unread body", captured)
			}
		})
	}
}

// partReader serves data, then ends with err alongside its last bytes.
type partReader struct {
	data []byte
	err  error
}

func (r *partReader) Read(p []byte) (int, error) {
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, r.err
	}
	return n, nil
}

// A declared body read after the handler is recorded whole only when all of
// it arrives: final bytes that come with io.EOF complete it, and a client that
// breaks off part way leaves it unread at what arrived, with no read error
// charged to the server.
func TestMiddlewareTellsAWholeUnreadBodyFromOneBrokenOff(t *testing.T) {
	for _, tt := range []struct {
		name       string
		reader     *partReader
		wantUnread bool
	}{
		{name: "ends with its last bytes", reader: &partReader{data: bytes.Repeat([]byte("x"), 1000), err: io.EOF}},
		{name: "broken off", reader: &partReader{data: bytes.Repeat([]byte("x"), 500), err: io.ErrUnexpectedEOF}, wantUnread: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer
			handler := Middleware(Options{Writer: &output})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
			}))
			req := httptest.NewRequest(http.MethodPut, "/dav/", tt.reader)
			req.ContentLength = 1000
			handler.ServeHTTP(httptest.NewRecorder(), req)

			var captured Record
			if err := json.Unmarshal(output.Bytes(), &captured); err != nil {
				t.Fatalf("captured JSON = %q: %v", output.String(), err)
			}
			if captured.BodyUnread != tt.wantUnread || captured.BodyReadError != "" {
				t.Fatalf("record = unread %v, read error %q with %d body bytes; want unread %v and no read error", captured.BodyUnread, captured.BodyReadError, len(captured.Body), tt.wantUnread)
			}
		})
	}
}

// Whether a request had a body, and whether the handler read all of a
// declared one, is settled whatever the protocol: an HTTP/2 request without
// a body, which net/http gives a body of length zero, records none, and a
// declared body the handler read exactly, without being told of its end, is
// whole.
func TestMiddlewareSettlesTheBodyOverHTTP2(t *testing.T) {
	for _, tt := range []struct {
		name     string
		body     string
		readBody bool
	}{
		{name: "no body"},
		{name: "declared body read exactly", body: "abcd", readBody: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer
			handler := Middleware(Options{Writer: &output})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tt.readBody {
					buf := make([]byte, len(tt.body))
					if _, err := io.ReadFull(r.Body, buf); err != nil {
						t.Errorf("handler read: %v", err)
					}
				}
				w.WriteHeader(http.StatusOK)
			}))
			req := httptest.NewRequest(http.MethodPut, "/dav/", nil)
			req.ProtoMajor, req.ProtoMinor, req.Proto = 2, 0, "HTTP/2.0"
			req.Body = io.NopCloser(strings.NewReader(tt.body))
			req.ContentLength = int64(len(tt.body))
			handler.ServeHTTP(httptest.NewRecorder(), req)

			var captured Record
			if err := json.Unmarshal(output.Bytes(), &captured); err != nil {
				t.Fatalf("captured JSON = %q: %v", output.String(), err)
			}
			if captured.BodyUnread || captured.Body != tt.body {
				t.Fatalf("record = %+v, want body %q and not unread", captured, tt.body)
			}
		})
	}
}

// panickingReader fails every read with a panic.
type panickingReader struct{}

func (panickingReader) Read([]byte) (int, error) { panic("body read failed") }

// What capture reserves to read a body after the handler is given back even
// when that read panics, so repeated failures never exhaust the bound.
func TestUnreadBodyReservationIsReturnedWhenItsReadPanics(t *testing.T) {
	capture := newRecorder(Options{Writer: io.Discard})
	handler := capture.middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	req := httptest.NewRequest(http.MethodPut, "/dav/", panickingReader{})
	req.ContentLength = 100
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the body's panic did not reach the caller")
			}
		}()
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}()
	if held := capture.unreadHeld.Load(); held != 0 {
		t.Fatalf("%d bytes of the unread-body bound still reserved after the panic", held)
	}
}

// releaseCheckingWriter records whether release had been called when the
// record was written.
type releaseCheckingWriter struct {
	bytes.Buffer
	released             *bool
	releasedBeforeWrites bool
}

func (w *releaseCheckingWriter) Write(p []byte) (int, error) {
	w.releasedBeforeWrites = *w.released
	return w.Buffer.Write(p)
}

// A handler that reads the body itself past capture hands capture its buffer:
// capture records it, truncated to its limit, and gives the buffer back once
// the record is encoded, before the write a slow capture file may hold up.
// The record keeps the body as it was even when its owner reuses the buffer.
func TestAdoptedBodyIsReleasedOnceTheRecordIsEncoded(t *testing.T) {
	released := false
	output := &releaseCheckingWriter{released: &released}
	handler := Middleware(Options{Writer: output, MaxBodyBytes: 4})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		src, record := AdoptBody(r.Body)
		if record == nil {
			t.Fatal("AdoptBody did not recognise the capture body")
		}
		data, err := io.ReadAll(src)
		record(data, err, func() {
			clear(data)
			released = true
		})
		w.WriteHeader(http.StatusMultiStatus)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("PROPFIND", "/dav/", strings.NewReader("abcdefgh")))

	if !released || !output.releasedBeforeWrites {
		t.Fatalf("adopted body released = %v, before the write = %v; want it released before the write", released, output.releasedBeforeWrites)
	}
	var captured Record
	if err := json.Unmarshal(output.Bytes(), &captured); err != nil {
		t.Fatalf("captured JSON = %q: %v", output.String(), err)
	}
	if captured.Body != "abcd" || !captured.BodyTruncated || captured.BodyUnread {
		t.Fatalf("record = %+v, want the adopted body truncated to 4 bytes", captured)
	}
}

// An adopted body is released even when the handler panics.
func TestAdoptedBodyIsReleasedWhenTheHandlerPanics(t *testing.T) {
	released := false
	handler := Middleware(Options{Writer: io.Discard})(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		src, record := AdoptBody(r.Body)
		data, err := io.ReadAll(src)
		record(data, err, func() { released = true })
		panic(http.ErrAbortHandler)
	}))
	func() {
		defer func() { _ = recover() }()
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("PROPFIND", "/dav/", strings.NewReader("body")))
	}()
	if !released {
		t.Fatal("the adopted body was not released after the handler panicked")
	}
}

// A body declared of length zero, as an HTTP/2 stream left open may carry,
// is recorded unread with the error when the handler that read it to its end
// failed -- a stream that never ended before the handler's deadline -- and
// is not replayed as a complete empty request.
func TestDeclaredEmptyStreamRecordsItsReadFailure(t *testing.T) {
	var output bytes.Buffer
	handler := Middleware(Options{Writer: &output})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, record := AdoptBody(r.Body)
		if record == nil {
			t.Fatal("AdoptBody did not recognise the capture body")
		}
		record(nil, errors.New("i/o timeout"), nil)
		w.WriteHeader(http.StatusRequestTimeout)
	}))
	req := httptest.NewRequest(http.MethodPut, "/dav/", nil)
	req.ProtoMajor, req.ProtoMinor, req.Proto = 2, 0, "HTTP/2.0"
	req.Body = io.NopCloser(strings.NewReader(""))
	req.ContentLength = 0
	handler.ServeHTTP(httptest.NewRecorder(), req)

	var captured Record
	if err := json.Unmarshal(output.Bytes(), &captured); err != nil {
		t.Fatalf("captured JSON = %q: %v", output.String(), err)
	}
	if !captured.BodyUnread || captured.BodyReadError == "" {
		t.Fatalf("record = %+v, want the body unread with its read error", captured)
	}
}

// syncBuffer is a capture writer the server's goroutines may share.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A handler that hijacks the connection hands it, and whatever the client
// sends on it, to a new owner: capture reads none of a body left unread
// after that, however short -- whether the handler hijacks through the
// writer it was handed or through any writer it can reach beneath it.
func TestCaptureReadsNothingFromAHijackedConnection(t *testing.T) {
	for name, hijack := range map[string]func(http.ResponseWriter) (net.Conn, *bufio.ReadWriter, error){
		"through the controller": func(w http.ResponseWriter) (net.Conn, *bufio.ReadWriter, error) {
			return http.NewResponseController(w).Hijack()
		},
		"beneath the handed writer": func(w http.ResponseWriter) (net.Conn, *bufio.ReadWriter, error) {
			for {
				u, ok := w.(interface{ Unwrap() http.ResponseWriter })
				if !ok {
					break
				}
				w = u.Unwrap()
			}
			return w.(http.Hijacker).Hijack()
		},
	} {
		t.Run(name, func(t *testing.T) {
			var output syncBuffer
			got := make(chan string, 1)
			srv := httptest.NewServer(Middleware(Options{Writer: &output})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				conn, buf, err := hijack(w)
				if err != nil {
					got <- err.Error()
					return
				}
				go func() {
					defer conn.Close()
					_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
					if _, err := io.WriteString(conn, "ready\n"); err != nil {
						got <- err.Error()
						return
					}
					line, err := buf.ReadString('\n')
					if err != nil {
						line = err.Error()
					}
					got <- line
				}()
			})))
			t.Cleanup(srv.Close)

			conn, err := net.Dial("tcp", srv.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { conn.Close() })
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			if _, err := io.WriteString(conn, "PUT /dav/ HTTP/1.1\r\nHost: capture.test\r\nContent-Length: 6\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
			if line, err := bufio.NewReader(conn).ReadString('\n'); err != nil || line != "ready\n" {
				t.Fatalf("new owner said %q, %v; want ready", line, err)
			}
			if _, err := io.WriteString(conn, "hello\n"); err != nil {
				t.Fatal(err)
			}
			if line := <-got; line != "hello\n" {
				t.Fatalf("new owner read %q, want the client's hello", line)
			}
			deadline := time.Now().Add(5 * time.Second)
			for output.String() == "" {
				if time.Now().After(deadline) {
					t.Fatal("no record was written")
				}
				time.Sleep(10 * time.Millisecond)
			}
			var captured Record
			if err := json.Unmarshal([]byte(output.String()), &captured); err != nil {
				t.Fatalf("captured JSON = %q: %v", output.String(), err)
			}
			if captured.Body != "" {
				t.Fatalf("capture read %q from the hijacked connection", captured.Body)
			}
		})
	}
}

// A handler in full duplex answers while the body is still arriving, and
// net/http sends its answer when it returns; capture does not hold the
// answer back waiting for the rest of the body.
func TestCaptureDoesNotHoldAFullDuplexAnswerForTheBody(t *testing.T) {
	var output syncBuffer
	srv := httptest.NewServer(Middleware(Options{Writer: &output})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := http.NewResponseController(w).EnableFullDuplex(); err != nil {
			t.Errorf("EnableFullDuplex: %v", err)
		}
		_, _ = io.WriteString(w, "answered")
	})))
	t.Cleanup(srv.Close)

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := io.WriteString(conn, "PUT /dav/ HTTP/1.1\r\nHost: capture.test\r\nContent-Length: 10\r\n\r\nhalf-"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("no answer while the body was still arriving: %v", err)
	}
	_ = resp.Body.Close()
}

// plainWriter is a response writer with none of the optional interfaces.
type plainWriter struct{ header http.Header }

func (w *plainWriter) Header() http.Header         { return w.header }
func (w *plainWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *plainWriter) WriteHeader(int)             {}

// The writer capture hands a handler offers what the server's writer
// offers, and no more: over HTTP/1 it hijacks and copies from a reader, and
// over a writer that cannot flush, a flush through http.ResponseController
// says so rather than reporting success.
func TestCaptureKeepsTheWritersAbilities(t *testing.T) {
	t.Run("HTTP/1", func(t *testing.T) {
		abilities := make(chan string, 1)
		srv := httptest.NewServer(Middleware(Options{Writer: io.Discard})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, hijacker := w.(http.Hijacker)
			_, readerFrom := w.(io.ReaderFrom)
			_, flusher := w.(http.Flusher)
			abilities <- fmt.Sprintf("hijacker=%v readerFrom=%v flusher=%v", hijacker, readerFrom, flusher)
		})))
		t.Cleanup(srv.Close)
		resp, err := srv.Client().Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if got, want := <-abilities, "hijacker=true readerFrom=true flusher=true"; got != want {
			t.Fatalf("handed writer has %s, want %s", got, want)
		}
	})
	t.Run("HTTP/2", func(t *testing.T) {
		abilities := make(chan string, 1)
		srv := httptest.NewUnstartedServer(Middleware(Options{Writer: io.Discard})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, pusher := w.(http.Pusher)
			_, flusher := w.(http.Flusher)
			abilities <- fmt.Sprintf("pusher=%v flusher=%v", pusher, flusher)
		})))
		srv.EnableHTTP2 = true
		srv.StartTLS()
		t.Cleanup(srv.Close)
		resp, err := srv.Client().Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.ProtoMajor != 2 {
			t.Fatalf("served over HTTP/%d, want HTTP/2", resp.ProtoMajor)
		}
		if got, want := <-abilities, "pusher=true flusher=true"; got != want {
			t.Fatalf("handed writer has %s, want %s", got, want)
		}
	})
	t.Run("unflushable", func(t *testing.T) {
		var flusher bool
		var flushErr error
		Middleware(Options{Writer: io.Discard})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, flusher = w.(http.Flusher)
			flushErr = http.NewResponseController(w).Flush()
		})).ServeHTTP(&plainWriter{header: http.Header{}}, httptest.NewRequest(http.MethodGet, "/", nil))
		if flusher {
			t.Fatal("handed writer offers http.Flusher over a writer that cannot flush")
		}
		if !errors.Is(flushErr, http.ErrNotSupported) {
			t.Fatalf("flush = %v, want http.ErrNotSupported from a writer that cannot flush", flushErr)
		}
	})
}
