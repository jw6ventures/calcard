package dav

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/http/readdeadline"
	"github.com/jw6ventures/calcard/internal/http/trafficcapture"
	"github.com/jw6ventures/calcard/internal/store"
)

// bodyExtensionMethods are the methods bodyExtensionServer routes to its
// handler under /dav/ext: reads and writes that carry a body.
var bodyExtensionMethods = []string{"PROPFIND", "REPORT", http.MethodPut, "PROPPATCH"}

// bodyExtensionServer is a DAV server whose /dav/ext routes serve
// bodyExtensionMethods with handler, so a test sees what the server admits
// without a database behind it.
func bodyExtensionServer(cfg *config.Config, handler http.HandlerFunc) *DavServer {
	return NewDavServer(Options{
		Config: cfg,
		Store:  &store.Store{},
		Extensions: []Extension{extensionFunc(func(reg *Registry) {
			reg.RegisterCollection("/dav/ext")
			for _, method := range bodyExtensionMethods {
				reg.RegisterMethod(method, "/dav/ext", MethodOptions{Auth: MethodAuthRequired}, MethodHandler(handler))
			}
		})},
	})
}

// echoBodyLength answers 200 with the length of the body it read.
func echoBodyLength(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("X-Body-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
}

// bodyRequest builds a request to srv carrying body, with a declared length
// or, when chunked, as a body of unknown length the client sends chunked.
func bodyRequest(t *testing.T, srv *httptest.Server, method, body string, chunked bool) *http.Request {
	t.Helper()
	var reader io.Reader = strings.NewReader(body)
	if chunked {
		reader = io.MultiReader(reader)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+"/dav/ext/resource", reader)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

// minimumBodyConfig sets APP_DAV_MAX_BUFFERED_BODY_BYTES to the least it
// allows, room for one body of the largest size, under writeTimeout.
func minimumBodyConfig(writeTimeout time.Duration) *config.Config {
	cfg := &config.Config{}
	cfg.HTTP.WriteTimeout = writeTimeout
	cfg.DAV.MaxBufferedBodyBytes = config.MaxDAVRequestBodyBytes
	return cfg
}

// withheldBody is a request body the client never sends: a read blocks until
// the test ends.
type withheldBody struct{ done <-chan struct{} }

func (b withheldBody) Read([]byte) (int, error) {
	<-b.done
	return 0, io.EOF
}

// APP_DAV_MAX_BUFFERED_BODY_BYTES bounds the bytes request bodies hold, not
// how many there are: at its least setting, room for one body of the largest
// size, many small bodies, reads and writes, declared and chunked, are held at
// once. A body that does not fit in what they leave waits for room until its
// admission deadline and is answered 503 with Retry-After before the write
// timeout, over a real connection, without its body being read.
func TestConcurrent_BodyAdmissionChargesBodiesTheirSize(t *testing.T) {
	const writeTimeout = 4 * time.Second
	var held, peak atomic.Int64
	arrived := make(chan struct{}, 16)
	gate := make(chan struct{})
	h := bodyExtensionServer(minimumBodyConfig(writeTimeout), func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		now := held.Add(1)
		for p := peak.Load(); now > p && !peak.CompareAndSwap(p, now); p = peak.Load() {
		}
		arrived <- struct{}{}
		// A read's context ends at its admission deadline with its snapshot,
		// so the handler waits for the gate alone.
		select {
		case <-gate:
		case <-time.After(10 * time.Second):
		}
		held.Add(-1)
		w.Header().Set("X-Body-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
	})
	srv := admissionServer(t, h, writeTimeout)

	type sent struct {
		resp    *http.Response
		err     error
		elapsed time.Duration
	}
	send := func(reqs []*http.Request) ([]sent, *sync.WaitGroup) {
		results := make([]sent, len(reqs))
		var wg sync.WaitGroup
		for i, req := range reqs {
			wg.Go(func() {
				start := time.Now()
				resp, err := srv.Client().Do(req)
				results[i] = sent{resp, err, time.Since(start)}
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
			})
		}
		return results, &wg
	}

	var small []*http.Request
	for i := range 4 {
		small = append(small,
			bodyRequest(t, srv, "PROPFIND", "<propfind/>", i%2 == 0),
			bodyRequest(t, srv, http.MethodPut, "BEGIN:VCALENDAR", i%2 == 1),
		)
	}
	admitted, admittedDone := send(small)
	for range small {
		select {
		case <-arrived:
		case <-time.After(5 * time.Second):
			close(gate)
			t.Fatal("the small bodies were not all admitted together")
		}
	}
	withheld := make(chan struct{})
	var large []*http.Request
	for _, method := range []string{"REPORT", http.MethodPut} {
		req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+"/dav/ext/resource", withheldBody{withheld})
		if err != nil {
			t.Fatal(err)
		}
		req.ContentLength = maxDAVBodyBytes
		large = append(large, req)
	}
	excess, excessDone := send(large)
	excessDone.Wait()
	close(withheld)
	close(gate)
	admittedDone.Wait()

	for i, got := range excess {
		if got.err != nil {
			t.Fatalf("large request %d after %s: %v, want a 503", i, got.elapsed, got.err)
		}
		if got.resp.StatusCode != http.StatusServiceUnavailable || got.resp.Header.Get("Retry-After") == "" {
			t.Errorf("large request %d = %d (Retry-After %q), want 503 with Retry-After", i, got.resp.StatusCode, got.resp.Header.Get("Retry-After"))
		}
		if got.elapsed >= writeTimeout {
			t.Errorf("large request %d refused after %s, want before the %s write timeout", i, got.elapsed, writeTimeout)
		}
	}
	for i, got := range admitted {
		if got.err != nil || got.resp.StatusCode != http.StatusOK {
			t.Errorf("small request %d = %v %v, want 200", i, got.resp, got.err)
		}
	}
	if p := peak.Load(); p != int64(len(small)) {
		t.Errorf("%d bodies were held at once, want all %d small ones", p, len(small))
	}
	if !h.bufferedBodyBudget().TryAcquire(maxDAVBodyBytes) {
		t.Error("the budget was not whole again once every request had returned")
	}
}

// At the least setting, room for one body of the largest size, a chunked body
// of that size is admitted, read or write: its buffer is charged no more than
// the limit as it grows to fit it.
func TestConcurrent_BodyAdmissionAdmitsAMaxSizeChunkedBodyAtTheLeastSetting(t *testing.T) {
	h := bodyExtensionServer(minimumBodyConfig(30*time.Second), echoBodyLength)
	srv := admissionServer(t, h, 30*time.Second)
	body := strings.Repeat("x", int(maxDAVBodyBytes))
	for _, method := range []string{"PROPFIND", http.MethodPut} {
		resp, err := srv.Client().Do(bodyRequest(t, srv, method, body, true))
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Body-Length") != strconv.Itoa(len(body)) {
			t.Fatalf("chunked %s of %d bytes = %d with %s bytes read, want 200 with all of it", method, len(body), resp.StatusCode, resp.Header.Get("X-Body-Length"))
		}
	}
}

// A chunked body that turns out empty is passed on as no body, and returns
// what it reserved: requests sending one never wear the budget down.
func TestEmptyChunkedBodyReturnsItsReservation(t *testing.T) {
	h := bodyExtensionServer(minimumBodyConfig(2*time.Second), echoBodyLength)
	for _, method := range []string{"PROPFIND", http.MethodPut, "PROPPATCH"} {
		for range 4 {
			req := davUser(httptest.NewRequest(method, "/dav/ext/resource", nil))
			req.Body = io.NopCloser(strings.NewReader(""))
			req.ContentLength = -1
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != http.StatusOK || rr.Header().Get("X-Body-Length") != "0" {
				t.Fatalf("empty chunked %s = %d with %q bytes read, want 200 with none", method, rr.Code, rr.Header().Get("X-Body-Length"))
			}
		}
	}
	if !h.bufferedBodyBudget().TryAcquire(maxDAVBodyBytes) {
		t.Fatal("empty chunked bodies kept part of the budget after their handlers returned")
	}
}

// rawExchange sends head, a request's header block, over a fresh connection
// to srv, sending none of the body it declares, and returns the first
// response and how long it took.
func rawExchange(t *testing.T, srv *httptest.Server, head string) (*http.Response, *bufio.Reader, time.Duration) {
	t.Helper()
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	start := time.Now()
	if _, err := io.WriteString(conn, head); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("no response after %s: %v", time.Since(start), err)
	}
	return resp, br, time.Since(start)
}

// A client that declares a body and withholds it holds its reservation only
// until its admission deadline: the connection's read deadline ends the read,
// the request is refused 408 (RFC 9110 §15.5.9) with Connection: close, and
// the room it reserved -- here the whole budget -- is free for the next
// request.
func TestConcurrent_WithheldBodyIsRefusedAtTheAdmissionDeadline(t *testing.T) {
	const writeTimeout = 2 * time.Second
	for _, method := range []string{http.MethodPut, "PROPFIND"} {
		t.Run(method, func(t *testing.T) {
			h := bodyExtensionServer(minimumBodyConfig(writeTimeout), echoBodyLength)
			srv := admissionServer(t, h, writeTimeout)
			resp, _, elapsed := rawExchange(t, srv, fmt.Sprintf("%s /dav/ext/resource HTTP/1.1\r\nHost: calcard.test\r\nContent-Length: %d\r\n\r\n", method, maxDAVBodyBytes))
			resp.Body.Close()
			if resp.StatusCode != http.StatusRequestTimeout || !resp.Close {
				t.Fatalf("withheld body = %d (Connection %q), want 408 with Connection: close", resp.StatusCode, resp.Header.Get("Connection"))
			}
			if elapsed >= writeTimeout {
				t.Fatalf("withheld body refused after %s, want before the %s write timeout", elapsed, writeTimeout)
			}

			next, err := srv.Client().Do(bodyRequest(t, srv, method, "next", false))
			if err != nil {
				t.Fatal(err)
			}
			next.Body.Close()
			if next.StatusCode != http.StatusOK {
				t.Fatalf("request after the withheld body = %d, want 200 in the room it freed", next.StatusCode)
			}
		})
	}
}

// A refusal that leaves the body unread closes the connection, so net/http
// sends it at once instead of first reading the rest of a body the client
// may be withholding.
func TestConcurrent_RefusalsWithAnUnreadBodyCloseTheConnection(t *testing.T) {
	const writeTimeout = 2 * time.Second
	for _, tt := range []struct {
		name, head string
		hold       func(*DavServer)
		status     int
	}{
		{"503 waiting for body memory", "PROPPATCH /dav/ext/resource HTTP/1.1\r\nHost: calcard.test\r\nContent-Length: 1000\r\n\r\n", holdBodyBudget, http.StatusServiceUnavailable},
		{"413 past the body limit", fmt.Sprintf("PROPFIND /dav/calendars/ HTTP/1.1\r\nHost: calcard.test\r\nContent-Length: %d\r\n\r\n", maxDAVBodyBytes+1), func(*DavServer) {}, http.StatusRequestEntityTooLarge},
		{"415 for a GET", "GET /dav/calendars/1/a.ics HTTP/1.1\r\nHost: calcard.test\r\nContent-Length: 5\r\n\r\n", func(*DavServer) {}, http.StatusUnsupportedMediaType},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := bodyExtensionServer(minimumBodyConfig(writeTimeout), echoBodyLength)
			tt.hold(h)
			srv := admissionServer(t, h, writeTimeout)
			resp, br, elapsed := rawExchange(t, srv, tt.head)
			if resp.StatusCode != tt.status || !resp.Close {
				t.Fatalf("refusal = %d (Connection %q), want %d with Connection: close", resp.StatusCode, resp.Header.Get("Connection"), tt.status)
			}
			if _, err := io.ReadAll(resp.Body); err != nil {
				t.Fatalf("read refusal body: %v", err)
			}
			if elapsed >= writeTimeout {
				t.Fatalf("refusal arrived after %s, want before the %s write timeout", elapsed, writeTimeout)
			}
			if _, err := br.ReadByte(); err != io.EOF {
				t.Fatalf("connection after the refusal: %v, want it closed", err)
			}
		})
	}
}

// A chunked body sent with a method that defines none, by a client waiting
// for 100 Continue (RFC 9110 §10.1.1), is refused 415 without the server
// reading for it, so the client is never invited to send it.
func TestConcurrent_ChunkedBodylessRequestExpectingContinueIsRefusedWithoutIt(t *testing.T) {
	h := bodyExtensionServer(minimumBodyConfig(2*time.Second), echoBodyLength)
	srv := admissionServer(t, h, 2*time.Second)
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodOptions} {
		t.Run(method, func(t *testing.T) {
			resp, _, _ := rawExchange(t, srv, method+" /dav/calendars/1/a.ics HTTP/1.1\r\nHost: calcard.test\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n")
			resp.Body.Close()
			if resp.StatusCode != http.StatusUnsupportedMediaType {
				t.Fatalf("first response = %d, want 415 without 100 Continue", resp.StatusCode)
			}
		})
	}
}

// The read snapshot ends at the final response, but the buffered body is kept
// until the handler returns: an extension that writes its headers before
// reading its body still gets all of it.
func TestExtensionReadsItsBodyAfterWritingHeaders(t *testing.T) {
	h := bodyExtensionServer(&config.Config{}, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		body, _ := io.ReadAll(r.Body)
		_, _ = w.Write(body)
	})
	for _, length := range []int64{int64(len("query")), -1} {
		req := davUser(httptest.NewRequest("PROPFIND", "/dav/ext/resource", strings.NewReader("query")))
		req.ContentLength = length
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK || rr.Body.String() != "query" {
			t.Fatalf("PROPFIND (length %d) = %d %q, want 200 echoing its body", length, rr.Code, rr.Body.String())
		}
	}
}

// panickingBody fails its read with a panic.
type panickingBody struct{}

func (panickingBody) Read([]byte) (int, error) { panic("body read failed") }
func (panickingBody) Close() error             { return nil }

// A panic while a body is read returns its reservation, here the whole
// budget: the next request is served, not left waiting for room that is
// never returned.
func TestPanicReadingABodyReturnsItsReservation(t *testing.T) {
	for _, method := range []string{"PROPFIND", http.MethodPut} {
		t.Run(method, func(t *testing.T) {
			h := bodyExtensionServer(minimumBodyConfig(2*time.Second), echoBodyLength)
			req := davUser(httptest.NewRequest(method, "/dav/ext/resource", panickingBody{}))
			req.ContentLength = maxDAVBodyBytes
			func() {
				defer func() {
					if recover() == nil {
						t.Fatal("the body's panic did not reach the caller")
					}
				}()
				h.ServeHTTP(httptest.NewRecorder(), req)
			}()

			next := davUser(httptest.NewRequest(method, "/dav/ext/resource", strings.NewReader("next")))
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, next)
			if rr.Code != http.StatusOK {
				t.Fatalf("request after the panic = %d, want 200 in the room it freed", rr.Code)
			}
		})
	}
}

// Over HTTP/1.1 net/http counts APP_HTTP_READ_TIMEOUT from the start of a
// request's headers. The wait for its body ends at that same deadline rather
// than one counted afresh once the headers are in, so a client that sent its
// headers slowly gets no extra time for its body.
func TestConcurrent_BodyReadKeepsTheServersReadDeadline(t *testing.T) {
	const readTimeout, writeTimeout = time.Second, 10 * time.Second
	cfg := minimumBodyConfig(writeTimeout)
	cfg.HTTP.ReadTimeout = readTimeout
	h := bodyExtensionServer(cfg, echoBodyLength)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, davUser(r))
	}))
	srv.Listener = readdeadline.Listener(srv.Listener)
	srv.Config.ConnContext = readdeadline.ConnContext
	srv.Config.ReadTimeout = readTimeout
	srv.Config.WriteTimeout = writeTimeout
	srv.Start()
	t.Cleanup(srv.Close)

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	start := time.Now()
	if _, err := io.WriteString(conn, "PUT /dav/ext/resource HTTP/1.1\r\nHost: calcard.test\r\n"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(600 * time.Millisecond)
	if _, err := io.WriteString(conn, "Content-Length: 100\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("no response after %s: %v", time.Since(start), err)
	}
	resp.Body.Close()
	elapsed := time.Since(start)
	if resp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("withheld body = %d, want 408", resp.StatusCode)
	}
	if elapsed > readTimeout+300*time.Millisecond {
		t.Fatalf("withheld body refused after %s, want at the %s read deadline counted from the start of the headers", elapsed, readTimeout)
	}
}

// An extension route handed a chunked body past the limit keeps its request
// context until it returns: the connection's read, which would end that
// context through the server's background read, is ended only then.
func TestConcurrent_OversizedBodyPassedOnKeepsItsContext(t *testing.T) {
	result := make(chan error, 1)
	h := bodyExtensionServer(minimumBodyConfig(30*time.Second), func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		if maxErr := (*http.MaxBytesError)(nil); !errors.As(err, &maxErr) {
			result <- fmt.Errorf("read = %v, want *http.MaxBytesError", err)
			http.Error(w, "unexpected", http.StatusInternalServerError)
			return
		}
		time.Sleep(200 * time.Millisecond)
		result <- r.Context().Err()
		http.Error(w, "too large", http.StatusRequestEntityTooLarge)
	})
	srv := admissionServer(t, h, 30*time.Second)
	resp, err := srv.Client().Do(bodyRequest(t, srv, http.MethodPut, strings.Repeat("x", int(maxDAVBodyBytes)+1), true))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if err := <-result; err != nil {
		t.Fatalf("handler of the oversized body: %v", err)
	}
	if resp.StatusCode != http.StatusRequestEntityTooLarge || !resp.Close {
		t.Fatalf("oversized body = %d (Connection %q), want the handler's 413 with Connection: close", resp.StatusCode, resp.Header.Get("Connection"))
	}
}

// Over HTTP/2 a body of declared length is read on to the end of its stream
// before the handler runs, so the trailers that come with that end reach the
// handler.
func TestConcurrent_HTTP2BodyIsReadToItsEndWithItsTrailers(t *testing.T) {
	trailer := make(chan string, 1)
	h := bodyExtensionServer(minimumBodyConfig(30*time.Second), func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		trailer <- r.Trailer.Get("X-Checksum")
		w.WriteHeader(http.StatusOK)
	})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, davUser(r))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, srv.URL+"/dav/ext/resource", strings.NewReader("body"))
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = int64(len("body"))
	req.Trailer = http.Header{"X-Checksum": {"abc"}}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.ProtoMajor != 2 || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT = %d over HTTP/%d, want 200 over HTTP/2", resp.StatusCode, resp.ProtoMajor)
	}
	if got := <-trailer; got != "abc" {
		t.Fatalf("handler saw trailer %q, want the client's %q", got, "abc")
	}
}

// A body of unknown length sent with a method that defines none is judged
// without a read that could invite it: over HTTP/2, where net/http drops the
// Expect field yet sends 100 Continue at the first read, and over HTTP/1.1
// when 100-continue is among the client's expectations. An HTTP/2 request
// without a body, whose length is zero, carries none.
func TestBodylessMethodBodyIsJudgedWithoutInvitingIt(t *testing.T) {
	for _, tt := range []struct {
		name          string
		protoMajor    int
		contentLength int64
		expect        string
		want          bool
	}{
		{name: "HTTP/2 of unknown length", protoMajor: 2, contentLength: -1, want: true},
		{name: "HTTP/1.1 expecting 100 Continue among others", protoMajor: 1, contentLength: -1, expect: "x-other, 100-Continue", want: true},
		{name: "HTTP/2 without a body", protoMajor: 2, contentLength: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/dav/calendars/1/a.ics", nil)
			req.ProtoMajor = tt.protoMajor
			req.Body = panickingBody{}
			req.ContentLength = tt.contentLength
			if tt.expect != "" {
				req.Header.Set("Expect", tt.expect)
			}
			if got, err := requestCarriesBody(req); err != nil || got != tt.want {
				t.Fatalf("requestCarriesBody = %v, %v; want %v", got, err, tt.want)
			}
		})
	}
}

// endReader is an HTTP/2 stream declared empty but left open: it reports its
// end only after delay, carrying data if given, and records that it was read
// to that end.
type endReader struct {
	delay time.Duration
	data  string
	ended atomic.Bool
}

func (r *endReader) Read(p []byte) (int, error) {
	time.Sleep(r.delay)
	if r.data != "" {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	r.ended.Store(true)
	return 0, io.EOF
}

func (r *endReader) Close() error { return nil }

// An HTTP/2 stream whose headers declare a length of zero but leave the
// stream open is read to its end before a read's handler is served -- and its
// snapshot opened -- so the handler never waits on it; a stream that carries
// bytes all the same is refused 400.
func TestOpenEmptyHTTP2BodyIsReadToItsEndBeforeTheHandler(t *testing.T) {
	for _, tt := range []struct {
		name     string
		data     string
		wantCode int
	}{
		{name: "ends empty", wantCode: http.StatusOK},
		{name: "carries bytes", data: "<propfind/>", wantCode: http.StatusBadRequest},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body := &endReader{delay: 50 * time.Millisecond, data: tt.data}
			endedFirst := false
			h := bodyExtensionServer(minimumBodyConfig(2*time.Second), func(w http.ResponseWriter, r *http.Request) {
				endedFirst = body.ended.Load()
				echoBodyLength(w, r)
			})
			req := davUser(httptest.NewRequest("PROPFIND", "/dav/ext/resource", nil))
			req.ProtoMajor, req.ProtoMinor = 2, 0
			req.Body = body
			req.ContentLength = 0
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != tt.wantCode {
				t.Fatalf("PROPFIND = %d, want %d: %s", rr.Code, tt.wantCode, rr.Body.String())
			}
			if tt.wantCode == http.StatusOK && !endedFirst {
				t.Fatal("the handler ran before the stream reached its end")
			}
		})
	}
}

// A body of unknown length that holds its first buffer never waits to grow:
// with a request queued ahead for room that this body's part keeps from it,
// the queue would let neither through until their deadlines. The growing
// body is refused at once instead, and once it returns its part the queued
// request is admitted.
func TestConcurrent_GrowingBodyNeverWaitsHoldingItsPart(t *testing.T) {
	h := bodyExtensionServer(minimumBodyConfig(time.Second), echoBodyLength)
	budget := h.bufferedBodyBudget()
	growing := &bodyReservation{budget: budget}
	if err := growing.grow(t.Context(), undeclaredBodyStep); err != nil {
		t.Fatal(err)
	}
	declared := &bodyReservation{budget: budget}
	admitted := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		admitted <- declared.grow(ctx, maxDAVBodyBytes)
	}()
	// A request waiting in the queue makes every TryAcquire fail.
	deadline := time.Now().Add(5 * time.Second)
	for budget.TryAcquire(1) {
		budget.Release(1)
		if time.Now().After(deadline) {
			t.Fatal("the declared body never queued")
		}
		time.Sleep(time.Millisecond)
	}
	start := time.Now()
	if err := growing.growHolding(maxDAVBodyBytes - undeclaredBodyStep); !errors.Is(err, errBodyBudgetExhausted) {
		t.Fatalf("growth = %v, want errBodyBudgetExhausted at once", err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("growth refused after %s, want at once", elapsed)
	}
	growing.release()
	select {
	case err := <-admitted:
		if err != nil {
			t.Fatalf("declared body = %v, want admitted once the growing body returned its part", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the declared body was never admitted")
	}
	declared.release()
}

// Over HTTP/2 the stream's read timer runs from its headers; a handler that
// takes a while before it reads the body does not move that timer later, so
// a withheld body is refused at the server's read deadline, not one counted
// afresh from the read.
func TestConcurrent_HTTP2BodyReadKeepsTheStreamsReadTimer(t *testing.T) {
	const readTimeout, writeTimeout, delay = time.Second, 10 * time.Second, 700 * time.Millisecond
	cfg := minimumBodyConfig(writeTimeout)
	cfg.HTTP.ReadTimeout = readTimeout
	h := bodyExtensionServer(cfg, echoBodyLength)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay) // authorization that takes a while
		h.ServeHTTP(w, davUser(r))
	}))
	srv.EnableHTTP2 = true
	srv.Config.ReadTimeout = readTimeout
	srv.Config.WriteTimeout = writeTimeout
	srv.StartTLS()
	t.Cleanup(srv.Close)

	withheld, release := io.Pipe()
	t.Cleanup(func() { release.Close() })
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, srv.URL+"/dav/ext/resource", withheld)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = 100
	start := time.Now()
	resp, err := srv.Client().Do(req)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("PUT after %s: %v", elapsed, err)
	}
	resp.Body.Close()
	if resp.ProtoMajor != 2 || resp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("withheld body = %d over HTTP/%d, want 408 over HTTP/2", resp.StatusCode, resp.ProtoMajor)
	}
	if elapsed > readTimeout+300*time.Millisecond {
		t.Fatalf("withheld body refused after %s, want at the %s stream read deadline", elapsed, readTimeout)
	}
}

// An extension route handed an oversized body may hijack the connection and
// hand it on; the server then leaves the connection's read deadline to its
// new owner rather than expiring it when the route returns -- whether the
// server tracks hijacks (readdeadline) or cannot tell one, wrapping nothing
// or tracking read deadlines but not connection states: where it cannot
// tell, it leaves every connection's read to its own timeout.
func TestConcurrent_HijackedConnectionKeepsItsReadDeadline(t *testing.T) {
	for _, tracking := range []string{"all", "none", "deadlines only"} {
		t.Run(tracking, func(t *testing.T) {
			readErr := make(chan error, 1)
			h := bodyExtensionServer(minimumBodyConfig(30*time.Second), func(w http.ResponseWriter, _ *http.Request) {
				conn, buf, err := http.NewResponseController(w).Hijack()
				if err != nil {
					readErr <- err
					return
				}
				go func() {
					defer conn.Close()
					// By now the route has returned and the server has done
					// what it does after it.
					time.Sleep(200 * time.Millisecond)
					if _, err := io.WriteString(conn, "ready\n"); err != nil {
						readErr <- err
						return
					}
					_, err := buf.ReadString('\n')
					readErr <- err
				}()
			})
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h.ServeHTTP(w, davUser(r))
			}))
			if tracking != "none" {
				srv.Listener = readdeadline.Listener(srv.Listener)
				srv.Config.ConnContext = readdeadline.ConnContext
			}
			if tracking == "all" {
				srv.Config.ConnState = readdeadline.ConnState
			}
			srv.Start()
			t.Cleanup(srv.Close)

			conn, err := net.Dial("tcp", srv.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { conn.Close() })
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			if _, err := fmt.Fprintf(conn, "PUT /dav/ext/resource HTTP/1.1\r\nHost: calcard.test\r\nContent-Length: %d\r\n\r\n", maxDAVBodyBytes+1); err != nil {
				t.Fatal(err)
			}
			if line, err := bufio.NewReader(conn).ReadString('\n'); err != nil || line != "ready\n" {
				t.Fatalf("new owner said %q, %v; want ready", line, err)
			}
			time.Sleep(100 * time.Millisecond)
			if _, err := io.WriteString(conn, "ping\n"); err != nil {
				t.Fatal(err)
			}
			if err := <-readErr; err != nil {
				t.Fatalf("the new owner's read failed: %v, want the connection's deadline left to it", err)
			}
		})
	}
}

type failingBody struct{ err error }

func (b failingBody) Read([]byte) (int, error) { return 0, b.err }
func (failingBody) Close() error               { return nil }

// A GET whose chunked body fails before its first byte is neither a body nor
// none: it is refused as any body that cannot be read is, not served as if it
// had none -- 400 when its framing is broken, 408 when it never arrived.
func TestBodylessMethodWithAnUnreadableBodyIsRefused(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want int
	}{
		{name: "malformed", err: errors.New("malformed chunked encoding"), want: http.StatusBadRequest},
		{name: "withheld", err: os.ErrDeadlineExceeded, want: http.StatusRequestTimeout},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := bodyExtensionServer(minimumBodyConfig(2*time.Second), func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			})
			req := httptest.NewRequest(http.MethodGet, "/dav/ext/resource", nil)
			req.Body = failingBody{err: tt.err}
			req.ContentLength = -1
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, davUser(req))
			if rr.Code != tt.want {
				t.Fatalf("GET = %d, want %d for a body that cannot be read", rr.Code, tt.want)
			}
			if rr.Header().Get("Connection") != "close" {
				t.Fatal("refusal left the connection open over an unread body")
			}
		})
	}
}

// blockingWriter blocks its first Write, reporting it on writing, until
// proceed closes.
type blockingWriter struct {
	writing chan struct{}
	proceed chan struct{}
	once    sync.Once
	bytes.Buffer
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	w.once.Do(func() {
		close(w.writing)
		<-w.proceed
	})
	return w.Buffer.Write(p)
}

// A declared body whose read fails before its first byte holds nothing for
// capture to keep: its reservation is free while its record waits for
// capture's writer, busy with another request's record, and the record names
// the failure.
func TestConcurrent_FailedEmptyCapturedBodyHoldsNoBudget(t *testing.T) {
	h := bodyExtensionServer(minimumBodyConfig(2*time.Second), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	sink := &blockingWriter{writing: make(chan struct{}), proceed: make(chan struct{})}
	handler := capturedDAV(h, sink, &store.User{ID: 1})
	var served sync.WaitGroup
	served.Go(func() {
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("PROPFIND", "/dav/ext/resource", nil))
	})
	<-sink.writing
	served.Go(func() {
		req := httptest.NewRequest("PROPFIND", "/dav/ext/resource", nil)
		req.Body = failingBody{err: errors.New("connection reset")}
		req.ContentLength = maxDAVBodyBytes
		handler.ServeHTTP(httptest.NewRecorder(), req)
	})
	// The failed read and its refusal take far less; its record then waits
	// for the writer.
	time.Sleep(200 * time.Millisecond)
	whole := h.bufferedBodyBudget().TryAcquire(maxDAVBodyBytes)
	if whole {
		h.bufferedBodyBudget().Release(maxDAVBodyBytes)
	}
	close(sink.proceed)
	served.Wait()
	if !whole {
		t.Fatal("a body that failed before its first byte kept its reservation while its record waited")
	}
	if !strings.Contains(sink.String(), "connection reset") {
		t.Fatalf("capture = %s, want the read failure recorded", sink.String())
	}
}

// capturedDAV serves h as user behind traffic capture writing to out.
func capturedDAV(h *DavServer, out io.Writer, user *store.User) http.Handler {
	return trafficcapture.Middleware(trafficcapture.Options{Writer: out})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(auth.WithUser(r.Context(), user)))
	}))
}

// A PUT validator may change the bytes it is handed in place; with traffic
// capture on, capture still records the calendar object the client sent.
func TestCapturedPutBodySurvivesAValidatorChangingIt(t *testing.T) {
	d := objectWriteDomains[0]
	h := NewDavServer(Options{
		Store: &store.Store{
			Calendars:  &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: {ID: 5, UserID: 1, Name: "Owner"}}},
			Events:     &fakeEventRepo{events: map[string]*store.Event{}},
			Locks:      &fakeLockRepo{},
			ACLEntries: &fakeACLRepo{},
		},
		Extensions: []Extension{extensionFunc(func(reg *Registry) {
			reg.RegisterPutValidator("/dav/calendars", func(v PutValidation) error {
				copy(v.Body, bytes.Repeat([]byte("Z"), len(v.Body)))
				return errors.New("refused by the validator")
			})
		})},
	})
	var capture bytes.Buffer
	sent := d.body("new")
	req := httptest.NewRequest(http.MethodPut, d.collectionPath+"/new"+d.extension, strings.NewReader(sent))
	req.Header.Set("Content-Type", d.contentType)
	capturedDAV(h, &capture, &store.User{ID: 1}).ServeHTTP(httptest.NewRecorder(), req)

	var record trafficcapture.Record
	if err := json.Unmarshal(capture.Bytes(), &record); err != nil {
		t.Fatalf("capture = %q: %v", capture.String(), err)
	}
	if record.Body != sent {
		t.Fatalf("captured body = %q, want the object the client sent", record.Body)
	}
}

// A chunked body that turns out empty returns its reservation at once even
// with traffic capture on, which records it as empty: a handler holding such
// a request leaves the whole budget to others.
func TestEmptyCapturedBodyHoldsNoBudget(t *testing.T) {
	var h *DavServer
	free := make(chan bool, 1)
	h = bodyExtensionServer(minimumBodyConfig(2*time.Second), func(w http.ResponseWriter, _ *http.Request) {
		whole := h.bufferedBodyBudget().TryAcquire(maxDAVBodyBytes)
		if whole {
			h.bufferedBodyBudget().Release(maxDAVBodyBytes)
		}
		free <- whole
		w.WriteHeader(http.StatusOK)
	})
	var capture bytes.Buffer
	req := httptest.NewRequest("PROPFIND", "/dav/ext/resource", nil)
	req.Body = io.NopCloser(strings.NewReader(""))
	req.ContentLength = -1
	capturedDAV(h, &capture, &store.User{ID: 1}).ServeHTTP(httptest.NewRecorder(), req)
	if !<-free {
		t.Fatal("an empty body kept part of the budget while its handler ran")
	}
	var record trafficcapture.Record
	if err := json.Unmarshal(capture.Bytes(), &record); err != nil {
		t.Fatalf("capture = %q: %v", capture.String(), err)
	}
	if record.Body != "" || record.BodyUnread || record.BodyReadError != "" {
		t.Fatalf("record = %+v, want an empty body read to its end", record)
	}
}

// A method that defines no body, sent with a chunked body that turns out
// empty, is not held up waiting for body memory it never needs: with the
// whole budget taken, a DELETE is still served at once.
func TestBodylessMethodWithAnEmptyChunkedBodyIsNotAdmitted(t *testing.T) {
	d := objectWriteDomains[0]
	h := objectWriteServer(&fakeLockRepo{}, nil)
	if err := h.bufferedBodyBudget().Acquire(t.Context(), config.DefaultDAVMaxBufferedBodyBytes); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodDelete, d.collectionPath+"/event"+d.extension, nil)
	req.Body = io.NopCloser(strings.NewReader(""))
	req.ContentLength = -1
	ctx, cancel := context.WithTimeout(auth.WithUser(req.Context(), &store.User{ID: 1}), 2*time.Second)
	defer cancel()
	rr := httptest.NewRecorder()
	start := time.Now()
	h.ServeHTTP(rr, req.WithContext(ctx))
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("DELETE answered %d after %s, want at once", rr.Code, elapsed)
	}
	if rr.Code == http.StatusServiceUnavailable || rr.Code == http.StatusUnsupportedMediaType {
		t.Fatalf("DELETE = %d, want it served: %s", rr.Code, rr.Body.String())
	}
}
