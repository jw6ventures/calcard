package dav

import (
	"bufio"
	"context"
	"database/sql"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// heldBodyBytes counts the request-body bytes handlers have read and not yet
// finished with, and the most it reached.
type heldBodyBytes struct {
	now, peak atomic.Int64
}

func (h *heldBodyBytes) add(n int64) {
	now := h.now.Add(n)
	for {
		peak := h.peak.Load()
		if now <= peak || h.peak.CompareAndSwap(peak, now) {
			return
		}
	}
}

// countingBody is a request body of size bytes that counts what is read of
// it, into its own total and into held.
type countingBody struct {
	remaining int64
	read      atomic.Int64
	held      *heldBodyBytes
}

func (b *countingBody) Read(p []byte) (int, error) {
	if b.remaining == 0 {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), b.remaining))
	for i := range p[:n] {
		p[i] = 'x'
	}
	b.remaining -= int64(n)
	b.read.Add(int64(n))
	if b.held != nil {
		b.held.add(int64(n))
	}
	return n, nil
}

func (b *countingBody) Close() error { return nil }

func davUser(r *http.Request) *http.Request {
	return r.WithContext(auth.WithUser(r.Context(), &store.User{ID: 1}))
}

// A burst of reads queued for snapshot slots holds no more request-body memory
// than the buffered-body budget, however many arrive: each reserves its body
// before reading it, and one that finds no room by its deadline is refused 503
// without reading its body at all.
func TestReadBodyMemoryBoundedWhileReadsQueueForSlots(t *testing.T) {
	const (
		budget   = 1 << 20
		bodySize = 256 << 10
		readers  = 12
	)
	cfg := &config.Config{}
	cfg.DB.MaxReadSnapshotConns = 1
	cfg.DAV.MaxBufferedBodyBytes = budget
	h := NewDavServer(Options{Config: cfg, Store: &store.Store{}})
	// Every slot is taken, so no read gets past the wait.
	h.readSnapshotSlots() <- struct{}{}

	const deadline = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	held := &heldBodyBytes{}
	bodies := make([]*countingBody, readers)
	codes := make([]*httptest.ResponseRecorder, readers)
	start := time.Now()
	var wg sync.WaitGroup
	for i := range readers {
		body := &countingBody{remaining: bodySize, held: held}
		bodies[i] = body
		req := davUser(httptest.NewRequestWithContext(ctx, "PROPFIND", "/dav/calendars/", body))
		req.Header.Set("Depth", "1")
		if i%2 == 0 {
			req.ContentLength = bodySize
		} else {
			req.ContentLength = -1 // chunked
		}
		wg.Go(func() {
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			codes[i] = rr
			held.add(-body.read.Load())
		})
	}
	wg.Wait()
	elapsed := time.Since(start)

	if peak := held.peak.Load(); peak > budget {
		t.Errorf("reads queued for a slot held %d request-body bytes at once, want at most the %d budget", peak, budget)
	}
	unread := 0
	for i, rr := range codes {
		if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") == "" {
			t.Errorf("read %d = %d (Retry-After %q), want 503 with Retry-After", i, rr.Code, rr.Header().Get("Retry-After"))
		}
		if bodies[i].read.Load() == 0 {
			unread++
		}
	}
	if unread == 0 {
		t.Errorf("every read's body was read, want those past the budget refused unread")
	}
	if elapsed > deadline+time.Second {
		t.Errorf("reads were refused after %s, want within their %s deadline", elapsed, deadline)
	}
}

// admissionServer serves h over a real connection with the production
// server's write timeout, and ends each request's context at that timeout as
// the router's requestDeadline does.
func admissionServer(t *testing.T, h *DavServer, writeTimeout time.Duration) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), writeTimeout)
		defer cancel()
		h.ServeHTTP(w, davUser(r.WithContext(ctx)))
	}))
	srv.Config.WriteTimeout = writeTimeout
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

// net/http stops accepting a response's bytes at the write timeout, so a read
// refused for want of a slot or of body memory is refused before it: the
// client receives the 503 and its Retry-After rather than a closed
// connection.
func TestReadRefusalIsDeliveredBeforeTheWriteTimeout(t *testing.T) {
	const writeTimeout = time.Second
	propfind := `<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:prop><d:getetag/></d:prop></d:propfind>`
	for _, tt := range []struct {
		name, method, target, body string
		hold                       func(*DavServer)
	}{
		{"GET waiting for a slot", http.MethodGet, "/dav/calendars/1/a.ics", "", holdSnapshotSlots},
		{"PROPFIND waiting for a slot", "PROPFIND", "/dav/calendars/", propfind, holdSnapshotSlots},
		{"PROPFIND waiting for body memory", "PROPFIND", "/dav/calendars/", propfind, holdBodyBudget},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.HTTP.WriteTimeout = writeTimeout
			cfg.DB.MaxReadSnapshotConns = 1
			cfg.DAV.MaxBufferedBodyBytes = config.MaxDAVRequestBodyBytes
			h := NewDavServer(Options{Config: cfg, Store: &store.Store{}})
			tt.hold(h)
			srv := admissionServer(t, h, writeTimeout)

			var body io.Reader
			if tt.body != "" {
				body = strings.NewReader(tt.body)
			}
			req, err := http.NewRequestWithContext(t.Context(), tt.method, srv.URL+tt.target, body)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Depth", "0")
			start := time.Now()
			resp, err := srv.Client().Do(req)
			if err != nil {
				t.Fatalf("%s after %s: %v, want a 503 response", tt.method, time.Since(start), err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
				t.Fatalf("%s = %d (Retry-After %q), want 503 with Retry-After", tt.method, resp.StatusCode, resp.Header.Get("Retry-After"))
			}
			if _, err := io.ReadAll(resp.Body); err != nil {
				t.Fatalf("read 503 body: %v", err)
			}
		})
	}
}

func holdSnapshotSlots(h *DavServer) {
	slots := h.readSnapshotSlots()
	for range cap(slots) {
		slots <- struct{}{}
	}
}

func holdBodyBudget(h *DavServer) {
	if err := h.bufferedBodyBudget().Acquire(context.Background(), h.cfg.DAV.MaxBufferedBodyBytes); err != nil {
		panic(err)
	}
}

// GET, HEAD and OPTIONS define no body, so one sent with them is refused 415
// (RFC 4918 §8.4) before it is read or buffered: a declared length unread,
// even past the 10 MiB a body may reach, and a chunked one after at most the
// byte that shows it is there.
func TestBodylessReadMethodsRefuseABodyUnread(t *testing.T) {
	h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodOptions} {
		for _, tt := range []struct {
			name     string
			length   int64
			size     int64
			maxBytes int64
		}{
			{"declared", 1000, 1000, 0},
			{"declared past the body limit", maxDAVBodyBytes + 1, maxDAVBodyBytes + 1, 0},
			{"chunked", -1, 1000, 1},
		} {
			t.Run(method+" "+tt.name, func(t *testing.T) {
				body := &countingBody{remaining: tt.size}
				req := davUser(httptest.NewRequest(method, "/dav/calendars/1/a.ics", body))
				req.ContentLength = tt.length
				rr := httptest.NewRecorder()
				h.ServeHTTP(rr, req)
				if rr.Code != http.StatusUnsupportedMediaType {
					t.Fatalf("%s with a %s body = %d, want 415: %s", method, tt.name, rr.Code, rr.Body.String())
				}
				if read := body.read.Load(); read > tt.maxBytes {
					t.Fatalf("%s with a %s body read %d bytes of it before refusing it, want at most %d", method, tt.name, read, tt.maxBytes)
				}
			})
		}
	}
}

// A client that asks before sending a body (Expect: 100-continue, RFC 9110
// §10.1.1) is answered 415 for a GET without being invited to send it.
func TestBodylessReadRefusedWithoutContinue(t *testing.T) {
	h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
	srv := admissionServer(t, h, 5*time.Second)
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(conn, "GET /dav/calendars/1/a.ics HTTP/1.1\r\nHost: calcard.test\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("first response = %d, want 415 without 100 Continue", resp.StatusCode)
	}
}

// An extension route for a bodyless method decides about the body itself, so
// the server neither refuses nor drops it.
func TestExtensionGetReceivesItsBody(t *testing.T) {
	h := NewDavServer(Options{
		Config: &config.Config{},
		Store:  &store.Store{},
		Extensions: []Extension{extensionFunc(func(r *Registry) {
			r.RegisterCollection("/dav/pro")
			r.RegisterMethod(http.MethodGet, "/dav/pro", MethodOptions{Auth: MethodAuthRequired}, func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write(body)
			})
		})},
	})
	req := davUser(httptest.NewRequest(http.MethodGet, "/dav/pro/resource", strings.NewReader("query")))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusAccepted || rr.Body.String() != "query" {
		t.Fatalf("extension GET = %d %q, want 202 echoing its body", rr.Code, rr.Body.String())
	}
}

// A read whose snapshot cannot be opened for a reason other than its deadline
// is the server's failure, 500, not the 503 that tells a client to retry a
// read refused for capacity -- even for a REPORT, whose deadline is canceled
// along with the failed attempt.
func TestReadSnapshotOpenFailureIsAServerError(t *testing.T) {
	db, err := sql.Open("postgres", "postgres://calcard.invalid/calcard")
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	cfg := &config.Config{}
	cfg.HTTP.WriteTimeout = 15 * time.Second
	cfg.DAV.ReportTimeout = 10 * time.Second
	h := NewDavServer(Options{Config: cfg, Store: store.New(db)})

	for _, method := range []string{"PROPFIND", "REPORT"} {
		t.Run(method, func(t *testing.T) {
			body := `<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:prop><d:getetag/></d:prop></d:propfind>`
			if method == "REPORT" {
				body = snapshotLifetimeCalendarQuery
			}
			req := davUser(httptest.NewRequest(method, "/dav/calendars/1/", strings.NewReader(body)))
			req.Header.Set("Depth", "1")
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("%s with a closed database = %d (Retry-After %q), want 500: %s", method, rr.Code, rr.Header().Get("Retry-After"), rr.Body.String())
			}
		})
	}
}

// A read's buffered body is held once: the handler's readDAVBody takes the
// bytes bufferRequestBody reserved and read, rather than reading them into a
// second buffer.
func TestReadDAVBodyTakesTheBufferedBody(t *testing.T) {
	h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
	const runs = 20
	requests := make([]*http.Request, 0, runs+1)
	for range runs + 1 {
		req := httptest.NewRequest("PROPFIND", "/dav/calendars/", strings.NewReader(strings.Repeat("x", 64<<10)))
		buffered, _, err := h.bufferRequestBody(t.Context(), httptest.NewRecorder(), req)
		if err != nil {
			t.Fatal(err)
		}
		requests = append(requests, buffered)
	}
	rr := httptest.NewRecorder()
	var size int
	allocs := testing.AllocsPerRun(runs, func() {
		req := requests[len(requests)-1]
		requests = requests[:len(requests)-1]
		body, err := readDAVBody(rr, req, maxDAVBodyBytes)
		if err != nil {
			t.Fatal(err)
		}
		size = len(body)
	})
	if size != 64<<10 {
		t.Fatalf("readDAVBody returned %d bytes, want %d", size, 64<<10)
	}
	if allocs != 0 {
		t.Fatalf("readDAVBody allocated %v times per buffered body, want it to take the buffer without copying", allocs)
	}
}
