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
	"sync/atomic"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// countingBody is a request body of size bytes that counts what is read of it.
type countingBody struct {
	remaining int64
	read      atomic.Int64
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
	return n, nil
}

func (b *countingBody) Close() error { return nil }

func davUser(r *http.Request) *http.Request {
	return r.WithContext(auth.WithUser(r.Context(), &store.User{ID: 1}))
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

// net/http stops accepting a response's bytes at the write timeout, so a
// request refused for want of a snapshot slot or of body memory is refused
// before it: the client receives the 503 and its Retry-After rather than a
// closed connection.
func TestConcurrent_ReadRefusalIsDeliveredBeforeTheWriteTimeout(t *testing.T) {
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

// holdBodyBudget takes the whole buffered-body budget, so no body is admitted.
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
func TestConcurrent_BodylessReadRefusedWithoutContinue(t *testing.T) {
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

// An admitted body is held once: the handler's readDAVBody takes the bytes
// admitRequestBody read, rather than reading them into a second buffer.
func TestReadDAVBodyTakesTheBufferedBody(t *testing.T) {
	const runs = 20
	cfg := &config.Config{}
	cfg.DAV.MaxBufferedBodyBytes = (runs + 1) * config.MaxDAVRequestBodyBytes
	h := NewDavServer(Options{Config: cfg, Store: &store.Store{}})
	requests := make([]*http.Request, 0, runs+1)
	for range runs + 1 {
		req := httptest.NewRequest(http.MethodPut, "/dav/calendars/1/a.ics", strings.NewReader(strings.Repeat("x", 64<<10)))
		buffered, release, ok := h.admitRequestBody(t.Context(), httptest.NewRecorder(), req, false)
		if !ok {
			t.Fatal("body not admitted")
		}
		t.Cleanup(release)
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
