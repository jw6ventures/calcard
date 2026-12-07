package httpserver

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/dav"
	"github.com/jw6ventures/calcard/internal/store"
)

// lockedBuffer is a capture writer the server's goroutines may share.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// rawRouterExchange sends head over a fresh connection to srv, withholding any
// body it declares, and returns the first response and how long it took.
func rawRouterExchange(t *testing.T, srv *httptest.Server, head string) (*http.Response, time.Duration) {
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
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("no response after %s: %v", time.Since(start), err)
	}
	resp.Body.Close()
	return resp, time.Since(start)
}

// With traffic capture on, capture reads no body ahead of the DAV server: a
// GET's chunked body is refused 415 without the 100 Continue a capture read
// would send, a request waiting for body memory is refused 503 while its
// client withholds the body, and the body the DAV server admitted and read is
// still what the capture records.
func TestTrafficCaptureRecordsTheAdmittedDAVBodyWithoutReadingAhead(t *testing.T) {
	db, _, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()

	const writeTimeout = 2 * time.Second
	cfg := &config.Config{BaseURL: "http://localhost:8080"}
	cfg.HTTP.WriteTimeout = writeTimeout
	cfg.DAV.MaxBufferedBodyBytes = config.MaxDAVRequestBodyBytes // room for one body of the largest size

	arrived := make(chan struct{}, 1)
	gate := make(chan struct{})
	var capture lockedBuffer
	router := NewRouterWithOptions(cfg, store.New(db), nil, RouterOptions{
		TrafficCaptureWriter: &capture,
		DAVExtensions: []dav.Extension{davExtensionFunc(func(reg *dav.Registry) {
			reg.RegisterCollection("/dav/ext")
			reg.RegisterMethod(http.MethodPut, "/dav/ext", dav.MethodOptions{Auth: dav.MethodAuthRequired}, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadAll(r.Body)
				arrived <- struct{}{}
				select {
				case <-gate:
				case <-time.After(10 * time.Second):
				}
				w.WriteHeader(http.StatusCreated)
			})
		})},
		DAVAuthMiddleware: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				next.ServeHTTP(w, r.WithContext(auth.WithUser(r.Context(), &store.User{ID: 1})))
			})
		},
	})
	srv := httptest.NewUnstartedServer(router)
	srv.Config.WriteTimeout = writeTimeout
	srv.Start()
	defer srv.Close()

	resp, _ := rawRouterExchange(t, srv, "GET /dav/calendars/1/a.ics HTTP/1.1\r\nHost: calcard.test\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n")
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("chunked GET expecting 100 Continue: first response = %d, want 415 without 100 Continue", resp.StatusCode)
	}

	held := make(chan *http.Response, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPut, srv.URL+"/dav/ext/held", strings.NewReader("<held/>"))
		if err != nil {
			held <- nil
			return
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			held <- nil
			return
		}
		resp.Body.Close()
		held <- resp
	}()
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("the first PUT was not admitted")
	}

	// The admitted PUT holds a few bytes of the budget, so a body declared at
	// the 10 MiB limit does not fit in what is left.
	refused, elapsed := rawRouterExchange(t, srv, fmt.Sprintf("PUT /dav/ext/refused HTTP/1.1\r\nHost: calcard.test\r\nContent-Length: %d\r\n\r\n", config.MaxDAVRequestBodyBytes))
	close(gate)
	if refused.StatusCode != http.StatusServiceUnavailable || !refused.Close {
		t.Fatalf("PUT waiting for body memory = %d (Connection %q), want 503 with Connection: close", refused.StatusCode, refused.Header.Get("Connection"))
	}
	if elapsed >= writeTimeout {
		t.Fatalf("PUT waiting for body memory refused after %s, want before the %s write timeout", elapsed, writeTimeout)
	}
	if first := <-held; first == nil || first.StatusCode != http.StatusCreated {
		t.Fatalf("admitted PUT = %v, want 201", first)
	}

	records := capture.String()
	if !strings.Contains(records, `"path":"/dav/ext/held","headers"`) || !strings.Contains(records, `"body":"<held/>"`) {
		t.Fatalf("capture = %s, want the admitted PUT's body recorded", records)
	}
	for _, line := range strings.Split(strings.TrimSpace(records), "\n") {
		if strings.Contains(line, `"path":"/dav/ext/refused"`) && (!strings.Contains(line, `"body_unread":true`) || !strings.Contains(line, `"expect_status":503`)) {
			t.Fatalf("capture of the refused PUT = %s, want its body unread and the 503", line)
		}
	}
}

// A REPORT extension callback may change the body it is handed in place;
// traffic capture, which records the admitted body only after the request,
// still records the bytes the client sent.
func TestTrafficCaptureRecordsAReportBodyItsCallbackChanged(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	defer db.Close()
	// The REPORT reads inside a read snapshot, which the callback ends unused.
	mock.ExpectBegin()
	mock.ExpectRollback()

	const sent = `<x-mutate xmlns="urn:test"/>`
	var capture lockedBuffer
	router := NewRouterWithOptions(&config.Config{BaseURL: "http://localhost:8080"}, store.New(db), nil, RouterOptions{
		TrafficCaptureWriter: &capture,
		DAVExtensions: []dav.Extension{davExtensionFunc(func(reg *dav.Registry) {
			reg.RegisterReport("/dav/calendars", "x-mutate", func(w http.ResponseWriter, _ *http.Request, ctx dav.RequestContext) bool {
				copy(ctx.Body, bytes.Repeat([]byte("Z"), len(ctx.Body)))
				w.WriteHeader(http.StatusNoContent)
				return true
			})
		})},
		DAVAuthMiddleware: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				next.ServeHTTP(w, r.WithContext(auth.WithUser(r.Context(), &store.User{ID: 1})))
			})
		},
	})
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(sent)))
	if rr.Code != http.StatusNoContent {
		t.Fatalf("REPORT = %d, want the callback's 204: %s", rr.Code, rr.Body.String())
	}
	if got := capture.String(); !strings.Contains(got, `"body":"<x-mutate xmlns=\"urn:test\"/>"`) {
		t.Fatalf("capture = %s, want the body the client sent", got)
	}
}
