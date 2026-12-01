package dav

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// snapshotLifetimeFixture is a user owning a calendar with one event, served
// by a DAV server over a pool the test can watch.
type snapshotLifetimeFixture struct {
	database *store.Store
	pool     *sql.DB
	dsn      string
	user     *store.User
	calendar string
	event    string
	eventICS string
}

func newSnapshotLifetimeFixture(t *testing.T) snapshotLifetimeFixture {
	t.Helper()
	var f snapshotLifetimeFixture
	f.database = openDAVPostgresStore(t, func(dsn string) (*sql.DB, error) {
		pool, err := sql.Open("postgres", dsn)
		f.pool, f.dsn = pool, dsn
		return pool, err
	})
	ctx := t.Context()
	user, err := f.database.Users.UpsertOAuthUser(ctx, "snapshot-lifetime", "snapshot-lifetime@example.test", "Snapshot Lifetime", "Snapshot")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	cal, err := f.database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: "Lifetime"})
	if err != nil {
		t.Fatalf("create calendar: %v", err)
	}
	f.user = user
	f.calendar = fmt.Sprintf("/dav/calendars/%d/", cal.ID)
	f.event = f.calendar + "a.ics"
	f.eventICS = buildCalendarObject(buildVEvent("snapshot-lifetime-a", "SUMMARY:A"))
	put := newCalendarPutRequest(f.event, strings.NewReader(f.eventICS))
	rr := httptest.NewRecorder()
	NewDavServer(Options{Store: f.database}).ServeHTTP(rr, put.WithContext(auth.WithUser(put.Context(), user)))
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT %s = %d: %s", f.event, rr.Code, rr.Body.String())
	}
	return f
}

func (f snapshotLifetimeFixture) request(ctx context.Context, method, target, depth string, body io.Reader) *http.Request {
	req := httptest.NewRequestWithContext(auth.WithUser(ctx, f.user), method, target, body)
	if depth != "" {
		req.Header.Set("Depth", depth)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/xml; charset=utf-8")
	}
	return req
}

const snapshotLifetimePropfind = `<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:prop><d:displayname/><d:getetag/></d:prop></d:propfind>`

const snapshotLifetimeCalendarQuery = `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter>
</C:calendar-query>`

// A client that sends its request body slowly holds no database connection
// while it does: the body is read into memory before the read snapshot opens.
func TestPostgres_ReadSnapshotNotHeldWhileRequestBodyArrives(t *testing.T) {
	f := newSnapshotLifetimeFixture(t)
	h := NewDavServer(Options{Store: f.database})

	for _, method := range []string{"PROPFIND", "REPORT"} {
		t.Run(method, func(t *testing.T) {
			payload := snapshotLifetimePropfind
			if method == "REPORT" {
				payload = snapshotLifetimeCalendarQuery
			}
			body, sender := io.Pipe()
			req := f.request(t.Context(), method, f.calendar, "1", body)
			req.ContentLength = -1
			answered := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				rr := httptest.NewRecorder()
				h.ServeHTTP(rr, req)
				answered <- rr
			}()

			// A pipe write returns once the handler has read it, so the
			// handler is now waiting on the rest of the body.
			half := len(payload) / 2
			if _, err := io.WriteString(sender, payload[:half]); err != nil {
				t.Fatalf("send first half: %v", err)
			}
			if inUse := f.pool.Stats().InUse; inUse != 0 {
				t.Errorf("%d connections in use while the request body is still arriving, want 0", inUse)
			}
			if _, err := io.WriteString(sender, payload[half:]); err != nil {
				t.Fatalf("send second half: %v", err)
			}
			_ = sender.Close()

			rr := <-answered
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("%s = %d, want 207: %s", method, rr.Code, rr.Body.String())
			}
		})
	}
}

// blockingResponseWriter is a client that stops reading its response: the
// first Write blocks, as one does once the TCP window fills, until the test
// lets it through.
type blockingResponseWriter struct {
	header  http.Header
	status  int
	body    bytes.Buffer
	once    sync.Once
	writing chan struct{}
	proceed chan struct{}
}

func newBlockingResponseWriter() *blockingResponseWriter {
	return &blockingResponseWriter{header: http.Header{}, writing: make(chan struct{}), proceed: make(chan struct{})}
}

func (w *blockingResponseWriter) Header() http.Header { return w.header }

func (w *blockingResponseWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *blockingResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	w.once.Do(func() { close(w.writing) })
	<-w.proceed
	return w.body.Write(p)
}

// The read snapshot's connection is back in the pool before any of the
// response is written, so a client that reads its answer slowly, or not at
// all, holds none -- and the answer, built before the write, is complete.
func TestPostgres_ReadSnapshotReleasedBeforeResponseIsWritten(t *testing.T) {
	f := newSnapshotLifetimeFixture(t)
	h := NewDavServer(Options{Store: f.database})

	for _, tt := range []struct {
		method, target, depth, body string
		status                      int
		want                        string
	}{
		{http.MethodGet, f.event, "", "", http.StatusOK, "SUMMARY:A"},
		{"PROPFIND", f.calendar, "1", snapshotLifetimePropfind, http.StatusMultiStatus, "a.ics"},
		{"REPORT", f.calendar, "1", snapshotLifetimeCalendarQuery, http.StatusMultiStatus, "SUMMARY:A"},
	} {
		t.Run(tt.method, func(t *testing.T) {
			var body io.Reader
			if tt.body != "" {
				body = strings.NewReader(tt.body)
			}
			req := f.request(t.Context(), tt.method, tt.target, tt.depth, body)
			w := newBlockingResponseWriter()
			done := make(chan struct{})
			go func() {
				defer close(done)
				h.ServeHTTP(w, req)
			}()

			select {
			case <-w.writing:
			case <-time.After(10 * time.Second):
				close(w.proceed)
				t.Fatal("the handler never wrote its response")
			}
			inUse := f.pool.Stats().InUse
			close(w.proceed)
			<-done
			if inUse != 0 {
				t.Errorf("%d connections in use while the response write is blocked, want 0", inUse)
			}
			if w.status != tt.status || !strings.Contains(w.body.String(), tt.want) {
				t.Fatalf("%s %s = %d, want %d containing %q: %s", tt.method, tt.target, w.status, tt.status, tt.want, w.body.String())
			}
		})
	}
}

// With every read snapshot slot taken, sign-in and writes still get a
// connection, and a DAV read past the cap waits only as long as its deadline
// -- the REPORT deadline for a REPORT, which starts before the wait -- and is
// answered 503 with Retry-After without having taken a connection.
func TestPostgres_ReadSnapshotSlotsLeaveConnectionsForOtherWork(t *testing.T) {
	f := newSnapshotLifetimeFixture(t)
	const poolSize, snapshotSlots = 3, 2
	f.pool.SetMaxOpenConns(poolSize)
	cfg := &config.Config{}
	cfg.DB.MaxReadSnapshotConns = snapshotSlots
	cfg.DAV.ReportTimeout = 750 * time.Millisecond
	h := NewDavServer(Options{Config: cfg, Store: f.database})

	// Hold the snapshot slots with PROPFINDs whose reads wait on a lock taken
	// from outside the pool.
	locker, err := sql.Open("postgres", f.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { locker.Close() })
	lock, err := locker.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	unlocked := false
	unlock := func() {
		if !unlocked {
			unlocked = true
			_ = lock.Rollback()
		}
	}
	t.Cleanup(unlock)
	if _, err := lock.Exec(`LOCK TABLE calendars IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatalf("lock calendars: %v", err)
	}

	held := make(chan *httptest.ResponseRecorder, snapshotSlots)
	for range snapshotSlots {
		req := f.request(t.Context(), "PROPFIND", f.calendar, "1", strings.NewReader(snapshotLifetimePropfind))
		go func() {
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			held <- rr
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for f.pool.Stats().InUse < snapshotSlots {
		if time.Now().After(deadline) {
			t.Fatalf("snapshot holders never took their connections: %+v", f.pool.Stats())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Two more DAV reads arrive: a REPORT with no deadline but its own, and a
	// PROPFIND whose request deadline is the router's write timeout.
	excess := make(chan *httptest.ResponseRecorder, 2)
	report := f.request(t.Context(), "REPORT", f.calendar, "1", strings.NewReader(snapshotLifetimeCalendarQuery))
	propfindCtx, cancelPropfind := context.WithTimeout(t.Context(), 750*time.Millisecond)
	defer cancelPropfind()
	propfind := f.request(propfindCtx, "PROPFIND", f.calendar, "1", strings.NewReader(snapshotLifetimePropfind))
	for _, req := range []*http.Request{report, propfind} {
		go func() {
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			excess <- rr
		}()
	}
	time.Sleep(150 * time.Millisecond)

	// Sign-in upserts the user and creates a session; both get a connection.
	signIn, cancelSignIn := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer cancelSignIn()
	user, err := f.database.Users.UpsertOAuthUser(signIn, "snapshot-lifetime-2", "snapshot-lifetime-2@example.test", "Second", "Second")
	if err != nil {
		t.Fatalf("sign-in user upsert with every snapshot slot taken: %v", err)
	}
	if _, err := f.database.Sessions.Create(signIn, store.Session{ID: "snapshot-lifetime-session", UserID: user.ID, ExpiresAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatalf("sign-in session write with every snapshot slot taken: %v", err)
	}

	for range 2 {
		rr := <-excess
		if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") == "" {
			t.Errorf("DAV read past the snapshot cap = %d (Retry-After %q), want 503 with Retry-After: %s", rr.Code, rr.Header().Get("Retry-After"), rr.Body.String())
		}
	}
	if inUse := f.pool.Stats().InUse; inUse > snapshotSlots {
		t.Errorf("%d connections in use after the excess reads were refused, want at most %d", inUse, snapshotSlots)
	}

	unlock()
	for range snapshotSlots {
		if rr := <-held; rr.Code != http.StatusMultiStatus {
			t.Errorf("held PROPFIND = %d, want 207: %s", rr.Code, rr.Body.String())
		}
	}
	if inUse := f.pool.Stats().InUse; inUse != 0 {
		t.Errorf("%d connections still in use after every request finished", inUse)
	}
}
