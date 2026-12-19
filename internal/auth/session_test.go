package auth

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/lib/pq"
)

type sessionRepoMock struct {
	createFn        func(context.Context, store.Session) (*store.Session, error)
	getByIDFn       func(context.Context, string) (*store.Session, error)
	touchLastSeenFn func(context.Context, string) error
	deleteFn        func(context.Context, string) error
}

func (m *sessionRepoMock) Create(ctx context.Context, s store.Session) (*store.Session, error) {
	return m.createFn(ctx, s)
}
func (m *sessionRepoMock) GetByID(ctx context.Context, id string) (*store.Session, error) {
	return m.getByIDFn(ctx, id)
}
func (m *sessionRepoMock) ListByUser(context.Context, int64) ([]store.Session, error) {
	return nil, nil
}
func (m *sessionRepoMock) TouchLastSeen(ctx context.Context, id string) error {
	if m.touchLastSeenFn != nil {
		return m.touchLastSeenFn(ctx, id)
	}
	return nil
}
func (m *sessionRepoMock) Delete(ctx context.Context, id string) error {
	if m.deleteFn != nil {
		return m.deleteFn(ctx, id)
	}
	return nil
}
func (m *sessionRepoMock) DeleteByUser(context.Context, int64) error    { return nil }
func (m *sessionRepoMock) DeleteExpired(context.Context) (int64, error) { return 0, nil }

func TestSessionManagerIssueStoresMetadataAndSetsCookie(t *testing.T) {
	var created store.Session
	manager := NewSessionManager(&config.Config{
		BaseURL:        "https://calcard.example",
		TrustedProxies: []string{"10.0.0.0/8"},
	}, &store.Store{
		Sessions: &sessionRepoMock{
			createFn: func(_ context.Context, s store.Session) (*store.Session, error) {
				created = s
				return &s, nil
			},
		},
	})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("User-Agent", "CalCard Test")
	req.Header.Set("X-Forwarded-For", "198.51.100.8, 10.0.0.1")
	req.RemoteAddr = "10.1.1.1:1234"
	rec := httptest.NewRecorder()

	if err := manager.Issue(context.Background(), rec, req, 42); err != nil {
		t.Fatalf("Issue() error = %v", err)
	}

	if created.UserID != 42 || created.ID == "" {
		t.Fatalf("created session = %#v", created)
	}
	if created.UserAgent == nil || *created.UserAgent != "CalCard Test" {
		t.Fatalf("UserAgent = %#v", created.UserAgent)
	}
	if created.IPAddress == nil || *created.IPAddress != "198.51.100.8" {
		t.Fatalf("IPAddress = %#v", created.IPAddress)
	}
	cookie := rec.Result().Cookies()[0]
	if cookie.Name != sessionCookieName || !cookie.Secure || cookie.Value == "" {
		t.Fatalf("cookie = %#v", cookie)
	}
}

func TestSessionManagerClearDeletesStoredSessionAndExpiresCookie(t *testing.T) {
	deleted := ""
	manager := NewSessionManager(&config.Config{BaseURL: "http://localhost:8080"}, &store.Store{
		Sessions: &sessionRepoMock{
			deleteFn: func(_ context.Context, id string) error {
				deleted = id
				return nil
			},
		},
	})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: "session-123"})
	rec := httptest.NewRecorder()
	manager.Clear(context.Background(), rec, req)

	if deleted != "session-123" {
		t.Fatalf("deleted session id = %q", deleted)
	}
	cookie := rec.Result().Cookies()[0]
	if cookie.Value != "" || cookie.Secure {
		t.Fatalf("cookie = %#v", cookie)
	}
}

func TestSessionManagerCurrentUserIDReadsSessionAndTouchesLastSeen(t *testing.T) {
	touched := make(chan string, 1)
	manager := NewSessionManager(&config.Config{BaseURL: "https://calcard.example"}, &store.Store{
		Sessions: &sessionRepoMock{
			getByIDFn: func(_ context.Context, id string) (*store.Session, error) {
				return &store.Session{ID: id, UserID: 55}, nil
			},
			touchLastSeenFn: func(_ context.Context, id string) error {
				touched <- id
				return nil
			},
		},
	})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: "session-55"})

	userID, sessionID, ok, err := manager.CurrentUserID(context.Background(), req)
	if err != nil || !ok || userID != 55 || sessionID != "session-55" {
		t.Fatalf("CurrentUserID() = (%d, %q, %v, %v)", userID, sessionID, ok, err)
	}

	select {
	case got := <-touched:
		if got != "session-55" {
			t.Fatalf("TouchLastSeen() id = %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("TouchLastSeen() was not called")
	}
}

type touchCall struct {
	sessionID   string
	hasDeadline bool
	ctxErr      error
}

// touchRecorder records each TouchLastSeen received by the manager
// newTouchRecordingManager builds.
type touchRecorder struct {
	mu       sync.Mutex
	calls    []touchCall
	touchErr error
}

func (r *touchRecorder) recorded() []touchCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]touchCall(nil), r.calls...)
}

func newTouchRecordingManager(lastSeenAt time.Time, touchErr error) (*SessionManager, *touchRecorder) {
	recorder := &touchRecorder{touchErr: touchErr}
	manager := NewSessionManager(&config.Config{BaseURL: "https://calcard.example"}, &store.Store{
		Sessions: &sessionRepoMock{
			getByIDFn: func(_ context.Context, id string) (*store.Session, error) {
				return &store.Session{ID: id, UserID: 55, LastSeenAt: lastSeenAt}, nil
			},
			touchLastSeenFn: func(ctx context.Context, id string) error {
				_, hasDeadline := ctx.Deadline()
				recorder.mu.Lock()
				defer recorder.mu.Unlock()
				recorder.calls = append(recorder.calls, touchCall{sessionID: id, hasDeadline: hasDeadline, ctxErr: ctx.Err()})
				return recorder.touchErr
			},
		},
	})
	return manager, recorder
}

func getSessionWithCookie(t *testing.T, ctx context.Context, manager *SessionManager, sessionID string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/calendars/events.json", nil)
	req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: sessionID})
	session, err := manager.GetSession(ctx, req)
	if err != nil || session == nil || session.ID != sessionID {
		t.Errorf("GetSession() = (%#v, %v), want session %q", session, err, sessionID)
	}
}

func TestSessionManagerGetSessionSkipsTouchWhenLastSeenIsRecent(t *testing.T) {
	manager, recorder := newTouchRecordingManager(time.Now().Add(-5*time.Second), nil)

	getSessionWithCookie(t, context.Background(), manager, "session-55")
	manager.pendingTouches.Wait()

	if calls := recorder.recorded(); len(calls) != 0 {
		t.Fatalf("TouchLastSeen() calls = %+v, want none for a session seen seconds ago", calls)
	}
}

// The touch outlives the request that triggered it, so it must not inherit the
// request's cancellation, but a database that stops answering must not leave
// it holding a pool connection forever either.
func TestSessionManagerGetSessionTouchesStaleSessionOnceWithDeadline(t *testing.T) {
	manager, recorder := newTouchRecordingManager(time.Now().Add(-time.Hour), nil)
	requestCtx, cancelRequest := context.WithCancel(context.Background())
	cancelRequest()

	getSessionWithCookie(t, requestCtx, manager, "session-55")
	manager.pendingTouches.Wait()

	calls := recorder.recorded()
	if len(calls) != 1 {
		t.Fatalf("TouchLastSeen() calls = %+v, want exactly one", calls)
	}
	if calls[0].sessionID != "session-55" {
		t.Fatalf("TouchLastSeen() id = %q, want session-55", calls[0].sessionID)
	}
	if !calls[0].hasDeadline {
		t.Fatal("TouchLastSeen() context has no deadline")
	}
	if calls[0].ctxErr != nil {
		t.Fatalf("TouchLastSeen() context error = %v, want it detached from the finished request", calls[0].ctxErr)
	}
}

// A page load fires several XHRs at once and each loads the same stale
// last_seen_at, so without coalescing every one of them would issue the UPDATE.
// Requests that loaded the row before the first touch committed must not
// write again either.
func TestSessionManagerGetSessionCoalescesTouchesOfOneStaleSession(t *testing.T) {
	manager, recorder := newTouchRecordingManager(time.Now().Add(-time.Hour), nil)

	const requests = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range requests {
		wg.Go(func() {
			<-start
			getSessionWithCookie(t, context.Background(), manager, "session-55")
		})
	}
	close(start)
	wg.Wait()
	manager.pendingTouches.Wait()

	getSessionWithCookie(t, context.Background(), manager, "session-55")
	manager.pendingTouches.Wait()

	if calls := recorder.recorded(); len(calls) != 1 {
		t.Fatalf("TouchLastSeen() calls = %d, want 1 for %d requests of one stale session", len(calls), requests+1)
	}
}

func TestSessionManagerGetSessionTouchesEachStaleSession(t *testing.T) {
	manager, recorder := newTouchRecordingManager(time.Now().Add(-time.Hour), nil)

	getSessionWithCookie(t, context.Background(), manager, "session-a")
	getSessionWithCookie(t, context.Background(), manager, "session-b")
	manager.pendingTouches.Wait()

	touched := map[string]int{}
	for _, call := range recorder.recorded() {
		touched[call.sessionID]++
	}
	if touched["session-a"] != 1 || touched["session-b"] != 1 || len(touched) != 2 {
		t.Fatalf("TouchLastSeen() calls per session = %v, want one each", touched)
	}
}

// A touch that failed recorded nothing, so the next request must try again
// rather than wait out the throttle on a write that never happened.
func TestSessionManagerGetSessionRetriesTouchAfterFailure(t *testing.T) {
	manager, recorder := newTouchRecordingManager(time.Now().Add(-time.Hour), errors.New("connection refused"))

	getSessionWithCookie(t, context.Background(), manager, "session-55")
	manager.pendingTouches.Wait()
	getSessionWithCookie(t, context.Background(), manager, "session-55")
	manager.pendingTouches.Wait()

	if calls := recorder.recorded(); len(calls) != 2 {
		t.Fatalf("TouchLastSeen() calls = %d, want a retry after the failed touch", len(calls))
	}
}

func TestSessionManagerCurrentUserIDReturnsAFailedLookupRatherThanNoSession(t *testing.T) {
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connect: connection refused")}
	cases := []struct {
		name    string
		err     error
		wantErr bool
	}{
		{name: "connection refused", err: refused, wantErr: true},
		{name: "too many clients", err: &pq.Error{Severity: "FATAL", Code: "53300", Message: "sorry, too many clients already"}, wantErr: true},
		{name: "statement failure", err: errors.New(`pq: relation "sessions" does not exist`), wantErr: true},
		{name: "cookie PostgreSQL refuses", err: &pq.Error{Code: "22021", Message: "invalid byte sequence for encoding \"UTF8\""}, wantErr: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			manager := NewSessionManager(&config.Config{BaseURL: "https://calcard.example"}, &store.Store{
				Sessions: &sessionRepoMock{
					getByIDFn: func(context.Context, string) (*store.Session, error) { return nil, tc.err },
				},
			})
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: "session-55"})

			userID, sessionID, ok, err := manager.CurrentUserID(context.Background(), req)
			if ok || userID != 0 || sessionID != "" {
				t.Fatalf("CurrentUserID() = (%d, %q, %v), want no session", userID, sessionID, ok)
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("CurrentUserID() error = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

func TestGenerateSessionID(t *testing.T) {
	id, err := generateSessionID()
	if err != nil {
		t.Fatalf("generateSessionID() error = %v", err)
	}
	if id == "" || strings.Contains(id, "=") {
		t.Fatalf("generateSessionID() = %q", id)
	}
}
