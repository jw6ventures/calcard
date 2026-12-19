package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// BenchmarkGetSession measures the session lookup every UI request makes,
// including each events.json XHR. The figure that matters is touches/op: each
// touch is an UPDATE of one hot sessions row, so a session in continuous use
// should cost close to no writes rather than one per request.
func BenchmarkGetSession(b *testing.B) {
	var lastSeen atomic.Int64
	lastSeen.Store(time.Now().UnixNano())
	var touches atomic.Int64

	manager := NewSessionManager(&config.Config{BaseURL: "https://calcard.example"}, &store.Store{
		Sessions: &sessionRepoMock{
			getByIDFn: func(_ context.Context, id string) (*store.Session, error) {
				return &store.Session{ID: id, UserID: 1, LastSeenAt: time.Unix(0, lastSeen.Load())}, nil
			},
			touchLastSeenFn: func(context.Context, string) error {
				touches.Add(1)
				lastSeen.Store(time.Now().UnixNano())
				return nil
			},
		},
	})
	req := httptest.NewRequest(http.MethodGet, "/calendars/events.json", nil)
	req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: "session-hot"})
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		if session, err := manager.GetSession(ctx, req); err != nil || session == nil {
			b.Fatalf("GetSession() = (%v, %v)", session, err)
		}
	}
	manager.pendingTouches.Wait()
	b.ReportMetric(float64(touches.Load())/float64(b.N), "touches/op")
}
