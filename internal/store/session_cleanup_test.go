package store

import (
	"context"
	"sync"
	"testing"
	"time"
)

type recordingSessionRepo struct {
	SessionRepository
	mu        sync.Mutex
	calls     int
	pruned    chan struct{}
	returnErr error
}

func (r *recordingSessionRepo) DeleteExpired(context.Context) (int64, error) {
	r.mu.Lock()
	r.calls++
	r.mu.Unlock()
	select {
	case r.pruned <- struct{}{}:
	default:
	}
	if r.returnErr != nil {
		return 0, r.returnErr
	}
	return 1, nil
}

func (r *recordingSessionRepo) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// Nothing deleted expired sessions, so the table grew for the life of the
// deployment. The first pass runs on start, since a process restarted more
// often than the interval would otherwise never prune.
func TestConcurrent_StartSessionCleanupPrunesImmediately(t *testing.T) {
	repo := &recordingSessionRepo{pruned: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		StartSessionCleanup(ctx, repo, time.Hour)
		close(done)
	}()

	select {
	case <-repo.pruned:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not run its first pass")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not stop when its context was cancelled")
	}

	if calls := repo.callCount(); calls == 0 {
		t.Fatalf("cleanup calls = %d, want at least one immediate pass", calls)
	}
}

// A failed pass is logged and retried on the next tick rather than ending the
// loop, so one database outage does not stop pruning for the process lifetime.
func TestConcurrent_StartSessionCleanupKeepsRunningAfterAFailedPass(t *testing.T) {
	repo := &recordingSessionRepo{pruned: make(chan struct{}, 1), returnErr: context.DeadlineExceeded}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		StartSessionCleanup(ctx, repo, time.Millisecond)
		close(done)
	}()

	for pass := 1; pass <= 2; pass++ {
		select {
		case <-repo.pruned:
		case <-time.After(2 * time.Second):
			t.Fatalf("cleanup did not run pass %d after a failure", pass)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not stop when its context was cancelled")
	}
}

func TestStartSessionCleanupWithNilRepository(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	StartSessionCleanup(ctx, nil, time.Hour)
}

// StartSessionCleanup is only as good as the statement it runs: expired
// sessions go and live ones stay.
func TestPostgres_SessionsDeleteExpiredKeepsLiveSessions(t *testing.T) {
	pool := newPostgresPool(t)
	s := New(pool)
	ctx := context.Background()
	user, err := s.Users.UpsertOAuthUser(ctx, "session-owner", "session-owner@example.test", "S", "S")
	if err != nil {
		t.Fatalf("UpsertOAuthUser() error = %v", err)
	}
	for id, expiresAt := range map[string]time.Time{
		"expired": time.Now().Add(-time.Hour),
		"live":    time.Now().Add(time.Hour),
	} {
		if _, err := s.Sessions.Create(ctx, Session{ID: id, UserID: user.ID, ExpiresAt: expiresAt}); err != nil {
			t.Fatalf("Create(%s) error = %v", id, err)
		}
	}

	deleted, err := s.Sessions.DeleteExpired(ctx)
	if err != nil {
		t.Fatalf("DeleteExpired() error = %v", err)
	}
	if deleted != 1 {
		t.Fatalf("DeleteExpired() deleted %d sessions, want 1", deleted)
	}
	var remaining string
	if err := pool.QueryRowContext(ctx, `SELECT string_agg(id, ',' ORDER BY id) FROM sessions`).Scan(&remaining); err != nil {
		t.Fatalf("listing sessions: %v", err)
	}
	if remaining != "live" {
		t.Fatalf("remaining sessions = %q, want only the live one", remaining)
	}
}
