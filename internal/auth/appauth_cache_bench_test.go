package auth

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
	"golang.org/x/crypto/bcrypt"
)

// BenchmarkAuthCacheKey measures the SHA-256 derivation run on every app-password
// request before the cache lookup. It's cheap relative to bcrypt but sits on the
// hot path for every DAV request, so it's worth keeping an eye on.
func BenchmarkAuthCacheKey(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = authCacheKey("user@example.com", "correct-horse-battery-staple")
	}
}

// BenchmarkAuthCacheGet_Hit is the in-memory half of the fast path the cache
// exists to protect: a valid credential found without bcrypt. The row
// revalidation that follows a hit is a database read and is not measured here.
func BenchmarkAuthCacheGet_Hit(b *testing.B) {
	s := &Service{}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}
	key := authCacheKey(user.PrimaryEmail, "secret")
	s.authCachePut(key, user, store.AppPassword{ID: 1})

	b.ReportAllocs()
	for b.Loop() {
		if _, ok := s.authCacheGet(key); !ok {
			b.Fatal("expected cache hit")
		}
	}
}

// BenchmarkAuthCachePut exercises the opportunistic expired-entry sweep that runs
// on every insert; with many live entries this scan is the dominant cost.
func BenchmarkAuthCachePut(b *testing.B) {
	for _, n := range []int{1, 100, 1000, 10000} {
		b.Run(fmt.Sprintf("entries=%d", n), func(b *testing.B) {
			s := &Service{}
			for i := 0; i < n; i++ {
				s.authCachePut(authCacheKey(fmt.Sprintf("u%d", i), "p"), &store.User{ID: int64(i)}, store.AppPassword{ID: int64(i)})
			}
			key := authCacheKey("hot@example.com", "secret")
			user := &store.User{ID: 999}

			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				s.authCachePut(key, user, store.AppPassword{ID: 999})
			}
		})
	}
}

// BenchmarkValidateAppPassword_ConcurrentMiss is a DAV client's parallel sync
// burst landing on an expired cache entry: each iteration clears the cache and
// fires a burst of validations of one credential at once. lookups/op counts
// the GetByEmail calls per burst; each one is followed by FindValidByUser and
// a bcrypt comparison, so it is also the number of bcrypt checks. rowchecks/op
// counts StillValid reads. The hash uses bcrypt.MinCost to keep the run short,
// which understates the cost each saved lookup represents at DefaultCost.
func BenchmarkValidateAppPassword_ConcurrentMiss(b *testing.B) {
	const (
		email    = "user@example.com"
		password = "app-secret"
		burst    = 8
	)
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		b.Fatalf("GenerateFromPassword() error = %v", err)
	}
	now := time.Now()
	token := store.AppPassword{ID: 3, UserID: 7, TokenHash: string(hash), LastUsedAt: &now}
	var lookups, rowChecks atomic.Int64
	s := &Service{cfg: testAuthConfig("https://calcard.example"), store: &store.Store{
		Users: &userRepoMock{getByEmailFn: func(context.Context, string) (*store.User, error) {
			lookups.Add(1)
			return &store.User{ID: 7, PrimaryEmail: email}, nil
		}},
		AppPasswords: &appPasswordRepoMock{
			findValidByUserFn: func(context.Context, int64) ([]store.AppPassword, error) {
				return []store.AppPassword{token}, nil
			},
			stillValidFn: func(context.Context, int64, int64, string, string) (bool, error) {
				rowChecks.Add(1)
				return true, nil
			},
		},
	}}

	b.ReportAllocs()
	for b.Loop() {
		s.authMu.Lock()
		s.authCache = nil
		s.authMu.Unlock()

		start := make(chan struct{})
		var wg sync.WaitGroup
		for range burst {
			wg.Go(func() {
				<-start
				if _, err := s.ValidateAppPassword(context.Background(), email, password); err != nil {
					b.Error(err)
				}
			})
		}
		close(start)
		wg.Wait()
	}
	b.ReportMetric(float64(lookups.Load())/float64(b.N), "lookups/op")
	b.ReportMetric(float64(rowChecks.Load())/float64(b.N), "rowchecks/op")
}
