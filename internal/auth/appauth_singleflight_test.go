package auth

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
	"golang.org/x/crypto/bcrypt"
)

// These tests run inside synctest bubbles: synctest.Wait returns once every
// request is parked, either inside the gated store or waiting on a shared
// validation, which is what lets them count lookups without sleeping.

const (
	flightEmail    = "user@example.com"
	flightPassword = "app-secret"
	flightBurst    = 8
)

// gatedCredentialStore is one user holding one app password. A store call
// parks on its gate until the test closes it, and answers its context's
// cancellation the way a database driver does.
type gatedCredentialStore struct {
	user  store.User
	token store.AppPassword
	// earlierTokens are further valid app passwords of the user, read ahead
	// of token.
	earlierTokens []store.AppPassword

	// userGate parks GetByEmail before it answers; tokenGate parks
	// FindValidByUser after it has read the rows, while their bcrypt check
	// would still be ahead.
	userGate    chan struct{}
	tokenGate   chan struct{}
	releaseOnce sync.Once

	userErr    error
	userPanics bool
	// slowTokenRead makes FindValidByUser answer only after the shared
	// validation's deadline, as a query that returns its rows just too late.
	slowTokenRead bool
	revoked       atomic.Bool
	userLookups   atomic.Int32
	tokenReads    atomic.Int32
	rowChecks     atomic.Int32
	digestWrites  atomic.Int32
	touches       atomic.Int32
}

func newGatedCredentialStore(t *testing.T) *gatedCredentialStore {
	t.Helper()
	hash, err := bcrypt.GenerateFromPassword([]byte(flightPassword), bcrypt.MinCost)
	if err != nil {
		t.Fatalf("GenerateFromPassword() error = %v", err)
	}
	now := time.Now()
	gated := &gatedCredentialStore{
		user:     store.User{ID: 7, PrimaryEmail: flightEmail},
		token:    store.AppPassword{ID: 3, UserID: 7, TokenHash: string(hash), LastUsedAt: &now},
		userGate: make(chan struct{}),
	}
	// A test that fails while requests are parked still lets them finish, so
	// synctest reports the failure rather than a deadlock.
	t.Cleanup(gated.release)
	return gated
}

// release opens the gates, letting every parked and future store call answer.
func (g *gatedCredentialStore) release() {
	g.releaseOnce.Do(func() {
		for _, gate := range []chan struct{}{g.userGate, g.tokenGate} {
			if gate != nil {
				close(gate)
			}
		}
	})
}

func waitForGate(ctx context.Context, gate chan struct{}) error {
	if gate == nil {
		return nil
	}
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *gatedCredentialStore) store() *store.Store {
	return &store.Store{
		Users: &userRepoMock{getByEmailFn: func(ctx context.Context, email string) (*store.User, error) {
			g.userLookups.Add(1)
			if err := waitForGate(ctx, g.userGate); err != nil {
				return nil, err
			}
			if g.userPanics {
				panic("store fake: user lookup panicked")
			}
			if g.userErr != nil {
				return nil, g.userErr
			}
			if email != g.user.PrimaryEmail {
				return nil, nil
			}
			user := g.user
			return &user, nil
		}},
		AppPasswords: &appPasswordRepoMock{
			findValidByUserFn: func(ctx context.Context, userID int64) ([]store.AppPassword, error) {
				g.tokenReads.Add(1)
				var valid []store.AppPassword
				if userID == g.user.ID && !g.revoked.Load() {
					valid = append(valid, g.earlierTokens...)
					valid = append(valid, g.token)
				}
				if err := waitForGate(ctx, g.tokenGate); err != nil {
					return nil, err
				}
				if g.slowTokenRead {
					time.Sleep(appPasswordFlightTimeout + time.Second)
				}
				return valid, nil
			},
			stillValidFn: func(_ context.Context, id, userID int64, email, tokenHash string) (bool, error) {
				g.rowChecks.Add(1)
				return id == g.token.ID && userID == g.user.ID && email == g.user.PrimaryEmail &&
					tokenHash == g.token.TokenHash && !g.revoked.Load(), nil
			},
			replaceDigestCredentialsFn: func(context.Context, int64, *string, *string, *string, *string) (bool, error) {
				g.digestWrites.Add(1)
				return true, nil
			},
			touchLastUsedFn: func(context.Context, int64) error {
				g.touches.Add(1)
				return nil
			},
		},
	}
}

func (g *gatedCredentialStore) service() *Service {
	return &Service{cfg: testAuthConfig("https://calcard.example"), store: g.store()}
}

type validationResult struct {
	user *store.User
	err  error
}

func startValidations(ctx context.Context, service *Service, username, password string, n int) <-chan validationResult {
	results := make(chan validationResult, n)
	for range n {
		go func() {
			user, err := service.ValidateAppPassword(ctx, username, password)
			results <- validationResult{user: user, err: err}
		}()
	}
	return results
}

func requireValidated(t *testing.T, results <-chan validationResult, n int) {
	t.Helper()
	for i := range n {
		result := <-results
		if result.err != nil {
			t.Fatalf("validation %d error = %v", i, result.err)
		}
		if result.user == nil || result.user.ID != 7 {
			t.Fatalf("validation %d user = %#v, want user 7", i, result.user)
		}
	}
}

func TestConcurrentAppPasswordValidationsShareOneLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		service := gated.service()

		results := startValidations(context.Background(), service, flightEmail, flightPassword, flightBurst)
		synctest.Wait()
		if got := gated.userLookups.Load(); got != 1 {
			t.Fatalf("%d requests looked the user up concurrently, want the burst to share one lookup", got)
		}
		gated.release()
		requireValidated(t, results, flightBurst)

		if got := gated.userLookups.Load(); got != 1 {
			t.Fatalf("GetByEmail ran %d times, want 1", got)
		}
		if got := gated.tokenReads.Load(); got != 1 {
			t.Fatalf("FindValidByUser ran %d times, want 1", got)
		}
		// Each request that joined confirms the row itself, as a cache hit
		// would.
		if got := gated.rowChecks.Load(); got < flightBurst-1 {
			t.Fatalf("StillValid ran %d times, want at least once per joining request (%d)", got, flightBurst-1)
		}
	})
}

func TestConcurrentAppPasswordFailuresAreSharedButNotRemembered(t *testing.T) {
	for _, tc := range []struct {
		name     string
		username string
		password string
		userErr  error
		check    func(error) bool
	}{
		{
			name:     "wrong password",
			username: flightEmail,
			password: "wrong-secret",
			check: func(err error) bool {
				return err != nil && strings.Contains(err.Error(), "invalid app password") && !errors.Is(err, errCredentialLookup)
			},
		},
		{
			name:     "unknown user",
			username: "missing@example.com",
			password: flightPassword,
			check: func(err error) bool {
				return err != nil && strings.Contains(err.Error(), "unknown user") && !errors.Is(err, errCredentialLookup)
			},
		},
		{
			name:     "store outage",
			username: flightEmail,
			password: flightPassword,
			userErr:  errors.New("connection refused"),
			check: func(err error) bool {
				return errors.Is(err, errCredentialLookup)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gated := newGatedCredentialStore(t)
				gated.userErr = tc.userErr
				service := gated.service()

				results := startValidations(context.Background(), service, tc.username, tc.password, flightBurst)
				synctest.Wait()
				gated.release()
				for i := range flightBurst {
					result := <-results
					if result.user != nil || !tc.check(result.err) {
						t.Fatalf("validation %d = (%#v, %v), want it refused with the %s classification", i, result.user, result.err, tc.name)
					}
				}
				if got := gated.userLookups.Load(); got != 1 {
					t.Fatalf("GetByEmail ran %d times for the burst, want 1", got)
				}

				if _, err := service.ValidateAppPassword(context.Background(), tc.username, tc.password); !tc.check(err) {
					t.Fatalf("follow-up validation error = %v", err)
				}
				if got := gated.userLookups.Load(); got != 2 {
					t.Fatalf("GetByEmail ran %d times, want a fresh lookup after the burst's failure (2)", got)
				}
			})
		})
	}
}

func TestConcurrentValidationsOfDifferentPasswordsRunSeparately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		service := gated.service()

		correct := startValidations(context.Background(), service, flightEmail, flightPassword, flightBurst/2)
		wrong := startValidations(context.Background(), service, flightEmail, "wrong-secret", flightBurst/2)
		synctest.Wait()
		if got := gated.userLookups.Load(); got != 2 {
			t.Fatalf("%d user lookups in flight, want one per distinct password (2)", got)
		}
		gated.release()

		requireValidated(t, correct, flightBurst/2)
		for i := range flightBurst / 2 {
			if result := <-wrong; result.err == nil || result.user != nil {
				t.Fatalf("wrong password validation %d = (%#v, %v), want it refused", i, result.user, result.err)
			}
		}
	})
}

func TestCancelledAppPasswordWaiterReturnsWithoutEndingTheSharedValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		service := gated.service()

		leader := startValidations(context.Background(), service, flightEmail, flightPassword, 1)
		synctest.Wait()
		waiterCtx, cancelWaiter := context.WithCancel(context.Background())
		cancelled := startValidations(waiterCtx, service, flightEmail, flightPassword, 1)
		follower := startValidations(context.Background(), service, flightEmail, flightPassword, 1)
		synctest.Wait()

		started := time.Now()
		cancelWaiter()
		result := <-cancelled
		if !errors.Is(result.err, context.Canceled) || result.user != nil {
			t.Fatalf("cancelled waiter = (%#v, %v), want its own context.Canceled", result.user, result.err)
		}
		// A client that gave up must not be told its password is wrong.
		if !errors.Is(result.err, errCredentialLookup) {
			t.Fatalf("cancelled waiter error = %v, want it classified as no verdict on the credential", result.err)
		}
		if waited := time.Since(started); waited != 0 {
			t.Fatalf("cancelled waiter returned after %s, want at once while the validation is still running", waited)
		}

		gated.release()
		requireValidated(t, leader, 1)
		requireValidated(t, follower, 1)
		if got := gated.userLookups.Load(); got != 1 {
			t.Fatalf("GetByEmail ran %d times, want the shared validation to survive the cancelled waiter", got)
		}
	})
}

func TestCancelledAppPasswordLeaderDoesNotFailTheRequestsWaitingOnIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		service := gated.service()

		leaderCtx, cancelLeader := context.WithCancel(context.Background())
		leader := startValidations(leaderCtx, service, flightEmail, flightPassword, 1)
		synctest.Wait()
		followers := startValidations(context.Background(), service, flightEmail, flightPassword, flightBurst-1)
		synctest.Wait()

		cancelLeader()
		if result := <-leader; !errors.Is(result.err, context.Canceled) || result.user != nil {
			t.Fatalf("cancelled leader = (%#v, %v), want its own context.Canceled", result.user, result.err)
		}

		gated.release()
		requireValidated(t, followers, flightBurst-1)
		if got := gated.userLookups.Load(); got != 1 {
			t.Fatalf("GetByEmail ran %d times, want the followers served by the leader's validation", got)
		}
	})
}

func TestAppPasswordValidationPanicFailsEveryWaiterAsALookupError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		gated.userPanics = true
		service := gated.service()

		results := startValidations(context.Background(), service, flightEmail, flightPassword, flightBurst)
		synctest.Wait()
		gated.release()
		for i := range flightBurst {
			if result := <-results; !errors.Is(result.err, errCredentialLookup) || result.user != nil {
				t.Fatalf("validation %d = (%#v, %v), want a credential lookup error", i, result.user, result.err)
			}
		}
	})
}

// A request that joins a validation already past its row read must not be
// accepted on that read if the password was revoked before the request
// arrived; it confirms the row as a cache hit does.
func TestRequestJoiningAfterTheRowReadSeesARevocation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		gated.userGate = nil
		gated.tokenGate = make(chan struct{})
		service := gated.service()

		leader := startValidations(context.Background(), service, flightEmail, flightPassword, 1)
		synctest.Wait()
		gated.revoked.Store(true)
		late := startValidations(context.Background(), service, flightEmail, flightPassword, 1)
		synctest.Wait()
		gated.release()

		<-leader
		if result := <-late; result.err == nil || result.user != nil || errors.Is(result.err, errCredentialLookup) {
			t.Fatalf("request arriving after the revocation = (%#v, %v), want it refused", result.user, result.err)
		}
		if got := gated.tokenReads.Load(); got != 1 {
			t.Fatalf("FindValidByUser ran %d times, want the late request to have joined the running validation", got)
		}
		if _, cached := service.authCacheGet(authCacheKey(flightEmail, flightPassword)); cached {
			t.Fatal("the revoked credential is still cached")
		}
	})
}

// The shared validation outlives the request that started it, so it carries
// its own deadline: a store that never answers cannot hold the requests
// waiting on it, or the validation itself, open indefinitely.
func TestSharedAppPasswordValidationIsBoundedByItsOwnTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		service := gated.service()

		started := time.Now()
		results := startValidations(context.Background(), service, flightEmail, flightPassword, flightBurst)
		for i := range flightBurst {
			result := <-results
			if !errors.Is(result.err, context.DeadlineExceeded) || !errors.Is(result.err, errCredentialLookup) || result.user != nil {
				t.Fatalf("validation %d = (%#v, %v), want a credential lookup error for the expired deadline", i, result.user, result.err)
			}
		}
		if waited := time.Since(started); waited != appPasswordFlightTimeout {
			t.Fatalf("validations gave up after %s, want %s", waited, appPasswordFlightTimeout)
		}
		if got := gated.userLookups.Load(); got != 1 {
			t.Fatalf("GetByEmail ran %d times, want 1", got)
		}
	})
}

// recordingService is the gated store's service with Digest on and the app
// password never used, so a match both backfills its HA1s and touches
// last_used_at, and a test can see whether a validation recorded one.
func recordingService(gated *gatedCredentialStore) *Service {
	gated.token.LastUsedAt = nil
	service := gated.service()
	service.cfg = testDigestAuthConfig("https://calcard.example")
	return service
}

// expireOnComparison makes the service's nth bcrypt comparison end only after
// the shared validation's deadline, as a comparison on a starved CPU would,
// and counts the comparisons made. nth 0 never expires one.
func expireOnComparison(service *Service, nth int32) *atomic.Int32 {
	var compares atomic.Int32
	service.compareAppPassword = func(hash, password []byte) error {
		err := bcrypt.CompareHashAndPassword(hash, password)
		if compares.Add(1) == nth {
			time.Sleep(appPasswordFlightTimeout + time.Second)
		}
		return err
	}
	return &compares
}

func requireExpiredValidations(t *testing.T, results <-chan validationResult, n int) {
	t.Helper()
	for i := range n {
		result := <-results
		if !errors.Is(result.err, context.DeadlineExceeded) || !errors.Is(result.err, errCredentialLookup) || result.user != nil {
			t.Fatalf("validation %d = (%#v, %v), want a credential lookup error for the expired deadline", i, result.user, result.err)
		}
	}
}

// requireNothingRecorded checks that a validation which ran out of time left
// no trace of a match: no cache entry, no HA1 backfill, no last_used_at touch.
func requireNothingRecorded(t *testing.T, service *Service, gated *gatedCredentialStore) {
	t.Helper()
	synctest.Wait()
	if _, cached := service.authCacheGet(authCacheKey(flightEmail, flightPassword)); cached {
		t.Fatal("an expired validation cached its match")
	}
	if got := gated.digestWrites.Load(); got != 0 {
		t.Fatalf("an expired validation backfilled digest credentials %d times", got)
	}
	if got := gated.touches.Load(); got != 0 {
		t.Fatalf("an expired validation touched last_used_at %d times", got)
	}
}

// requireRecordedAfterwards validates once more, in time, and checks that the
// match is recorded: the expired run was not remembered, and what
// requireNothingRecorded looked for is what a match does write.
func requireRecordedAfterwards(t *testing.T, service *Service, gated *gatedCredentialStore) {
	t.Helper()
	requireValidated(t, startValidations(context.Background(), service, flightEmail, flightPassword, 1), 1)
	synctest.Wait()
	if _, cached := service.authCacheGet(authCacheKey(flightEmail, flightPassword)); !cached {
		t.Fatal("a validation made in time did not cache its match")
	}
	if got := gated.digestWrites.Load(); got != 1 {
		t.Fatalf("a validation made in time backfilled digest credentials %d times, want 1", got)
	}
	if got := gated.touches.Load(); got != 1 {
		t.Fatalf("a validation made in time touched last_used_at %d times, want 1", got)
	}
}

// Rows that arrive after the deadline are not compared: every waiter would
// otherwise sit through bcrypt work for a validation that has already run out.
func TestSharedAppPasswordValidationExpiringAfterTheTokenReadComparesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		gated.userGate = nil
		gated.slowTokenRead = true
		service := recordingService(gated)
		compares := expireOnComparison(service, 0)

		requireExpiredValidations(t, startValidations(context.Background(), service, flightEmail, flightPassword, flightBurst), flightBurst)
		if got := compares.Load(); got != 0 {
			t.Fatalf("%d comparisons ran after the deadline, want 0", got)
		}
		requireNothingRecorded(t, service, gated)

		gated.slowTokenRead = false
		requireRecordedAfterwards(t, service, gated)
	})
}

// A single bcrypt comparison cannot be interrupted, so the deadline is
// enforced between comparisons: once it passes, the remaining tokens are not
// compared, even the one that would have matched.
func TestSharedAppPasswordValidationExpiringBetweenComparisonsStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		gated.userGate = nil
		other, err := bcrypt.GenerateFromPassword([]byte("other-secret"), bcrypt.MinCost)
		if err != nil {
			t.Fatalf("GenerateFromPassword() error = %v", err)
		}
		gated.earlierTokens = []store.AppPassword{{ID: 2, UserID: 7, TokenHash: string(other)}}
		service := recordingService(gated)
		compares := expireOnComparison(service, 1)

		requireExpiredValidations(t, startValidations(context.Background(), service, flightEmail, flightPassword, flightBurst), flightBurst)
		if got := compares.Load(); got != 1 {
			t.Fatalf("%d comparisons ran, want the matching token left uncompared after the deadline (1)", got)
		}
		requireNothingRecorded(t, service, gated)
	})
}

// A match found after the deadline is not published: the waiters have been
// told nothing yet, and a match nobody could be given must not be cached or
// recorded either.
func TestSharedAppPasswordMatchFoundAfterTheDeadlineIsNotRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		gated.userGate = nil
		service := recordingService(gated)
		expireOnComparison(service, 1)

		requireExpiredValidations(t, startValidations(context.Background(), service, flightEmail, flightPassword, flightBurst), flightBurst)
		requireNothingRecorded(t, service, gated)

		requireRecordedAfterwards(t, service, gated)
	})
}

// A validation that ran out of time compared too few tokens to call the
// password wrong; refusing it as invalid would make DAV clients re-prompt for a
// password that may well be right.
func TestSharedAppPasswordMismatchFoundAfterTheDeadlineIsNoVerdict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		gated.userGate = nil
		service := gated.service()
		expireOnComparison(service, 1)

		results := startValidations(context.Background(), service, flightEmail, "wrong-secret", flightBurst)
		for i := range flightBurst {
			result := <-results
			if !errors.Is(result.err, context.DeadlineExceeded) || !errors.Is(result.err, errCredentialLookup) || result.user != nil {
				t.Fatalf("validation %d = (%#v, %v), want a credential lookup error rather than an invalid password", i, result.user, result.err)
			}
		}
	})
}

func TestCancelledAppPasswordWaiterDuringComparisonsLeavesTheOthersValidated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gated := newGatedCredentialStore(t)
		gated.userGate = nil
		service := gated.service()
		comparing := make(chan struct{})
		t.Cleanup(func() {
			select {
			case <-comparing:
			default:
				close(comparing)
			}
		})
		var compares atomic.Int32
		service.compareAppPassword = func(hash, password []byte) error {
			compares.Add(1)
			<-comparing
			return bcrypt.CompareHashAndPassword(hash, password)
		}

		leader := startValidations(context.Background(), service, flightEmail, flightPassword, 1)
		synctest.Wait()
		waiterCtx, cancelWaiter := context.WithCancel(context.Background())
		cancelled := startValidations(waiterCtx, service, flightEmail, flightPassword, 1)
		followers := startValidations(context.Background(), service, flightEmail, flightPassword, flightBurst-2)
		synctest.Wait()

		cancelWaiter()
		if result := <-cancelled; !errors.Is(result.err, context.Canceled) || !errors.Is(result.err, errCredentialLookup) || result.user != nil {
			t.Fatalf("cancelled waiter = (%#v, %v), want its own context.Canceled as a credential lookup error", result.user, result.err)
		}

		close(comparing)
		requireValidated(t, leader, 1)
		requireValidated(t, followers, flightBurst-2)
		if got := compares.Load(); got != 1 {
			t.Fatalf("%d comparisons ran, want the waiters to share one (1)", got)
		}
	})
}
