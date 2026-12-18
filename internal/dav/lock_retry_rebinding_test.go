package dav

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// hookedLockRepo runs hook, once, just before the lock read numbered at, as
// a concurrent request committing between a write's evaluation of its If
// header and the store's own check of it would.
type hookedLockRepo struct {
	*fakeLockRepo
	at   int
	hook func()
}

func (r *hookedLockRepo) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	if r.hook != nil && r.listByResourcesCalls+1 == r.at {
		hook := r.hook
		r.hook = nil
		hook()
	}
	return r.fakeLockRepo.ListByResources(ctx, paths)
}

// nameCalendars names calendars 5 and 7, both user 1's own, as the
// accessible calendars a collection segment resolves through.
func nameCalendars(h *DavServer, name5, name7 string) {
	repo := h.store.Calendars.(*fakeCalendarRepo)
	repo.calendars[5].Name = name5
	repo.calendars[7].Name = name7
	repo.accessible = []store.CalendarAccess{{Calendar: *repo.calendars[5]}, {Calendar: *repo.calendars[7]}}
}

// rebindCalendarName withdraws token and hands calendar 5's name, "Owner",
// to calendar 7.
func rebindCalendarName(h *DavServer, locks *fakeLockRepo, token string) func() {
	return func() {
		delete(locks.locks, token)
		nameCalendars(h, "Gone", "Owner")
	}
}

// serveWithHook sends a request on a fresh withdrawnLockServer once to count
// its lock reads, then again with hook run before the last of them, the
// store's own check; setup prepares each server and returns the request.
func serveWithHook(t *testing.T, setup func(h *DavServer, locks *fakeLockRepo) (send func() int, hook func())) (*DavServer, *fakeLockRepo, int) {
	t.Helper()
	h, locks := withdrawnLockServer()
	send, _ := setup(h, locks)
	locks.listByResourcesCalls = 0
	if code := send(); code >= http.StatusMultipleChoices {
		t.Fatalf("uncontended request = %d", code)
	}
	storeCheck := locks.listByResourcesCalls

	h, locks = withdrawnLockServer()
	send, hook := setup(h, locks)
	locks.listByResourcesCalls = 0
	h.store.Locks = &hookedLockRepo{fakeLockRepo: locks, at: storeCheck, hook: hook}
	return h, locks, send()
}

// A LOCK retried after the lock its If header held through was withdrawn
// resolves its Request-URI again; once the URL's collection segment names
// another collection, it neither locks the first collection's resource on
// the second's authorization nor the second's on the first's, and is refused
// with 409 as a retried PUT or COPY/MOVE is.
func TestLockRetryRefusesARequestURIReboundToAnotherCollection(t *testing.T) {
	_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
		nameCalendars(h, "Owner", "Other")
		token := lockFor(t, h, "/dav/calendars/Owner/", depthInfinity, sharedWriteLockBody)
		send := func() int {
			return withdrawnLockRequest(h, "LOCK", "/dav/calendars/Owner/event.ics", sharedWriteLockBody, map[string]string{
				"Depth": "0",
				"If":    "(<" + token + ">) (Not <opaquelocktoken:never>)",
			}).Code
		}
		return send, rebindCalendarName(h, locks, token)
	})
	if code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", code)
	}
	for _, p := range []string{"/dav/calendars/5/event", "/dav/calendars/7/event", "/dav/calendars/Owner/event.ics"} {
		if hasLockAt(locks, p) {
			t.Fatalf("lock created at %s, want none", p)
		}
	}
}

// A LOCK refresh retried the same way refuses a rebound Request-URI too,
// rather than refreshing the first collection's lock through a URL that now
// names the second.
func TestLockRefreshRetryRefusesARequestURIReboundToAnotherCollection(t *testing.T) {
	var refreshed string
	_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
		nameCalendars(h, "Owner", "Other")
		refreshed = lockFor(t, h, "/dav/calendars/Owner/event.ics", "0", sharedWriteLockBody)
		locks.locks[refreshed].ExpiresAt = time.Now().Add(time.Minute)
		token := lockFor(t, h, "/dav/calendars/Owner/", depthInfinity, sharedWriteLockBody)
		send := func() int {
			return withdrawnLockRequest(h, "LOCK", "/dav/calendars/Owner/event.ics", "", map[string]string{
				"If": "(<" + refreshed + "> <" + token + ">) (<" + refreshed + ">)",
			}).Code
		}
		return send, rebindCalendarName(h, locks, token)
	})
	if code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", code)
	}
	if lock := locks.locks[refreshed]; lock == nil || lock.ExpiresAt.After(time.Now().Add(30*time.Minute)) {
		t.Fatalf("lock %#v refreshed, want it untouched", lock)
	}
}

// addLegacyMemberX stores calendar 5's member under the legacy name x, which
// /dav/calendars/5/x.txt names while no member is called x.txt.
func addLegacyMemberX(h *DavServer) {
	h.store.Events.(*fakeEventRepo).events["5:legacy-x"] = &store.Event{CalendarID: 5, UID: "legacy-x", ResourceName: "x", RawICAL: buildCalendarObject(buildVEvent("legacy-x")), ETag: "x-etag"}
}

// bindExactMemberX withdraws token and stores a member under the exact name
// x.txt, which /dav/calendars/5/x.txt names from then on.
func bindExactMemberX(h *DavServer, locks *fakeLockRepo, token string) func() {
	return func() {
		delete(locks.locks, token)
		h.store.Events.(*fakeEventRepo).events["5:exact-x"] = &store.Event{CalendarID: 5, UID: "exact-x", ResourceName: "x.txt", RawICAL: buildCalendarObject(buildVEvent("exact-x")), ETag: "x-txt-etag"}
	}
}

// A LOCK of /dav/calendars/5/x.txt first resolves to the legacy member x. A
// member x.txt created while the LOCK waits on a withdrawn lock token is what
// the URL names when the LOCK is retried; the retry neither locks x on the
// authorization of a URL that now names x.txt nor x.txt on x's, and is
// refused with 409 as a retry rebinding its collection is.
func TestLockRetryRefusesARequestURIReboundToAnotherMember(t *testing.T) {
	_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
		addLegacyMemberX(h)
		token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
		send := func() int {
			return withdrawnLockRequest(h, "LOCK", "/dav/calendars/5/x.txt", sharedWriteLockBody, map[string]string{
				"Depth": "0",
				"If":    "(<" + token + ">) (Not <opaquelocktoken:never>)",
			}).Code
		}
		return send, bindExactMemberX(h, locks, token)
	})
	if code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", code)
	}
	for _, p := range []string{"/dav/calendars/5/x", "/dav/calendars/5/x.txt"} {
		if hasLockAt(locks, p) {
			t.Fatalf("lock created at %s, want none", p)
		}
	}
}

// A LOCK refresh of the legacy member x through /dav/calendars/5/x.txt,
// retried once a member x.txt took the URL, refuses it too rather than
// refreshing x's lock through a URL that now names x.txt.
func TestLockRefreshRetryRefusesARequestURIReboundToAnotherMember(t *testing.T) {
	var refreshed string
	_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
		addLegacyMemberX(h)
		refreshed = lockFor(t, h, "/dav/calendars/5/x.txt", "0", sharedWriteLockBody)
		locks.locks[refreshed].ExpiresAt = time.Now().Add(time.Minute)
		token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
		send := func() int {
			return withdrawnLockRequest(h, "LOCK", "/dav/calendars/5/x.txt", "", map[string]string{
				"If": "(<" + refreshed + "> <" + token + ">) (<" + refreshed + ">)",
			}).Code
		}
		return send, bindExactMemberX(h, locks, token)
	})
	if code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", code)
	}
	if lock := locks.locks[refreshed]; lock == nil || lock.ResourcePath != "/dav/calendars/5/x" || lock.ExpiresAt.After(time.Now().Add(30*time.Minute)) {
		t.Fatalf("lock %#v refreshed, want it untouched on x", lock)
	}
}

// An UNLOCK of the legacy member x's lock through /dav/calendars/5/x.txt,
// retried once a member x.txt took the URL, is refused with 409 rather than
// removing x's lock through a URL whose resource the lock does not cover.
func TestUnlockRetryRefusesARequestURIReboundToAnotherMember(t *testing.T) {
	var unlocked string
	_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
		addLegacyMemberX(h)
		unlocked = lockFor(t, h, "/dav/calendars/5/x.txt", "0", sharedWriteLockBody)
		token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
		send := func() int {
			return withdrawnLockRequest(h, "UNLOCK", "/dav/calendars/5/x.txt", "", map[string]string{
				"Lock-Token": "<" + unlocked + ">",
				"If":         "(<" + token + ">) (Not <opaquelocktoken:never>)",
			}).Code
		}
		return send, bindExactMemberX(h, locks, token)
	})
	if code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", code)
	}
	if lock := locks.locks[unlocked]; lock == nil || lock.ResourcePath != "/dav/calendars/5/x" {
		t.Fatalf("lock %#v, want it left on x", lock)
	}
}

// A refresh or UNLOCK of a depth-infinity lock on calendar 5 through
// /dav/calendars/5/x.txt relies on the calendar the URL names, not on the
// member it reaches: retried after a lock its If header held through was
// withdrawn, it goes on although a member x.txt took the URL from the legacy
// member x meanwhile, the URL still being in the lock's scope.
func TestLockRetryOfALockScopedFromItsCollectionIgnoresTheRequestURIsMember(t *testing.T) {
	t.Run("LOCK refresh", func(t *testing.T) {
		var refreshed string
		_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
			addLegacyMemberX(h)
			refreshed = lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
			locks.locks[refreshed].ExpiresAt = time.Now().Add(time.Minute)
			token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
			send := func() int {
				return withdrawnLockRequest(h, "LOCK", "/dav/calendars/5/x.txt", "", map[string]string{
					"If": "(<" + refreshed + "> <" + token + ">) (<" + refreshed + ">)",
				}).Code
			}
			return send, bindExactMemberX(h, locks, token)
		})
		if code != http.StatusOK {
			t.Fatalf("status = %d, want 200", code)
		}
		if lock := locks.locks[refreshed]; lock == nil || !lock.ExpiresAt.After(time.Now().Add(30*time.Minute)) {
			t.Fatalf("lock %#v, want it refreshed", lock)
		}
	})
	t.Run("UNLOCK", func(t *testing.T) {
		var unlocked string
		_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
			addLegacyMemberX(h)
			unlocked = lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
			token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
			send := func() int {
				return withdrawnLockRequest(h, "UNLOCK", "/dav/calendars/5/x.txt", "", map[string]string{
					"Lock-Token": "<" + unlocked + ">",
					"If":         "(<" + token + ">) (Not <opaquelocktoken:never>)",
				}).Code
			}
			return send, bindExactMemberX(h, locks, token)
		})
		if code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", code)
		}
		if lock := locks.locks[unlocked]; lock != nil {
			t.Fatalf("lock %#v, want it removed", lock)
		}
	})
}

// The retried refresh of user 2's depth-infinity lock on calendar 5 through
// /dav/calendars/5/x.txt goes on although a member x.txt took the URL from
// the legacy member x, but is authorized again for x.txt, which user 2 may
// not lock, and refused rather than refreshed on x's authorization.
func TestLockRefreshRetryAuthorizesAMemberBoundToItsURL(t *testing.T) {
	var refreshed string
	_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
		refreshed = shareMemberXWithUser2(h, locks)
		held := generateLockToken()
		heldLock := *locks.locks[refreshed]
		heldLock.Token = held
		locks.locks[held] = &heldLock
		send := func() int {
			return lockDuringUploadAs(h, &store.User{ID: 2}, "/dav/calendars/5/x.txt", "", map[string]string{
				"If": "(<" + refreshed + "> <" + held + ">) (<" + refreshed + ">)",
			}, nil).Code
		}
		return send, bindExactMemberX(h, locks, held)
	})
	if code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", code)
	}
	if lock := locks.locks[refreshed]; lock == nil || lock.ExpiresAt.After(time.Now().Add(30*time.Minute)) {
		t.Fatalf("lock %#v refreshed, want it untouched", lock)
	}
}

// Two MKCOLs submit the same pending lock for /dav/addressbooks/A. The first
// creates A, taking the pending lock with it, between the second's evaluation
// of its If header and the store's check. The retry finds the Request-URI
// mapped to A, which it answers as a MKCOL of a mapped URL, 405 (RFC 4918
// §9.3.1), and no second book is created nor A's locks moved onto one.
func TestMkcolRetryRefusesARequestURIMappedByAConcurrentMkcol(t *testing.T) {
	var pending string
	var createdA int64
	h, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
		pending = lockFor(t, h, "/dav/addressbooks/A", "0", exclusiveWriteLockBody)
		pendingPath := locks.locks[pending].ResourcePath
		send := func() int {
			return withdrawnLockRequest(h, "MKCOL", "/dav/addressbooks/A", "", map[string]string{"If": "(<" + pending + ">)"}).Code
		}
		firstMkcol := func() {
			book, err := h.store.AddressBooks.Create(context.Background(), store.AddressBook{UserID: 1, Name: "A"})
			if err != nil {
				t.Fatalf("create A: %v", err)
			}
			createdA = book.ID
			if err := locks.MoveResourcePath(context.Background(), pendingPath, addressBookPrefix+"/"+strconv.FormatInt(book.ID, 10)); err != nil {
				t.Fatalf("move pending lock: %v", err)
			}
		}
		return send, firstMkcol
	})
	if code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", code)
	}
	books := h.store.AddressBooks.(*fakeAddressBookRepo).books
	if len(books) != 2 {
		t.Fatalf("address books = %#v, want only 6 and A", books)
	}
	if lock := locks.locks[pending]; lock == nil || lock.ResourcePath != addressBookPrefix+"/"+strconv.FormatInt(createdA, 10) {
		t.Fatalf("pending lock = %#v, want it left on A", lock)
	}
}

// A MKCALENDAR whose If header's lock is withdrawn at every store check runs
// out of retries; that is the conflicting state change it lost to, 409, and
// not the server's failure.
func TestMkcalendarExhaustedTokenWithdrawalRetriesAnswer409(t *testing.T) {
	h, _ := withdrawnLockServer()
	token := lockFor(t, h, "/dav/calendars/NewCal", "0", exclusiveWriteLockBody)
	h.store.CalendarState.(*fakeCalendarStateCreator).createErr = store.ErrLockTokenWithdrawn
	rr := withdrawnLockRequest(h, "MKCALENDAR", "/dav/calendars/NewCal", "", map[string]string{"If": "(<" + token + ">)"})
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rr.Code, rr.Body.String())
	}
}

// everyStoreCheckHidesLockRepo hides token from every lock read numbered a
// multiple of every, each attempt's store check, as a lock withdrawn and
// granted again between every evaluation and its commit would.
type everyStoreCheckHidesLockRepo struct {
	*fakeLockRepo
	token string
	every int
}

func (r *everyStoreCheckHidesLockRepo) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	found, err := r.fakeLockRepo.ListByResources(ctx, paths)
	if r.listByResourcesCalls%r.every != 0 {
		return found, err
	}
	visible := found[:0]
	for _, lock := range found {
		if lock.Token != r.token {
			visible = append(visible, lock)
		}
	}
	return visible, err
}

// A LOCK refresh whose If header's other lock is withdrawn at every store
// check runs out of retries; like every other write that does, it answers
// 409 and refreshes nothing.
func TestLockRefreshExhaustedTokenWithdrawalRetriesAnswer409(t *testing.T) {
	setup := func() (*DavServer, *fakeLockRepo, string, func() *httptest.ResponseRecorder) {
		h, locks := withdrawnLockServer()
		refreshed := lockFor(t, h, "/dav/calendars/5/event.ics", "0", sharedWriteLockBody)
		locks.locks[refreshed].ExpiresAt = time.Now().Add(time.Minute)
		token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
		locks.listByResourcesCalls = 0
		return h, locks, token, func() *httptest.ResponseRecorder {
			return withdrawnLockRequest(h, "LOCK", "/dav/calendars/5/event.ics", "", map[string]string{
				"If": "(<" + refreshed + "> <" + token + ">)",
			})
		}
	}
	_, locks, _, send := setup()
	if rr := send(); rr.Code != http.StatusOK {
		t.Fatalf("uncontended refresh = %d: %s", rr.Code, rr.Body.String())
	}
	perAttempt := locks.listByResourcesCalls

	h, locks, token, send := setup()
	h.store.Locks = &everyStoreCheckHidesLockRepo{fakeLockRepo: locks, token: token, every: perAttempt}
	rr := send()
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rr.Code, rr.Body.String())
	}
	if want := perAttempt * (maxResourceStateRetries + 1); locks.listByResourcesCalls != want {
		t.Fatalf("%d lock reads, want %d: every attempt withdrawn at its store check", locks.listByResourcesCalls, want)
	}
}
