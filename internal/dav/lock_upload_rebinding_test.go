package dav

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// uploadHookBody runs hook once the request body has been read to its end:
// a concurrent request committing while a LOCK is uploading its lockinfo,
// after the target was resolved and authorized.
type uploadHookBody struct {
	io.Reader
	hook func()
}

func (b *uploadHookBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err == io.EOF && b.hook != nil {
		hook := b.hook
		b.hook = nil
		hook()
	}
	return n, err
}

// lockDuringUpload sends a LOCK of requestURI as user 1 with body, header
// and hook run once the body has been read.
func lockDuringUpload(h *DavServer, requestURI, body string, header map[string]string, hook func()) *httptest.ResponseRecorder {
	return lockDuringUploadAs(h, &store.User{ID: 1}, requestURI, body, header, hook)
}

// lockDuringUploadAs is lockDuringUpload as user.
func lockDuringUploadAs(h *DavServer, user *store.User, requestURI, body string, header map[string]string, hook func()) *httptest.ResponseRecorder {
	req := httptest.NewRequest("LOCK", requestURI, &uploadHookBody{Reader: strings.NewReader(body), hook: hook})
	for key, value := range header {
		req.Header.Set(key, value)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), user)))
	return rr
}

// createExactMemberX stores a member under the exact name x.txt, which
// /dav/calendars/5/x.txt names from then on.
func createExactMemberX(h *DavServer) {
	h.store.Events.(*fakeEventRepo).events["5:exact-x"] = &store.Event{CalendarID: 5, UID: "exact-x", ResourceName: "x.txt", RawICAL: buildCalendarObject(buildVEvent("exact-x")), ETag: "x-txt-etag"}
}

// A LOCK of /dav/calendars/5/x.txt resolves to the legacy member x and is
// authorized for it before its body is read. A member x.txt created while
// the body uploads is what the URL names once the LOCK acts; it locks
// neither x on the authorization of a URL that now names x.txt nor x.txt on
// x's, and is refused with 409 as a retry finding its URL rebound is.
func TestLockRefusesAMemberBoundToItsURLWhileTheBodyUploads(t *testing.T) {
	h, locks := withdrawnLockServer()
	addLegacyMemberX(h)
	rr := lockDuringUpload(h, "/dav/calendars/5/x.txt", sharedWriteLockBody, map[string]string{"Depth": "0"}, func() { createExactMemberX(h) })
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rr.Code, rr.Body.String())
	}
	for _, p := range []string{"/dav/calendars/5/x", "/dav/calendars/5/x.txt"} {
		if hasLockAt(locks, p) {
			t.Fatalf("lock created at %s, want none", p)
		}
	}
}

// A LOCK of a collection whose URL is bound to another collection while the
// body uploads is refused the same way.
func TestLockRefusesACollectionReboundWhileTheBodyUploads(t *testing.T) {
	h, locks := withdrawnLockServer()
	nameCalendars(h, "Owner", "Other")
	rr := lockDuringUpload(h, "/dav/calendars/Owner/", sharedWriteLockBody, map[string]string{"Depth": "0"}, func() { nameCalendars(h, "Gone", "Owner") })
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rr.Code, rr.Body.String())
	}
	for _, p := range []string{"/dav/calendars/5", "/dav/calendars/7"} {
		if hasLockAt(locks, p) {
			t.Fatalf("lock created at %s, want none", p)
		}
	}
}

// A LOCK refresh has no lockinfo, but its empty body is read all the same:
// a member x.txt created meanwhile takes the URL from the legacy member x,
// and the refresh is refused rather than refreshing x's lock through it.
func TestLockRefreshRefusesAMemberBoundToItsURLWhileTheBodyUploads(t *testing.T) {
	h, locks := withdrawnLockServer()
	addLegacyMemberX(h)
	refreshed := lockFor(t, h, "/dav/calendars/5/x.txt", "0", sharedWriteLockBody)
	locks.locks[refreshed].ExpiresAt = time.Now().Add(time.Minute)
	rr := lockDuringUpload(h, "/dav/calendars/5/x.txt", "", map[string]string{"If": "(<" + refreshed + ">)"}, func() { createExactMemberX(h) })
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rr.Code, rr.Body.String())
	}
	if lock := locks.locks[refreshed]; lock == nil || lock.ResourcePath != "/dav/calendars/5/x" || lock.ExpiresAt.After(time.Now().Add(30*time.Minute)) {
		t.Fatalf("lock %#v refreshed, want it untouched on x", lock)
	}
}

// A refresh of a depth-infinity lock on calendar 5 through
// /dav/calendars/5/x.txt relies on the calendar the URL names, not on the
// member it reaches: a member x.txt taking the URL from the legacy member x
// while the empty body uploads leaves the URL within the lock's scope, and the
// lock is refreshed, as it is when the member is created later in the request.
func TestLockRefreshOfALockScopedFromItsCollectionIgnoresAMemberBoundWhileTheBodyUploads(t *testing.T) {
	h, locks := withdrawnLockServer()
	addLegacyMemberX(h)
	refreshed := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
	locks.locks[refreshed].ExpiresAt = time.Now().Add(time.Minute)
	rr := lockDuringUpload(h, "/dav/calendars/5/x.txt", "", map[string]string{"If": "(<" + refreshed + ">)"}, func() { createExactMemberX(h) })
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	if lock := locks.locks[refreshed]; lock == nil || lock.ResourcePath != "/dav/calendars/5" || !lock.ExpiresAt.After(time.Now().Add(30*time.Minute)) {
		t.Fatalf("lock %#v, want it refreshed on calendar 5", lock)
	}
}

// A refresh of a lock on calendar 7 sent to /dav/calendars/Owner/, which
// names calendar 5 when the LOCK is authorized, is not in that lock's scope:
// the URL must keep naming calendar 5. Calendar 7 taking the name while the
// body uploads does not let the refresh reach calendar 7's lock on calendar
// 5's authorization; it is refused with 409 and the lock left as it was.
func TestLockRefreshOfALockElsewhereRefusesACollectionReboundToItWhileTheBodyUploads(t *testing.T) {
	h, locks := withdrawnLockServer()
	nameCalendars(h, "Owner", "Other")
	other := lockFor(t, h, "/dav/calendars/7/", depthInfinity, sharedWriteLockBody)
	locks.locks[other].ExpiresAt = time.Now().Add(time.Minute)
	rr := lockDuringUpload(h, "/dav/calendars/Owner/", "", map[string]string{"If": "(<" + other + ">)"}, func() { nameCalendars(h, "Gone", "Owner") })
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rr.Code, rr.Body.String())
	}
	if lock := locks.locks[other]; lock == nil || lock.ResourcePath != "/dav/calendars/7" || lock.ExpiresAt.After(time.Now().Add(30*time.Minute)) {
		t.Fatalf("lock %#v refreshed, want it untouched on calendar 7", lock)
	}
}

// shareMemberXWithUser2 lets user 2 read calendar 5 and write its legacy
// member x alone, and gives user 2 a depth-infinity lock on calendar 5, taken
// while it could still lock it, returning the lock's token.
func shareMemberXWithUser2(h *DavServer, locks *fakeLockRepo) string {
	addLegacyMemberX(h)
	calendars := h.store.Calendars.(*fakeCalendarRepo)
	calendars.accessibleByUser = map[int64][]store.CalendarAccess{
		1: {{Calendar: *calendars.calendars[5]}, {Calendar: *calendars.calendars[7]}},
		2: {{Calendar: *calendars.calendars[5], Shared: true, Privileges: store.CalendarPrivileges{Read: true}}},
	}
	h.store.ACLEntries.(*fakeACLRepo).entries = []store.ACLEntry{
		{ResourcePath: "/dav/calendars/5/x", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
	}
	token := generateLockToken()
	locks.locks[token] = &store.Lock{Token: token, ResourcePath: "/dav/calendars/5", UserID: 2, LockScope: "shared", LockType: "write", Depth: depthInfinity, TimeoutSeconds: 60, ExpiresAt: time.Now().Add(time.Minute)}
	return token
}

// A refresh of user 2's depth-infinity lock on calendar 5 through
// /dav/calendars/5/x.txt is authorized for the legacy member x the URL first
// names, which user 2 may lock. A member x.txt taking the URL while the body
// uploads is in the lock's scope, but user 2 may not lock it: the refresh is
// authorized again for x.txt, as a new lock is, and refused rather than
// refreshed on x's authorization.
func TestLockRefreshAuthorizesAMemberBoundToItsURLWhileTheBodyUploads(t *testing.T) {
	h, locks := withdrawnLockServer()
	token := shareMemberXWithUser2(h, locks)
	header := map[string]string{"If": "(<" + token + ">)"}
	if rr := lockDuringUploadAs(h, &store.User{ID: 2}, "/dav/calendars/5/x.txt", "", header, nil); rr.Code != http.StatusOK {
		t.Fatalf("refresh through x = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	locks.locks[token].ExpiresAt = time.Now().Add(time.Minute)
	rr := lockDuringUploadAs(h, &store.User{ID: 2}, "/dav/calendars/5/x.txt", "", header, func() { createExactMemberX(h) })
	if rr.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403: %s", rr.Code, rr.Body.String())
	}
	if lock := locks.locks[token]; lock == nil || lock.ExpiresAt.After(time.Now().Add(30*time.Minute)) {
		t.Fatalf("lock %#v refreshed, want it untouched", lock)
	}
}

// A member x.txt created after the LOCK's last look at its URL, while the
// store checks the lock the If header holds through, is caught by the store:
// the lock on the legacy member x is recorded only while no member has the
// URL's own name. The LOCK is decided again, finds the URL rebound, and is
// refused with 409.
func TestLockRefusesAMemberBoundToItsURLBeforeTheStoreCreatesTheLock(t *testing.T) {
	_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
		addLegacyMemberX(h)
		token := lockFor(t, h, "/dav/calendars/5/", depthInfinity, sharedWriteLockBody)
		send := func() int {
			return withdrawnLockRequest(h, "LOCK", "/dav/calendars/5/x.txt", sharedWriteLockBody, map[string]string{
				"Depth": "0",
				"If":    "(<" + token + ">)",
			}).Code
		}
		return send, func() { createExactMemberX(h) }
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

// A LOCK of an absent member's URL, /dav/calendars/5/x.txt, decided while
// no member has either x.txt or the legacy name x, records a lock on x.txt.
// A member x created, by a PUT of x.ics, after the LOCK's last look at its
// URL and while the store checks the lock the If header holds through, takes
// the URL: x.txt resolves to it from then on, and a lock on x.txt would cover
// nothing the URL names. The store refuses it, and the LOCK, decided again,
// finds the URL rebound and is refused with 409. Address books resolve the
// same way.
func TestLockOfAnAbsentMemberRefusedOnceALegacyMemberTakesItsURL(t *testing.T) {
	for _, test := range []struct {
		collection, target string
		create             func(h *DavServer)
		paths              []string
	}{
		{
			collection: "/dav/calendars/5/",
			target:     "/dav/calendars/5/x.txt",
			create:     addLegacyMemberX,
			paths:      []string{"/dav/calendars/5/x", "/dav/calendars/5/x.txt"},
		},
		{
			collection: "/dav/addressbooks/6/",
			target:     "/dav/addressbooks/6/alice@example.com",
			create: func(h *DavServer) {
				h.store.Contacts.(*fakeContactRepo).contacts["6:legacy-alice"] = &store.Contact{AddressBookID: 6, UID: "legacy-alice", ResourceName: "alice@example", RawVCard: buildVCard("3.0", "UID:legacy-alice", "FN:Alice"), ETag: "alice-etag"}
			},
			paths: []string{"/dav/addressbooks/6/alice@example", "/dav/addressbooks/6/alice@example.com"},
		},
	} {
		t.Run(test.target, func(t *testing.T) {
			_, locks, code := serveWithHook(t, func(h *DavServer, locks *fakeLockRepo) (func() int, func()) {
				token := lockFor(t, h, test.collection, depthInfinity, sharedWriteLockBody)
				send := func() int {
					return withdrawnLockRequest(h, "LOCK", test.target, sharedWriteLockBody, map[string]string{
						"Depth": "0",
						"If":    "(<" + token + ">)",
					}).Code
				}
				return send, func() { test.create(h) }
			})
			if code != http.StatusConflict {
				t.Fatalf("status = %d, want 409", code)
			}
			for _, p := range test.paths {
				if hasLockAt(locks, p) {
					t.Fatalf("lock created at %s, want none", p)
				}
			}
		})
	}
}
