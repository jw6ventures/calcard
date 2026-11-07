package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestCanLockCalendarPath(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	sharedUser := &store.User{ID: 2, PrimaryEmail: "editor@example.com"}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/7", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/7", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write"},
		{ResourcePath: "/dav/calendars/8", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/8", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
		{ResourcePath: "/dav/calendars/9", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/9", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
		{ResourcePath: "/dav/calendars/10", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/10", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "unbind"},
		{ResourcePath: "/dav/calendars/11/event", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
	}}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 5, UserID: 1, Name: "Home"}, Editor: true},
			{Calendar: store.Calendar{ID: 6, UserID: 1, Name: "Readonly Shared"}, Shared: true, Editor: false},
			{Calendar: store.Calendar{ID: 7, UserID: 1, Name: "Writable Shared"}, Shared: true, Editor: true},
			{Calendar: store.Calendar{ID: 8, UserID: 1, Name: "Bind Shared"}, Shared: true, Privileges: store.CalendarPrivileges{Read: true, Bind: true}},
			{Calendar: store.Calendar{ID: 9, UserID: 1, Name: "Write Content Shared"}, Shared: true, Privileges: store.CalendarPrivileges{Read: true, WriteContent: true}},
			{Calendar: store.Calendar{ID: 10, UserID: 1, Name: "Unbind Shared"}, Shared: true, Privileges: store.CalendarPrivileges{Read: true, Unbind: true}},
		},
		calendars: map[int64]*store.Calendar{
			5:  {ID: 5, UserID: 1, Name: "Home"},
			6:  {ID: 6, UserID: 1, Name: "Readonly Shared"},
			7:  {ID: 7, UserID: 1, Name: "Writable Shared"},
			8:  {ID: 8, UserID: 1, Name: "Bind Shared"},
			9:  {ID: 9, UserID: 1, Name: "Write Content Shared"},
			10: {ID: 10, UserID: 1, Name: "Unbind Shared"},
			11: {ID: 11, UserID: 1, Name: "Direct Object Shared"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"7:event":  {CalendarID: 7, UID: "event", ResourceName: "event"},
			"11:event": {CalendarID: 11, UID: "event", ResourceName: "event"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, ACLEntries: aclRepo}}

	tests := []struct {
		name string
		user *store.User
		path string
		want bool
	}{
		{name: "owner collection", user: user, path: "/dav/calendars/5/", want: true},
		{name: "shared editor resource", user: sharedUser, path: "/dav/calendars/7/event.ics", want: true},
		{name: "shared readonly collection", user: sharedUser, path: "/dav/calendars/6/", want: false},
		{name: "shared bind-only collection", user: sharedUser, path: "/dav/calendars/8/", want: false},
		{name: "shared write-content-only collection", user: sharedUser, path: "/dav/calendars/9/", want: true},
		{name: "shared unbind-only collection", user: sharedUser, path: "/dav/calendars/10/", want: false},
		{name: "direct object write-content grant without collection access", user: sharedUser, path: "/dav/calendars/11/event.ics", want: true},
		{name: "birthday calendar", user: user, path: fmt.Sprintf("/dav/calendars/%d/", birthdayCalendarID), want: false},
		{name: "unsupported path", user: user, path: "/dav/unknown", want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exists, err := h.lockTargetExists(context.Background(), tc.user, tc.path)
			if err != nil {
				t.Fatalf("lockTargetExists error = %v", err)
			}
			var got bool
			if strings.HasPrefix(tc.path, "/dav/calendars/") {
				got, err = h.canLockCalendarPath(context.Background(), tc.user, tc.path, exists)
			} else {
				got, err = h.canLockPath(context.Background(), tc.user, tc.path, exists)
			}
			if err != nil {
				t.Fatalf("canLock path error = %v", err)
			}
			if got != tc.want {
				t.Fatalf("canLock path = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDefaultSupportedLock(t *testing.T) {
	prop := defaultSupportedLock()
	if prop == nil {
		t.Fatal("defaultSupportedLock() = nil")
	}
	if len(prop.LockEntries) != 2 {
		t.Fatalf("defaultSupportedLock() entries = %d, want 2", len(prop.LockEntries))
	}
	if prop.LockEntries[0].LockScope.Exclusive == nil || prop.LockEntries[0].LockType.Write == nil {
		t.Fatal("first supported lock entry should advertise exclusive write")
	}
	if prop.LockEntries[1].LockScope.Shared == nil || prop.LockEntries[1].LockType.Write == nil {
		t.Fatal("second supported lock entry should advertise shared write")
	}
}

func TestLockAndACLRejectOversizedBodies(t *testing.T) {
	user := &store.User{ID: 1}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}

	t.Run("lock", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: &fakeLockRepo{locks: map[string]*store.Lock{}}}}
		body := strings.Repeat("A", int(maxDAVBodyBytes)+1)
		req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Lock(rr, req)

		if rr.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected oversized LOCK body to return 413, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("acl", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, ACLEntries: &fakeACLRepo{}}}
		body := strings.Repeat("A", int(maxDAVBodyBytes)+1)
		req := httptest.NewRequest("ACL", "/dav/addressbooks/5/", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Acl(rr, req)

		if rr.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected oversized ACL body to return 413, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}

func TestInaccessibleCalendarObjectMutationsConcealLockState(t *testing.T) {
	owner := &store.User{ID: 1}
	attacker := &store.User{ID: 2}
	for _, method := range []string{"MOVE", http.MethodDelete} {
		for _, locked := range []bool{false, true} {
			name := method + "/unlocked"
			locks := map[string]*store.Lock{}
			if locked {
				name = method + "/locked"
				locks["opaquelocktoken:private"] = &store.Lock{
					Token:        "opaquelocktoken:private",
					ResourcePath: "/dav/calendars/9/secret",
					UserID:       owner.ID,
					LockScope:    "exclusive",
					LockType:     "write",
					Depth:        "0",
					ExpiresAt:    time.Now().Add(time.Hour),
				}
			}
			t.Run(name, func(t *testing.T) {
				calRepo := &fakeCalendarRepo{
					accessibleByUser: map[int64][]store.CalendarAccess{
						owner.ID:    {{Calendar: store.Calendar{ID: 9, UserID: owner.ID, Name: "Private"}, Editor: true}},
						attacker.ID: {{Calendar: store.Calendar{ID: 2, UserID: attacker.ID, Name: "Mine"}, Editor: true}},
					},
					calendars: map[int64]*store.Calendar{
						2: {ID: 2, UserID: attacker.ID, Name: "Mine"},
						9: {ID: 9, UserID: owner.ID, Name: "Private"},
					},
				}
				eventRepo := &fakeEventRepo{events: map[string]*store.Event{
					"9:secret": {CalendarID: 9, UID: "secret", ResourceName: "secret", RawICAL: buildCalendarObject(buildVEvent("secret")), ETag: "etag-secret"},
				}}
				h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, Locks: &fakeLockRepo{locks: locks}}}
				req := httptest.NewRequest(method, "/dav/calendars/9/secret.ics", nil)
				if method == "MOVE" {
					req.Header.Set("Destination", "https://example.com/dav/calendars/2/copied.ics")
				}
				req = req.WithContext(auth.WithUser(req.Context(), attacker))
				rr := httptest.NewRecorder()
				h.ServeHTTP(rr, req)

				if rr.Code != http.StatusNotFound {
					t.Fatalf("%s status = %d, want 404 regardless of lock state: %s", method, rr.Code, rr.Body.String())
				}
				if eventRepo.resourceLookupCount != 0 {
					t.Fatalf("%s loaded inaccessible source %d times", method, eventRepo.resourceLookupCount)
				}
			})
		}
	}
}

func TestUnlockRejectsMismatchedRequestURI(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	lockReq := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", strings.NewReader(lockBody))
	lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), user))
	lockRR := httptest.NewRecorder()
	h.Lock(lockRR, lockReq)

	if lockRR.Code != http.StatusOK {
		t.Fatalf("expected LOCK to succeed, got %d: %s", lockRR.Code, lockRR.Body.String())
	}

	token := lockRR.Header().Get("Lock-Token")
	unlockReq := httptest.NewRequest("UNLOCK", "/dav/addressbooks/5/bob.vcf", nil)
	unlockReq.Header.Set("Lock-Token", token)
	unlockReq = unlockReq.WithContext(auth.WithUser(unlockReq.Context(), user))
	unlockRR := httptest.NewRecorder()
	h.Unlock(unlockRR, unlockReq)

	// RFC 4918 §9.11.1 and §16 both give UNLOCK 409 with the named
	// DAV:lock-token-matches-request-uri precondition when the Request-URI is
	// outside the scope of the token's lock. The 412 of §9.10.6 is the LOCK
	// refresh case, not this one.
	assertErrorConditions(t, unlockRR, http.StatusConflict, davQN("lock-token-matches-request-uri"))
	if lock, _ := lockRepo.GetByToken(context.Background(), strings.Trim(token, "<>")); lock == nil {
		t.Fatal("expected mismatched UNLOCK to preserve the original lock")
	}
}

func TestCollectionLockRefreshesAndUnlocksWithinItsScope(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	lockReq := httptest.NewRequest("LOCK", "/dav/addressbooks/5/", strings.NewReader(lockBody))
	lockReq.Header.Set("Depth", "infinity")
	lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), user))
	lockRR := httptest.NewRecorder()
	h.Lock(lockRR, lockReq)

	if lockRR.Code != http.StatusOK {
		t.Fatalf("expected collection LOCK to succeed, got %d: %s", lockRR.Code, lockRR.Body.String())
	}
	token := lockRR.Header().Get("Lock-Token")
	token = strings.Trim(token, "<>")
	original, _ := lockRepo.GetByToken(context.Background(), token)
	if original == nil {
		t.Fatal("expected collection lock to be stored")
	}

	t.Run("refresh within the lock's scope keeps its root", func(t *testing.T) {
		refreshReq := httptest.NewRequest("LOCK", "/dav/addressbooks/5/", nil)
		refreshReq.Header.Set("If", "(<"+token+">)")
		refreshReq.Header.Set("Timeout", "Second-7200")
		refreshReq = refreshReq.WithContext(auth.WithUser(refreshReq.Context(), user))
		refreshRR := httptest.NewRecorder()
		h.Lock(refreshRR, refreshReq)

		if refreshRR.Code != http.StatusOK {
			t.Fatalf("expected lock-root refresh to succeed, got %d: %s", refreshRR.Code, refreshRR.Body.String())
		}

		// RFC 4918 §9.10.2 refreshes a lock from any resource within its
		// scope, which a depth-infinity lock extends to the collection's
		// members; the lock keeps its root.
		descendantReq := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", nil)
		descendantReq.Header.Set("If", "(<"+token+">)")
		descendantReq.Header.Set("Timeout", "Second-3600")
		descendantReq = descendantReq.WithContext(auth.WithUser(descendantReq.Context(), user))
		descendantRR := httptest.NewRecorder()
		h.Lock(descendantRR, descendantReq)

		if descendantRR.Code != http.StatusOK || !strings.Contains(descendantRR.Body.String(), "<d:lockroot><d:href>/dav/addressbooks/5</d:href></d:lockroot>") {
			t.Fatalf("expected a refresh from within the lock's scope to keep its root, got %d: %s", descendantRR.Code, descendantRR.Body.String())
		}
	})

	// RFC 4918 §9.11: the Request-URI of an UNLOCK identifies a resource
	// within the scope of the lock, which a depth-infinity lock extends to
	// the collection's members.
	t.Run("unlock within the lock's scope", func(t *testing.T) {
		descendantReq := httptest.NewRequest("UNLOCK", "/dav/addressbooks/5/alice.vcf", nil)
		descendantReq.Header.Set("Lock-Token", "<"+token+">")
		descendantReq = descendantReq.WithContext(auth.WithUser(descendantReq.Context(), user))
		descendantRR := httptest.NewRecorder()
		h.Unlock(descendantRR, descendantReq)

		if descendantRR.Code != http.StatusNoContent {
			t.Fatalf("expected UNLOCK from within the lock's scope to succeed, got %d: %s", descendantRR.Code, descendantRR.Body.String())
		}
		if lock, _ := lockRepo.GetByToken(context.Background(), token); lock != nil {
			t.Fatal("expected UNLOCK from within the lock's scope to remove the collection lock")
		}
	})
}

func TestLockAndACLCanonicalizeAddressBookAliases(t *testing.T) {
	t.Run("lock alias blocks canonical path writes", func(t *testing.T) {
		user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: user.ID, Name: "ProvisionedBook"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a"},
			},
		}
		lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

		lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

		lockReq := httptest.NewRequest("LOCK", "/dav/addressbooks/ProvisionedBook/alice.vcf", strings.NewReader(lockBody))
		lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), user))
		lockRR := httptest.NewRecorder()
		h.Lock(lockRR, lockReq)

		if lockRR.Code != http.StatusOK {
			t.Fatalf("expected LOCK to succeed, got %d: %s", lockRR.Code, lockRR.Body.String())
		}
		var created *store.Lock
		for _, lock := range lockRepo.locks {
			created = lock
			break
		}
		if created == nil {
			t.Fatalf("expected lock to be stored, got %#v", lockRepo.locks)
		}
		if created.ResourcePath != "/dav/addressbooks/5/alice" {
			t.Fatalf("expected canonical lock path, got %q", created.ResourcePath)
		}

		putReq := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Updated")))
		putReq = putReq.WithContext(auth.WithUser(putReq.Context(), user))
		putRR := httptest.NewRecorder()
		h.Put(putRR, putReq)

		if putRR.Code != http.StatusLocked {
			t.Fatalf("expected canonical path PUT to be blocked by alias lock, got %d: %s", putRR.Code, putRR.Body.String())
		}
	})

	t.Run("acl alias grants apply to canonical path", func(t *testing.T) {
		owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
		reader := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: owner.ID, Name: "Contacts"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a"},
			},
		}
		aclRepo := &fakeACLRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
    <D:grant><D:privilege><D:read/></D:privilege></D:grant>
  </D:ace>
</D:acl>`

		aclReq := httptest.NewRequest("ACL", "/dav/addressbooks/Contacts/", strings.NewReader(body))
		aclReq = aclReq.WithContext(auth.WithUser(aclReq.Context(), owner))
		aclRR := httptest.NewRecorder()
		h.Acl(aclRR, aclReq)

		if aclRR.Code != http.StatusOK {
			t.Fatalf("expected ACL to succeed, got %d: %s", aclRR.Code, aclRR.Body.String())
		}
		entries, err := aclRepo.ListByResource(context.Background(), "/dav/addressbooks/5")
		if err != nil {
			t.Fatalf("ListByResource() error = %v", err)
		}
		if len(entries) != 1 {
			t.Fatalf("expected ACL to be stored on canonical path, got %#v", entries)
		}

		getReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		getReq = getReq.WithContext(auth.WithUser(getReq.Context(), reader))
		getRR := httptest.NewRecorder()
		h.Get(getRR, getReq)

		if getRR.Code != http.StatusOK {
			t.Fatalf("expected canonical GET to honor alias ACL grant, got %d: %s", getRR.Code, getRR.Body.String())
		}
	})
}

func TestLockResponseUsesServedResourceHref(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

	req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", strings.NewReader(lockBody))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Lock(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected LOCK to succeed, got %d: %s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "/dav/addressbooks/5/alice.vcf") {
		t.Fatalf("expected LOCK response to advertise a served resource href, got %s", rr.Body.String())
	}
}

func TestLockCreateRequiresRequestBody(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a"},
		},
	}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

	req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Lock(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected bodyless LOCK create to return 400, got %d: %s", rr.Code, rr.Body.String())
	}
	if len(lockRepo.locks) != 0 {
		t.Fatalf("expected bodyless LOCK create to persist no locks, got %#v", lockRepo.locks)
	}
}

func TestLockRejectsInvalidRequestBodies(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: lockRepo}}

	tests := []struct {
		name string
		body string
	}{
		{
			name: "malformed XML",
			body: `<D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope>`,
		},
		{
			name: "missing lockscope",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`,
		},
		{
			name: "missing locktype",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
</D:lockinfo>`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", strings.NewReader(tc.body))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Lock(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("expected invalid LOCK request to return 400, got %d: %s", rr.Code, rr.Body.String())
			}
			if len(lockRepo.locks) != 0 {
				t.Fatalf("expected invalid LOCK request to persist no locks, got %#v", lockRepo.locks)
			}
		})
	}
}

func TestLockOnUnmappedCollectionReturnsCreated(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

	req := httptest.NewRequest("LOCK", "/dav/addressbooks/NewBook", strings.NewReader(lockBody))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Lock(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected LOCK on an unmapped collection to return 201, got %d: %s", rr.Code, rr.Body.String())
	}
	if rr.Header().Get("Lock-Token") == "" {
		t.Fatal("expected LOCK on an unmapped collection to return a lock token")
	}

	parentReq := httptest.NewRequest("PROPFIND", "/dav/addressbooks/", nil)
	parentReq.Header.Set("Depth", "1")
	parentReq = parentReq.WithContext(auth.WithUser(parentReq.Context(), user))
	parentRR := httptest.NewRecorder()
	h.Propfind(parentRR, parentReq)
	decodeMultistatus(t, parentRR).assertHrefs(t, "/dav/addressbooks/", "/dav/addressbooks/NewBook")

	directReq := httptest.NewRequest("PROPFIND", "/dav/addressbooks/NewBook", nil)
	directReq.Header.Set("Depth", "0")
	directReq = directReq.WithContext(auth.WithUser(directReq.Context(), user))
	directRR := httptest.NewRecorder()
	h.Propfind(directRR, directReq)
	decodeMultistatus(t, directRR).responseForHref(t, "/dav/addressbooks/NewBook")
	if !strings.Contains(directRR.Body.String(), "<d:lockdiscovery>") {
		t.Fatalf("lock-null PROPFIND omitted lockdiscovery: %s", directRR.Body.String())
	}
}

func TestLockNullObjectAppearsInParentPropfind(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	book := store.AddressBook{ID: 5, UserID: user.ID, Name: "Contacts"}
	bookRepo := &fakeAddressBookRepo{
		books:            map[int64]*store.AddressBook{5: &book},
		accessibleByUser: map[int64][]store.AddressBook{user.ID: {book}},
	}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: lockRepo}}
	lockBody := `<D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	lockReq := httptest.NewRequest("LOCK", "/dav/addressbooks/5/draft.vcf", strings.NewReader(lockBody))
	lockReq = lockReq.WithContext(auth.WithUser(lockReq.Context(), user))
	lockRR := httptest.NewRecorder()
	h.Lock(lockRR, lockReq)
	if lockRR.Code != http.StatusCreated {
		t.Fatalf("LOCK status = %d, want 201: %s", lockRR.Code, lockRR.Body.String())
	}

	parentReq := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", nil)
	parentReq.Header.Set("Depth", "1")
	parentReq = parentReq.WithContext(auth.WithUser(parentReq.Context(), user))
	parentRR := httptest.NewRecorder()
	h.Propfind(parentRR, parentReq)
	decodeMultistatus(t, parentRR).assertHrefs(t, "/dav/addressbooks/5/", "/dav/addressbooks/5/draft.vcf")

	directReq := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/draft.vcf", nil)
	directReq.Header.Set("Depth", "0")
	directReq = directReq.WithContext(auth.WithUser(directReq.Context(), user))
	directRR := httptest.NewRecorder()
	h.Propfind(directRR, directReq)
	decodeMultistatus(t, directRR).assertHrefs(t, "/dav/addressbooks/5/draft.vcf")
}

func TestLockDoesNotPersistWhenTargetResolutionFails(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		getByResourceNameErr:    errors.New("lookup failed"),
		getByResourceNameErrKey: "5:alice",
	}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

	req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", strings.NewReader(lockBody))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Lock(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected LOCK target resolution failure to return 500, got %d: %s", rr.Code, rr.Body.String())
	}
	if len(lockRepo.locks) != 0 {
		t.Fatalf("expected failed LOCK to leave no persisted lock, got %#v", lockRepo.locks)
	}
}

func TestDecoratePropfindResponsesBatchesLockDiscovery(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:cal10": {
				Token:        "opaquelocktoken:cal10",
				ResourcePath: "/dav/calendars/10",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	h := &DavServer{store: &store.Store{Locks: lockRepo}}

	responses := []response{
		{Href: "/dav/calendars/9/", Propstat: []propstat{{Status: httpStatusOK}}},
		{Href: "/dav/calendars/10/", Propstat: []propstat{{Status: httpStatusOK}}},
	}

	ctx := auth.WithUser(context.Background(), user)
	req := httptest.NewRequest("PROPFIND", "/dav/calendars/", nil)
	mask := propDecorationMask{lockDiscovery: true}
	if err := h.decoratePropfindResponses(ctx, req, user, responses, mask); err != nil {
		t.Fatalf("decoratePropfindResponses: %v", err)
	}

	if lockRepo.listByResourcesCalls != 1 {
		t.Fatalf("expected a single batched lock query for the whole Depth:1 set, got %d", lockRepo.listByResourcesCalls)
	}

	lockCount := func(href string) int {
		for i := range responses {
			if responses[i].Href != href {
				continue
			}
			ld := responses[i].Propstat[0].Prop.LockDiscovery
			if ld == nil {
				return -1
			}
			return len(ld.ActiveLocks)
		}
		return -1
	}
	if got := lockCount("/dav/calendars/10/"); got != 1 {
		t.Fatalf("expected the locked collection to report its lock, got %d", got)
	}
	if got := lockCount("/dav/calendars/9/"); got != 0 {
		t.Fatalf("expected the unlocked collection to report no locks, got %d", got)
	}
}

func TestCanLockAddressBookCollectionRequiresMoreThanBind(t *testing.T) {
	user := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{
		AddressBooks: bookRepo,
		Contacts:     &fakeContactRepo{},
		ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
		}},
	}}

	got, err := h.canLockAddressBookPath(context.Background(), user, "/dav/addressbooks/5/", true)
	if err != nil {
		t.Fatalf("canLockAddressBookPath() error = %v", err)
	}
	if got {
		t.Fatal("expected bind-only principal to be unable to lock an existing address book collection")
	}
}

func TestLockScopesDirectChildCollectionCreationPathsPerUser(t *testing.T) {
	tests := []struct {
		name string
		path string
	}{
		{name: "address books", path: "/dav/addressbooks/Shared"},
		{name: "calendars", path: "/dav/calendars/Shared"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lockRepo := &fakeLockRepo{}
			h := &DavServer{store: &store.Store{Locks: lockRepo}}
			lockBody := `<?xml version="1.0" encoding="utf-8"?>
<D:lockinfo xmlns:D="DAV:">
  <D:lockscope><D:exclusive/></D:lockscope>
  <D:locktype><D:write/></D:locktype>
</D:lockinfo>`

			for _, user := range []*store.User{
				{ID: 1, PrimaryEmail: "owner1@example.com"},
				{ID: 2, PrimaryEmail: "owner2@example.com"},
			} {
				req := httptest.NewRequest("LOCK", tc.path, strings.NewReader(lockBody))
				req = req.WithContext(auth.WithUser(req.Context(), user))
				rr := httptest.NewRecorder()

				h.Lock(rr, req)

				if rr.Code != http.StatusCreated {
					t.Fatalf("expected LOCK on %s for user %d to succeed, got %d: %s", tc.path, user.ID, rr.Code, rr.Body.String())
				}
			}

			if len(lockRepo.locks) != 2 {
				t.Fatalf("expected both users to get independent locks, got %#v", lockRepo.locks)
			}

			paths := make(map[string]struct{}, len(lockRepo.locks))
			for _, lock := range lockRepo.locks {
				paths[lock.ResourcePath] = struct{}{}
			}
			if len(paths) != 2 {
				t.Fatalf("expected lock paths to be scoped per user, got %#v", lockRepo.locks)
			}
		})
	}
}

func TestCheckLocksBatchesLockQueries(t *testing.T) {
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"tok": {Token: "tok", ResourcePath: "/dav/addressbooks/5", Depth: "infinity", ExpiresAt: time.Now().Add(time.Hour)},
		},
	}
	h := &DavServer{store: &store.Store{Locks: lockRepo}}
	req := httptest.NewRequest("MKCOL", "/dav/addressbooks/5/new", nil)

	allowed, err := h.checkLocks(req, "/dav/addressbooks/5/new.vcf", "/dav/addressbooks/5")
	if err != nil {
		t.Fatalf("checkLocks returned error: %v", err)
	}
	if allowed {
		t.Fatal("checkLocks must block writes covered by an active depth-infinity lock")
	}
	if lockRepo.listByResourcesCalls != 1 {
		t.Fatalf("checkLocks issued %d lock queries for 2 paths, want 1 (batched)", lockRepo.listByResourcesCalls)
	}
}

func TestCopyMoveLockPrefetchServesLockChecks(t *testing.T) {
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"tok": {Token: "tok", ResourcePath: "/dav/calendars/2", Depth: "infinity", ExpiresAt: time.Now().Add(time.Hour)},
		},
	}
	h := &DavServer{store: &store.Store{Locks: lockRepo}}
	req := httptest.NewRequest("MOVE", "/dav/calendars/1/event.ics", nil)

	req = h.prefetchCopyMoveLocks(req, "/dav/calendars/1/event.ics", "/dav/calendars/2/event.ics")
	if lockRepo.listByResourcesCalls != 1 {
		t.Fatalf("prefetch issued %d lock queries, want 1", lockRepo.listByResourcesCalls)
	}

	allowed, err := h.checkLock(req, "/dav/calendars/1/event.ics")
	if err != nil {
		t.Fatalf("checkLock returned error: %v", err)
	}
	if !allowed {
		t.Fatal("unlocked source must be writable")
	}
	allowed, err = h.checkLock(req, "/dav/calendars/2/event.ics")
	if err != nil {
		t.Fatalf("checkLock returned error: %v", err)
	}
	if allowed {
		t.Fatal("destination under an active depth-infinity lock must be blocked")
	}
	if lockRepo.listByResourcesCalls != 1 {
		t.Fatalf("lock checks after prefetch issued %d extra queries, want 0", lockRepo.listByResourcesCalls-1)
	}
}

// A lock index prefetched for some paths answers only for those: a lock check
// on any other path reads the store, and the paths it read are served from the
// index after that.
func TestLockIndexReadsTheStoreForPathsItHasNotFetched(t *testing.T) {
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"tok": {Token: "tok", ResourcePath: "/dav/calendars/9/event", Depth: "0", ExpiresAt: time.Now().Add(time.Hour)},
		},
	}
	h := &DavServer{store: &store.Store{Locks: lockRepo}}
	req := httptest.NewRequest("MOVE", "/dav/calendars/1/event.ics", nil)
	req = h.prefetchCopyMoveLocks(req, "/dav/calendars/1/event.ics", "/dav/calendars/2/event.ics")

	for range 2 {
		allowed, err := h.checkLock(req, "/dav/calendars/9/event")
		if err != nil {
			t.Fatalf("checkLock returned error: %v", err)
		}
		if allowed {
			t.Fatal("a lock on a path the prefetch did not cover was not found")
		}
	}
	if lockRepo.listByResourcesCalls != 2 {
		t.Fatalf("lock queries = %d, want the prefetch and one read of the uncovered path", lockRepo.listByResourcesCalls)
	}
}
