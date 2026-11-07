package dav

import (
	"context"
	"encoding/xml"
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

// ---------------------------------------------------------------------------
// Lock conflict, wrong-user UNLOCK, and lock refresh tests
// ---------------------------------------------------------------------------

func TestRFC6352_LockConflictBetweenUsers(t *testing.T) {
	user1 := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	user2 := &store.User{ID: 2, PrimaryEmail: "bob@example.com"}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user1.ID, Name: "Contacts"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo, ACLEntries: aclRepo}}

	t.Run("ExclusiveLockByUser1BlocksUser2Lock", func(t *testing.T) {
		lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
		req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/contact.vcf", strings.NewReader(lockBody))
		req.Header.Set("Timeout", "Second-3600")
		req = req.WithContext(auth.WithUser(req.Context(), user1))
		rr := httptest.NewRecorder()
		h.Lock(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected user1 LOCK to succeed with 200, got %d: %s", rr.Code, rr.Body.String())
		}

		req2 := httptest.NewRequest("LOCK", "/dav/addressbooks/5/contact.vcf", strings.NewReader(lockBody))
		req2.Header.Set("Timeout", "Second-3600")
		req2 = req2.WithContext(auth.WithUser(req2.Context(), user2))
		rr2 := httptest.NewRecorder()
		h.Lock(rr2, req2)

		if rr2.Code != http.StatusLocked {
			t.Fatalf("RFC 4918: exclusive lock by user1 MUST block user2 from locking the same resource, got %d", rr2.Code)
		}
	})

	t.Run("SharedLockAllowsAnotherSharedLock", func(t *testing.T) {
		sharedLockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
		sh := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: sharedLockRepo, ACLEntries: aclRepo}}

		sharedBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:shared/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
		req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/shared.vcf", strings.NewReader(sharedBody))
		req.Header.Set("Timeout", "Second-3600")
		req = req.WithContext(auth.WithUser(req.Context(), user1))
		rr := httptest.NewRecorder()
		sh.Lock(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected shared lock to succeed, got %d: %s", rr.Code, rr.Body.String())
		}

		req2 := httptest.NewRequest("LOCK", "/dav/addressbooks/5/shared.vcf", strings.NewReader(sharedBody))
		req2.Header.Set("Timeout", "Second-3600")
		req2 = req2.WithContext(auth.WithUser(req2.Context(), user2))
		rr2 := httptest.NewRecorder()
		sh.Lock(rr2, req2)

		if rr2.Code != http.StatusOK {
			t.Fatalf("RFC 4918: shared locks MUST allow additional shared locks, got %d: %s", rr2.Code, rr2.Body.String())
		}
	})

	t.Run("SharedLockBlocksExclusiveLock", func(t *testing.T) {
		sharedLockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
		sh := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: sharedLockRepo, ACLEntries: aclRepo}}

		sharedBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:shared/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
		req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/mixed.vcf", strings.NewReader(sharedBody))
		req.Header.Set("Timeout", "Second-3600")
		req = req.WithContext(auth.WithUser(req.Context(), user1))
		rr := httptest.NewRecorder()
		sh.Lock(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected shared lock to succeed, got %d", rr.Code)
		}

		exclusiveBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
		req2 := httptest.NewRequest("LOCK", "/dav/addressbooks/5/mixed.vcf", strings.NewReader(exclusiveBody))
		req2.Header.Set("Timeout", "Second-3600")
		req2 = req2.WithContext(auth.WithUser(req2.Context(), user2))
		rr2 := httptest.NewRecorder()
		sh.Lock(rr2, req2)

		if rr2.Code != http.StatusLocked {
			t.Fatalf("RFC 4918: shared lock MUST block exclusive lock requests, got %d", rr2.Code)
		}
	})

	t.Run("CollectionDepthInfinityLockConflictsWithLockedDescendant", func(t *testing.T) {
		descendantLockRepo := &fakeLockRepo{locks: map[string]*store.Lock{
			"opaquelocktoken:child": {
				Token:        "opaquelocktoken:child",
				ResourcePath: "/dav/addressbooks/5/alice",
				UserID:       user1.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		}}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: user1.ID, Name: "Contacts"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: descendantLockRepo}}

		lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
		req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/", strings.NewReader(lockBody))
		req.Header.Set("Depth", "infinity")
		req = req.WithContext(auth.WithUser(req.Context(), user1))
		rr := httptest.NewRecorder()
		h.Lock(rr, req)

		if rr.Code != http.StatusLocked {
			t.Fatalf("RFC 4918: depth-infinity collection locks must conflict with existing descendant locks, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}

func TestRFC4918_LockResponseUsesDAVXML(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", strings.NewReader(lockBody))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Lock(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected LOCK to succeed, got %d: %s", rr.Code, rr.Body.String())
	}

	var resp struct {
		XMLName       xml.Name `xml:"DAV: prop"`
		LockDiscovery struct {
			ActiveLocks []struct {
				Depth string `xml:"DAV: depth"`
			} `xml:"DAV: activelock"`
		} `xml:"DAV: lockdiscovery"`
	}
	if err := xml.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("RFC 4918 LOCK response body must be valid DAV XML, got parse error: %v\nbody=%s", err, rr.Body.String())
	}
	if resp.XMLName.Space != "DAV:" || resp.XMLName.Local != "prop" {
		t.Fatalf("expected DAV:prop root element, got %+v", resp.XMLName)
	}
	if len(resp.LockDiscovery.ActiveLocks) != 1 {
		t.Fatalf("expected one active lock in DAV response, got %+v", resp.LockDiscovery.ActiveLocks)
	}
}

func TestRFC6352_UnlockByWrongUser(t *testing.T) {
	user1 := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	user2 := &store.User{ID: 2, PrimaryEmail: "bob@example.com"}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user1.ID, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", strings.NewReader(lockBody))
	req.Header.Set("Timeout", "Second-3600")
	req = req.WithContext(auth.WithUser(req.Context(), user1))
	rr := httptest.NewRecorder()
	h.Lock(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected LOCK to succeed, got %d: %s", rr.Code, rr.Body.String())
	}

	lockToken := rr.Header().Get("Lock-Token")
	if lockToken == "" {
		t.Fatal("expected Lock-Token header in response")
	}

	unlockReq := httptest.NewRequest("UNLOCK", "/dav/addressbooks/5/alice.vcf", nil)
	unlockReq.Header.Set("Lock-Token", lockToken)
	unlockReq = unlockReq.WithContext(auth.WithUser(unlockReq.Context(), user2))
	unlockRR := httptest.NewRecorder()
	h.Unlock(unlockRR, unlockReq)

	if unlockRR.Code != http.StatusForbidden {
		t.Fatalf("RFC 4918: UNLOCK by a different user MUST be forbidden, got %d: %s", unlockRR.Code, unlockRR.Body.String())
	}

	unlockReq2 := httptest.NewRequest("UNLOCK", "/dav/addressbooks/5/alice.vcf", nil)
	unlockReq2.Header.Set("Lock-Token", lockToken)
	unlockReq2 = unlockReq2.WithContext(auth.WithUser(unlockReq2.Context(), user1))
	unlockRR2 := httptest.NewRecorder()
	h.Unlock(unlockRR2, unlockReq2)

	if unlockRR2.Code != http.StatusNoContent {
		t.Fatalf("expected owner UNLOCK to succeed with 204, got %d: %s", unlockRR2.Code, unlockRR2.Body.String())
	}
}

func TestRFC6352_LockRefresh(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/refresh.vcf", strings.NewReader(lockBody))
	req.Header.Set("Timeout", "Second-600")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Lock(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected initial LOCK to succeed, got %d: %s", rr.Code, rr.Body.String())
	}

	lockToken := rr.Header().Get("Lock-Token")
	token := strings.TrimPrefix(strings.TrimSuffix(lockToken, ">"), "<")

	t.Run("RefreshExtensdsTimeout", func(t *testing.T) {
		// Send a LOCK request with If header to refresh
		refreshReq := httptest.NewRequest("LOCK", "/dav/addressbooks/5/refresh.vcf", nil)
		refreshReq.Header.Set("If", "(<"+token+">)")
		refreshReq.Header.Set("Timeout", "Second-3600")
		refreshReq = refreshReq.WithContext(auth.WithUser(refreshReq.Context(), user))
		refreshRR := httptest.NewRecorder()
		h.Lock(refreshRR, refreshReq)

		if refreshRR.Code != http.StatusOK {
			t.Fatalf("RFC 4918: lock refresh via If header MUST succeed, got %d: %s", refreshRR.Code, refreshRR.Body.String())
		}

		refreshed, _ := lockRepo.GetByToken(context.Background(), token)
		if refreshed == nil {
			t.Fatal("expected lock to still exist after refresh")
		}
		if refreshed.TimeoutSeconds != 3600 {
			t.Errorf("expected refreshed timeout to be 3600, got %d", refreshed.TimeoutSeconds)
		}
	})

	t.Run("RefreshOnDifferentPathFails", func(t *testing.T) {
		refreshReq := httptest.NewRequest("LOCK", "/dav/addressbooks/5/other.vcf", nil)
		refreshReq.Header.Set("If", "(<"+token+">)")
		refreshReq.Header.Set("Timeout", "Second-7200")
		refreshReq = refreshReq.WithContext(auth.WithUser(refreshReq.Context(), user))
		refreshRR := httptest.NewRecorder()
		h.Lock(refreshRR, refreshReq)

		if refreshRR.Code != http.StatusPreconditionFailed {
			t.Fatalf("RFC 4918: lock refresh on a different resource path MUST fail, got %d: %s", refreshRR.Code, refreshRR.Body.String())
		}

		refreshed, _ := lockRepo.GetByToken(context.Background(), token)
		if refreshed == nil {
			t.Fatal("expected original lock to remain after failed refresh")
		}
		if refreshed.TimeoutSeconds != 3600 {
			t.Fatalf("failed refresh should not mutate the stored timeout, got %d", refreshed.TimeoutSeconds)
		}
	})

	t.Run("RefreshByWrongUserIsForbidden", func(t *testing.T) {
		user2 := &store.User{ID: 2, PrimaryEmail: "bob@example.com"}
		refreshReq := httptest.NewRequest("LOCK", "/dav/addressbooks/5/refresh.vcf", nil)
		refreshReq.Header.Set("If", "(<"+token+">)")
		refreshReq.Header.Set("Timeout", "Second-7200")
		refreshReq = refreshReq.WithContext(auth.WithUser(refreshReq.Context(), user2))
		refreshRR := httptest.NewRecorder()
		h.Lock(refreshRR, refreshReq)

		if refreshRR.Code != http.StatusForbidden {
			t.Fatalf("RFC 4918: lock refresh by non-owner MUST be forbidden, got %d: %s", refreshRR.Code, refreshRR.Body.String())
		}
	})

	t.Run("RefreshWithInvalidTokenFails", func(t *testing.T) {
		refreshReq := httptest.NewRequest("LOCK", "/dav/addressbooks/5/refresh.vcf", nil)
		refreshReq.Header.Set("If", "(<opaquelocktoken:nonexistent>)")
		refreshReq.Header.Set("Timeout", "Second-3600")
		refreshReq = refreshReq.WithContext(auth.WithUser(refreshReq.Context(), user))
		refreshRR := httptest.NewRecorder()
		h.Lock(refreshRR, refreshReq)

		if refreshRR.Code != http.StatusPreconditionFailed {
			t.Fatalf("RFC 4918: refresh with invalid token MUST return 412, got %d", refreshRR.Code)
		}
	})
}

func TestRFC6352_Depth0CollectionLockBlocksMemberMutation(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-alice", LastModified: now},
		},
	}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"tok-collection": {
				Token:        "tok-collection",
				ResourcePath: "/dav/addressbooks/5",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

	t.Run("PutOfNewMemberReturns423", func(t *testing.T) {
		req := newAddressBookPutRequest("/dav/addressbooks/5/bob.vcf", strings.NewReader(buildVCard("3.0", "UID:bob", "FN:Bob")))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Put(rr, req)

		if rr.Code != http.StatusLocked {
			t.Fatalf("RFC 4918: creating a member inside a depth-0 locked collection MUST return 423 without the lock token, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("DeleteOfExistingMemberReturns423", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Delete(rr, req)

		if rr.Code != http.StatusLocked {
			t.Fatalf("RFC 4918: deleting a member inside a depth-0 locked collection MUST return 423 without the lock token, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}

func TestRFC6352_InvalidLockDepthRejected(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", strings.NewReader(lockBody))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.Lock(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("RFC 4918: LOCK must reject invalid Depth values, got %d: %s", rr.Code, rr.Body.String())
	}
	if len(lockRepo.locks) != 0 {
		t.Fatalf("invalid LOCK request must not persist a lock, got %#v", lockRepo.locks)
	}
}

func TestRFC6352_CollectionLockTokensAuthorizeMemberWrites(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:collection": {
				Token:          "opaquelocktoken:collection",
				ResourcePath:   "/dav/addressbooks/5",
				UserID:         user.ID,
				LockScope:      "exclusive",
				LockType:       "write",
				Depth:          "infinity",
				TimeoutSeconds: 3600,
				ExpiresAt:      time.Now().Add(time.Hour),
			},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

	req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Example")))
	req.Header.Set("If", `</dav/addressbooks/5/> (<opaquelocktoken:collection>)`)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Put(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("RFC 4918: a depth-infinity collection lock token tagged to the collection URI must authorize member writes, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestRFC4918_NegatedIfStateDoesNotAuthorizeLockedWrite(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice", LastModified: now},
		},
	}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:member": {
				Token:          "opaquelocktoken:member",
				ResourcePath:   "/dav/addressbooks/5/alice",
				UserID:         user.ID,
				LockScope:      "exclusive",
				LockType:       "write",
				Depth:          "0",
				TimeoutSeconds: 3600,
				ExpiresAt:      time.Now().Add(time.Hour),
			},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

	req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
	req.Header.Set("If", `(Not <opaquelocktoken:member>)`)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Delete(rr, req)

	if rr.Code != http.StatusLocked {
		t.Fatalf("RFC 4918: negated If state must not authorize writes against a locked resource, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestRFC6352_LockAuthorizationAndErrorHandling(t *testing.T) {
	t.Run("UnauthorizedUserCannotLockAnotherUsersAddressObject", func(t *testing.T) {
		user := &store.User{ID: 2, PrimaryEmail: "intruder@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Private Contacts"},
			},
		}
		lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

		lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
		req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/alice.vcf", strings.NewReader(lockBody))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Lock(rr, req)

		if rr.Code != http.StatusForbidden {
			t.Fatalf("RFC 4918 and RFC 3744: users must not be able to lock resources they cannot modify, got %d: %s", rr.Code, rr.Body.String())
		}
		if len(lockRepo.locks) != 0 {
			t.Fatalf("unauthorized LOCK should not persist a lock, got %#v", lockRepo.locks)
		}
	})

	t.Run("LockLookupErrorsBlockWrites", func(t *testing.T) {
		user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts"},
			},
		}
		lockRepo := &fakeLockRepo{
			locks:              map[string]*store.Lock{},
			listByResourcesErr: errors.New("lock store unavailable"),
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: lockRepo}}

		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice")))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Put(rr, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("RFC 4918: writes must fail closed when lock lookups fail, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}

// ---------------------------------------------------------------------------
// Timeout header parsing edge cases
// ---------------------------------------------------------------------------

func TestRFC6352_LockTimeoutParsing(t *testing.T) {
	t.Run("ValidSecondTimeout", func(t *testing.T) {
		if got := parseLockTimeout("Second-300"); got != 300 {
			t.Errorf("expected 300, got %d", got)
		}
	})

	t.Run("InfiniteTimeout", func(t *testing.T) {
		if got := parseLockTimeout("Infinite"); got != maxLockTimeout {
			t.Errorf("expected maxLockTimeout (%d), got %d", maxLockTimeout, got)
		}
	})

	t.Run("EmptyTimeout", func(t *testing.T) {
		if got := parseLockTimeout(""); got != defaultLockTimeout {
			t.Errorf("expected defaultLockTimeout (%d), got %d", defaultLockTimeout, got)
		}
	})

	t.Run("ExceedsMaxCapped", func(t *testing.T) {
		if got := parseLockTimeout("Second-999999999"); got != maxLockTimeout {
			t.Errorf("expected maxLockTimeout (%d) for oversized timeout, got %d", maxLockTimeout, got)
		}
	})

	t.Run("MalformedFallsToDefault", func(t *testing.T) {
		if got := parseLockTimeout("Second-abc"); got != defaultLockTimeout {
			t.Errorf("expected defaultLockTimeout (%d) for malformed, got %d", defaultLockTimeout, got)
		}
	})

	t.Run("NegativeValueFallsToDefault", func(t *testing.T) {
		if got := parseLockTimeout("Second--5"); got != defaultLockTimeout {
			t.Errorf("expected defaultLockTimeout (%d) for negative, got %d", defaultLockTimeout, got)
		}
	})

	t.Run("MultipleValuesFirstWins", func(t *testing.T) {
		if got := parseLockTimeout("Second-120, Second-600"); got != 120 {
			t.Errorf("expected 120 (first valid), got %d", got)
		}
	})

	t.Run("InfiniteBeforeSecond", func(t *testing.T) {
		if got := parseLockTimeout("Infinite, Second-120"); got != maxLockTimeout {
			t.Errorf("expected maxLockTimeout when Infinite appears first, got %d", got)
		}
	})
}

// ---------------------------------------------------------------------------
// Multiple shared locks (RFC 4918 Section 6.2)
// ---------------------------------------------------------------------------

func TestRFC6352_SharedLocksAllowWrites(t *testing.T) {
	user1 := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	user2 := &store.User{ID: 2, PrimaryEmail: "bob@example.com"}
	now := store.Now()

	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo, ACLEntries: aclRepo}}

	// Both users take shared locks
	sharedBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:shared/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	req1 := httptest.NewRequest("LOCK", "/dav/addressbooks/5/shared-contact.vcf", strings.NewReader(sharedBody))
	req1.Header.Set("Timeout", "Second-3600")
	req1 = req1.WithContext(auth.WithUser(req1.Context(), user1))
	rr1 := httptest.NewRecorder()
	h.Lock(rr1, req1)

	if rr1.Code != http.StatusCreated {
		t.Fatalf("expected shared lock to succeed, got %d: %s", rr1.Code, rr1.Body.String())
	}
	token1 := rr1.Header().Get("Lock-Token")

	req2 := httptest.NewRequest("LOCK", "/dav/addressbooks/5/shared-contact.vcf", strings.NewReader(sharedBody))
	req2.Header.Set("Timeout", "Second-3600")
	req2 = req2.WithContext(auth.WithUser(req2.Context(), user2))
	rr2 := httptest.NewRecorder()
	h.Lock(rr2, req2)

	if rr2.Code != http.StatusCreated {
		t.Fatalf("expected second shared lock to succeed, got %d: %s", rr2.Code, rr2.Body.String())
	}
	token2 := rr2.Header().Get("Lock-Token")

	t.Run("SharedLockHolderCanWriteWithToken", func(t *testing.T) {
		vcard := buildVCard("3.0", "UID:shared-contact", "FN:Shared Contact")
		req := newAddressBookPutRequest("/dav/addressbooks/5/shared-contact.vcf", strings.NewReader(vcard))
		cleanToken := strings.TrimPrefix(strings.TrimSuffix(token1, ">"), "<")
		req.Header.Set("If", "(<"+cleanToken+">)")
		req = req.WithContext(auth.WithUser(req.Context(), user1))
		rr := httptest.NewRecorder()
		h.Put(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("RFC 4918 Section 6.2: shared lock holder should be able to write with their token, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("OtherSharedLockHolderCanWriteWithTheirToken", func(t *testing.T) {
		vcard := buildVCard("3.0", "UID:shared-contact", "FN:Shared Contact Updated by Bob")
		req := newAddressBookPutRequest("/dav/addressbooks/5/shared-contact.vcf", strings.NewReader(vcard))
		cleanToken := strings.TrimPrefix(strings.TrimSuffix(token2, ">"), "<")
		req.Header.Set("If", "(<"+cleanToken+">)")
		req = req.WithContext(auth.WithUser(req.Context(), user2))
		rr := httptest.NewRecorder()
		h.Put(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("RFC 4918 Section 6.2: second shared lock holder should be able to write with their token, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("WriteWithoutTokenBlockedBySharedLock", func(t *testing.T) {
		vcard := buildVCard("3.0", "UID:shared-contact", "FN:No Token")
		req := newAddressBookPutRequest("/dav/addressbooks/5/shared-contact.vcf", strings.NewReader(vcard))
		// No If header — no lock token provided
		req = req.WithContext(auth.WithUser(req.Context(), user1))
		rr := httptest.NewRecorder()
		h.Put(rr, req)

		if rr.Code != http.StatusLocked {
			t.Fatalf("RFC 4918 Section 6.2: writes to a shared-locked resource without a valid lock token MUST return 423, got %d", rr.Code)
		}
	})
}

// ---------------------------------------------------------------------------
// Lock timeout capping integration test
// ---------------------------------------------------------------------------

func TestRFC6352_LockTimeoutCappingIntegration(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "alice@example.com"}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{}}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo}}

	t.Run("OversizedTimeoutIsCapped", func(t *testing.T) {
		lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
		req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/capped.vcf", strings.NewReader(lockBody))
		req.Header.Set("Timeout", "Second-99999999")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Lock(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected LOCK to succeed, got %d: %s", rr.Code, rr.Body.String())
		}

		// Check the response contains the capped timeout
		respBody := rr.Body.String()
		expected := fmt.Sprintf("Second-%d", maxLockTimeout)
		if !strings.Contains(respBody, expected) {
			t.Errorf("RFC 4918: server SHOULD cap oversized timeouts; expected %q in response, got: %s", expected, respBody)
		}
	})

	t.Run("InfiniteTimeoutIsCapped", func(t *testing.T) {
		lockBody := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
		req := httptest.NewRequest("LOCK", "/dav/addressbooks/5/infinite.vcf", strings.NewReader(lockBody))
		req.Header.Set("Timeout", "Infinite")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Lock(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected LOCK to succeed, got %d: %s", rr.Code, rr.Body.String())
		}

		respBody := rr.Body.String()
		expected := fmt.Sprintf("Second-%d", maxLockTimeout)
		if !strings.Contains(respBody, expected) {
			t.Errorf("RFC 4918: server SHOULD cap Infinite timeouts; expected %q in response, got: %s", expected, respBody)
		}
	})
}
