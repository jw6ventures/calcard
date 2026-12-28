package dav

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestContactCopyAndMoveToSameDestinationAreNoOps(t *testing.T) {
	user := &store.User{ID: 1}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice"},
				},
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

			req := httptest.NewRequest(method, "/dav/addressbooks/5/alice.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/5/alice.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.ServeHTTP(rr, req)
			} else {
				h.ServeHTTP(rr, req)
			}

			if rr.Code != http.StatusNoContent {
				t.Fatalf("expected same-resource %s to return 204, got %d", method, rr.Code)
			}
			contact, _ := contactRepo.GetByResourceName(req.Context(), 5, "alice")
			if contact == nil {
				t.Fatalf("expected same-resource %s to preserve the source contact", method)
			}
		})
	}
}

func contactOverwriteFailureFixture(method, destination string) overwriteFailureFixture {
	failure := errors.New(strings.ToLower(method) + " failed")
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-source"},
			"6:alice": {AddressBookID: 6, UID: "alice", ResourceName: destination, RawVCard: buildVCard("3.0", "UID:alice", "FN:Old Alice"), ETag: "etag-dest"},
		},
	}
	if method == "COPY" {
		contactRepo.copyErr = failure
	} else {
		contactRepo.moveErr = failure
	}
	return overwriteFailureFixture{
		h: &DavServer{store: &store.Store{AddressBooks: twoAddressBooks("Contacts", "Archive", time.Time{}), Contacts: contactRepo}},
		destinationETag: func(ctx context.Context) (string, bool) {
			got, _ := contactRepo.GetByResourceName(ctx, 6, destination)
			if got == nil {
				return "", false
			}
			return got.ETag, true
		},
		eagerDeletes: func() int { return len(contactRepo.deleted) },
	}
}

func atomicMoveContactServer(aclMoveErr error) (*DavServer, *fakeContactRepo, *fakeACLRepo) {
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-source"},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
		},
		moveResourcePathErr: aclMoveErr,
	}
	return &DavServer{store: &store.Store{AddressBooks: twoAddressBooks("Contacts", "Archive", time.Time{}), Contacts: contactRepo, ACLEntries: aclRepo}}, contactRepo, aclRepo
}

func TestContactMoveUsesExplicitAtomicBackend(t *testing.T) {
	user := &store.User{ID: 1}
	const source, destination = "/dav/addressbooks/5/alice.vcf", "/dav/addressbooks/6/moved.vcf"

	t.Run("contact move rebinding succeeds", func(t *testing.T) {
		h, contactRepo, aclRepo := atomicMoveContactServer(nil)
		req := newCopyMoveRequest("MOVE", source, destination, user)

		rr := serve(h, nil, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("expected 201, got %d: %s", rr.Code, rr.Body.String())
		}
		if moved, _ := contactRepo.GetByResourceName(req.Context(), 6, "moved"); moved == nil {
			t.Fatal("expected destination contact after successful move")
		}
		if src, _ := contactRepo.GetByResourceName(req.Context(), 5, "alice"); src != nil {
			t.Fatalf("expected source contact to be removed after move, got %#v", src)
		}
		if entries, _ := aclRepo.ListByResource(req.Context(), "/dav/addressbooks/6/moved"); len(entries) != 1 {
			t.Fatalf("expected ACL entry to move to destination, got %#v", entries)
		}
		if entries, _ := aclRepo.ListByResource(req.Context(), "/dav/addressbooks/5/alice"); len(entries) != 0 {
			t.Fatalf("expected source ACL entry to be cleared, got %#v", entries)
		}
	})

	t.Run("contact move surfaces ACL rebind failure", func(t *testing.T) {
		h, _, aclRepo := atomicMoveContactServer(errors.New("acl move failed"))
		req := newCopyMoveRequest("MOVE", source, destination, user)

		rr := serve(h, nil, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d: %s", rr.Code, rr.Body.String())
		}
		if entries, _ := aclRepo.ListByResource(req.Context(), "/dav/addressbooks/6/moved"); len(entries) != 0 {
			t.Fatalf("expected no destination ACL entry after failed rebind, got %#v", entries)
		}
	})
}

func freshETagAddressBookServer() *DavServer {
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-source"},
			"6:alice": {AddressBookID: 6, UID: "alice", ResourceName: "copied", RawVCard: buildVCard("3.0", "UID:alice", "FN:Old Alice"), ETag: "etag-dest"},
		},
	}
	return &DavServer{store: &store.Store{AddressBooks: twoAddressBooks("Contacts", "Archive", time.Time{}), Contacts: contactRepo}}
}

func TestContactCopyAndMoveRejectUnauthorizedSourceBeforeContactLookup(t *testing.T) {
	owner := &store.User{ID: 1}
	attacker := &store.User{ID: 2}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			2: {ID: 2, UserID: attacker.ID, Name: "Mine"},
			9: {ID: 9, UserID: owner.ID, Name: "Private"},
		},
	}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"9:secret": {
						AddressBookID: 9,
						UID:           "secret",
						ResourceName:  "secret",
						RawVCard:      buildVCard("3.0", "UID:secret", "FN:Top Secret"),
						ETag:          "etag-secret",
					},
				},
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

			req := httptest.NewRequest(method, "/dav/addressbooks/9/secret.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/2/copied.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), attacker))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.ServeHTTP(rr, req)
			} else {
				h.ServeHTTP(rr, req)
			}

			if rr.Code != http.StatusNotFound {
				t.Fatalf("expected unauthorized source %s to return 404, got %d: %s", method, rr.Code, rr.Body.String())
			}
			if contactRepo.resourceLookupCount != 0 {
				t.Fatalf("expected %s to reject unauthorized source before loading the contact, got %d lookups", method, contactRepo.resourceLookupCount)
			}
		})
	}
}

func TestMoveContactToAnotherAddressBookRequiresSourceReadPrivilege(t *testing.T) {
	delegate := &store.User{ID: 2}
	bookRepo := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		2: {ID: 2, UserID: delegate.ID, Name: "Destination"},
		9: {ID: 9, UserID: 1, Name: "Shared"},
	}}
	contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{
		"9:secret": {AddressBookID: 9, UID: "secret", ResourceName: "secret", RawVCard: buildVCard("3.0", "UID:secret", "FN:Secret"), ETag: "etag-secret"},
	}}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		delegateACE("/dav/addressbooks/9", "read", true),
		delegateACE("/dav/addressbooks/9", "unbind", true),
		delegateACE("/dav/addressbooks/9/secret", "read", false),
	}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}
	req := newCopyMoveRequest("MOVE", "/dav/addressbooks/9/secret.vcf", "/dav/addressbooks/2/copied.vcf", delegate)

	rr := serve(h, nil, req)

	if rr.Code != http.StatusNotFound || strings.Contains(rr.Body.String(), "need-privileges") {
		t.Fatalf("MOVE without source read = %d, want a plain 404: %s", rr.Code, rr.Body.String())
	}
	if source, _ := contactRepo.GetByResourceName(req.Context(), 9, "secret"); source == nil {
		t.Fatal("refused MOVE removed the source")
	}
	if destination, _ := contactRepo.GetByResourceName(req.Context(), 2, "copied"); destination != nil {
		t.Fatalf("refused MOVE created %#v", destination)
	}
}

func TestCopyDoesNotRequireSourceLockTokenAndPreservesDestinationLock(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Source"},
			6: {ID: 6, UserID: user.ID, Name: "Destination"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice"},
		},
	}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:src": {
				Token:        "opaquelocktoken:src",
				ResourcePath: "/dav/addressbooks/5/alice",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
			"opaquelocktoken:dest": {
				Token:        "opaquelocktoken:dest",
				ResourcePath: "/dav/addressbooks/6/copied",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

	req := httptest.NewRequest("COPY", "/dav/addressbooks/5/alice.vcf", nil)
	req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
	req.Header.Set("If", `</dav/addressbooks/6/copied.vcf> (<opaquelocktoken:dest>)`)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("expected COPY with tagged lock tokens to succeed, got %d: %s", rr.Code, rr.Body.String())
	}
	if copied, _ := contactRepo.GetByResourceName(req.Context(), 6, "copied"); copied == nil {
		t.Fatal("expected destination contact to be created")
	}
	for _, token := range []string{"opaquelocktoken:src", "opaquelocktoken:dest"} {
		if lock, _ := lockRepo.GetByToken(req.Context(), token); lock == nil {
			t.Fatalf("COPY removed lock %q", token)
		}
	}
}

func TestAddressBookCopyAndMoveOverwriteReplaceDifferentUIDDestination(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	now := store.Now()

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			bookRepo := &fakeAddressBookRepo{
				books: map[int64]*store.AddressBook{
					5: {ID: 5, UserID: user.ID, Name: "Source", UpdatedAt: now},
					6: {ID: 6, UserID: user.ID, Name: "Destination", UpdatedAt: now},
				},
			}
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
					"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
				},
			}
			lockRepo := &fakeLockRepo{}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

			req := httptest.NewRequest(method, "/dav/addressbooks/5/alice.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.ServeHTTP(rr, req)
			} else {
				h.ServeHTTP(rr, req)
			}

			if rr.Code != http.StatusNoContent {
				t.Fatalf("expected overwrite %s to return 204, got %d: %s", method, rr.Code, rr.Body.String())
			}
			dest, _ := contactRepo.GetByResourceName(req.Context(), 6, "renamed")
			if dest == nil || dest.UID != "alice" {
				t.Fatalf("expected overwrite %s to replace the destination binding, got %#v", method, dest)
			}
			if stale, _ := contactRepo.GetByUID(req.Context(), 6, "bob"); stale != nil {
				t.Fatalf("expected overwrite %s to remove the previous destination resource, got %#v", method, stale)
			}
			src, _ := contactRepo.GetByUID(req.Context(), 5, "alice")
			if method == "COPY" && src == nil {
				t.Fatal("expected COPY to preserve the source resource")
			}
			if method == "MOVE" && src != nil {
				t.Fatalf("expected MOVE to remove the source resource, got %#v", src)
			}
		})
	}
}

func TestMoveContactOverwriteClearsDestinationTombstone(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	now := store.Now()
	deletedRepo := &fakeDeletedResourceRepo{}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts", UpdatedAt: now},
			6: {ID: 6, UserID: user.ID, Name: "Archive", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
			"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
		},
		overwriteMoveDeletedRepo: deletedRepo,
	}
	contactRepo.tombstones = deletedRepo
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, DeletedResources: deletedRepo}}

	req := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
	req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite MOVE to return 204, got %d: %s", rr.Code, rr.Body.String())
	}
	tombstones := deletedRepo.collectionTombstones("contact", 6)
	for _, tombstone := range tombstones {
		if tombstone.ResourceName == "renamed" {
			t.Fatalf("expected overwrite MOVE to clear destination tombstone, got %#v", tombstones)
		}
	}
}

func TestAddressBookCopyAndMoveOverwriteDifferentUIDDestinationRequiresRebindingPrivileges(t *testing.T) {
	now := store.Now()

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			bookRepo := &fakeAddressBookRepo{
				books: map[int64]*store.AddressBook{
					5: {ID: 5, UserID: 1, Name: "Source", UpdatedAt: now},
					6: {ID: 6, UserID: 1, Name: "Destination", UpdatedAt: now},
				},
			}
			contactRepo := &fakeContactRepo{
				contacts: map[string]*store.Contact{
					"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
					"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
				},
			}
			aclEntries := []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
				{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-properties"},
				{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/addressbooks/6", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
				{ResourcePath: "/dav/addressbooks/6", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "unbind"},
			}
			if method == "MOVE" {
				aclEntries = append(aclEntries, store.ACLEntry{
					ResourcePath:  "/dav/addressbooks/5",
					PrincipalHref: "/dav/principals/2/",
					IsGrant:       true,
					Privilege:     "unbind",
				})
			}
			h := &DavServer{store: &store.Store{
				AddressBooks: bookRepo,
				Contacts:     contactRepo,
				Locks:        &fakeLockRepo{},
				ACLEntries:   &fakeACLRepo{entries: aclEntries},
			}}
			user := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}

			req := httptest.NewRequest(method, "/dav/addressbooks/5/alice.vcf", nil)
			req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.ServeHTTP(rr, req)
			} else {
				h.ServeHTTP(rr, req)
			}

			if rr.Code != http.StatusForbidden {
				t.Fatalf("expected overwrite %s without rebinding privileges to be rejected, got %d: %s", method, rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "need-privileges") {
				t.Fatalf("expected overwrite %s rejection to identify missing privileges, got %s", method, rr.Body.String())
			}
			wantHref, wantPrivilege := "/dav/addressbooks/6", "unbind"
			for _, want := range []string{"<D:href>" + wantHref + "</D:href>", "<D:" + wantPrivilege + "/>"} {
				if !strings.Contains(rr.Body.String(), want) {
					t.Errorf("overwrite %s rejection missing %q: %s", method, want, rr.Body.String())
				}
			}
			dest, _ := contactRepo.GetByResourceName(req.Context(), 6, "renamed")
			if dest == nil || dest.UID != "bob" {
				t.Fatalf("expected %s to preserve the existing destination resource, got %#v", method, dest)
			}
			src, _ := contactRepo.GetByUID(req.Context(), 5, "alice")
			if src == nil {
				t.Fatalf("expected %s to preserve the source resource on forbidden overwrite", method)
			}
		})
	}
}

func TestMoveContactRemovesDirectSourceLock(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: user.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
		},
	}
	lockToken := "opaquelocktoken:alice-lock"
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			lockToken: {
				Token:        lockToken,
				ResourcePath: "/dav/addressbooks/5/alice",
				UserID:       user.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

	moveReq := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
	moveReq.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
	moveReq.Header.Set("If", "(<"+lockToken+">)")
	moveReq = moveReq.WithContext(auth.WithUser(moveReq.Context(), user))
	moveRR := httptest.NewRecorder()
	h.ServeHTTP(moveRR, moveReq)

	if moveRR.Code != http.StatusCreated {
		t.Fatalf("expected MOVE to succeed, got %d: %s", moveRR.Code, moveRR.Body.String())
	}

	putDestReq := newAddressBookPutRequest("/dav/addressbooks/6/copied.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Updated")))
	putDestReq = putDestReq.WithContext(auth.WithUser(putDestReq.Context(), user))
	putDestRR := httptest.NewRecorder()
	h.ServeHTTP(putDestRR, putDestReq)

	if putDestRR.Code != http.StatusNoContent {
		t.Fatalf("expected MOVE source lock to be removed, got destination write status %d: %s", putDestRR.Code, putDestRR.Body.String())
	}
	if lock, _ := lockRepo.GetByToken(context.Background(), lockToken); lock != nil {
		t.Fatalf("MOVE retained source lock: %#v", lock)
	}

	putOldReq := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:new-alice", "FN:Replacement Alice")))
	putOldReq = putOldReq.WithContext(auth.WithUser(putOldReq.Context(), user))
	putOldRR := httptest.NewRecorder()
	h.ServeHTTP(putOldRR, putOldReq)

	if putOldRR.Code != http.StatusCreated {
		t.Fatalf("expected old path to be unlocked after move, got %d: %s", putOldRR.Code, putOldRR.Body.String())
	}
}

func TestMoveContactOverwritePreservesDestinationDAVState(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: user.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
			"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
		},
	}
	srcToken := "opaquelocktoken:source-lock"
	destToken := "opaquelocktoken:dest-lock"
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			srcToken:  exclusiveWriteLock(srcToken, "/dav/addressbooks/5/alice", user.ID),
			destToken: exclusiveWriteLock(destToken, "/dav/addressbooks/6/renamed", user.ID),
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo, ACLEntries: aclRepo}}

	moveReq := newCopyMoveRequest("MOVE", "/dav/addressbooks/5/alice.vcf", "/dav/addressbooks/6/renamed.vcf", user)
	moveReq.Header.Set("Overwrite", "T")
	moveReq.Header.Set("If", "</dav/addressbooks/5/alice.vcf> (<"+srcToken+">) </dav/addressbooks/6/renamed.vcf> (<"+destToken+">)")
	moveRR := serve(h, nil, moveReq)

	if moveRR.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite MOVE to succeed, got %d: %s", moveRR.Code, moveRR.Body.String())
	}

	putRR := putResource(h, user, "/dav/addressbooks/6/renamed.vcf", buildVCard("3.0", "UID:alice", "FN:Alice Updated"), map[string]string{"If": "(<" + srcToken + ">)"})

	if putRR.Code != http.StatusLocked {
		t.Fatalf("expected source lock to be removed while the destination lock remains, got %d: %s", putRR.Code, putRR.Body.String())
	}

	putRR = putResource(h, user, "/dav/addressbooks/6/renamed.vcf", buildVCard("3.0", "UID:alice", "FN:Alice Updated Again"), map[string]string{"If": "(<" + destToken + ">)"})

	if putRR.Code != http.StatusNoContent {
		t.Fatalf("expected overwritten destination lock token to remain valid, got %d: %s", putRR.Code, putRR.Body.String())
	}

	getRR := serveDirectAs(h, delegate, http.MethodGet, "/dav/addressbooks/6/renamed.vcf", "", "")

	if getRR.Code != http.StatusNotFound {
		t.Fatalf("expected overwrite MOVE to clear destination ACL state, got %d: %s", getRR.Code, getRR.Body.String())
	}
}

func TestMoveContactRebindsACLToDestination(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: owner.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: &fakeLockRepo{}, ACLEntries: aclRepo}}

	moveReq := httptest.NewRequest("MOVE", "/dav/addressbooks/5/alice.vcf", nil)
	moveReq.Header.Set("Destination", "https://example.com/dav/addressbooks/6/copied.vcf")
	moveReq = moveReq.WithContext(auth.WithUser(moveReq.Context(), owner))
	moveRR := httptest.NewRecorder()
	h.ServeHTTP(moveRR, moveReq)

	if moveRR.Code != http.StatusCreated {
		t.Fatalf("expected MOVE to succeed, got %d: %s", moveRR.Code, moveRR.Body.String())
	}

	getDestReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/6/copied.vcf", nil)
	getDestReq = getDestReq.WithContext(auth.WithUser(getDestReq.Context(), delegate))
	getDestRR := httptest.NewRecorder()
	h.ServeHTTP(getDestRR, getDestReq)

	if getDestRR.Code != http.StatusOK {
		t.Fatalf("expected moved ACL to grant delegate read access at destination, got %d: %s", getDestRR.Code, getDestRR.Body.String())
	}

	recreateReq := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:replacement", "FN:Replacement Alice")))
	recreateReq = recreateReq.WithContext(auth.WithUser(recreateReq.Context(), owner))
	recreateRR := httptest.NewRecorder()
	h.ServeHTTP(recreateRR, recreateReq)

	if recreateRR.Code != http.StatusCreated {
		t.Fatalf("expected owner to recreate source path after move, got %d: %s", recreateRR.Code, recreateRR.Body.String())
	}

	getOldReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
	getOldReq = getOldReq.WithContext(auth.WithUser(getOldReq.Context(), delegate))
	getOldRR := httptest.NewRecorder()
	h.ServeHTTP(getOldRR, getOldReq)

	if getOldRR.Code != http.StatusNotFound {
		t.Fatalf("expected source ACL to be removed after move, got %d: %s", getOldRR.Code, getOldRR.Body.String())
	}
}

func TestCopyContactOverwriteClearsDestinationDAVState(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: owner.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: owner.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
			"6:bob":   {AddressBookID: 6, UID: "bob", ResourceName: "renamed", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
		},
	}
	destToken := "opaquelocktoken:dest-lock"
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			destToken: {
				Token:        destToken,
				ResourcePath: "/dav/addressbooks/6/renamed",
				UserID:       owner.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{
		AddressBooks: bookRepo,
		Contacts:     contactRepo,
		Locks:        lockRepo,
		ACLEntries:   aclRepo,
	}}

	copyReq := httptest.NewRequest("COPY", "/dav/addressbooks/5/alice.vcf", nil)
	copyReq.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
	copyReq.Header.Set("Overwrite", "T")
	copyReq.Header.Set("If", "</dav/addressbooks/6/renamed.vcf> (<"+destToken+">)")
	copyReq = copyReq.WithContext(auth.WithUser(copyReq.Context(), owner))
	copyRR := httptest.NewRecorder()
	h.ServeHTTP(copyRR, copyReq)

	if copyRR.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite COPY to succeed, got %d: %s", copyRR.Code, copyRR.Body.String())
	}
	if _, ok := lockRepo.locks[destToken]; !ok {
		t.Fatalf("expected overwrite COPY to preserve destination lock state, got %#v", lockRepo.locks)
	}
	if entries, _ := aclRepo.ListByResource(context.Background(), "/dav/addressbooks/6/renamed"); len(entries) != 0 {
		t.Fatalf("expected overwrite COPY to clear destination ACL state, got %#v", entries)
	}

	getReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/6/renamed.vcf", nil)
	getReq = getReq.WithContext(auth.WithUser(getReq.Context(), delegate))
	getRR := httptest.NewRecorder()
	h.ServeHTTP(getRR, getReq)

	if getRR.Code != http.StatusNotFound {
		t.Fatalf("expected overwrite COPY to clear destination ACL access, got %d: %s", getRR.Code, getRR.Body.String())
	}
}

func TestContactWritesFailClosedOnLookupErrors(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	tests := []struct {
		name           string
		failure        string
		wantSourceKept bool
		inject         func(*fakeContactRepo)
	}{
		{
			name:           "destination name lookup",
			failure:        "lookup failure",
			wantSourceKept: true,
			inject: func(r *fakeContactRepo) {
				r.getByResourceNameErr = errors.New("destination lookup failed")
				r.getByResourceNameErrKey = "6:copied"
			},
		},
		{
			name:    "source lookup",
			failure: "source lookup failure",
			inject: func(r *fakeContactRepo) {
				r.getByResourceNameErr = errors.New("source lookup failed")
				r.getByResourceNameErrKey = "5:alice"
			},
		},
		{
			name:           "destination uid lookup",
			failure:        "destination UID lookup failure",
			wantSourceKept: true,
			inject: func(r *fakeContactRepo) {
				r.getByUIDErr = errors.New("destination uid lookup failed")
				r.getByUIDErrKey = "6:alice"
			},
		},
	}

	for _, method := range []string{"COPY", "MOVE"} {
		for _, tc := range tests {
			t.Run(strings.ToLower(method)+" "+tc.name, func(t *testing.T) {
				contactRepo := &fakeContactRepo{
					contacts: map[string]*store.Contact{
						"5:alice": {
							AddressBookID: 5,
							UID:           "alice",
							ResourceName:  "alice",
							RawVCard:      buildVCard("3.0", "UID:alice", "FN:Alice Example"),
							ETag:          "etag-alice",
						},
					},
				}
				tc.inject(contactRepo)
				h := &DavServer{store: &store.Store{AddressBooks: twoAddressBooks("Contacts", "Archive", time.Time{}), Contacts: contactRepo}}

				rr := serve(h, nil, newCopyMoveRequest(method, "/dav/addressbooks/5/alice.vcf", "/dav/addressbooks/6/copied.vcf", user))

				if rr.Code != http.StatusInternalServerError {
					t.Fatalf("expected %s %s to return 500, got %d: %s", method, tc.failure, rr.Code, rr.Body.String())
				}
				if _, ok := contactRepo.contacts["6:alice"]; ok {
					t.Fatalf("expected %s %s to avoid destination writes, got %#v", method, tc.failure, contactRepo.contacts)
				}
				if _, ok := contactRepo.contacts["5:alice"]; tc.wantSourceKept && !ok {
					t.Fatalf("expected %s %s to preserve source, got %#v", method, tc.failure, contactRepo.contacts)
				}
			})
		}
	}
}

func TestContactCopyMoveReportQuotaAsInsufficientStorage(t *testing.T) {
	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-source"},
			}}
			if method == "COPY" {
				contactRepo.copyErr = store.ErrDeadPropertyQuota
			} else {
				contactRepo.moveErr = store.ErrDeadPropertyQuota
			}
			h := &DavServer{store: &store.Store{AddressBooks: twoAddressBooks("Contacts", "Archive", time.Time{}), Contacts: contactRepo}}

			rr := serve(h, nil, newCopyMoveRequest(method, "/dav/addressbooks/5/alice.vcf", "/dav/addressbooks/6/moved.vcf", &store.User{ID: 1}))

			if rr.Code != http.StatusInsufficientStorage {
				t.Fatalf("%s status = %d, want 507: %s", method, rr.Code, rr.Body.String())
			}
		})
	}
}
