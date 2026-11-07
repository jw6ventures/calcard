package dav

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_DeploymentAndSecurityRequirements(t *testing.T) {
	t.Run("Section3_SecureTransportIsDeploymentLevel", func(t *testing.T) {
		t.Skip("RFC 6352 Section 3 secure transport and certificate validation must be verified in end-to-end TLS deployment tests")
	})

	t.Run("Section13_BasicAuthWithoutTLSIsDeploymentLevel", func(t *testing.T) {
		t.Skip("RFC 6352 Section 13 Basic authentication over TLS requirements are deployment- and auth-stack-level, not unit-testable in this handler suite")
	})

	t.Run("Section13_NewlyProvisionedAddressBooksDefaultToPrivate", func(t *testing.T) {
		owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
		reader := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
		bookRepo := &fakeAddressBookRepo{}
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		aclRepo := &fakeACLRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		mkcolReq := httptest.NewRequest("MKCOL", "/dav/addressbooks/ProvisionedBook", nil)
		mkcolReq = mkcolReq.WithContext(auth.WithUser(mkcolReq.Context(), owner))
		mkcolRR := httptest.NewRecorder()
		h.Mkcol(mkcolRR, mkcolReq)
		if mkcolRR.Code != http.StatusCreated {
			t.Fatalf("RFC 6352 Section 13: provisioning a new address book should succeed, got %d: %s", mkcolRR.Code, mkcolRR.Body.String())
		}

		putReq := newAddressBookPutRequest("/dav/addressbooks/ProvisionedBook/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Example")))
		putReq = putReq.WithContext(auth.WithUser(putReq.Context(), owner))
		putRR := httptest.NewRecorder()
		h.Put(putRR, putReq)
		if putRR.Code != http.StatusCreated {
			t.Fatalf("RFC 6352 Section 13: owner should be able to populate a newly provisioned private address book, got %d: %s", putRR.Code, putRR.Body.String())
		}

		authenticatedReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/1/alice.vcf", nil)
		authenticatedReq = authenticatedReq.WithContext(auth.WithUser(authenticatedReq.Context(), reader))
		authenticatedRR := httptest.NewRecorder()
		h.Get(authenticatedRR, authenticatedReq)
		if authenticatedRR.Code != http.StatusNotFound {
			t.Fatalf("RFC 6352 Section 13: newly provisioned private address books must not be readable by other authenticated users, got %d: %s", authenticatedRR.Code, authenticatedRR.Body.String())
		}

		unauthenticatedReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/1/alice.vcf", nil)
		unauthenticatedRR := httptest.NewRecorder()
		h.Get(unauthenticatedRR, unauthenticatedReq)
		if unauthenticatedRR.Code != http.StatusUnauthorized {
			t.Fatalf("RFC 6352 Section 13: newly provisioned private address books must not be readable by unauthenticated users, got %d: %s", unauthenticatedRR.Code, unauthenticatedRR.Body.String())
		}

		entries, err := aclRepo.ListByResource(context.Background(), "/dav/addressbooks/1")
		if err != nil {
			t.Fatalf("ListByResource() error = %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("RFC 6352 Section 13: provisioning a private address book should not create broad ACL grants, got %#v", entries)
		}
	})

	t.Run("Section13_ClientWarningsAreClientSide", func(t *testing.T) {
		t.Skip("RFC 6352 Section 13 client warning requirements apply to CardDAV clients rather than this server package")
	})

}

func TestRFC6352_AddressBookSecuritySemantics(t *testing.T) {
	reader := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-a", LastModified: now},
		},
	}

	t.Run("Section13_PrivateAddressBooksAreNotReadableByOtherAuthenticatedUsers", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), reader))
		rr := httptest.NewRecorder()
		h.Get(rr, req)

		if rr.Code != http.StatusNotFound {
			t.Fatalf("RFC 6352 Section 13: private address books should only be readable by the owner unless shared, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("Section13_SharingAllowsSpecifiedAuthenticatedReaders", func(t *testing.T) {
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), reader))
		rr := httptest.NewRecorder()
		h.Get(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("RFC 6352 Section 13: shared address books should be readable by explicitly granted authenticated users, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("Section13_PrivateAndSharedAddressBooksRejectUnauthenticatedReaders", func(t *testing.T) {
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		rr := httptest.NewRecorder()
		h.Get(rr, req)

		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("RFC 6352 Section 13: private and shared address books MUST NOT be accessible by unauthenticated users, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("Section13_PublicAddressBooksAllowAuthenticatedReaders", func(t *testing.T) {
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "DAV:all", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), reader))
		rr := httptest.NewRecorder()
		h.Get(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("RFC 6352 Section 13: public address books should be readable by authenticated users, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("Section13_DAVSurfaceRejectsUnauthenticatedRequestsEvenForPublicACLs", func(t *testing.T) {
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "DAV:all", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		rr := httptest.NewRecorder()
		h.Get(rr, req)

		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("Server policy: the DAV surface remains authenticated even when DAV:all grants read, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}

// ---------------------------------------------------------------------------
// ACL enforcement on writes (RFC 3744)
// ---------------------------------------------------------------------------

func TestRFC6352_ACLDenyBlocksPutDelete(t *testing.T) {
	user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
	now := store.Now()

	t.Run("DenyBindBlocksPUT", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "bind"},
			},
		}
		lockRepo := &fakeLockRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo, Locks: lockRepo}}

		vcard := buildVCard("3.0", "UID:alice", "FN:Alice")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(vcard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Put(rr, req)

		if rr.Code != http.StatusForbidden {
			t.Fatalf("RFC 3744: deny bind ACE must block PUT (new resource creation), got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("DenyUnbindBlocksDELETE", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a"},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "unbind"},
			},
		}
		lockRepo := &fakeLockRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo, Locks: lockRepo}}

		req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Delete(rr, req)

		if rr.Code != http.StatusForbidden {
			t.Fatalf("RFC 3744: deny unbind ACE must block DELETE, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("GrantWriteContentAllowsPUTUpdate", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a"},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-content"},
			},
		}
		lockRepo := &fakeLockRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo, Locks: lockRepo, DeletedResources: &fakeDeletedResourceRepo{}}}

		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Updated")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(vcard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Put(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("RFC 3744: grant write-content ACE must allow PUT updates, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}
