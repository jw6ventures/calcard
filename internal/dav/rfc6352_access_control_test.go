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
		h.ServeHTTP(mkcolRR, mkcolReq)
		if mkcolRR.Code != http.StatusCreated {
			t.Fatalf("RFC 6352 Section 13: provisioning a new address book should succeed, got %d: %s", mkcolRR.Code, mkcolRR.Body.String())
		}

		putReq := newAddressBookPutRequest("/dav/addressbooks/ProvisionedBook/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Example")))
		putReq = putReq.WithContext(auth.WithUser(putReq.Context(), owner))
		putRR := httptest.NewRecorder()
		h.ServeHTTP(putRR, putReq)
		if putRR.Code != http.StatusCreated {
			t.Fatalf("RFC 6352 Section 13: owner should be able to populate a newly provisioned private address book, got %d: %s", putRR.Code, putRR.Body.String())
		}

		authenticatedReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/1/alice.vcf", nil)
		authenticatedReq = authenticatedReq.WithContext(auth.WithUser(authenticatedReq.Context(), reader))
		authenticatedRR := httptest.NewRecorder()
		h.ServeHTTP(authenticatedRR, authenticatedReq)
		if authenticatedRR.Code != http.StatusNotFound {
			t.Fatalf("RFC 6352 Section 13: newly provisioned private address books must not be readable by other authenticated users, got %d: %s", authenticatedRR.Code, authenticatedRR.Body.String())
		}

		unauthenticatedReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/1/alice.vcf", nil)
		unauthenticatedRR := httptest.NewRecorder()
		h.ServeHTTP(unauthenticatedRR, unauthenticatedReq)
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
	readerGrant := []store.ACLEntry{
		{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
	}
	publicGrant := []store.ACLEntry{
		{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "DAV:all", IsGrant: true, Privilege: "read"},
	}

	tests := []struct {
		name       string
		acl        []store.ACLEntry
		user       *store.User
		wantStatus int
		why        string
	}{
		{"Section13_PrivateAddressBooksAreNotReadableByOtherAuthenticatedUsers", nil, reader, http.StatusNotFound, "RFC 6352 Section 13: private address books should only be readable by the owner unless shared"},
		{"Section13_SharingAllowsSpecifiedAuthenticatedReaders", readerGrant, reader, http.StatusOK, "RFC 6352 Section 13: shared address books should be readable by explicitly granted authenticated users"},
		{"Section13_PrivateAndSharedAddressBooksRejectUnauthenticatedReaders", readerGrant, nil, http.StatusUnauthorized, "RFC 6352 Section 13: private and shared address books MUST NOT be accessible by unauthenticated users"},
		{"Section13_PublicAddressBooksAllowAuthenticatedReaders", publicGrant, reader, http.StatusOK, "RFC 6352 Section 13: public address books should be readable by authenticated users"},
		{"Section13_DAVSurfaceRejectsUnauthenticatedRequestsEvenForPublicACLs", publicGrant, nil, http.StatusUnauthorized, "Server policy: the DAV surface remains authenticated even when DAV:all grants read"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}
			if tc.acl != nil {
				st.ACLEntries = &fakeACLRepo{entries: tc.acl}
			}
			h := &DavServer{store: st}

			rr := serveDirectAs(h, tc.user, http.MethodGet, "/dav/addressbooks/5/alice.vcf", "", "")

			assertDirectResponse(t, rr, directResponseExpect{why: tc.why, status: tc.wantStatus})
		})
	}
}

// ---------------------------------------------------------------------------
// ACL enforcement on writes (RFC 3744)
// ---------------------------------------------------------------------------

func TestRFC6352_ACLDenyBlocksPutDelete(t *testing.T) {
	user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
	tests := []struct {
		name       string
		existing   bool
		entry      store.ACLEntry
		put        string
		wantStatus int
		why        string
	}{
		{
			name:       "DenyBindBlocksPUT",
			entry:      store.ACLEntry{IsGrant: false, Privilege: "bind"},
			put:        buildVCard("3.0", "UID:alice", "FN:Alice"),
			wantStatus: http.StatusForbidden,
			why:        "RFC 3744: deny bind ACE must block PUT (new resource creation)",
		},
		{
			name:       "DenyUnbindBlocksDELETE",
			existing:   true,
			entry:      store.ACLEntry{IsGrant: false, Privilege: "unbind"},
			wantStatus: http.StatusForbidden,
			why:        "RFC 3744: deny unbind ACE must block DELETE",
		},
		{
			name:       "GrantWriteContentAllowsPUTUpdate",
			existing:   true,
			entry:      store.ACLEntry{IsGrant: true, Privilege: "write-content"},
			put:        buildVCard("3.0", "UID:alice", "FN:Alice Updated"),
			wantStatus: http.StatusNoContent,
			why:        "RFC 3744: grant write-content ACE must allow PUT updates",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tc.entry.ResourcePath = "/dav/addressbooks/5"
			tc.entry.PrincipalHref = "/dav/principals/2/"
			contacts := map[string]*store.Contact{}
			if tc.existing {
				contacts["5:alice"] = &store.Contact{AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a"}
			}
			bookRepo := &fakeAddressBookRepo{
				books: map[int64]*store.AddressBook{
					5: {ID: 5, UserID: 1, Name: "Shared Contacts", UpdatedAt: store.Now()},
				},
			}
			h := &DavServer{store: &store.Store{
				AddressBooks:     bookRepo,
				Contacts:         &fakeContactRepo{contacts: contacts},
				ACLEntries:       &fakeACLRepo{entries: []store.ACLEntry{tc.entry}},
				Locks:            &fakeLockRepo{},
				DeletedResources: &fakeDeletedResourceRepo{},
			}}

			var rr *httptest.ResponseRecorder
			if tc.put != "" {
				rr = putResource(h, user, "/dav/addressbooks/5/alice.vcf", tc.put, nil)
			} else {
				rr = serveDirectAs(h, user, http.MethodDelete, "/dav/addressbooks/5/alice.vcf", "", "")
			}

			assertDirectResponse(t, rr, directResponseExpect{why: tc.why, status: tc.wantStatus})
		})
	}
}
