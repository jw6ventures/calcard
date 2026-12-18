package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_RequirementsOverview(t *testing.T) {
	t.Run("Section3_OptionsAdvertisesCardDAV", func(t *testing.T) {
		h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
		req := httptest.NewRequest(http.MethodOptions, "/dav/addressbooks/1/", nil)
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		davHeader := rr.Header().Get("DAV")
		allowHeader := rr.Header().Get("Allow")

		if !strings.Contains(davHeader, "addressbook") {
			t.Errorf("RFC 6352 Sections 3 and 6.1: DAV header MUST include addressbook, got %q", davHeader)
		}
		if !strings.Contains(allowHeader, "REPORT") {
			t.Errorf("RFC 6352 Section 3: CardDAV servers MUST support REPORT, got Allow=%q", allowHeader)
		}
		if !strings.Contains(allowHeader, "PROPFIND") || !strings.Contains(allowHeader, "PROPPATCH") {
			t.Errorf("RFC 6352 Section 3: CardDAV servers MUST support WebDAV property discovery/update methods, got Allow=%q", allowHeader)
		}
		if strings.Contains(allowHeader, "PUT") {
			t.Errorf("RFC 4918 Section 10.2: an address book collection cannot be written with PUT, got Allow=%q", allowHeader)
		}

		objectReq := httptest.NewRequest(http.MethodOptions, "/dav/addressbooks/1/card.vcf", nil)
		objectRR := httptest.NewRecorder()
		h.ServeHTTP(objectRR, objectReq)
		objectAllow := objectRR.Header().Get("Allow")
		if !strings.Contains(objectAllow, "PUT") || !strings.Contains(objectAllow, "DELETE") || !strings.Contains(objectAllow, "GET") {
			t.Errorf("RFC 6352 Sections 5.1 and 6.3.2: CardDAV servers MUST support address object retrieval/update lifecycle methods, got Allow=%q", objectAllow)
		}
		newBookRR := httptest.NewRecorder()
		h.ServeHTTP(newBookRR, httptest.NewRequest(http.MethodOptions, "/dav/addressbooks/NewBook/", nil))
		if newBookAllow := newBookRR.Header().Get("Allow"); !strings.Contains(newBookAllow, "MKCOL") {
			t.Errorf("RFC 6352 Section 6.3.1: Server SHOULD support MKCOL for address book creation, got Allow=%q", newBookAllow)
		}
	})

	t.Run("Section3_WebDAVClass3AndACLAreAdvertised", func(t *testing.T) {
		h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
		req := httptest.NewRequest(http.MethodOptions, "/dav/addressbooks/1/", nil)
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		davHeader := rr.Header().Get("DAV")
		if !strings.Contains(davHeader, "3") {
			t.Errorf("RFC 6352 Section 3: CardDAV servers MUST support WebDAV Class 3, got DAV=%q", davHeader)
		}
		if !strings.Contains(davHeader, "access-control") {
			t.Errorf("RFC 6352 Section 3: CardDAV servers MUST support WebDAV ACL and advertise access-control, got DAV=%q", davHeader)
		}
	})

	t.Run("Section3_WebDAVMethodSurfaceMatchesAdvertisedSupport", func(t *testing.T) {
		h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
		t.Run("collection", func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/dav/addressbooks/1/", nil)
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			allowHeader := rr.Header().Get("Allow")
			for _, method := range []string{"LOCK", "UNLOCK", "ACL"} {
				if !strings.Contains(allowHeader, method) {
					t.Errorf("RFC 6352 Section 3: collection Allow header should expose %s, got Allow=%q", method, allowHeader)
				}
			}
			for _, method := range []string{"COPY", "MOVE"} {
				if strings.Contains(allowHeader, method) {
					t.Errorf("RFC 6352 Section 3: collection Allow header should not advertise unsupported %s, got Allow=%q", method, allowHeader)
				}
			}
		})

		t.Run("object", func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/dav/addressbooks/1/alice.vcf", nil)
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			allowHeader := rr.Header().Get("Allow")
			for _, method := range []string{"COPY", "MOVE", "LOCK", "UNLOCK", "ACL"} {
				if !strings.Contains(allowHeader, method) {
					t.Errorf("RFC 6352 Section 3: object Allow header should expose %s, got Allow=%q", method, allowHeader)
				}
			}
		})
	})

	t.Run("Section3_WebDAVClass3LocksBlockWritesOnDescendants", func(t *testing.T) {
		user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts"},
			},
		}
		lockRepo := &fakeLockRepo{
			locks: map[string]*store.Lock{
				"opaquelocktoken:book-lock": {
					Token:        "opaquelocktoken:book-lock",
					ResourcePath: "/dav/addressbooks/5",
					UserID:       1,
					Depth:        "infinity",
					ExpiresAt:    time.Now().Add(time.Hour),
				},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: lockRepo}}
		vcard := buildVCard("3.0", "UID:locked", "FN:Locked Contact")

		req := newAddressBookPutRequest("/dav/addressbooks/5/locked.vcf", strings.NewReader(vcard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusLocked {
			t.Fatalf("RFC 6352 Section 3: depth-infinity collection locks must block child writes without the lock token, got %d", rr.Code)
		}

		req = newAddressBookPutRequest("/dav/addressbooks/5/locked.vcf", strings.NewReader(vcard))
		req.Header.Set("If", "(<opaquelocktoken:book-lock>)")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("RFC 6352 Section 3: writes with the matching lock token should succeed, got %d", rr.Code)
		}
	})

	t.Run("Section3_EarlierACLDenyStopsLaterBroadGrant", func(t *testing.T) {
		user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts"},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
				{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "DAV:authenticated", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, ACLEntries: aclRepo}}
		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))

		granted, err := h.checkACLPrivilege(req.Context(), user, "/dav/addressbooks/5/alice.vcf", "read")
		if err != nil {
			t.Fatalf("checkACLPrivilege() error = %v", err)
		}
		if granted {
			t.Fatal("RFC 3744 Section 6: an earlier matching deny ACE must stop evaluation before a later grant")
		}
	})

	t.Run("Section3_ACLReadGrantAllowsGETOnAddressObject", func(t *testing.T) {
		user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice"},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("RFC 6352 Sections 3 and 7: read ACLs must be enforced by GET handlers, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("Section3_ACLReadGrantAllowsPROPFINDOnSharedAddressBook", func(t *testing.T) {
		user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts"},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, ACLEntries: aclRepo}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:resourcetype/>
  </d:prop>
</d:propfind>`
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Sections 3, 5.2 and 7: shared address books with read ACLs must be discoverable via PROPFIND, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("Section3_ACLDenyBlocksGETOnAddressObject", func(t *testing.T) {
		user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice"},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "DAV:authenticated", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusNotFound {
			t.Fatalf("RFC 6352 Sections 3 and 7: deny ACEs must be enforced by GET handlers with a non-disclosing 404, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("Section3_ACLWriteGrantAllowsPUTIntoSharedAddressBook", func(t *testing.T) {
		user := &store.User{ID: 2, PrimaryEmail: "writer@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts"},
			},
		}
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: aclRepo}}
		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Example")

		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(vcard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("RFC 6352 Sections 3 and 7: collection bind privileges must permit shared writes, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("Section3_ACLWritePropertiesGrantAllowsPROPPATCHOnSharedAddressBook", func(t *testing.T) {
		user := &store.User{ID: 2, PrimaryEmail: "editor@example.com"}
		description := "Shared Contacts"
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts", Description: &description},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "write-properties"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, ACLEntries: aclRepo}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <C:addressbook-description>Updated by delegate</C:addressbook-description>
    </D:prop>
  </D:set>
</D:propertyupdate>`

		req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/5", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Sections 3, 6.2.1, and 7: write-properties ACLs must permit shared collection property updates, got %d: %s", rr.Code, rr.Body.String())
		}
		if !propstatHasStatus(rr.Body.String(), "addressbook-description", http.StatusOK) {
			t.Fatalf("RFC 6352 Sections 3, 6.2.1, and 7: mutable address book properties should be writable with DAV:write-properties, got %s", rr.Body.String())
		}
		updatedBook, err := bookRepo.GetByID(req.Context(), 5)
		if err != nil {
			t.Fatalf("GetByID() error = %v", err)
		}
		if updatedBook == nil || updatedBook.Description == nil || *updatedBook.Description != "Updated by delegate" {
			t.Fatalf("RFC 6352 Sections 3, 6.2.1, and 7: delegated PROPPATCH must persist the updated description, got %#v", updatedBook)
		}
	})

	t.Run("Section3_AddressBookCollectionOwnersCanManageACLs", func(t *testing.T) {
		user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts"},
			},
		}
		aclRepo := &fakeACLRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, ACLEntries: aclRepo}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:">
  <D:ace>
    <D:principal><D:authenticated/></D:principal>
    <D:grant>
      <D:privilege><D:read/></D:privilege>
    </D:grant>
  </D:ace>
</D:acl>`

		req := httptest.NewRequest("ACL", "/dav/addressbooks/5/", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("RFC 6352 Sections 3 and 7: address book owners must be able to manage ACLs on address book collections, got %d: %s", rr.Code, rr.Body.String())
		}
		entries, err := aclRepo.ListByResource(req.Context(), "/dav/addressbooks/5")
		if err != nil {
			t.Fatalf("ListByResource() error = %v", err)
		}
		if len(entries) != 1 || entries[0].PrincipalHref != "DAV:authenticated" || entries[0].Privilege != "read" || !entries[0].IsGrant {
			t.Fatalf("RFC 6352 Sections 3 and 7: ACL request should persist the requested ACEs, got %#v", entries)
		}
	})

	t.Run("Section3_ExtendedMKCOLShouldBeAdvertisedWhenSupported", func(t *testing.T) {
		h := NewDavServer(Options{Config: &config.Config{}, Store: &store.Store{}})
		req := httptest.NewRequest(http.MethodOptions, "/dav/addressbooks/", nil)
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if !strings.Contains(rr.Header().Get("DAV"), "extended-mkcol") {
			t.Errorf("RFC 6352 Section 3: CardDAV servers SHOULD support extended MKCOL and advertise extended-mkcol when they do")
		}
	})

	t.Run("Section3_CurrentUserPrincipalDiscovery", func(t *testing.T) {
		h := &DavServer{}
		user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:current-user-principal/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "current-user-principal") {
			t.Errorf("RFC 6352 Section 3 and RFC 5397: server SHOULD expose current-user-principal for client discovery")
		}
		if !strings.Contains(respBody, "/dav/principals/1/") {
			t.Errorf("RFC 6352 Section 3 and RFC 5397: current-user-principal should identify the authenticated principal, got %s", respBody)
		}
	})

	t.Run("Section3_CurrentUserPrincipalURLDiscovery", func(t *testing.T) {
		h := &DavServer{}
		user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:current-user-principal-URL/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "current-user-principal-URL") {
			t.Errorf("RFC 6352 Section 3 and RFC 5397: server SHOULD expose current-user-principal-URL for fast principal discovery, got %s", respBody)
		}
		if !strings.Contains(respBody, "/dav/principals/1/") {
			t.Errorf("RFC 6352 Section 3 and RFC 5397: current-user-principal-URL should identify the authenticated principal, got %s", respBody)
		}
	})

	t.Run("Section3_TLSRequirementIsDeploymentLevel", func(t *testing.T) {
		t.Skip("RFC 6352 Section 3 TLS support must be validated in integration or deployment tests, not this in-process handler suite")
	})
}
