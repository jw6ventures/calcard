package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_AddressBookCollectionProperties(t *testing.T) {
	now := store.Now()
	description := "Primary contacts"
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", Description: &description, UpdatedAt: now, CTag: 9},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	t.Run("Section5_2_ResourceType", func(t *testing.T) {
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

		h.Propfind(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "<d:collection") {
			t.Errorf("RFC 6352 Section 5.2: address book collections MUST advertise d:collection, got %s", respBody)
		}
		if !strings.Contains(respBody, "<card:addressbook") {
			t.Errorf("RFC 6352 Section 5.2: address book collections MUST advertise card:addressbook, got %s", respBody)
		}
	})

	t.Run("Section6_2_1_AddressBookDescriptionExplicit", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:addressbook-description/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "addressbook-description") {
			t.Errorf("RFC 6352 Section 6.2.1: addressbook-description property should be exposed when requested, got %s", respBody)
		}
		if !strings.Contains(respBody, description) {
			t.Errorf("RFC 6352 Section 6.2.1: addressbook-description value not returned, got %s", respBody)
		}
	})

	t.Run("Section6_2_1_AddressBookDescriptionShouldBeMutable", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <C:addressbook-description>Updated description</C:addressbook-description>
    </D:prop>
  </D:set>
</D:propertyupdate>`

		req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/5", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Proppatch(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 6.2.1: PROPPATCH should return 207 Multi-Status, got %d", rr.Code)
		}
		if !propstatHasStatus(rr.Body.String(), "addressbook-description", http.StatusOK) {
			t.Errorf("RFC 6352 Section 6.2.1: addressbook-description SHOULD NOT be protected against user updates, got %s", rr.Body.String())
		}

		propfindBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:addressbook-description/>
  </d:prop>
</d:propfind>`
		req2 := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(propfindBody))
		req2.Header.Set("Depth", "0")
		req2 = req2.WithContext(auth.WithUser(req2.Context(), user))
		rr2 := httptest.NewRecorder()
		h.Propfind(rr2, req2)

		if !strings.Contains(rr2.Body.String(), "Updated description") {
			t.Errorf("RFC 6352 Section 6.2.1: PROPPATCH on addressbook-description must persist the change; follow-up PROPFIND got %s", rr2.Body.String())
		}
	})

	t.Run("Section6_2_1_AddressBookDescriptionNotInAllprop", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		if strings.Contains(rr.Body.String(), "addressbook-description") {
			t.Errorf("RFC 6352 Section 6.2.1: addressbook-description SHOULD NOT be returned by DAV:allprop, got %s", rr.Body.String())
		}
	})

	t.Run("Section6_2_2_SupportedAddressDataProperty", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:supported-address-data/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "supported-address-data") {
			t.Errorf("RFC 6352 Section 6.2.2: address book collections MUST advertise supported-address-data, got %s", respBody)
		}
		if !strings.Contains(respBody, `content-type="text/vcard"`) {
			t.Errorf("RFC 6352 Section 6.2.2: server MUST advertise text/vcard support or default to it explicitly, got %s", respBody)
		}
		if !strings.Contains(respBody, `version="3.0"`) {
			t.Errorf("RFC 6352 Section 6.2.2: server MUST advertise or default to vCard 3.0 support, got %s", respBody)
		}
	})

	t.Run("Section6_2_2_SupportedAddressDataNotInAllprop", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		if strings.Contains(rr.Body.String(), "supported-address-data") {
			t.Errorf("RFC 6352 Section 6.2.2: supported-address-data SHOULD NOT be returned by DAV:allprop, got %s", rr.Body.String())
		}
	})

	t.Run("Section6_2_3_MaxResourceSizeProperty", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:max-resource-size/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "max-resource-size") {
			t.Errorf("RFC 6352 Section 6.2.3: address book collections SHOULD advertise max-resource-size, got %s", respBody)
		}
		if strings.Contains(respBody, "max-resource-size") {
			if _, ok := extractPropInt(respBody, "max-resource-size"); !ok {
				t.Errorf("RFC 6352 Section 6.2.3: max-resource-size value must be numeric, got %s", respBody)
			}
		}
	})

	t.Run("Section6_2_3_MaxResourceSizeNotInAllprop", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		if strings.Contains(rr.Body.String(), "max-resource-size") {
			t.Errorf("RFC 6352 Section 6.2.3: max-resource-size SHOULD NOT be returned by DAV:allprop, got %s", rr.Body.String())
		}
	})

	t.Run("Section8_SupportedReportSetOnCollection", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:supported-report-set/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		respBody := rr.Body.String()
		for _, reportName := range []string{"addressbook-query", "addressbook-multiget", "expand-property"} {
			if !strings.Contains(respBody, reportName) {
				t.Errorf("RFC 6352 Section 8: address book collections MUST advertise %s in supported-report-set, got %s", reportName, respBody)
			}
		}
	})

	t.Run("Section8_3_1_SupportedCollationSetProperty", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:supported-collation-set/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "supported-collation-set") {
			t.Errorf("RFC 6352 Sections 8.3 and 8.3.1: resources supporting text-match queries MUST advertise supported-collation-set, got %s", respBody)
		}
		if !strings.Contains(respBody, "i;ascii-casemap") {
			t.Errorf("RFC 6352 Section 8.3.1: supported-collation-set MUST include i;ascii-casemap, got %s", respBody)
		}
		if !strings.Contains(respBody, "i;unicode-casemap") {
			t.Errorf("RFC 6352 Section 8.3.1: supported-collation-set MUST include i;unicode-casemap, got %s", respBody)
		}
	})

	t.Run("Section8_3_1_SupportedCollationSetNotInAllprop", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		if strings.Contains(rr.Body.String(), "supported-collation-set") {
			t.Errorf("RFC 6352 Section 8.3.1: supported-collation-set SHOULD NOT be returned by DAV:allprop, got %s", rr.Body.String())
		}
	})
}

func TestRFC6352_ProtectedCardDAVProperties(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}
	user := &store.User{ID: 1}

	tests := []struct {
		name string
		prop string
		body string
	}{
		{
			name: "Section6_2_2_SupportedAddressDataIsProtected",
			prop: "supported-address-data",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <C:supported-address-data>
        <C:address-data-type content-type="text/vcard" version="4.0"/>
      </C:supported-address-data>
    </D:prop>
  </D:set>
</D:propertyupdate>`,
		},
		{
			name: "Section6_2_3_MaxResourceSizeIsProtected",
			prop: "max-resource-size",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <C:max-resource-size>1</C:max-resource-size>
    </D:prop>
  </D:set>
</D:propertyupdate>`,
		},
		{
			name: "Section8_3_1_SupportedCollationSetIsProtected",
			prop: "supported-collation-set",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <C:supported-collation-set>
        <C:supported-collation>i;octet</C:supported-collation>
      </C:supported-collation-set>
    </D:prop>
  </D:set>
</D:propertyupdate>`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/5", strings.NewReader(tc.body))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Proppatch(rr, req)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("protected property PROPPATCH should return 207, got %d", rr.Code)
			}
			if !strings.Contains(rr.Body.String(), tc.prop) {
				t.Errorf("RFC 6352 protected property handling should mention %s in the propstat response, got %s", tc.prop, rr.Body.String())
			}
			if propstatHasStatus(rr.Body.String(), tc.prop, http.StatusOK) {
				t.Errorf("RFC 6352 protected properties MUST NOT be writable: %s returned 200 OK", tc.prop)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// PROPPATCH on address object resources (RFC 6352 Section 6.3.2.3)
// ---------------------------------------------------------------------------

func TestRFC6352_ProppatchOnAddressBook(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()

	t.Run("ProppatchDisplayNameUpdatesAddressBook", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: &fakeLockRepo{}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <D:displayname>Renamed Book</D:displayname>
    </D:prop>
  </D:set>
</D:propertyupdate>`

		req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/5/", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Proppatch(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 4918 Section 9.2: PROPPATCH MUST return 207, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "200") {
			t.Errorf("RFC 4918 Section 9.2: successful PROPPATCH should include 200 propstat, got: %s", rr.Body.String())
		}

		book := bookRepo.books[5]
		if book.Name != "Renamed Book" {
			t.Errorf("PROPPATCH should update the display name, got %q", book.Name)
		}
	})

	t.Run("ProppatchProtectedPropertyReturnsForbidden", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: &fakeLockRepo{}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <card:supported-address-data/>
    </D:prop>
  </D:set>
</D:propertyupdate>`

		req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/5/", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Proppatch(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "403") {
			t.Errorf("RFC 6352 Section 6.3.2.3: PROPPATCH on protected property (supported-address-data) MUST return 403, got: %s", respBody)
		}
	})

	t.Run("ProppatchByNonOwnerReturnsForbidden", func(t *testing.T) {
		nonOwner := &store.User{ID: 2}
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
			},
		}
		aclRepo := &fakeACLRepo{
			entries: []store.ACLEntry{
				{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: &fakeLockRepo{}, ACLEntries: aclRepo}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:">
  <D:set>
    <D:prop>
      <D:displayname>Hijacked</D:displayname>
    </D:prop>
  </D:set>
</D:propertyupdate>`

		req := httptest.NewRequest("PROPPATCH", "/dav/addressbooks/5/", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), nonOwner))
		rr := httptest.NewRecorder()
		h.Proppatch(rr, req)

		if rr.Code != http.StatusForbidden {
			t.Fatalf("expected 403, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "<D:need-privileges>") || !strings.Contains(rr.Body.String(), "<D:write-properties/>") {
			t.Errorf("RFC 3744: PROPPATCH privilege failure must identify DAV:write-properties, got: %s", rr.Body.String())
		}
	})
}
