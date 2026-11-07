package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_ReportMethodSupport(t *testing.T) {
	user := &store.User{ID: 1, FullName: "Test User", PrimaryEmail: "test@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Adams"), ETag: "etag-a", LastModified: now},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

	t.Run("Section8_1_ExpandPropertySupportedOnCollection", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
	<D:expand-property xmlns:D="DAV:">
	  <D:property name="current-user-principal" namespace="DAV:">
	    <D:property name="displayname" namespace="DAV:"/>
	  </D:property>
	</D:expand-property>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Errorf("RFC 6352 Section 8.1: servers MUST support the expand-property REPORT on address book collections, got %d", rr.Code)
		}
		principal := decodeMultistatus(t, rr).
			responseForHref(t, "/dav/addressbooks/5/").
			assertPropStatus(t, davQN("current-user-principal"), http.StatusOK)
		expanded := responseFromElement(t, assertSoleChild(t, principal, davQN("response")))
		expanded.assertHref(t, "/dav/principals/1/")
		expanded.assertPropValue(t, davQN("displayname"), http.StatusOK, user.FullName)
	})

	t.Run("Section8_1_ExpandPropertySupportedOnAddressObjectResource", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
	<D:expand-property xmlns:D="DAV:">
	  <D:property name="current-user-principal" namespace="DAV:">
	    <D:property name="displayname" namespace="DAV:"/>
	  </D:property>
	</D:expand-property>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/alice.vcf", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Errorf("RFC 6352 Sections 3 and 8.1: servers MUST support advertised reports on address object resources as well, got %d", rr.Code)
		}
		if !propstatHasStatus(rr.Body.String(), "current-user-principal", http.StatusNotFound) {
			t.Errorf("expand-property on an address object should report non-expandable href properties as 404, got %s", rr.Body.String())
		}
	})
}

func TestRFC6352_ExpandPropertyAtDAVRoot(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "root@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}

	t.Run("Section8_1_ExpandPropertySupportedOnDAVRoot", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<D:expand-property xmlns:D="DAV:">
  <D:property name="current-user-principal" namespace="DAV:">
    <D:property name="displayname" namespace="DAV:"/>
  </D:property>
</D:expand-property>`

		req := httptest.NewRequest("REPORT", "/dav/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.1: expand-property should be supported on the DAV root, got %d: %s", rr.Code, rr.Body.String())
		}
		if strings.Contains(rr.Body.String(), "/dav/principals/1//") {
			t.Fatalf("RFC 6352 Section 8.1: expanded principal hrefs on the DAV root must be canonical, got %s", rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "<d:href>/dav/</d:href>") {
			t.Fatalf("RFC 6352 Section 8.1: expand-property must respond on the request resource href, got %s", rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "<d:current-user-principal><d:response><d:href>/dav/principals/1/</d:href>") {
			t.Fatalf("RFC 6352 Section 8.1: current-user-principal must be expanded inline on the request resource, got %s", rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "/dav/principals/1/") {
			t.Fatalf("RFC 6352 Section 8.1: expanded principal href should reference the current user principal, got %s", rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "<d:displayname>"+user.PrimaryEmail+"</d:displayname>") {
			t.Fatalf("RFC 6352 Section 8.1: expanded principal properties should be returned inside the inline response, got %s", rr.Body.String())
		}
	})
}

// ---------------------------------------------------------------------------
// content-type/version in address-data responses (RFC 6352 Section 10.3)
// ---------------------------------------------------------------------------

func TestRFC6352_AddressDataResponseFormat(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()
	aliceVCard := buildVCard("3.0", "UID:alice", "FN:Alice", "EMAIL:alice@example.com")
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}
	contacts := map[string]*store.Contact{
		"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: aliceVCard, ETag: "etag-a", LastModified: now},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

	t.Run("MultigetIncludesAddressDataInResponse", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
    <card:address-data/>
  </D:prop>
  <D:href>/dav/addressbooks/5/alice.vcf</D:href>
		</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()

		// RFC 6352 Section 10.3: address-data in responses must contain the actual vCard data
		if !strings.Contains(respBody, "BEGIN:VCARD") {
			t.Errorf("RFC 6352 Section 10.3: address-data MUST contain the vCard data, got: %s", respBody)
		}
		if !strings.Contains(respBody, "FN:Alice") {
			t.Errorf("RFC 6352 Section 10.3: address-data should contain the requested contact's properties, got: %s", respBody)
		}
		if !strings.Contains(respBody, "address-data") {
			t.Errorf("RFC 6352 Section 10.3: response MUST include the address-data element, got: %s", respBody)
		}
	})

	t.Run("QueryIncludesAddressDataWithVCardContent", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
    <card:address-data/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="i;unicode-casemap" match-type="contains">Alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()

		if !strings.Contains(respBody, "BEGIN:VCARD") {
			t.Errorf("RFC 6352 Section 10.3: addressbook-query response MUST include vCard data when address-data is requested, got: %s", respBody)
		}
		if !strings.Contains(respBody, "text/vcard") {
			t.Logf("Note: address-data element may not include explicit content-type attribute — acceptable if vCard is returned correctly")
		}
	})

	t.Run("GetReturnsVCardContentType", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Get(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rr.Code)
		}
		ct := rr.Header().Get("Content-Type")
		if ct != "text/vcard" {
			t.Errorf("RFC 6352 Section 10.3: GET on address object MUST return Content-Type: text/vcard, got %q", ct)
		}
		if !strings.Contains(rr.Body.String(), "VERSION:3.0") {
			t.Errorf("RFC 6352 Section 10.3: address data MUST include VERSION property, got: %s", rr.Body.String())
		}
	})
}
