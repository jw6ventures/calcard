package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_AddressBookCreation(t *testing.T) {
	user := &store.User{ID: 1}

	t.Run("Section6_3_1_MKCOLCreatesAddressBookCollection", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

		req := httptest.NewRequest("MKCOL", "/dav/addressbooks/NewBook", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Mkcol(rr, req)

		if rr.Code != http.StatusCreated {
			t.Errorf("RFC 6352 Section 6.3.1: MKCOL-based address book creation should return 201 when supported, got %d", rr.Code)
		}
		if rr.Header().Get("Location") != "/dav/addressbooks/1/" {
			t.Errorf("MKCOL should return the canonical collection location, got %q", rr.Header().Get("Location"))
		}
		if len(bookRepo.books) != 1 {
			t.Fatalf("expected one address book to be created, got %d", len(bookRepo.books))
		}

		req = httptest.NewRequest("PROPFIND", "/dav/addressbooks/NewBook/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()

		h.Propfind(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("created address book should be accessible via the request URI, got %d", rr.Code)
		}
		if !strings.Contains(rr.Body.String(), "/dav/addressbooks/NewBook/") {
			t.Errorf("PROPFIND should preserve the request-URI collection href, got %s", rr.Body.String())
		}
	})

	t.Run("Section6_3_1_ExtendedMKCOLInitializesProperties", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<D:mkcol xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <D:resourcetype>
        <D:collection/>
        <C:addressbook/>
      </D:resourcetype>
      <D:displayname>Strict Suite Address Book</D:displayname>
      <C:addressbook-description>Created by RFC 6352 compliance test</C:addressbook-description>
    </D:prop>
  </D:set>
</D:mkcol>`

		req := httptest.NewRequest("MKCOL", "/dav/addressbooks/StrictSuite", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Mkcol(rr, req)

		if rr.Code != http.StatusCreated && rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 6.3.1: extended MKCOL should return 201 or 207, got %d", rr.Code)
		}
		location := rr.Header().Get("Location")
		if location == "" {
			t.Fatal("extended MKCOL should return a canonical Location header")
		}

		propfindBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <d:resourcetype/>
    <d:displayname/>
    <card:addressbook-description/>
  </d:prop>
</d:propfind>`

		req = httptest.NewRequest("PROPFIND", location, strings.NewReader(propfindBody))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()
		h.Propfind(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "<card:addressbook") {
			t.Errorf("RFC 6352 Section 6.3.1: MKCOL-created collection must advertise card:addressbook type, got %s", respBody)
		}
		if !strings.Contains(respBody, "Strict Suite Address Book") {
			t.Errorf("RFC 6352 Section 6.3.1: extended MKCOL should initialize DAV:displayname, got %s", respBody)
		}
		if !strings.Contains(respBody, "Created by RFC 6352 compliance test") {
			t.Errorf("RFC 6352 Section 6.3.1: extended MKCOL should initialize CARDDAV:addressbook-description, got %s", respBody)
		}
	})

	t.Run("Section5_2_NestedAddressBooksRejected", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

		req := httptest.NewRequest("MKCOL", "/dav/addressbooks/5/ChildBook", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Mkcol(rr, req)

		if rr.Code == http.StatusCreated {
			t.Errorf("RFC 6352 Section 5.2: nested address book collections MUST NOT be allowed, got %d", rr.Code)
		}
	})
}
