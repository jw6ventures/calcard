package dav

import (
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_AddressBookCreation(t *testing.T) {
	user := &store.User{ID: 1}

	t.Run("Section6_3_1_MKCOLCreatesAddressBookCollection", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

		rr := serveDirectAs(h.Mkcol, user, "MKCOL", "/dav/addressbooks/NewBook", "", "")

		if rr.Code != http.StatusCreated {
			t.Errorf("RFC 6352 Section 6.3.1: MKCOL-based address book creation should return 201 when supported, got %d", rr.Code)
		}
		assertDirectResponse(t, rr, directResponseExpect{
			why:     "RFC 6352 Section 6.3.1: MKCOL returns the canonical collection location",
			headers: map[string]string{"Location": "/dav/addressbooks/1/"},
		})
		if len(bookRepo.books) != 1 {
			t.Fatalf("expected one address book to be created, got %d", len(bookRepo.books))
		}

		rr = serveDirectAs(h.Propfind, user, "PROPFIND", "/dav/addressbooks/NewBook/", "0", "")

		assertDirectResponse(t, rr, directResponseExpect{
			why:      "created address book should be accessible via the request URI and PROPFIND should preserve the request-URI collection href",
			status:   http.StatusMultiStatus,
			contains: []string{"/dav/addressbooks/NewBook/"},
		})
	})

	t.Run("Section6_3_1_ExtendedMKCOLInitializesProperties", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: &fakeAddressBookRepo{}}}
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

		rr := serveDirectAs(h.Mkcol, user, "MKCOL", "/dav/addressbooks/StrictSuite", "", body)

		if rr.Code != http.StatusCreated && rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 6.3.1: extended MKCOL should return 201 or 207, got %d", rr.Code)
		}
		location := rr.Header().Get("Location")
		if location == "" {
			t.Fatal("extended MKCOL should return a canonical Location header")
		}

		propfindBody := cardDAVPropfindBody("<d:resourcetype/>", "<d:displayname/>", "<card:addressbook-description/>")
		rr = serveDirectAs(h.Propfind, user, "PROPFIND", location, "0", propfindBody)

		assertDirectResponse(t, rr, directResponseExpect{
			why:      "RFC 6352 Section 6.3.1: extended MKCOL should create a card:addressbook collection and initialize DAV:displayname and CARDDAV:addressbook-description",
			contains: []string{"<card:addressbook", "Strict Suite Address Book", "Created by RFC 6352 compliance test"},
		})
	})

	t.Run("Section5_2_NestedAddressBooksRejected", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}

		rr := serveDirectAs(h.Mkcol, user, "MKCOL", "/dav/addressbooks/5/ChildBook", "", "")

		assertDirectResponse(t, rr, directResponseExpect{
			why:       "RFC 6352 Section 5.2: nested address book collections MUST NOT be allowed",
			notStatus: http.StatusCreated,
		})
	})
}
