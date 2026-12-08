package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 6352 Section 7.1.1 and practical client bootstrapping:
// root -> principal -> addressbook-home-set -> address book listings.
func TestRFC6352_AddressBookDiscoverySequence(t *testing.T) {
	now := store.Now()
	desc1 := "Work contacts"
	desc2 := "Family contacts"
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			1: {ID: 1, UserID: 1, Name: "Work", Description: &desc1, UpdatedAt: now, CTag: 10},
			2: {ID: 2, UserID: 1, Name: "Family", Description: &desc2, UpdatedAt: now, CTag: 20},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	t.Run("Step1_DiscoverCurrentUserPrincipal", func(t *testing.T) {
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
			t.Fatal("RFC 6352 Section 3 and RFC 5397: current-user-principal not found on DAV root")
		}
		if !strings.Contains(respBody, "/dav/principals/1/") {
			t.Fatal("RFC 6352 Section 3 and RFC 5397: principal URL not found in current-user-principal property")
		}
	})

	t.Run("Step2_DiscoverAddressBookHomeSet", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:addressbook-home-set/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "addressbook-home-set") {
			t.Fatal("RFC 6352 Section 7.1.1: addressbook-home-set property not found on principal")
		}
		if !strings.Contains(respBody, "/dav/addressbooks/") {
			t.Fatal("RFC 6352 Section 7.1.1: addressbook-home-set must identify the user's address book home")
		}
	})

	t.Run("Step3_ListAddressBooks", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <d:displayname/>
    <d:resourcetype/>
    <card:addressbook-description/>
    <d:supported-report-set/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 7.1.1: PROPFIND on addressbook-home-set must return 207, got %d", rr.Code)
		}

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "/dav/addressbooks/1/") {
			t.Error("RFC 6352 Section 7.1.1: first address book was not discoverable")
		}
		if !strings.Contains(respBody, "/dav/addressbooks/2/") {
			t.Error("RFC 6352 Section 7.1.1: second address book was not discoverable")
		}
		if strings.Count(respBody, "<card:addressbook") < 2 {
			t.Errorf("RFC 6352 Section 5.2: expected each listed collection to advertise card:addressbook resource type, got %s", respBody)
		}
		if !strings.Contains(respBody, "Work") || !strings.Contains(respBody, "Family") {
			t.Errorf("RFC 6352 Sections 6.2.1 and 7.1.1: listed address books should include human-readable names, got %s", respBody)
		}
	})

	t.Run("Step4_AccessIndividualAddressBook", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/1/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 5.2: PROPFIND on an address book collection must return 207, got %d", rr.Code)
		}
		if !strings.Contains(rr.Body.String(), "/dav/addressbooks/1/") {
			t.Errorf("RFC 6352 Section 5.2: collection href missing from PROPFIND response, got %s", rr.Body.String())
		}
	})
}

func TestRFC6352_PrincipalProperties(t *testing.T) {
	h := &DavServer{}
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	t.Run("Section7_1_1_AddressbookHomeSetExplicit", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:addressbook-home-set/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "addressbook-home-set") {
			t.Errorf("RFC 6352 Section 7.1.1: principals should expose addressbook-home-set when requested, got %s", respBody)
		}
		if !strings.Contains(respBody, "/dav/addressbooks/") {
			t.Errorf("RFC 6352 Section 7.1.1: addressbook-home-set should reference the address book home collection, got %s", respBody)
		}
	})

	t.Run("Section7_1_1_AddressbookHomeSetNotInAllprop", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if strings.Contains(rr.Body.String(), "addressbook-home-set") {
			t.Errorf("RFC 6352 Section 7.1.1: addressbook-home-set SHOULD NOT be returned by DAV:allprop, got %s", rr.Body.String())
		}
	})

	t.Run("Section7_1_2_PrincipalAddressExplicitOr404", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:principal-address/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "principal-address") && !propstatHasStatus(respBody, "principal-address", http.StatusNotFound) {
			t.Errorf("RFC 6352 Section 7.1.2: principal-address should either be returned or explicitly reported as 404, got %s", respBody)
		}
	})

	t.Run("Section7_1_2_PrincipalAddressNotInAllprop", func(t *testing.T) {
		req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", nil)
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if strings.Contains(rr.Body.String(), "principal-address") {
			t.Errorf("RFC 6352 Section 7.1.2: principal-address SHOULD NOT be returned by DAV:allprop, got %s", rr.Body.String())
		}
	})
}
