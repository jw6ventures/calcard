package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_AddressbookMultigetReport(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}

	aliceVCard := buildVCard("3.0", "UID:alice", "FN:Alice Adams", "EMAIL:alice@example.com", "X-ABC-CUSTOM:custom-one")
	bobVCard := buildVCard("3.0", "UID:bob", "FN:Bob Brown", "EMAIL:bob@example.com")
	baseContacts := map[string]*store.Contact{
		"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: aliceVCard, ETag: "etag-a", LastModified: now},
		"5:bob":   {AddressBookID: 5, UID: "bob", RawVCard: bobVCard, ETag: "etag-b", LastModified: now},
	}

	t.Run("Section8_7_RequestMustIncludeAtLeastOneHref", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:"/>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code == http.StatusMultiStatus {
			t.Errorf("RFC 6352 Section 8.7: addressbook-multiget request bodies MUST contain at least one DAV:href, got %d", rr.Code)
		}
	})

	t.Run("Section8_7_MultigetSupportedOnAddressBookCollections", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:href>/dav/addressbooks/5/alice.vcf</D:href>
  <D:href>/dav/addressbooks/5/bob.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.7: addressbook-multiget on a collection must return 207, got %d", rr.Code)
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "alice.vcf") || !strings.Contains(respBody, "bob.vcf") {
			t.Errorf("RFC 6352 Section 8.7: a successful multiget must return a response for each requested href, got %s", respBody)
		}
	})

	t.Run("Section8_7_MultigetSupportedOnAddressObjectResources", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:href>/dav/addressbooks/5/alice.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/alice.vcf", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Errorf("RFC 6352 Section 8: addressbook-multiget should also be supported on address object resources, got %d", rr.Code)
		}
	})

	t.Run("Section8_7_MultigetRequiresDepthZero", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:href>/dav/addressbooks/5/alice.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code == http.StatusMultiStatus {
			t.Errorf("RFC 6352 Section 8.7: addressbook-multiget requests MUST include Depth: 0 and should fail otherwise")
		}
	})

	t.Run("Section8_7_MultigetRequiresDepthHeader", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:href>/dav/addressbooks/5/alice.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code == http.StatusMultiStatus {
			t.Errorf("RFC 6352 Section 8.7: addressbook-multiget requests MUST fail when the Depth header is omitted")
		}
	})

	t.Run("Section8_7_MissingHrefReturns404ForThatResponse", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:href>/dav/addressbooks/5/alice.vcf</D:href>
  <D:href>/dav/addressbooks/5/missing.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if !strings.Contains(rr.Body.String(), "HTTP/1.1 404 Not Found") {
			t.Errorf("RFC 6352 Section 8.7: missing hrefs must be reported with per-resource 404 statuses, got %s", rr.Body.String())
		}
	})

	t.Run("Section8_7_OutOfScopeHrefReturnsPerResourceError", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:href>/dav/addressbooks/9/other.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.7: out-of-scope hrefs must still produce a multistatus response, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "/dav/addressbooks/9/other.vcf") || !strings.Contains(respBody, "HTTP/1.1 404 Not Found") {
			t.Fatalf("RFC 6352 Section 8.7: each requested href must receive a corresponding error response when it is outside the request scope, got %s", respBody)
		}
	})

	t.Run("Section8_7_SelectedPropertiesPartialRetrieval", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <card:address-data>
      <card:prop name="UID"/>
    </card:address-data>
  </D:prop>
  <D:href>/dav/addressbooks/5/alice.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "UID:alice") {
			t.Errorf("RFC 6352 Sections 8.4 and 8.7: selected vCard properties must be returned in multiget responses, got %s", respBody)
		}
		if strings.Contains(respBody, "EMAIL:alice@example.com") {
			t.Errorf("RFC 6352 Sections 8.4 and 8.7: unrequested properties should be omitted from partial multiget responses, got %s", respBody)
		}
	})

	t.Run("Section8_7_PerResourceVersionConversionFailureUsesSupportedAddressDataConversion", func(t *testing.T) {
		h := &DavServer{store: &store.Store{
			AddressBooks: bookRepo,
			Contacts: &fakeContactRepo{contacts: map[string]*store.Contact{
				"5:alice-v4": {AddressBookID: 5, UID: "alice-v4", ResourceName: "alice-v4", RawVCard: "BEGIN:VCARD\r\nUID:alice-v4\r\nFN:Alice Example\r\nEND:VCARD\r\n", ETag: "etag-v4"},
			}},
		}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
    <card:address-data content-type="text/vcard" version="3.0"/>
  </D:prop>
  <D:href>/dav/addressbooks/5/alice-v4.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 5.1.1: multiget should report per-resource conversion errors in a multistatus body, got %d", rr.Code)
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "406 Not Acceptable") {
			t.Fatalf("RFC 6352 Section 5.1.1: the targeted resource should report a 406 conversion failure, got %s", respBody)
		}
		if !strings.Contains(respBody, "supported-address-data-conversion") {
			t.Fatalf("RFC 6352 Section 5.1.1: multiget conversion failures must identify the supported-address-data-conversion precondition, got %s", respBody)
		}
	})

	t.Run("Section8_7_TopLevelVersionConversionFailureUsesSupportedAddressDataConversion", func(t *testing.T) {
		h := &DavServer{store: &store.Store{
			AddressBooks: bookRepo,
			Contacts: &fakeContactRepo{contacts: map[string]*store.Contact{
				"5:alice-v4": {AddressBookID: 5, UID: "alice-v4", ResourceName: "alice-v4", RawVCard: "BEGIN:VCARD\r\nUID:alice-v4\r\nFN:Alice Example\r\nEND:VCARD\r\n", ETag: "etag-v4"},
			}},
		}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <card:address-data content-type="text/vcard" version="3.0"/>
  <D:href>/dav/addressbooks/5/alice-v4.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 5.1.1: top-level address-data conversion failures must be reported in a multistatus body, got %d", rr.Code)
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "406 Not Acceptable") {
			t.Fatalf("RFC 6352 Section 5.1.1: top-level address-data conversion failures must return 406, got %s", respBody)
		}
		if !strings.Contains(respBody, "supported-address-data-conversion") {
			t.Fatalf("RFC 6352 Section 5.1.1: top-level address-data conversion failures must identify the supported-address-data-conversion precondition, got %s", respBody)
		}
	})

	t.Run("Section8_7_RejectsUnsupportedRequestedAddressDataType", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <card:address-data content-type="application/json" version="1.0"/>
  </D:prop>
  <D:href>/dav/addressbooks/5/alice.vcf</D:href>
</card:addressbook-multiget>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusUnsupportedMediaType, "supported-address-data")
	})
}
