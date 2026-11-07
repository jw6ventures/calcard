package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestAddressBookMultiGetReportHandlesRelativeHrefAgainstResourceBase(t *testing.T) {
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
	h := &DavServer{store: &store.Store{Contacts: contactRepo}}
	book := &store.AddressBook{ID: 5, UserID: 1, Name: "Contacts"}

	responses, err := h.addressBookMultiGetReport(context.Background(), &store.User{ID: 1}, book, []string{"alice.vcf"}, "/dav/addressbooks/5/alice.vcf", nil, nil, httptest.NewRequest("REPORT", "/dav/addressbooks/5/alice.vcf", nil))
	if err != nil {
		t.Fatalf("addressBookMultiGetReport returned error: %v", err)
	}
	if len(responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(responses))
	}
	if responses[0].Href != "/dav/addressbooks/5/alice.vcf" {
		t.Fatalf("unexpected href %q", responses[0].Href)
	}
	if len(responses[0].Propstat) == 0 || responses[0].Propstat[0].Prop.GetETag != "\"etag-alice\"" {
		t.Fatalf("expected response to include the fetched contact, got %#v", responses[0])
	}
}

func TestAddressBookReportUnknownTypeIsRefused(t *testing.T) {
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"4:alice": {AddressBookID: 4, UID: "alice", RawVCard: "VCARD", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{Contacts: contactRepo}}
	report := reportRequest{XMLName: xml.Name{Local: "unknown"}}
	book := &store.AddressBook{ID: 4, UserID: 1, Name: "Contacts"}
	user := &store.User{ID: 1}

	answer, err := h.addressBookReportResponses(context.Background(), user, book, "/dav/principals/1/", "/dav/addressbooks/4/", report, httptest.NewRequest("REPORT", "/dav/addressbooks/4/", nil))
	responses := answer.responses
	if !errors.Is(err, errUnsupportedReport) {
		t.Fatalf("addressBookReportResponses error = %v, want errUnsupportedReport", err)
	}
	if len(responses) != 0 {
		t.Fatalf("unknown report must not return data, got %d responses", len(responses))
	}
}

func TestReportAddressBookQueryReturnsContacts(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"3:alice": {AddressBookID: 3, UID: "alice", RawVCard: "VCARD", ETag: "etag"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
	body := `<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav"><card:filter/></card:addressbook-query>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/3/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "alice.vcf") {
		t.Fatalf("expected contact href in body, got %s", rr.Body.String())
	}
}

func TestAddressBookMultiGetFiltersByBook(t *testing.T) {
	repo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"2:keep": {AddressBookID: 2, UID: "keep", RawVCard: "VCARD", ETag: "etag-1"},
			"3:skip": {AddressBookID: 3, UID: "skip", RawVCard: "VCARD", ETag: "etag-2"},
		},
	}
	bookRepo := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		2: {ID: 2, UserID: 1, Name: "Book"},
	}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: repo, DeletedResources: &fakeDeletedResourceRepo{}}}
	hrefs := []string{"/dav/addressbooks/2/keep.vcf", "/dav/addressbooks/3/skip.vcf"}
	book := &store.AddressBook{ID: 2, UserID: 1, Name: "Book"}
	responses, err := h.addressBookMultiGetReport(context.Background(), &store.User{ID: 1}, book, hrefs, "/dav/addressbooks/2/", nil, nil, httptest.NewRequest("REPORT", "/dav/addressbooks/2/", nil))
	if err != nil {
		t.Fatalf("addressBookMultiGetReport returned error: %v", err)
	}
	if len(responses) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(responses))
	}
	if responses[0].Href != "/dav/addressbooks/2/keep.vcf" {
		t.Fatalf("unexpected href %q", responses[0].Href)
	}
	if responses[1].Href != "/dav/addressbooks/3/skip.vcf" {
		t.Fatalf("unexpected filtered href %q", responses[1].Href)
	}
	if responses[1].Status != httpStatusNotFound {
		t.Fatalf("expected out-of-book href to return 404, got %q", responses[1].Status)
	}
}

func TestAddressBookMultiGetMissingReturns404(t *testing.T) {
	repo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"2:present": {AddressBookID: 2, UID: "present", RawVCard: "VCARD", ETag: "etag-1"},
		},
	}
	bookRepo := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		2: {ID: 2, UserID: 1, Name: "Book"},
	}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: repo, DeletedResources: &fakeDeletedResourceRepo{}}}
	hrefs := []string{"/dav/addressbooks/2/present.vcf", "/dav/addressbooks/2/missing.vcf"}
	book := &store.AddressBook{ID: 2, UserID: 1, Name: "Book"}
	responses, err := h.addressBookMultiGetReport(context.Background(), &store.User{ID: 1}, book, hrefs, "/dav/addressbooks/2/", nil, nil, httptest.NewRequest("REPORT", "/dav/addressbooks/2/", nil))
	if err != nil {
		t.Fatalf("addressBookMultiGetReport returned error: %v", err)
	}
	if len(responses) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(responses))
	}
	if responses[1].Status != "HTTP/1.1 404 Not Found" {
		t.Fatalf("expected 404 for missing contact, got %q", responses[1].Status)
	}
}

func TestReportAddressBookNotFound(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}
	body := `<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav"><card:filter/></card:addressbook-query>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/9/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.Report(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestReportAddressBookAliasResolutionDistinguishesMissingAndPresentAliases(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"3:alice": {AddressBookID: 3, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example"), ETag: "etag-alice"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

	t.Run("positive alias resolves to address book", func(t *testing.T) {
		body := `<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav"><card:filter/></card:addressbook-query>`
		req := httptest.NewRequest("REPORT", "/dav/addressbooks/Contacts/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207 for alias-based address book REPORT, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "alice.vcf") {
			t.Fatalf("expected alias-based REPORT to include contact, got %s", rr.Body.String())
		}
	})

	t.Run("negative missing alias returns not found", func(t *testing.T) {
		body := `<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav"><card:filter/></card:addressbook-query>`
		req := httptest.NewRequest("REPORT", "/dav/addressbooks/Missing/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusNotFound {
			t.Fatalf("expected missing alias REPORT to return 404, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}

func TestReportAddressBookQueryDepthZeroRequiresAccess(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			9: {ID: 9, UserID: 1, Name: "Private"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}
	body := `<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav"><card:filter/></card:addressbook-query>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/9/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 2}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for inaccessible depth-0 addressbook-query, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestReportAddressBookMultiGetPath(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"3:alice": {AddressBookID: 3, UID: "alice", RawVCard: "VCARD", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
	body := `<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav"><D:href xmlns:D="DAV:">/dav/addressbooks/3/alice.vcf</D:href></card:addressbook-multiget>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/3/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.Report(rr, req)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "alice.vcf") {
		t.Fatalf("expected contact response, got %s", rr.Body.String())
	}
}

func TestReportAddressBookMultiGetResolvesAliasHrefWithinNumericRequest(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"3:alice": {AddressBookID: 3, UID: "alice", ResourceName: "alice", RawVCard: "VCARD", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
	body := `<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav"><D:href xmlns:D="DAV:">/dav/addressbooks/Contacts/alice.vcf</D:href></card:addressbook-multiget>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/3/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.Report(rr, req)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "/dav/addressbooks/Contacts/alice.vcf") {
		t.Fatalf("expected multiget to preserve the requested alias href, got %s", respBody)
	}
	if strings.Contains(respBody, "404 Not Found") {
		t.Fatalf("expected alias href to resolve to the requested address book, got %s", respBody)
	}
}

func TestAddressBookReportsFilterDeniedContacts(t *testing.T) {
	now := store.Now()
	user := &store.User{ID: 2, PrimaryEmail: "reader@example.com"}

	newHandler := func(denySecret bool) *DavServer {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Shared Contacts", UpdatedAt: now, CTag: 2},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:public": {AddressBookID: 5, UID: "public", ResourceName: "public", RawVCard: buildVCard("3.0", "UID:public", "FN:Public"), ETag: "etag-public", LastModified: now},
				"5:secret": {AddressBookID: 5, UID: "secret", ResourceName: "secret", RawVCard: buildVCard("3.0", "UID:secret", "FN:Secret"), ETag: "etag-secret", LastModified: now},
			},
		}
		entries := []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		}
		if denySecret {
			entries = append(entries, store.ACLEntry{
				ResourcePath:  "/dav/addressbooks/5/secret",
				PrincipalHref: "/dav/principals/2/",
				IsGrant:       false,
				Privilege:     "read",
			})
		}
		return &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, ACLEntries: &fakeACLRepo{entries: entries}}}
	}

	tests := []struct {
		name    string
		body    string
		depth   string
		wantAll bool
	}{
		{
			name: "addressbook_query",
			body: `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><card:address-data/></D:prop>
  <card:filter/>
</card:addressbook-query>`,
			depth:   "1",
			wantAll: true,
		},
		{
			name: "addressbook_multiget",
			body: `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><card:address-data/></D:prop>
  <D:href>/dav/addressbooks/5/public.vcf</D:href>
  <D:href>/dav/addressbooks/5/secret.vcf</D:href>
</card:addressbook-multiget>`,
			depth:   "0",
			wantAll: false,
		},
		{
			name: "sync_collection",
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:sync-collection xmlns:D="DAV:">
</D:sync-collection>`,
			depth:   "",
			wantAll: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name+"/positive_includes_visible_resources", func(t *testing.T) {
			req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(tc.body))
			if tc.depth != "" {
				req.Header.Set("Depth", tc.depth)
			}
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			newHandler(false).Report(rr, req)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("expected REPORT to succeed, got %d: %s", rr.Code, rr.Body.String())
			}
			respBody := rr.Body.String()
			if !strings.Contains(respBody, "UID:public") {
				t.Fatalf("expected REPORT response to include visible contact data, got %s", respBody)
			}
			if tc.wantAll && !strings.Contains(respBody, "UID:secret") {
				t.Fatalf("expected REPORT response to include unrestricted contact data, got %s", respBody)
			}
		})

		t.Run(tc.name+"/negative_omits_denied_resources", func(t *testing.T) {
			req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(tc.body))
			if tc.depth != "" {
				req.Header.Set("Depth", tc.depth)
			}
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			newHandler(true).Report(rr, req)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("expected REPORT to succeed, got %d: %s", rr.Code, rr.Body.String())
			}
			respBody := rr.Body.String()
			if !strings.Contains(respBody, "UID:public") {
				t.Fatalf("expected REPORT response to include visible contact data, got %s", respBody)
			}
			if strings.Contains(respBody, "UID:secret") {
				t.Fatalf("expected REPORT response to omit denied contact data, got %s", respBody)
			}
		})
	}
}

func TestReportRejectsAddressBookResourcePath(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}

	testCases := []struct {
		name       string
		path       string
		reportType string
		// supportedReport marks the reports an address book object resource
		// does not support at all, which RFC 3253 §3.6 declines with the named
		// DAV:supported-report condition rather than a bare status. The others
		// are supported reports refused for a missing Depth header, which names
		// no condition of its own.
		supportedReport bool
	}{
		{
			name:       "addressbook-query on resource path",
			path:       "/dav/addressbooks/3/contact.vcf",
			reportType: "addressbook-query",
		},
		{
			name:            "sync-collection on resource path",
			path:            "/dav/addressbooks/3/contact.vcf",
			reportType:      "sync-collection",
			supportedReport: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			body := fmt.Sprintf(`<card:%s xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:"/>`, tc.reportType)
			if tc.reportType == "addressbook-query" {
				body = `<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:"><card:filter/></card:addressbook-query>`
			}
			req := httptest.NewRequest("REPORT", tc.path, strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.Report(rr, req)

			if tc.supportedReport {
				assertErrorConditions(t, rr, http.StatusForbidden, davQN("supported-report"))
				return
			}
			if rr.Code != http.StatusForbidden {
				t.Errorf("expected 403 Forbidden, got %d: %s", rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "REPORT not allowed on address book object resources") {
				t.Errorf("expected error message about resource path, got %s", rr.Body.String())
			}
		})
	}
}

func TestReportUnknownAddressBookReportReturns403(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		2: {ID: 2, UserID: 1, Name: "Book"},
	}}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"2:secret": {AddressBookID: 2, UID: "secret", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:secret\r\nFN:Secret\r\nEND:VCARD\r\n", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0"?><x:bogus-report xmlns:x="urn:example:bogus"/>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/2/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, davQN("supported-report"))
	if strings.Contains(rr.Body.String(), "secret") {
		t.Fatalf("unknown address-book REPORT leaked contact data: %s", rr.Body.String())
	}
}

func TestAddressBookMultiGetBatchesContactLookups(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: "BEGIN:VCARD\r\nUID:alice\r\nEND:VCARD\r\n", ETag: "e1"},
			"5:bob":   {AddressBookID: 5, UID: "bob", RawVCard: "BEGIN:VCARD\r\nUID:bob\r\nEND:VCARD\r\n", ETag: "e2"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <D:href>/dav/addressbooks/5/alice.vcf</D:href>
  <D:href>/dav/addressbooks/5/bob.vcf</D:href>
  <D:href>/dav/addressbooks/5/missing.vcf</D:href>
</card:addressbook-multiget>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("addressbook-multiget = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	for _, want := range []string{"alice.vcf", "bob.vcf", "missing.vcf", "404"} {
		if !strings.Contains(respBody, want) {
			t.Fatalf("addressbook-multiget response missing %q: %s", want, respBody)
		}
	}
	if contactRepo.resourceLookupCount != 0 {
		t.Fatalf("addressbook-multiget issued %d per-href contact lookups, want 0 (batched)", contactRepo.resourceLookupCount)
	}
	if contactRepo.batchResourceLookupCount != 1 {
		t.Fatalf("addressbook-multiget issued %d batch contact lookups, want 1", contactRepo.batchResourceLookupCount)
	}
}
