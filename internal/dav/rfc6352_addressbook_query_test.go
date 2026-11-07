package dav

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_AddressbookQueryReport(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}

	aliceVCard := buildVCard("3.0",
		"UID:alice",
		"FN:Alice Adams",
		"EMAIL:alice@example.com",
		"NICKNAME:ally",
		"X-ABC-CUSTOM:custom-one",
	)
	bobVCard := buildVCard("3.0",
		"UID:bob",
		"FN:Bob Brown",
		"EMAIL:bob@example.com",
	)
	carolVCard := buildVCard("3.0",
		"UID:carol",
		"FN:Carol Clark",
		"NICKNAME:cc",
	)

	baseContacts := map[string]*store.Contact{
		"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: aliceVCard, ETag: "etag-a", LastModified: now},
		"5:bob":   {AddressBookID: 5, UID: "bob", RawVCard: bobVCard, ETag: "etag-b", LastModified: now},
		"5:carol": {AddressBookID: 5, UID: "carol", RawVCard: carolVCard, ETag: "etag-c", LastModified: now},
	}

	t.Run("Section8_1_8_6_QuerySupportedOnAddressBookCollections", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
    <card:address-data/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN"/>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.6: addressbook-query on a collection must return 207, got %d", rr.Code)
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "alice.vcf") || !strings.Contains(respBody, "bob.vcf") {
			t.Errorf("RFC 6352 Section 8.6: matching address object resources should be returned, got %s", respBody)
		}
		if !strings.Contains(respBody, "address-data") {
			t.Errorf("RFC 6352 Section 8.6: addressbook-query responses must include address-data when requested, got %s", respBody)
		}
	})

	t.Run("Section8_6_TopLevelAddressDataSelectionIsHonored", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <card:address-data>
    <card:prop name="FN"/>
  </card:address-data>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.6: top-level address-data requests must return 207, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "FN:Alice Adams") {
			t.Fatalf("RFC 6352 Section 10.4: requested vCard properties must be returned for top-level address-data, got %s", respBody)
		}
		for _, unexpected := range []string{"EMAIL:alice@example.com", "TEL:+1-555-0100"} {
			if strings.Contains(respBody, unexpected) {
				t.Fatalf("RFC 6352 Section 10.4: unrequested vCard properties must be omitted for top-level address-data, got %s", respBody)
			}
		}
	})

	t.Run("Section8_6_QueryRequiresDepthHeader", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav">
  <card:filter>
    <card:prop-filter name="FN"/>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Errorf("RFC 6352 Section 8.6: addressbook-query requests MUST include a Depth header and should fail with 400 when omitted, got %d: %s", rr.Code, rr.Body.String())
		}
	})

	t.Run("Section8_6_QuerySupportsStandardVCard4PropertiesInFilters", func(t *testing.T) {
		prodidContacts := map[string]*store.Contact{
			"5:alice": {
				AddressBookID: 5,
				UID:           "alice",
				ResourceName:  "alice",
				RawVCard: buildVCard(
					"4.0",
					"UID:alice",
					"FN:Alice Adams",
					"PRODID:-//CalCard Tests//CardDAV Filter Regression//EN",
				),
				ETag:         "etag-a",
				LastModified: now,
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: prodidContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
    <card:address-data/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="PRODID">
      <card:text-match collation="i;unicode-casemap" match-type="contains">CardDAV Filter Regression</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Sections 8.6 and 10.5: standard vCard 4.0 filter properties like PRODID must be accepted, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "alice.vcf") {
			t.Fatalf("expected matching contact in response, got %s", rr.Body.String())
		}
	})

	t.Run("Section8_QueryReportsSupportedOnAddressObjectResources", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
    <card:address-data/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/alice.vcf", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Errorf("RFC 6352 Section 8: addressbook-query should also be supported on address object resources, got %d", rr.Code)
		}
	})

	t.Run("Section8_6_EmptyMultistatusWhenNoMatches", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: map[string]*store.Contact{}}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav">
  <card:filter>
    <card:prop-filter name="FN"/>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.6: empty queries must still return 207 Multi-Status, got %d", rr.Code)
		}
		if strings.Contains(rr.Body.String(), ".vcf") {
			t.Errorf("RFC 6352 Section 8.6: empty result set should return an empty multistatus without address object responses, got %s", rr.Body.String())
		}
	})

	t.Run("Section8_6_MissingRequestedWebDAVPropertyReturns404Propstat", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:displayname/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if !propstatHasStatus(rr.Body.String(), "displayname", http.StatusNotFound) {
			t.Errorf("RFC 6352 Section 8.6: missing WebDAV properties in addressbook-query responses MUST be reported with 404 propstat, got %s", rr.Body.String())
		}
	})

	t.Run("Section8_3_FilteringByTextMatchModes", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		tests := []struct {
			name      string
			matchType string
			value     string
			wantHref  string
		}{
			{name: "equals", matchType: "equals", value: "Alice Adams", wantHref: "alice.vcf"},
			{name: "contains", matchType: "contains", value: "Alice", wantHref: "alice.vcf"},
			{name: "starts-with", matchType: "starts-with", value: "Alice", wantHref: "alice.vcf"},
			{name: "ends-with", matchType: "ends-with", value: "Adams", wantHref: "alice.vcf"},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				body := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="i;unicode-casemap" match-type="%s">%s</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`, tc.matchType, tc.value)

				req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
				req.Header.Set("Depth", "1")
				req = req.WithContext(auth.WithUser(req.Context(), user))
				rr := httptest.NewRecorder()

				h.Report(rr, req)

				respBody := rr.Body.String()
				if !strings.Contains(respBody, tc.wantHref) {
					t.Errorf("RFC 6352 Sections 8.3 and 10.5.4: %s text-match should find %s, got %s", tc.matchType, tc.wantHref, respBody)
				}
				if strings.Contains(respBody, "bob.vcf") || strings.Contains(respBody, "carol.vcf") {
					t.Errorf("RFC 6352 Sections 8.3 and 10.5.4: %s text-match should exclude non-matching contacts, got %s", tc.matchType, respBody)
				}
			})
		}
	})

	t.Run("Section8_3_DefaultCollationAliasUsesUnicodeCasemap", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="default" match-type="contains">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.3: default collation alias should be accepted, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "alice.vcf") {
			t.Errorf("RFC 6352 Section 8.3: default collation should behave like i;unicode-casemap, got %s", rr.Body.String())
		}
	})

	t.Run("Section10_5_4_MissingCollationDefaultsToUnicodeCasemap", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match match-type="contains">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 10.5.4: omitted collation should default to i;unicode-casemap, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "alice.vcf") {
			t.Errorf("RFC 6352 Section 10.5.4: omitted collation should still match using i;unicode-casemap, got %s", rr.Body.String())
		}
	})

	t.Run("Section10_5_3_IsNotDefinedFilter", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="NICKNAME">
      <card:is-not-defined/>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "bob.vcf") {
			t.Errorf("RFC 6352 Section 10.5.3: is-not-defined should match resources lacking NICKNAME, got %s", respBody)
		}
		if strings.Contains(respBody, "alice.vcf") || strings.Contains(respBody, "carol.vcf") {
			t.Errorf("RFC 6352 Section 10.5.3: is-not-defined should exclude resources defining NICKNAME, got %s", respBody)
		}
	})

	t.Run("Section10_5_FilterTestAttributeAnyOfAndAllOf", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		defaultBody := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="i;unicode-casemap" match-type="contains">Alice</card:text-match>
    </card:prop-filter>
    <card:prop-filter name="EMAIL">
      <card:text-match collation="i;unicode-casemap" match-type="contains">bob@example.com</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(defaultBody))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "alice.vcf") || !strings.Contains(respBody, "bob.vcf") {
			t.Errorf("RFC 6352 Section 10.5: filter without test should default to anyof, got %s", respBody)
		}
		if strings.Contains(respBody, "carol.vcf") {
			t.Errorf("RFC 6352 Section 10.5: default filter semantics should not match unrelated resources, got %s", respBody)
		}

		anyOfBody := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter test="anyof">
    <card:prop-filter name="FN">
      <card:text-match collation="i;unicode-casemap" match-type="contains">Alice</card:text-match>
    </card:prop-filter>
    <card:prop-filter name="EMAIL">
      <card:text-match collation="i;unicode-casemap" match-type="contains">bob@example.com</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req = httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(anyOfBody))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()
		h.Report(rr, req)

		respBody = rr.Body.String()
		if !strings.Contains(respBody, "alice.vcf") || !strings.Contains(respBody, "bob.vcf") {
			t.Errorf("RFC 6352 Section 10.5: filter test=anyof should match resources satisfying either prop-filter, got %s", respBody)
		}

		allOfBody := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter test="allof">
    <card:prop-filter name="FN">
      <card:text-match collation="i;unicode-casemap" match-type="contains">Alice</card:text-match>
    </card:prop-filter>
    <card:prop-filter name="EMAIL">
      <card:text-match collation="i;unicode-casemap" match-type="contains">bob@example.com</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req = httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(allOfBody))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()
		h.Report(rr, req)

		if strings.Contains(rr.Body.String(), "alice.vcf") || strings.Contains(rr.Body.String(), "bob.vcf") || strings.Contains(rr.Body.String(), "carol.vcf") {
			t.Errorf("RFC 6352 Section 10.5: filter test=allof should require all prop-filters to match, got %s", rr.Body.String())
		}
	})

	t.Run("Section10_5_2_ParamFilter", func(t *testing.T) {
		homeVCard := buildVCard("3.0", "UID:home", "FN:Home Contact", "EMAIL;TYPE=HOME:home@example.com")
		workVCard := buildVCard("3.0", "UID:work", "FN:Work Contact", "EMAIL;TYPE=WORK:work@example.com")
		contacts := map[string]*store.Contact{
			"5:home": {AddressBookID: 5, UID: "home", RawVCard: homeVCard, ETag: "etag-home", LastModified: now},
			"5:work": {AddressBookID: 5, UID: "work", RawVCard: workVCard, ETag: "etag-work", LastModified: now},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="EMAIL">
      <card:param-filter name="TYPE">
        <card:text-match collation="i;unicode-casemap" match-type="equals">HOME</card:text-match>
      </card:param-filter>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "home.vcf") {
			t.Errorf("RFC 6352 Section 10.5.2: param-filter should match resources with matching parameter values, got %s", respBody)
		}
		if strings.Contains(respBody, "work.vcf") {
			t.Errorf("RFC 6352 Section 10.5.2: param-filter should exclude resources whose parameter values do not match, got %s", respBody)
		}
	})

	t.Run("Section10_5_2_ParamFilterIsNotDefined", func(t *testing.T) {
		typedVCard := buildVCard("3.0", "UID:typed", "FN:Typed Contact", "EMAIL;TYPE=HOME:typed@example.com")
		untypedVCard := buildVCard("3.0", "UID:untyped", "FN:Untyped Contact", "EMAIL:untyped@example.com")
		contacts := map[string]*store.Contact{
			"5:typed":   {AddressBookID: 5, UID: "typed", RawVCard: typedVCard, ETag: "etag-typed", LastModified: now},
			"5:untyped": {AddressBookID: 5, UID: "untyped", RawVCard: untypedVCard, ETag: "etag-untyped", LastModified: now},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="EMAIL">
      <card:param-filter name="TYPE">
        <card:is-not-defined/>
      </card:param-filter>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "untyped.vcf") {
			t.Errorf("RFC 6352 Sections 10.5.2 and 10.5.3: param-filter is-not-defined should match resources lacking TYPE, got %s", respBody)
		}
		if strings.Contains(respBody, "/dav/addressbooks/5/typed.vcf") {
			t.Errorf("RFC 6352 Sections 10.5.2 and 10.5.3: param-filter is-not-defined should exclude resources with TYPE, got %s", respBody)
		}
	})

	t.Run("Section10_5_4_NegateCondition", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="i;unicode-casemap" match-type="contains" negate-condition="yes">Bob</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		if strings.Contains(respBody, "bob.vcf") {
			t.Errorf("RFC 6352 Section 10.5.4: negate-condition=yes should invert the text-match result, got %s", respBody)
		}
	})

	t.Run("Section8_3_RejectsUnsupportedCollation", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="i;not-supported" match-type="contains">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusNotImplemented, "supported-collation")
	})

	t.Run("Section8_3_RejectsWildcardCollationIdentifiers", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="i;unicode-*" match-type="contains">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusNotImplemented, "supported-collation")
	})

	t.Run("Section8_6_RejectsUnsupportedRequestedAddressDataType", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <card:address-data content-type="application/json" version="1.0"/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN"/>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusUnsupportedMediaType, "supported-address-data")
	})

	t.Run("Section8_4_PartialRetrievalAllprop", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <card:address-data>
      <card:allprop/>
    </card:address-data>
  </D:prop>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "EMAIL:alice@example.com") || !strings.Contains(respBody, "X-ABC-CUSTOM:custom-one") {
			t.Errorf("RFC 6352 Section 8.4 and 10.4.1: card:allprop should return all vCard properties, got %s", respBody)
		}
	})

	t.Run("Section8_4_SelectedPropertiesPartialRetrieval", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <card:address-data>
      <card:prop name="UID"/>
      <card:prop name="FN"/>
    </card:address-data>
  </D:prop>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "UID:alice") || !strings.Contains(respBody, "FN:Alice Adams") {
			t.Errorf("RFC 6352 Section 8.4 and 10.4.2: selected properties must be returned, got %s", respBody)
		}
		if strings.Contains(respBody, "EMAIL:alice@example.com") {
			t.Errorf("RFC 6352 Section 8.4 and 10.4.2: unrequested properties should be omitted during partial retrieval, got %s", respBody)
		}
	})

	t.Run("Section10_4_2_GroupPrefixedPropertySelection", func(t *testing.T) {
		groupedVCard := buildVCard(
			"3.0",
			"UID:grouped",
			"FN:Grouped Example",
			"TEL:222",
			"X-ABC.TEL:111",
			"X-DEF.TEL:333",
		)
		contacts := map[string]*store.Contact{
			"5:grouped": {AddressBookID: 5, UID: "grouped", RawVCard: groupedVCard, ETag: "etag-grouped", LastModified: now},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

		ungroupedBody := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <card:address-data>
      <card:prop name="TEL"/>
    </card:address-data>
  </D:prop>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">grouped</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(ungroupedBody))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "TEL:222") || !strings.Contains(respBody, "X-ABC.TEL:111") || !strings.Contains(respBody, "X-DEF.TEL:333") {
			t.Errorf("RFC 6352 Section 10.4.2: an ungrouped card:prop name must match grouped and ungrouped vCard properties, got %s", respBody)
		}

		exactGroupBody := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <card:address-data>
      <card:prop name="X-ABC.TEL"/>
    </card:address-data>
  </D:prop>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">grouped</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req = httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(exactGroupBody))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()

		h.Report(rr, req)

		respBody = rr.Body.String()
		if !strings.Contains(respBody, "X-ABC.TEL:111") {
			t.Errorf("RFC 6352 Section 10.4.2: an exact grouped card:prop name must match the same group prefix, got %s", respBody)
		}
		if strings.Contains(respBody, "TEL:222") || strings.Contains(respBody, "X-DEF.TEL:333") {
			t.Errorf("RFC 6352 Section 10.4.2: an exact grouped card:prop name must not match other group prefixes, got %s", respBody)
		}
	})

	t.Run("Section10_4_2_NovalueSelection", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <card:address-data>
      <card:prop name="EMAIL" novalue="yes"/>
    </card:address-data>
  </D:prop>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "EMAIL:") {
			t.Errorf("RFC 6352 Section 10.4.2: novalue=yes should still return the property name, got %s", respBody)
		}
		if strings.Contains(respBody, "EMAIL:alice@example.com") {
			t.Errorf("RFC 6352 Section 10.4.2: novalue=yes should suppress the property value, got %s", respBody)
		}
	})

	t.Run("Section8_5_NonStandardPropertySelection", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <card:address-data>
      <card:prop name="X-ABC-CUSTOM"/>
    </card:address-data>
  </D:prop>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">alice</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if !strings.Contains(rr.Body.String(), "X-ABC-CUSTOM:custom-one") {
			t.Errorf("RFC 6352 Section 8.5: servers MUST support non-standard property names in card:address-data selection, got %s", rr.Body.String())
		}
	})

	t.Run("Section8_5_UnsupportedInvalidPropertyFilterFails", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		// Use a property name that is neither a standard vCard property nor an X- extension
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="INVALID-NOT-STANDARD">
      <card:text-match collation="i;unicode-casemap" match-type="contains">foo</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusBadRequest, "supported-filter")
	})

	t.Run("Section8_5_UnsupportedParamFilterFailsWithSupportedFilter", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="EMAIL">
      <card:param-filter name="INVALID-PARAM">
        <card:text-match collation="i;unicode-casemap" match-type="contains">home</card:text-match>
      </card:param-filter>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusBadRequest, "supported-filter")
	})

	t.Run("Section8_5_XPropertyFilterWorks", func(t *testing.T) {
		xPropVCard := buildVCard("3.0", "UID:x-prop-user", "FN:X-Prop User", "X-CUSTOM-FIELD:special-value")
		noXPropVCard := buildVCard("3.0", "UID:no-x-prop", "FN:No X-Prop", "TEL:555-1234")
		contacts := map[string]*store.Contact{
			"5:x-prop-user": {AddressBookID: 5, UID: "x-prop-user", ResourceName: "x-prop-user", RawVCard: xPropVCard, ETag: "etag-xp", LastModified: now},
			"5:no-x-prop":   {AddressBookID: 5, UID: "no-x-prop", ResourceName: "no-x-prop", RawVCard: noXPropVCard, ETag: "etag-nxp", LastModified: now},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="X-CUSTOM-FIELD">
      <card:text-match collation="i;unicode-casemap" match-type="contains">special</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.5: X-property filter should succeed, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "x-prop-user.vcf") {
			t.Errorf("RFC 6352 Section 8.5: X-property filter should match contact with X-CUSTOM-FIELD, got %s", respBody)
		}
		if strings.Contains(respBody, "no-x-prop.vcf") {
			t.Errorf("RFC 6352 Section 8.5: X-property filter should NOT match contact without X-CUSTOM-FIELD, got %s", respBody)
		}
	})

	t.Run("Section10_5_1_GroupPrefixedPropertyFilterMatching", func(t *testing.T) {
		groupedA := buildVCard("3.0", "UID:grouped-a", "FN:Grouped A", "X-ABC.TEL:111")
		groupedB := buildVCard("3.0", "UID:grouped-b", "FN:Grouped B", "X-DEF.TEL:111")
		plain := buildVCard("3.0", "UID:plain", "FN:Plain", "TEL:111")
		contacts := map[string]*store.Contact{
			"5:grouped-a": {AddressBookID: 5, UID: "grouped-a", RawVCard: groupedA, ETag: "etag-grouped-a", LastModified: now},
			"5:grouped-b": {AddressBookID: 5, UID: "grouped-b", RawVCard: groupedB, ETag: "etag-grouped-b", LastModified: now},
			"5:plain":     {AddressBookID: 5, UID: "plain", RawVCard: plain, ETag: "etag-plain", LastModified: now},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

		ungroupedBody := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="TEL">
      <card:text-match collation="i;unicode-casemap" match-type="equals">111</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(ungroupedBody))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		for _, want := range []string{"grouped-a.vcf", "grouped-b.vcf", "plain.vcf"} {
			if !strings.Contains(respBody, want) {
				t.Errorf("RFC 6352 Section 10.5.1: an ungrouped prop-filter name must match grouped and ungrouped properties, missing %s in %s", want, respBody)
			}
		}

		exactGroupBody := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="X-ABC.TEL">
      <card:text-match collation="i;unicode-casemap" match-type="equals">111</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req = httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(exactGroupBody))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()

		h.Report(rr, req)

		respBody = rr.Body.String()
		if !strings.Contains(respBody, "grouped-a.vcf") {
			t.Errorf("RFC 6352 Section 10.5.1: an exact grouped prop-filter must match the same group prefix, got %s", respBody)
		}
		if strings.Contains(respBody, "grouped-b.vcf") || strings.Contains(respBody, "plain.vcf") {
			t.Errorf("RFC 6352 Section 10.5.1: an exact grouped prop-filter must not match other groups or ungrouped properties, got %s", respBody)
		}
	})

	t.Run("Section8_6_1_And_8_6_2_ClientLimitHandling", func(t *testing.T) {
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: baseContacts}}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="FN"/>
  </card:filter>
  <card:limit>
    <card:nresults>1</card:nresults>
  </card:limit>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Report(rr, req)

		respBody := rr.Body.String()
		matchResponses := strings.Count(respBody, ".vcf")
		if matchResponses <= 1 {
			if !strings.Contains(respBody, "507 Insufficient Storage") {
				t.Errorf("RFC 6352 Section 8.6.2: truncated query results must include a 507 response for the Request-URI, got %s", respBody)
			}
			if !strings.Contains(respBody, "d:number-of-matches-within-limits") {
				t.Errorf("RFC 6352 Section 8.6.2: truncated responses should include the DAV:number-of-matches-within-limits element, got %s", respBody)
			}
			if strings.Contains(respBody, "card:number-of-matches-within-limits") {
				t.Errorf("RFC 6352 Section 8.6.2: number-of-matches-within-limits must be in the DAV namespace, got %s", respBody)
			}
			return
		}

		t.Log("RFC 6352 Section 8.6.1: server ignored the client limit, which the RFC explicitly permits")
	})
}

func TestRFC6352_Depth0AddressbookQuery(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}
	aliceVCard := buildVCard("3.0", "UID:alice", "FN:Alice", "EMAIL:alice@example.com")
	contacts := map[string]*store.Contact{
		"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: aliceVCard, ETag: "etag-a", LastModified: now},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

	t.Run("Section8_6_Depth0OnCollectionReturnsNoResources", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <card:filter>
    <card:prop-filter name="FN"/>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		// Depth:0 on a collection means only the collection itself, not its children
		// For addressbook-query, this should either return an empty multistatus or
		// only collection-level info, but not individual contact resources
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
		}
		if strings.Contains(rr.Body.String(), "alice.vcf") {
			t.Errorf("RFC 6352 Section 8.6: Depth:0 on a collection should not return child address object resources, got %s", rr.Body.String())
		}
	})
}

// ---------------------------------------------------------------------------
// addressbook-query with empty filter (RFC 6352 Section 8.6)
// ---------------------------------------------------------------------------

func TestRFC6352_AddressbookQueryEmptyFilter(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}
	contacts := map[string]*store.Contact{
		"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
		"5:bob":   {AddressBookID: 5, UID: "bob", ResourceName: "bob", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

	t.Run("EmptyFilterMatchesAllResources", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
    <card:address-data/>
  </D:prop>
  <card:filter/>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.6: addressbook-query with empty filter MUST return 207, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "alice") {
			t.Errorf("RFC 6352 Section 8.6: empty filter should match all resources, missing alice: %s", respBody)
		}
		if !strings.Contains(respBody, "bob") {
			t.Errorf("RFC 6352 Section 8.6: empty filter should match all resources, missing bob: %s", respBody)
		}
	})

	t.Run("MissingFilterElementFails", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("RFC 6352 Sections 8.6 and 10.3: addressbook-query without the required filter element MUST fail, got %d: %s", rr.Code, rr.Body.String())
		}
	})
}

// ---------------------------------------------------------------------------
// Depth:infinity for addressbook-query (RFC 6352 Section 8.6.1)
// ---------------------------------------------------------------------------

func TestRFC6352_DepthInfinityAddressbookQuery(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}
	contacts := map[string]*store.Contact{
		"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-a", LastModified: now},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

	t.Run("DepthInfinityReturnsContactResources", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <card:filter>
    <card:prop-filter name="FN"/>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "infinity")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		// Depth:infinity on addressbook-query should behave like Depth:1 — return
		// all matching address object resources in the collection.
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6352 Section 8.6.1: addressbook-query with Depth:infinity MUST return 207, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "alice") {
			t.Errorf("RFC 6352 Section 8.6.1: Depth:infinity query should include address object resources, got: %s", rr.Body.String())
		}
	})
}
