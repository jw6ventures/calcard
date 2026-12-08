package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// queryContacts is the address book most query tests search: three contacts
// that differ in which of EMAIL, NICKNAME and an X- property they define.
func queryContacts() map[string]*store.Contact {
	now := store.Now()
	alice := buildVCard("3.0",
		"UID:alice",
		"FN:Alice Adams",
		"EMAIL:alice@example.com",
		"NICKNAME:ally",
		"X-ABC-CUSTOM:custom-one",
	)
	bob := buildVCard("3.0",
		"UID:bob",
		"FN:Bob Brown",
		"EMAIL:bob@example.com",
	)
	carol := buildVCard("3.0",
		"UID:carol",
		"FN:Carol Clark",
		"NICKNAME:cc",
	)
	return map[string]*store.Contact{
		"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: alice, ETag: "etag-a", LastModified: now},
		"5:bob":   {AddressBookID: 5, UID: "bob", RawVCard: bob, ETag: "etag-b", LastModified: now},
		"5:carol": {AddressBookID: 5, UID: "carol", RawVCard: carol, ETag: "etag-c", LastModified: now},
	}
}

// queryServer serves the query tests' address book, which has CTag 1, holding
// contacts, or queryContacts when contacts is nil.
func queryServer(contacts map[string]*store.Contact) *DavServer {
	if contacts == nil {
		contacts = queryContacts()
	}
	return addressBookServer(1, contacts)
}

// cardQueryCase is one addressbook-query REPORT and what its answer must show.
type cardQueryCase struct {
	name     string
	contacts map[string]*store.Contact // nil selects queryContacts
	target   string                    // empty selects queryCollection
	depth    string                    // empty sends no Depth header
	body     string
	why      string

	wantStatus       int // zero leaves the status unchecked
	wantPrecondition string
	wantIn           []string
	wantOut          []string
	wantNotFoundProp string
}

func (tc cardQueryCase) check(t *testing.T, h *DavServer) {
	t.Helper()
	target := tc.target
	if target == "" {
		target = queryCollection
	}
	rr := serveDirectAs(h, &store.User{ID: 1}, "REPORT", target, tc.depth, tc.body)
	if tc.wantPrecondition != "" {
		assertCardDAVPreconditionStatus(t, rr, tc.wantStatus, tc.wantPrecondition)
		return
	}
	if tc.wantStatus != 0 && rr.Code != tc.wantStatus {
		t.Fatalf("%s: got %d, want %d: %s", tc.why, rr.Code, tc.wantStatus, rr.Body.String())
	}
	body := rr.Body.String()
	assertBodyMentions(t, tc.why, body, tc.wantIn, tc.wantOut)
	if tc.wantNotFoundProp != "" && !propstatHasStatus(body, tc.wantNotFoundProp, http.StatusNotFound) {
		t.Errorf("%s: want a 404 propstat for %s, got %s", tc.why, tc.wantNotFoundProp, body)
	}
}

func runCardQueries(t *testing.T, cases []cardQueryCase) {
	t.Helper()
	for _, tc := range cases {
		runCardQuerySteps(t, tc.name, tc.contacts, tc)
	}
}

// runCardQuerySteps runs the steps in order against one server holding
// contacts, as a single subtest called name.
func runCardQuerySteps(t *testing.T, name string, contacts map[string]*store.Contact, steps ...cardQueryCase) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		h := queryServer(contacts)
		for _, step := range steps {
			step.check(t, h)
		}
	})
}

func TestRFC6352_AddressbookQueryReport(t *testing.T) {
	runCardQueries(t, []cardQueryCase{
		{
			name:       "Section8_1_8_6_QuerySupportedOnAddressBookCollections",
			depth:      "1",
			body:       addressbookQuery(getetagAndAddressDataProp, anyFNFilter),
			why:        "RFC 6352 Section 8.6: addressbook-query on a collection returns the matching address objects with the address-data requested",
			wantStatus: http.StatusMultiStatus,
			wantIn:     []string{"alice.vcf", "bob.vcf", "address-data"},
		},
		{
			name:       "Section8_6_QueryRequiresDepthHeader",
			body:       addressbookQuery(anyFNFilter),
			why:        "RFC 6352 Section 8.6: addressbook-query requests MUST include a Depth header and should fail with 400 when omitted",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "Section8_6_QueryRejectsMalformedDepth",
			depth:      "foo",
			body:       addressbookQuery(anyFNFilter),
			why:        "RFC 4918 §10.2: Depth is 0, 1 or infinity",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "Section8_6_QueryDepthIsCaseInsensitive",
			depth:      "Infinity",
			body:       addressbookQuery(getetagProp, anyFNFilter),
			why:        "RFC 4918 §10.2: the Depth value infinity is matched without regard to case",
			wantStatus: http.StatusMultiStatus,
			wantIn:     []string{"alice.vcf"},
		},
		{
			name:       "Section8_QueryReportsSupportedOnAddressObjectResources",
			target:     "/dav/addressbooks/5/alice.vcf",
			depth:      "0",
			body:       addressbookQuery(getetagAndAddressDataProp, uidEqualsFilter("alice")),
			why:        "RFC 6352 Section 8: addressbook-query should also be supported on address object resources",
			wantStatus: http.StatusMultiStatus,
		},
		{
			name:       "Section8_6_EmptyMultistatusWhenNoMatches",
			contacts:   map[string]*store.Contact{},
			depth:      "1",
			body:       addressbookQuery(anyFNFilter),
			why:        "RFC 6352 Section 8.6: a query matching nothing returns 207 with an empty multistatus",
			wantStatus: http.StatusMultiStatus,
			wantOut:    []string{".vcf"},
		},
		{
			name:             "Section8_6_MissingRequestedWebDAVPropertyReturns404Propstat",
			depth:            "1",
			body:             addressbookQuery(`<D:prop><D:displayname/></D:prop>`, uidEqualsFilter("alice")),
			why:              "RFC 6352 Section 8.6: missing WebDAV properties in addressbook-query responses MUST be reported with 404 propstat",
			wantNotFoundProp: "displayname",
		},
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
		h.ServeHTTP(rr, req)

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
		h.ServeHTTP(rr, req)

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
		h.ServeHTTP(rr, req)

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
		h.ServeHTTP(rr, req)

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
