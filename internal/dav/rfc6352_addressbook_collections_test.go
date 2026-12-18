package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func newAddressBookPropertiesServer() *DavServer {
	description := "Primary contacts"
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", Description: &description, UpdatedAt: store.Now(), CTag: 9},
		},
	}
	return &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}}}
}

func TestRFC6352_AddressBookCollectionProperties(t *testing.T) {
	tests := []struct {
		name    string
		props   []string
		numeric string
		want    directResponseExpect
	}{
		{
			name:  "Section5_2_ResourceType",
			props: []string{"<d:resourcetype/>"},
			want: directResponseExpect{
				why:      "RFC 6352 Section 5.2: address book collections MUST advertise d:collection and card:addressbook",
				contains: []string{"<d:collection", "<card:addressbook"},
			},
		},
		{
			name:  "Section6_2_1_AddressBookDescriptionExplicit",
			props: []string{"<card:addressbook-description/>"},
			want: directResponseExpect{
				why:      "RFC 6352 Section 6.2.1: addressbook-description property and value should be returned when requested",
				contains: []string{"addressbook-description", "Primary contacts"},
			},
		},
		{
			name:  "Section6_2_2_SupportedAddressDataProperty",
			props: []string{"<card:supported-address-data/>"},
			want: directResponseExpect{
				why:      "RFC 6352 Section 6.2.2: address book collections MUST advertise supported-address-data with text/vcard and vCard 3.0",
				contains: []string{"supported-address-data", `content-type="text/vcard"`, `version="3.0"`},
			},
		},
		{
			name:    "Section6_2_3_MaxResourceSizeProperty",
			props:   []string{"<card:max-resource-size/>"},
			numeric: "max-resource-size",
			want: directResponseExpect{
				why:      "RFC 6352 Section 6.2.3: address book collections SHOULD advertise max-resource-size",
				contains: []string{"max-resource-size"},
			},
		},
		{
			name:  "Section8_SupportedReportSetOnCollection",
			props: []string{"<d:supported-report-set/>"},
			want: directResponseExpect{
				why:      "RFC 6352 Section 8: address book collections MUST advertise their reports in supported-report-set",
				contains: []string{"addressbook-query", "addressbook-multiget", "expand-property"},
			},
		},
		{
			name:  "Section8_3_1_SupportedCollationSetProperty",
			props: []string{"<card:supported-collation-set/>"},
			want: directResponseExpect{
				why:      "RFC 6352 Sections 8.3 and 8.3.1: supported-collation-set MUST be advertised and include i;ascii-casemap and i;unicode-casemap",
				contains: []string{"supported-collation-set", "i;ascii-casemap", "i;unicode-casemap"},
			},
		},
	}

	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newAddressBookPropertiesServer()

			rr := serveDirectAs(h, user, "PROPFIND", "/dav/addressbooks/5/", "0", cardDAVPropfindBody(tc.props...))

			assertDirectResponse(t, rr, tc.want)
			if tc.numeric != "" {
				if _, ok := extractPropInt(rr.Body.String(), tc.numeric); !ok {
					t.Errorf("RFC 6352 Section 6.2.3: %s value must be numeric, got %s", tc.numeric, rr.Body.String())
				}
			}
		})
	}
}

func TestRFC6352_AddressBookPropertiesNotInAllprop(t *testing.T) {
	tests := []struct {
		name string
		prop string
		why  string
	}{
		{"Section6_2_1_AddressBookDescriptionNotInAllprop", "addressbook-description", "RFC 6352 Section 6.2.1: addressbook-description SHOULD NOT be returned by DAV:allprop"},
		{"Section6_2_2_SupportedAddressDataNotInAllprop", "supported-address-data", "RFC 6352 Section 6.2.2: supported-address-data SHOULD NOT be returned by DAV:allprop"},
		{"Section6_2_3_MaxResourceSizeNotInAllprop", "max-resource-size", "RFC 6352 Section 6.2.3: max-resource-size SHOULD NOT be returned by DAV:allprop"},
		{"Section8_3_1_SupportedCollationSetNotInAllprop", "supported-collation-set", "RFC 6352 Section 8.3.1: supported-collation-set SHOULD NOT be returned by DAV:allprop"},
	}

	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newAddressBookPropertiesServer()

			rr := serveDirectAs(h, user, "PROPFIND", "/dav/addressbooks/5/", "0", "")

			assertDirectResponse(t, rr, directResponseExpect{why: tc.why, omits: []string{tc.prop}})
		})
	}
}

func TestRFC6352_AddressBookDescriptionProppatch(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "user@example.com"}

	t.Run("Section6_2_1_AddressBookDescriptionShouldBeMutable", func(t *testing.T) {
		h := newAddressBookPropertiesServer()
		body := `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <C:addressbook-description>Updated description</C:addressbook-description>
    </D:prop>
  </D:set>
</D:propertyupdate>`

		rr := serveDirectAs(h, user, "PROPPATCH", "/dav/addressbooks/5", "", body)

		assertDirectResponse(t, rr, directResponseExpect{
			why:    "RFC 6352 Section 6.2.1: PROPPATCH should return 207 Multi-Status",
			status: http.StatusMultiStatus,
		})
		if !propstatHasStatus(rr.Body.String(), "addressbook-description", http.StatusOK) {
			t.Errorf("RFC 6352 Section 6.2.1: addressbook-description SHOULD NOT be protected against user updates, got %s", rr.Body.String())
		}

		followUp := serveDirectAs(h, user, "PROPFIND", "/dav/addressbooks/5/", "0", cardDAVPropfindBody("<card:addressbook-description/>"))

		assertDirectResponse(t, followUp, directResponseExpect{
			why:      "RFC 6352 Section 6.2.1: PROPPATCH on addressbook-description must persist the change; follow-up PROPFIND",
			contains: []string{"Updated description"},
		})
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

			h.ServeHTTP(rr, req)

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
	owner := &store.User{ID: 1}
	nonOwner := &store.User{ID: 2}
	readGrant := []store.ACLEntry{
		{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
	}

	tests := []struct {
		name     string
		user     *store.User
		acl      []store.ACLEntry
		body     string
		wantName string
		want     directResponseExpect
	}{
		{
			name: "ProppatchDisplayNameUpdatesAddressBook",
			user: owner,
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <D:displayname>Renamed Book</D:displayname>
    </D:prop>
  </D:set>
</D:propertyupdate>`,
			wantName: "Renamed Book",
			want: directResponseExpect{
				why:      "RFC 4918 Section 9.2: PROPPATCH MUST return 207 with a 200 propstat for a successful update",
				status:   http.StatusMultiStatus,
				contains: []string{"200"},
			},
		},
		{
			name: "ProppatchProtectedPropertyReturnsForbidden",
			user: owner,
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <D:set>
    <D:prop>
      <card:supported-address-data/>
    </D:prop>
  </D:set>
</D:propertyupdate>`,
			want: directResponseExpect{
				why:      "RFC 6352 Section 6.3.2.3: PROPPATCH on protected property (supported-address-data) MUST return 403",
				status:   http.StatusMultiStatus,
				contains: []string{"403"},
			},
		},
		{
			name: "ProppatchByNonOwnerReturnsForbidden",
			user: nonOwner,
			acl:  readGrant,
			body: `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:">
  <D:set>
    <D:prop>
      <D:displayname>Hijacked</D:displayname>
    </D:prop>
  </D:set>
</D:propertyupdate>`,
			want: directResponseExpect{
				why:      "RFC 3744: PROPPATCH privilege failure must identify DAV:write-properties",
				status:   http.StatusForbidden,
				contains: []string{"<D:need-privileges>", "<D:write-properties/>"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bookRepo := &fakeAddressBookRepo{
				books: map[int64]*store.AddressBook{
					5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: store.Now()},
				},
			}
			st := &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: &fakeLockRepo{}}
			if tc.acl != nil {
				st.ACLEntries = &fakeACLRepo{entries: tc.acl}
			}
			h := &DavServer{store: st}

			rr := serveDirectAs(h, tc.user, "PROPPATCH", "/dav/addressbooks/5/", "", tc.body)

			assertDirectResponse(t, rr, tc.want)
			if got := bookRepo.books[5]; tc.wantName != "" && (got.Label() != tc.wantName || got.Name != "Contacts") {
				t.Errorf("PROPPATCH should set the display name and keep the name, got %q labelled %q want label %q", got.Name, got.Label(), tc.wantName)
			}
		})
	}
}
