package dav

import (
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

type multigetCase struct {
	name     string
	target   string
	depth    string
	body     string
	contacts map[string]*store.Contact
	want     directResponseExpect
}

// runMultigetCases issues each case as a REPORT on a server holding the case's
// contacts, or the two-contact fixture when it has none.
func runMultigetCases(t *testing.T, cases []multigetCase) {
	t.Helper()
	user := &store.User{ID: 1}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}
	baseContacts := map[string]*store.Contact{
		"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Adams", "EMAIL:alice@example.com", "X-ABC-CUSTOM:custom-one"), ETag: "etag-a", LastModified: now},
		"5:bob":   {AddressBookID: 5, UID: "bob", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob Brown", "EMAIL:bob@example.com"), ETag: "etag-b", LastModified: now},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			contacts := tc.contacts
			if contacts == nil {
				contacts = baseContacts
			}
			h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

			rr := serveDirectAs(h.Report, user, "REPORT", tc.target, tc.depth, tc.body)

			assertDirectResponse(t, rr, tc.want)
		})
	}
}

func TestRFC6352_AddressbookMultigetReport(t *testing.T) {
	const collection = "/dav/addressbooks/5/"
	aliceHref := multigetBody("", "/dav/addressbooks/5/alice.vcf")

	runMultigetCases(t, []multigetCase{
		{
			name:   "Section8_7_RequestMustIncludeAtLeastOneHref",
			target: collection,
			depth:  "0",
			body: `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:"/>`,
			want: directResponseExpect{
				why:       "RFC 6352 Section 8.7: addressbook-multiget request bodies MUST contain at least one DAV:href",
				notStatus: http.StatusMultiStatus,
			},
		},
		{
			name:   "Section8_7_MultigetSupportedOnAddressBookCollections",
			target: collection,
			depth:  "0",
			body:   multigetBody("", "/dav/addressbooks/5/alice.vcf", "/dav/addressbooks/5/bob.vcf"),
			want: directResponseExpect{
				why:      "RFC 6352 Section 8.7: addressbook-multiget on a collection must return 207 with a response for each requested href",
				status:   http.StatusMultiStatus,
				contains: []string{"alice.vcf", "bob.vcf"},
			},
		},
		{
			name:   "Section8_7_MultigetSupportedOnAddressObjectResources",
			target: "/dav/addressbooks/5/alice.vcf",
			depth:  "0",
			body:   aliceHref,
			want: directResponseExpect{
				why:    "RFC 6352 Section 8: addressbook-multiget should also be supported on address object resources",
				status: http.StatusMultiStatus,
			},
		},
		{
			name:   "Section8_7_MultigetRequiresDepthZero",
			target: collection,
			depth:  "1",
			body:   aliceHref,
			want: directResponseExpect{
				why:       "RFC 6352 Section 8.7: addressbook-multiget requests MUST include Depth: 0 and should fail otherwise",
				notStatus: http.StatusMultiStatus,
			},
		},
		{
			name:   "Section8_7_MultigetRejectsMalformedDepth",
			target: collection,
			depth:  "foo",
			body:   aliceHref,
			want:   directResponseExpect{why: "RFC 4918 §10.2: Depth is 0, 1 or infinity", status: http.StatusBadRequest},
		},
		{
			name:   "Section8_7_MultigetRequiresDepthHeader",
			target: collection,
			body:   aliceHref,
			want: directResponseExpect{
				why:       "RFC 6352 Section 8.7: addressbook-multiget requests MUST fail when the Depth header is omitted",
				notStatus: http.StatusMultiStatus,
			},
		},
		{
			name:   "Section8_7_MissingHrefReturns404ForThatResponse",
			target: collection,
			depth:  "0",
			body:   multigetBody("", "/dav/addressbooks/5/alice.vcf", "/dav/addressbooks/5/missing.vcf"),
			want: directResponseExpect{
				why:      "RFC 6352 Section 8.7: missing hrefs must be reported with per-resource 404 statuses",
				contains: []string{"HTTP/1.1 404 Not Found"},
			},
		},
		{
			name:   "Section8_7_OutOfScopeHrefReturnsPerResourceError",
			target: collection,
			depth:  "0",
			body:   multigetBody("", "/dav/addressbooks/9/other.vcf"),
			want: directResponseExpect{
				why:      "RFC 6352 Section 8.7: each requested href must receive a corresponding error response when it is outside the request scope",
				status:   http.StatusMultiStatus,
				contains: []string{"/dav/addressbooks/9/other.vcf", "HTTP/1.1 404 Not Found"},
			},
		},
	})
}

func TestRFC6352_MultigetAddressData(t *testing.T) {
	versionFourContacts := map[string]*store.Contact{
		"5:alice-v4": {AddressBookID: 5, UID: "alice-v4", ResourceName: "alice-v4", RawVCard: "BEGIN:VCARD\r\nUID:alice-v4\r\nFN:Alice Example\r\nEND:VCARD\r\n", ETag: "etag-v4"},
	}
	const versionFourHref = "/dav/addressbooks/5/alice-v4.vcf"
	conversionFailure := directResponseExpect{
		why:      "RFC 6352 Section 5.1.1: multiget conversion failures must be reported per resource as 406 with the supported-address-data-conversion precondition",
		status:   http.StatusMultiStatus,
		contains: []string{"406 Not Acceptable", "supported-address-data-conversion"},
	}

	runMultigetCases(t, []multigetCase{
		{
			name:   "Section8_7_SelectedPropertiesPartialRetrieval",
			target: "/dav/addressbooks/5/",
			depth:  "0",
			body: multigetBody(`  <D:prop>
    <card:address-data>
      <card:prop name="UID"/>
    </card:address-data>
  </D:prop>`, "/dav/addressbooks/5/alice.vcf"),
			want: directResponseExpect{
				why:      "RFC 6352 Sections 8.4 and 8.7: selected vCard properties must be returned and unrequested ones omitted in multiget responses",
				contains: []string{"UID:alice"},
				omits:    []string{"EMAIL:alice@example.com"},
			},
		},
		{
			name:     "Section8_7_PerResourceVersionConversionFailureUsesSupportedAddressDataConversion",
			target:   "/dav/addressbooks/5/",
			depth:    "0",
			contacts: versionFourContacts,
			body: multigetBody(`  <D:prop>
    <D:getetag/>
    <card:address-data content-type="text/vcard" version="3.0"/>
  </D:prop>`, versionFourHref),
			want: conversionFailure,
		},
		{
			name:     "Section8_7_TopLevelVersionConversionFailureUsesSupportedAddressDataConversion",
			target:   "/dav/addressbooks/5/",
			depth:    "0",
			contacts: versionFourContacts,
			body:     multigetBody(`  <card:address-data content-type="text/vcard" version="3.0"/>`, versionFourHref),
			want:     conversionFailure,
		},
		{
			name:   "Section8_7_RejectsUnsupportedRequestedAddressDataType",
			target: "/dav/addressbooks/5/",
			depth:  "0",
			body: multigetBody(`  <D:prop>
    <card:address-data content-type="application/json" version="1.0"/>
  </D:prop>`, "/dav/addressbooks/5/alice.vcf"),
			want: directResponseExpect{
				why:      "RFC 6352 Section 8.7: a requested address-data type the server cannot produce must be rejected",
				status:   http.StatusUnsupportedMediaType,
				contains: []string{"supported-address-data"},
			},
		},
	})
}
