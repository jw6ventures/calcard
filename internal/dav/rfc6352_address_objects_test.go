package dav

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// storedCard is one PUT of a vCard and, when the server accepts it, the text a
// later GET of the same resource must still carry.
type storedCard struct {
	name      string
	target    string
	card      string
	preserved string
}

// assertCardAccepted PUTs tc.card to a new resource and requires the server to
// store it and, when tc.preserved is set, to serve that text back.
func assertCardAccepted(t *testing.T, tc storedCard) {
	t.Helper()
	h := addressBookServer(0, nil)
	rr := putVCardAs(h, &store.User{ID: 1}, tc.target, tc.card, nil)
	if rr.Code != http.StatusCreated && rr.Code != http.StatusNoContent {
		t.Fatalf("PUT of a valid address object must succeed, got %d: %s", rr.Code, rr.Body.String())
	}
	if tc.preserved == "" {
		return
	}
	body := serveDirectAs(h.Get, &store.User{ID: 1}, http.MethodGet, tc.target, "", "").Body.String()
	if !strings.Contains(body, tc.preserved) {
		t.Errorf("RFC 6352 Section 6.3.2.2: non-standard properties and parameters must be preserved, want %q in %s", tc.preserved, body)
	}
}

func TestRFC6352_AddressObjectResources(t *testing.T) {
	invalid := []storedCard{
		{name: "Section6_3_2_1_RejectsInvalidVCardData", target: "/dav/addressbooks/5/alice.vcf", card: "NOT A VCARD"},
		{name: "Section5_1_RejectsVCardWithoutUID", target: "/dav/addressbooks/5/alice.vcf", card: buildVCard("3.0", "FN:Alice Example")},
		{name: "Section6_3_2_1_RejectsVCardWithoutVersion", target: "/dav/addressbooks/5/alice.vcf", card: "BEGIN:VCARD\r\nUID:alice\r\nFN:Alice Example\r\nEND:VCARD\r\n"},
		{name: "Section6_3_2_1_RejectsUnsupportedVCardVersion", target: "/dav/addressbooks/5/alice.vcf", card: buildVCard("2.1", "UID:alice", "FN:Alice Example")},
		{name: "Section6_3_2_1_RejectsVCardWithoutFN", target: "/dav/addressbooks/5/alice.vcf", card: buildVCard("3.0", "UID:alice")},
		{
			name:   "Section5_1_AddressObjectContainsSingleVCardComponentOnly",
			target: "/dav/addressbooks/5/double.vcf",
			card:   buildVCard("3.0", "UID:first", "FN:First") + buildVCard("3.0", "UID:second", "FN:Second"),
		},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			rr := putVCardAs(addressBookServer(0, nil), &store.User{ID: 1}, tc.target, tc.card, nil)
			assertCardDAVPreconditionStatus(t, rr, http.StatusBadRequest, "valid-address-data")
		})
	}

	valid := []storedCard{
		{
			name:   "Section3_ServerShouldSupportVCard4",
			target: "/dav/addressbooks/5/alice-v4.vcf",
			card:   buildVCard("4.0", "UID:alice-v4", "FN:Alice Example"),
		},
		{
			name:      "Section6_3_2_2_AcceptsNonStandardXProperties",
			target:    "/dav/addressbooks/5/alice-x.vcf",
			card:      buildVCard("3.0", "UID:alice-x", "FN:Alice Example", "X-ABC-CUSTOM:custom-value"),
			preserved: "X-ABC-CUSTOM:custom-value",
		},
		{
			name:      "Section6_3_2_2_AcceptsNonStandardParameters",
			target:    "/dav/addressbooks/5/alice-param.vcf",
			card:      buildVCard("3.0", "UID:alice-param", "FN:Alice Example", "EMAIL;X-ABC-TYPE=custom:alice@example.com"),
			preserved: "EMAIL;X-ABC-TYPE=custom:alice@example.com",
		},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) { assertCardAccepted(t, tc) })
	}

	// RFC 6350 contentline syntax allows each of these FN spellings.
	fnMutations := []storedCard{
		{name: "language parameter", target: "/dav/addressbooks/5/alice-fn-lang.vcf", card: buildVCard("3.0", "UID:alice-fn-lang", "FN;LANGUAGE=en:Alice Example")},
		{name: "non-standard parameter", target: "/dav/addressbooks/5/alice-fn-x.vcf", card: buildVCard("3.0", "UID:alice-fn-x", "FN;X-ABC-LABEL=preferred:Alice Example")},
		{name: "grouped property", target: "/dav/addressbooks/5/alice-fn-group.vcf", card: buildVCard("3.0", "UID:alice-fn-group", "item1.FN:Alice Example")},
	}
	t.Run("Section6_3_2_1_AcceptsValidFNMutations", func(t *testing.T) {
		for _, tc := range fnMutations {
			t.Run(tc.name, func(t *testing.T) { assertCardAccepted(t, tc) })
		}
	})
}

func TestRFC6352_AddressObjectHrefs(t *testing.T) {
	t.Run("Section5_1_Section6_3_2_1_ResourceHrefsPreserveDestinationNames", func(t *testing.T) {
		const href = "/dav/addressbooks/5/first.vcf"
		h := addressBookServer(0, nil)
		owner := &store.User{ID: 1}
		mustPutCreated(t, h, owner, href, buildVCard("3.0", "UID:shared-uid", "FN:First Contact"), nil)

		get := serveDirectAs(h.Get, owner, http.MethodGet, href, "", "")
		if get.Code != http.StatusOK || !strings.Contains(get.Body.String(), "UID:shared-uid") {
			t.Fatalf("RFC 6352 Section 5.1: address objects must remain retrievable at their request URI, got %d with %q", get.Code, get.Body.String())
		}

		propfind := serveDirectAs(h.Propfind, owner, "PROPFIND", href, "0", `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:"><d:prop><d:getetag/></d:prop></d:propfind>`)
		if !strings.Contains(propfind.Body.String(), href) {
			t.Fatalf("RFC 6352 Section 6.3.2.3: PROPFIND responses must use the stored resource href, got %s", propfind.Body.String())
		}

		query := serveDirectAs(h.Report, owner, "REPORT", queryCollection, "1", addressbookQuery(getetagProp, uidEqualsFilter("shared-uid"))).Body.String()
		if !strings.Contains(query, href) || strings.Contains(query, "/dav/addressbooks/5/shared-uid.vcf") {
			t.Fatalf("RFC 6352 Section 8.6: query responses must preserve the destination resource name, got %s", query)
		}

		multiget := serveDirectAs(h.Report, owner, "REPORT", queryCollection, "0", multigetBody("", href)).Body.String()
		if !strings.Contains(multiget, href) || strings.Contains(multiget, "404 Not Found") {
			t.Fatalf("RFC 6352 Section 8.7: multiget must resolve the requested href rather than UID-derived names, got %s", multiget)
		}

		if rr := serveDirectAs(h.Delete, owner, http.MethodDelete, href, "", ""); rr.Code != http.StatusNoContent {
			t.Fatalf("RFC 6352 Section 6.3.2.1: DELETE must operate on the original resource href, got %d", rr.Code)
		}
	})
}

func TestRFC6352_AddressObjectProperties(t *testing.T) {
	t.Run("Section6_3_2_3_ObjectResourcePropfindExposesGetETagContentTypeAndReports", func(t *testing.T) {
		h := addressBookServer(0, map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Example", "EMAIL:alice@example.com"), ETag: "etag-1"},
		})
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:getetag/>
    <d:getcontenttype/>
    <d:supported-report-set/>
  </d:prop>
</d:propfind>`

		rr := serveDirectAs(h.Propfind, &store.User{ID: 1}, "PROPFIND", "/dav/addressbooks/5/alice.vcf", "0", body)

		assertBodyMentions(t, "RFC 6352 Sections 5.1, 6.3.2.3 and 8: PROPFIND on an address object resource answers for the resource with DAV:getetag, text/vcard and its supported reports", rr.Body.String(),
			[]string{"/dav/addressbooks/5/alice.vcf", "getetag", "text/vcard", "addressbook-query", "addressbook-multiget", "expand-property"}, nil)
	})
}

// ---------------------------------------------------------------------------
// DELETE of address book collection (RFC 6352 Section 6.3 / RFC 4918 Section 9.6)
// ---------------------------------------------------------------------------

func TestRFC6352_DeleteAddressBookCollection(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()

	t.Run("DeleteContactResource204", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-alice"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: &fakeLockRepo{}}}

		req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Delete(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("RFC 4918 Section 9.6: DELETE on an address object resource MUST return 204, got %d: %s", rr.Code, rr.Body.String())
		}

		c, _ := contactRepo.GetByResourceName(context.Background(), 5, "alice")
		if c != nil {
			t.Error("RFC 4918 Section 9.6: DELETE must actually remove the resource from the store")
		}
	})

	t.Run("DeleteNonExistentReturns404", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, Locks: &fakeLockRepo{}}}

		req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/nonexistent.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Delete(rr, req)

		if rr.Code != http.StatusNotFound {
			t.Fatalf("RFC 4918 Section 9.6: DELETE on a non-existent resource MUST return 404, got %d", rr.Code)
		}
	})

	t.Run("DeleteLockedResourceReturns423", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-alice"},
			},
		}
		lockRepo := &fakeLockRepo{
			locks: map[string]*store.Lock{
				"tok-1": {Token: "tok-1", ResourcePath: "/dav/addressbooks/5/alice", UserID: 1, LockScope: "exclusive", Depth: "0", ExpiresAt: time.Now().Add(time.Hour)},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

		req := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Delete(rr, req)

		if rr.Code != http.StatusLocked {
			t.Fatalf("RFC 4918 Section 9.6: DELETE on a locked resource without valid lock token MUST return 423, got %d", rr.Code)
		}
	})
}
