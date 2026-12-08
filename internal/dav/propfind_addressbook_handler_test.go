package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestPropfindAddressBookCollectionIncludesReportsAndSync(t *testing.T) {
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts", CTag: 9, UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"3:alice": {AddressBookID: 3, UID: "alice", RawVCard: "VCARD", ETag: "e1", LastModified: now},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}
	u := &store.User{ID: 1}

	req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/3/", nil)
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/addressbooks/3/", "/dav/addressbooks/3/alice.vcf")

	collection := ms.responseForHref(t, "/dav/addressbooks/3/")
	if token := collection.assertPropStatus(t, davQN("sync-token"), http.StatusOK).Value(); token == "" {
		t.Error("DAV:sync-token is empty")
	}
	collection.assertPropValue(t, qn(nsCalendarServer, "getctag"), http.StatusOK, "9")
	collection.assertSupportedReports(t,
		qn(nsCardDAV, "addressbook-multiget"),
		qn(nsCardDAV, "addressbook-query"),
		davQN("sync-collection"),
		davQN("expand-property"),
		davQN("acl-principal-prop-set"),
		davQN("principal-match"),
		davQN("principal-property-search"),
	)

	contact := ms.responseForHref(t, "/dav/addressbooks/3/alice.vcf")
	contact.assertPropValue(t, davQN("getcontenttype"), http.StatusOK, "text/vcard; charset=utf-8")
}

func TestPropfindAddressBooksRootListsCollections(t *testing.T) {
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			1: {ID: 1, UserID: 1, Name: "Personal"},
			2: {ID: 2, UserID: 1, Name: "Shared"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo}}
	u := &store.User{ID: 1}
	req := httptest.NewRequest("PROPFIND", "/dav/addressbooks", nil)
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), u))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	decodeMultistatus(t, rr).assertHrefs(t,
		"/dav/addressbooks/",
		"/dav/addressbooks/1/",
		"/dav/addressbooks/2/",
	)
}

func TestPropfindCardNamespaceMutationDoesNotMatchCardDAVProperty(t *testing.T) {
	h := &DavServer{}
	user := &store.User{ID: 1, PrimaryEmail: "test@example.com"}
	body := `<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav' OR '1'='1">
  <d:prop>
    <card:addressbook-home-set/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/principals/1/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207 for namespace mutation handled as DAV property mismatch, got %d: %s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "<card:addressbook-home-set>") {
		t.Fatalf("mutated CardDAV namespace must not satisfy addressbook-home-set, got %s", rr.Body.String())
	}
}

func TestPropfindAddressBookCollectionIncludesLockAndACLProperties(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Shared Contacts"},
		},
	}
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:book": {
				Token:          "opaquelocktoken:book",
				ResourcePath:   "/dav/addressbooks/5",
				UserID:         user.ID,
				LockScope:      "exclusive",
				LockType:       "write",
				Depth:          "0",
				TimeoutSeconds: 3600,
				ExpiresAt:      time.Now().Add(time.Hour),
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Locks: lockRepo, ACLEntries: aclRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:supportedlock/>
    <d:lockdiscovery/>
    <d:acl/>
    <d:supported-privilege-set/>
    <d:principal-collection-set/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected PROPFIND to succeed, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	for _, needle := range []string{"supportedlock", "lockdiscovery", "opaquelocktoken:book", "supported-privilege-set", "principal-collection-set", "/dav/principals/", "<d:acl>"} {
		if !strings.Contains(respBody, needle) {
			t.Fatalf("expected PROPFIND response to include %q, got %s", needle, respBody)
		}
	}
}

func TestPropfindAddressBookPropRequestReturnsOnlyRequestedProperties(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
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
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			"opaquelocktoken:alice": {
				Token:          "opaquelocktoken:alice",
				ResourcePath:   "/dav/addressbooks/5/alice",
				UserID:         user.ID,
				LockScope:      "exclusive",
				LockType:       "write",
				Depth:          "0",
				TimeoutSeconds: 3600,
				ExpiresAt:      time.Now().Add(time.Hour),
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/5/alice", PrincipalHref: "DAV:authenticated", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo, ACLEntries: aclRepo}}

	body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:getetag/>
  </d:prop>
</d:propfind>`
	req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/alice.vcf", strings.NewReader(body))
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	resp := decodeMultistatus(t, rr).responseForHref(t, "/dav/addressbooks/5/alice.vcf")
	resp.assertPropValue(t, davQN("getetag"), http.StatusOK, `"etag-alice"`)
	resp.assertPropstatNames(t, http.StatusOK, davQN("getetag"))
	resp.assertNoPropstatWithStatus(t, http.StatusNotFound)
}

func TestPropfindAddressDataRequestsRespectSelection(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: user.ID, Name: "Contacts"},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {
				AddressBookID: 5,
				UID:           "alice",
				ResourceName:  "alice",
				RawVCard:      buildVCard("3.0", "UID:alice", "FN:Alice Example", "EMAIL:alice@example.com"),
				ETag:          "etag-alice",
			},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

	t.Run("empty_address_data_is_report_only", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:address-data/>
  </d:prop>
</d:propfind>`
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/alice.vcf", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected PROPFIND to succeed, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, httpStatusNotFound) {
			t.Fatalf("expected address-data to be reported as unavailable through PROPFIND, got %s", respBody)
		}
		if strings.Contains(respBody, "FN:Alice Example") || strings.Contains(respBody, "EMAIL:alice@example.com") {
			t.Fatalf("PROPFIND must not expose address data, got %s", respBody)
		}
	})

	t.Run("selected_address_data_is_report_only", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    <card:address-data>
      <card:prop name="FN"/>
    </card:address-data>
  </d:prop>
</d:propfind>`
		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/alice.vcf", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected PROPFIND to succeed, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, httpStatusNotFound) {
			t.Fatalf("expected selected address-data to be unavailable through PROPFIND, got %s", respBody)
		}
		if strings.Contains(respBody, "FN:Alice Example") || strings.Contains(respBody, "EMAIL:alice@example.com") {
			t.Fatalf("PROPFIND must not expose selected address data, got %s", respBody)
		}
	})
}
