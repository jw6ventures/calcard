package dav

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// ---------------------------------------------------------------------------
// Sync-collection REPORT on address book
// ---------------------------------------------------------------------------

func TestRFC6352_SyncCollectionOnAddressBook(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "test@example.com"}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 3},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-alice", LastModified: now},
		},
	}
	deletedRepo := &fakeDeletedResourceRepo{}
	contactRepo.tombstones = deletedRepo
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, DeletedResources: deletedRepo}}

	t.Run("Section8_2_InitialSyncReturnsAllContacts", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<D:sync-collection xmlns:D="DAV:" xmlns:A="urn:ietf:params:xml:ns:carddav">
  <D:sync-token/>
  <D:prop>
    <D:getetag/>
    <A:address-data/>
  </D:prop>
</D:sync-collection>`
		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6578: sync-collection on address book MUST return 207, got %d: %s", rr.Code, rr.Body.String())
		}
		responseBody := rr.Body.String()
		if !strings.Contains(responseBody, "alice") {
			t.Errorf("expected sync-collection to include alice contact, got: %s", responseBody)
		}
		if !strings.Contains(responseBody, "sync-token") {
			t.Errorf("expected sync-collection response to include sync-token, got: %s", responseBody)
		}
	})
}

// ---------------------------------------------------------------------------
// Incremental sync-collection (RFC 6578 Section 3)
// ---------------------------------------------------------------------------

func TestRFC6352_IncrementalSyncCollection(t *testing.T) {
	user := &store.User{ID: 1, PrimaryEmail: "test@example.com"}
	baseTime := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	laterTime := baseTime.Add(time.Hour)

	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: laterTime, CTag: 3},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-alice", LastModified: baseTime},
			"5:bob":   {AddressBookID: 5, UID: "bob", ResourceName: "bob", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-bob", LastModified: laterTime},
		},
	}
	deletedRepo := &fakeDeletedResourceRepo{
		deleted: []store.DeletedResource{
			{ResourceType: "contact", CollectionID: 5, UID: "carol", ResourceName: "carol", DeletedAt: laterTime},
		},
	}
	contactRepo.tombstones = deletedRepo
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, DeletedResources: deletedRepo}}

	t.Run("IncrementalSyncReturnsOnlyChangedAndDeleted", func(t *testing.T) {
		// Build a sync-token that represents a point in time before bob was modified and carol was deleted,
		// but after alice was created.
		syncToken := buildSyncToken("card", 5, baseTime)
		body := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>
<D:sync-collection xmlns:D="DAV:" xmlns:A="urn:ietf:params:xml:ns:carddav">
  <D:sync-token>%s</D:sync-token>
  <D:prop>
    <D:getetag/>
    <A:address-data/>
  </D:prop>
</D:sync-collection>`, syncToken)

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("RFC 6578 Section 3: incremental sync-collection MUST return 207, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()

		// Bob was modified after baseTime, so should appear
		if !strings.Contains(respBody, "bob") {
			t.Errorf("RFC 6578 Section 3: incremental sync should include resources modified since the sync-token, missing bob: %s", respBody)
		}

		// Alice was NOT modified after baseTime, so should NOT appear as a resource response
		// (She might appear in the collection response, but not as a separate resource with an etag)
		if strings.Contains(respBody, "alice.vcf") {
			t.Errorf("RFC 6578 Section 3: incremental sync should NOT include unchanged resources, but found alice: %s", respBody)
		}

		// Carol was deleted after baseTime, so should appear as a 404 response
		if !strings.Contains(respBody, "carol") {
			t.Errorf("RFC 6578 Section 3: incremental sync should include deleted resources, missing carol: %s", respBody)
		}
		if !strings.Contains(respBody, "404") {
			t.Errorf("RFC 6578 Section 3: deleted resources must be reported with 404 status, got: %s", respBody)
		}

		// Must include a new sync-token for the next sync
		if !strings.Contains(respBody, "sync-token") {
			t.Errorf("RFC 6578 Section 3: sync-collection response must include a new sync-token, got: %s", respBody)
		}
	})
}
