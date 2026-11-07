package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_UIDConflictIncludesHref(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}
	existingVCard := buildVCard("3.0", "UID:duplicate-uid", "FN:Existing Contact")
	contacts := map[string]*store.Contact{
		"5:duplicate-uid": {AddressBookID: 5, UID: "duplicate-uid", ResourceName: "existing", RawVCard: existingVCard, ETag: "etag-existing", LastModified: now},
	}
	h := &DavServer{
		store: &store.Store{
			AddressBooks:     bookRepo,
			Contacts:         &fakeContactRepo{contacts: contacts},
			Locks:            &fakeLockRepo{},
			DeletedResources: &fakeDeletedResourceRepo{},
		},
	}

	t.Run("Section6_3_2_1_NoUIDConflictIncludesHref", func(t *testing.T) {
		newVCard := buildVCard("3.0", "UID:duplicate-uid", "FN:New Contact Same UID")
		req := newAddressBookPutRequest("/dav/addressbooks/5/different-resource.vcf", strings.NewReader(newVCard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusConflict {
			t.Fatalf("RFC 6352 Section 6.3.2.1: duplicate UID should return 409, got %d: %s", rr.Code, rr.Body.String())
		}
		respBody := rr.Body.String()
		if !strings.Contains(respBody, "no-uid-conflict") {
			t.Errorf("RFC 6352 Section 6.3.2.1: error must contain no-uid-conflict element, got %s", respBody)
		}
		if !strings.Contains(respBody, "<D:href>") {
			t.Errorf("RFC 6352 Section 6.3.2.1: no-uid-conflict SHOULD include the href of the conflicting resource, got %s", respBody)
		}
		if !strings.Contains(respBody, "/dav/addressbooks/5/existing.vcf") {
			t.Errorf("RFC 6352 Section 6.3.2.1: href should point to the existing conflicting resource, got %s", respBody)
		}
	})
}
