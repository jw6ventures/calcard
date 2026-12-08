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

		h.ServeHTTP(rr, req)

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

// conditionalPutCase is one PUT, optionally onto an existing alice contact
// whose stored ETag is existingETag.
type conditionalPutCase struct {
	name           string
	existingETag   string // empty leaves the address book empty
	target         string
	card           string
	header         map[string]string
	wantStatus     int
	wantStrongETag bool
}

func (tc conditionalPutCase) check(t *testing.T) {
	t.Helper()
	var contacts map[string]*store.Contact
	if tc.existingETag != "" {
		contacts = map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: tc.existingETag},
		}
	}
	rr := putResource(addressBookServer(0, contacts), &store.User{ID: 1}, tc.target, tc.card, tc.header)
	if rr.Code != tc.wantStatus {
		t.Fatalf("RFC 6352 Section 6.3.2: PUT with %v got %d, want %d", tc.header, rr.Code, tc.wantStatus)
	}
	if tc.wantStrongETag {
		assertStrongETag(t, rr.Header().Get("ETag"), "RFC 6352 Section 6.3.2.3: a successful PUT storing octet-equivalent data returns a strong ETag")
	}
}

func TestRFC6352_ConditionalPut(t *testing.T) {
	cases := []conditionalPutCase{
		{
			name:       "Section6_3_2_PutCreatesNewResourceOnUnmappedURI",
			target:     "/dav/addressbooks/5/alice.vcf",
			card:       buildVCard("3.0", "UID:alice", "FN:Alice Example", "EMAIL:alice@example.com"),
			wantStatus: http.StatusCreated,
		},
		{
			name:       "Section6_3_2_IfNoneMatchStarCreatesNewResource",
			target:     "/dav/addressbooks/5/new.vcf",
			card:       buildVCard("3.0", "UID:new-uid", "FN:New Contact"),
			header:     map[string]string{"If-None-Match": "*"},
			wantStatus: http.StatusCreated,
		},
		{
			name:         "Section6_3_2_IfNoneMatchStarFailsOnExistingResource",
			existingETag: "old",
			target:       "/dav/addressbooks/5/alice.vcf",
			card:         buildVCard("3.0", "UID:alice", "FN:Alice Updated"),
			header:       map[string]string{"If-None-Match": "*"},
			wantStatus:   http.StatusPreconditionFailed,
		},
		{
			name:         "Section6_3_2_IfMatchRequiresMatchingETag",
			existingETag: "correct-etag",
			target:       "/dav/addressbooks/5/alice.vcf",
			card:         buildVCard("3.0", "UID:alice", "FN:Alice Updated"),
			header:       map[string]string{"If-Match": `"wrong-etag"`},
			wantStatus:   http.StatusPreconditionFailed,
		},
		{
			name:           "Section6_3_2_Section6_3_2_3_IfMatchSuccessReturnsStrongETag",
			existingETag:   "old-etag",
			target:         "/dav/addressbooks/5/alice.vcf",
			card:           buildVCard("3.0", "UID:alice", "FN:Alice Updated", "EMAIL:alice@example.com"),
			header:         map[string]string{"If-Match": `"old-etag"`},
			wantStatus:     http.StatusNoContent,
			wantStrongETag: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, tc.check)
	}
}

func TestRFC6352_PutUIDPreconditions(t *testing.T) {
	t.Run("Section5_1_Section6_3_2_1_DuplicateUIDAcrossResourcesRejected", func(t *testing.T) {
		h := addressBookServer(0, nil)
		owner := &store.User{ID: 1}
		createOnly := map[string]string{"If-None-Match": "*"}
		mustPutCreated(t, h, owner, "/dav/addressbooks/5/first.vcf", buildVCard("3.0", "UID:shared-uid", "FN:First Contact"), createOnly)

		rr := putResource(h, owner, "/dav/addressbooks/5/second.vcf", buildVCard("3.0", "UID:shared-uid", "FN:Second Contact"), createOnly)

		assertCardDAVPreconditionStatus(t, rr, http.StatusConflict, "no-uid-conflict")
	})

	t.Run("Section6_3_2_1_ChangingUIDOfExistingResourceRejected", func(t *testing.T) {
		h := addressBookServer(0, nil)
		owner := &store.User{ID: 1}
		etag := mustPutCreated(t, h, owner, "/dav/addressbooks/5/alice.vcf", buildVCard("3.0", "UID:alice", "FN:Alice Example"), nil)
		if etag == "" {
			t.Fatalf("initial PUT should return ETag")
		}

		rr := putResource(h, owner, "/dav/addressbooks/5/alice.vcf", buildVCard("3.0", "UID:different-uid", "FN:Alice Example"), map[string]string{"If-Match": etag})

		assertCardDAVPreconditionStatus(t, rr, http.StatusConflict, "no-uid-conflict")
	})
}

func TestRFC6352_PutMaxResourceSize(t *testing.T) {
	t.Run("Section6_3_2_1_RejectsResourcesExceedingMaxResourceSize", func(t *testing.T) {
		oversized := buildVCard("3.0", "UID:alice", "FN:"+strings.Repeat("A", int(maxDAVBodyBytes)))

		rr := putResource(addressBookServer(0, nil), &store.User{ID: 1}, "/dav/addressbooks/5/alice.vcf", oversized, nil)

		if rr.Code != http.StatusRequestEntityTooLarge && rr.Code != http.StatusForbidden {
			t.Errorf("RFC 6352 Section 6.3.2.1: PUT exceeding max-resource-size must return 413 or 403, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "max-resource-size")
	})
}
