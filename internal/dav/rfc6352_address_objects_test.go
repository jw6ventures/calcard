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

func TestRFC6352_AddressObjectResources(t *testing.T) {
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
		},
	}
	user := &store.User{ID: 1}

	t.Run("Section6_3_2_PutCreatesNewResourceOnUnmappedURI", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		vcard := buildVCard("3.0",
			"UID:alice",
			"FN:Alice Example",
			"EMAIL:alice@example.com",
		)
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(vcard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusCreated {
			t.Errorf("RFC 6352 Section 6.3.2: PUT to an unmapped URI must create a new address object resource with 201, got %d", rr.Code)
		}
	})

	t.Run("Section6_3_2_IfNoneMatchStarCreatesNewResource", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		vcard := buildVCard("3.0", "UID:new-uid", "FN:New Contact")
		req := newAddressBookPutRequest("/dav/addressbooks/5/new.vcf", strings.NewReader(vcard))
		req.Header.Set("If-None-Match", "*")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusCreated {
			t.Errorf("RFC 6352 Section 6.3.2: PUT with If-None-Match:* should create a new resource with 201, got %d", rr.Code)
		}
	})

	t.Run("Section6_3_2_IfNoneMatchStarFailsOnExistingResource", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "old"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Updated")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(vcard))
		req.Header.Set("If-None-Match", "*")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusPreconditionFailed {
			t.Errorf("RFC 6352 Section 6.3.2: PUT with If-None-Match:* against an existing resource must return 412, got %d", rr.Code)
		}
	})

	t.Run("Section6_3_2_IfMatchRequiresMatchingETag", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "correct-etag"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Updated")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(vcard))
		req.Header.Set("If-Match", `"wrong-etag"`)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusPreconditionFailed {
			t.Errorf("RFC 6352 Section 6.3.2: PUT with a mismatched If-Match must return 412, got %d", rr.Code)
		}
	})

	t.Run("Section6_3_2_Section6_3_2_3_IfMatchSuccessReturnsStrongETag", func(t *testing.T) {
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "old-etag"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Updated", "EMAIL:alice@example.com")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(vcard))
		req.Header.Set("If-Match", `"old-etag"`)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("RFC 6352 Section 6.3.2: PUT with a matching If-Match should update the resource with 204, got %d", rr.Code)
		}
		etag := rr.Header().Get("ETag")
		if etag == "" {
			t.Error("RFC 6352 Section 6.3.2.3: successful PUT should return an ETag when octet-equivalent data is stored")
		}
		if !strings.HasPrefix(etag, `"`) || !strings.HasSuffix(etag, `"`) {
			t.Errorf("RFC 6352 Section 6.3.2.3: ETag must be strong/quoted, got %q", etag)
		}
	})

	t.Run("Section5_1_Section6_3_2_3_GetReturnsTextVCardAndStrongETag", func(t *testing.T) {
		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Example", "EMAIL:alice@example.com")
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: vcard, ETag: "etag-1"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Get(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("GET on an address object resource must succeed with 200, got %d", rr.Code)
		}
		if rr.Header().Get("Content-Type") != "text/vcard" {
			t.Errorf("RFC 6352 Section 5.1: address object resources must be served as text/vcard, got %q", rr.Header().Get("Content-Type"))
		}
		etag := rr.Header().Get("ETag")
		if etag == "" {
			t.Error("RFC 6352 Section 6.3.2.3: GET must return an ETag header")
		}
		if !strings.HasPrefix(etag, `"`) || !strings.HasSuffix(etag, `"`) {
			t.Errorf("RFC 6352 Section 6.3.2.3: GET ETag must be strong/quoted, got %q", etag)
		}
		if rr.Body.String() != vcard {
			t.Errorf("GET should return the stored vCard body verbatim, got %q", rr.Body.String())
		}
	})

	t.Run("Section5_1_1_1_GetRejectsUnsupportedAddressDataConversion", func(t *testing.T) {
		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Example")
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: vcard, ETag: "etag-1"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice.vcf", nil)
		req.Header.Set("Accept", "application/json")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Get(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusNotAcceptable, "supported-address-data-conversion")
	})

	t.Run("Section5_1_1_1_GetRejectsUnsupportedVCardVersionConversion", func(t *testing.T) {
		vcard := buildVCard("4.0", "UID:alice-v4", "FN:Alice Example")
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice-v4": {AddressBookID: 5, UID: "alice-v4", RawVCard: vcard, ETag: "etag-v4"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice-v4.vcf", nil)
		req.Header.Set("Accept", `text/vcard; version="2.1"`)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Get(rr, req)

		if rr.Code != http.StatusNotAcceptable {
			t.Fatalf("RFC 6352 Section 5.1.1.1: GET must fail when the requested vCard version would require unsupported conversion, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "supported-address-data-conversion")
	})

	t.Run("Section6_3_2_1_RejectsUnsupportedMediaType", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Example")
		req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/5/alice.vcf", strings.NewReader(vcard))
		req.Header.Set("Content-Type", "application/json")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code == http.StatusCreated || rr.Code == http.StatusNoContent {
			t.Errorf("RFC 6352 Section 6.3.2.1: PUT with unsupported media type must fail with supported-address-data precondition, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "supported-address-data")
	})

	t.Run("Section6_3_2_1_MediaTypeMatchesTheAdvertisedAddressData", func(t *testing.T) {
		accepted := map[string]string{
			"the advertised type":      "text/vcard",
			"with a charset parameter": "text/vcard; charset=utf-8",
			"an advertised version":    "text/vcard; version=3.0",
			"the other advertised one": "text/vcard; version=4.0",
			"case-insensitive type":    "TEXT/VCard",
		}
		refused := map[string]string{
			"an unadvertised version":          "text/vcard; version=2.1",
			"a longer type sharing the prefix": "text/vcardjunk",
			"the legacy directory type":        "text/directory",
			"calendar data":                    "text/calendar",
			"an unparseable header":            "text/vcard;;",
		}
		vcard := buildVCard("3.0", "UID:media-type", "FN:Media Type")

		for name, contentType := range accepted {
			t.Run("accepted/"+name, func(t *testing.T) {
				h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: map[string]*store.Contact{}}}}
				req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/5/media-type.vcf", strings.NewReader(vcard))
				req.Header.Set("Content-Type", contentType)
				req = req.WithContext(auth.WithUser(req.Context(), user))
				rr := httptest.NewRecorder()

				h.Put(rr, req)

				if rr.Code != http.StatusCreated {
					t.Errorf("PUT with Content-Type %q = %d, want 201; body: %s", contentType, rr.Code, rr.Body.String())
				}
			})
		}

		for name, contentType := range refused {
			t.Run("refused/"+name, func(t *testing.T) {
				h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: map[string]*store.Contact{}}}}
				req := httptest.NewRequest(http.MethodPut, "/dav/addressbooks/5/media-type.vcf", strings.NewReader(vcard))
				req.Header.Set("Content-Type", contentType)
				req = req.WithContext(auth.WithUser(req.Context(), user))
				rr := httptest.NewRecorder()

				h.Put(rr, req)

				assertCardDAVPreconditionStatus(t, rr, http.StatusUnsupportedMediaType, "supported-address-data")
			})
		}
	})

	t.Run("Section6_3_2_1_RejectsInvalidVCardData", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader("NOT A VCARD"))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Errorf("RFC 6352 Section 6.3.2.1: invalid vCard data must be rejected with 400, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "valid-address-data")
	})

	t.Run("Section5_1_RejectsVCardWithoutUID", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		card := buildVCard("3.0", "FN:Alice Example")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(card))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("RFC 6352 Section 5.1: vCards without UID must be rejected, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "valid-address-data")
	})

	t.Run("Section6_3_2_1_RejectsVCardWithoutVersion", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		card := "BEGIN:VCARD\r\nUID:alice\r\nFN:Alice Example\r\nEND:VCARD\r\n"
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(card))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("RFC 6352 Section 6.3.2.1: vCards without VERSION must be rejected, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "valid-address-data")
	})

	t.Run("Section6_3_2_1_RejectsUnsupportedVCardVersion", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		card := buildVCard("2.1", "UID:alice", "FN:Alice Example")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(card))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("RFC 6352 Section 6.3.2.1: unsupported vCard versions must be rejected, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "valid-address-data")
	})

	t.Run("Section6_3_2_1_RejectsVCardWithoutFN", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		card := buildVCard("3.0", "UID:alice")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(card))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusBadRequest {
			t.Fatalf("RFC 6352 Section 6.3.2.1: vCards without FN must be rejected, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "valid-address-data")
	})

	t.Run("Section6_3_2_1_AcceptsValidFNMutations", func(t *testing.T) {
		tests := []struct {
			name string
			card string
			path string
		}{
			{
				name: "language parameter",
				card: buildVCard("3.0", "UID:alice-fn-lang", "FN;LANGUAGE=en:Alice Example"),
				path: "/dav/addressbooks/5/alice-fn-lang.vcf",
			},
			{
				name: "non-standard parameter",
				card: buildVCard("3.0", "UID:alice-fn-x", "FN;X-ABC-LABEL=preferred:Alice Example"),
				path: "/dav/addressbooks/5/alice-fn-x.vcf",
			},
			{
				name: "grouped property",
				card: buildVCard("3.0", "UID:alice-fn-group", "item1.FN:Alice Example"),
				path: "/dav/addressbooks/5/alice-fn-group.vcf",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
				h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

				req := newAddressBookPutRequest(tc.path, strings.NewReader(tc.card))
				req = req.WithContext(auth.WithUser(req.Context(), user))
				rr := httptest.NewRecorder()

				h.Put(rr, req)

				if rr.Code != http.StatusCreated && rr.Code != http.StatusNoContent {
					t.Fatalf("RFC 6350 contentline syntax allows this FN mutation, got %d: %s", rr.Code, rr.Body.String())
				}
			})
		}
	})

	t.Run("Section5_1_AddressObjectContainsSingleVCardComponentOnly", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		doubleVCard := buildVCard("3.0", "UID:first", "FN:First") + buildVCard("3.0", "UID:second", "FN:Second")
		req := newAddressBookPutRequest("/dav/addressbooks/5/double.vcf", strings.NewReader(doubleVCard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusBadRequest, "valid-address-data")
	})

	t.Run("Section3_ServerShouldSupportVCard4", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		vcard := buildVCard("4.0", "UID:alice-v4", "FN:Alice Example")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice-v4.vcf", strings.NewReader(vcard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusCreated && rr.Code != http.StatusNoContent {
			t.Errorf("RFC 6352 Section 3: CardDAV servers SHOULD support vCard 4.0 address object resources, got %d", rr.Code)
		}
	})

	t.Run("Section6_3_2_2_AcceptsNonStandardXProperties", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		vcard := buildVCard("3.0",
			"UID:alice-x",
			"FN:Alice Example",
			"X-ABC-CUSTOM:custom-value",
		)
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice-x.vcf", strings.NewReader(vcard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusCreated && rr.Code != http.StatusNoContent {
			t.Fatalf("RFC 6352 Section 6.3.2.2: PUT with X- properties should succeed, got %d", rr.Code)
		}

		getReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice-x.vcf", nil)
		getReq = getReq.WithContext(auth.WithUser(getReq.Context(), user))
		getRR := httptest.NewRecorder()
		h.Get(getRR, getReq)

		if !strings.Contains(getRR.Body.String(), "X-ABC-CUSTOM:custom-value") {
			t.Errorf("RFC 6352 Section 6.3.2.2: non-standard X- properties must be preserved, got %s", getRR.Body.String())
		}
	})

	t.Run("Section6_3_2_2_AcceptsNonStandardParameters", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		vcard := buildVCard("3.0",
			"UID:alice-param",
			"FN:Alice Example",
			"EMAIL;X-ABC-TYPE=custom:alice@example.com",
		)
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice-param.vcf", strings.NewReader(vcard))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusCreated && rr.Code != http.StatusNoContent {
			t.Fatalf("RFC 6352 Section 6.3.2.2: PUT with non-standard parameters should succeed, got %d", rr.Code)
		}

		getReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/alice-param.vcf", nil)
		getReq = getReq.WithContext(auth.WithUser(getReq.Context(), user))
		getRR := httptest.NewRecorder()
		h.Get(getRR, getReq)

		if !strings.Contains(getRR.Body.String(), "EMAIL;X-ABC-TYPE=custom:alice@example.com") {
			t.Errorf("RFC 6352 Section 6.3.2.2: non-standard vCard parameters must be preserved, got %s", getRR.Body.String())
		}
	})

	t.Run("Section5_1_Section6_3_2_1_DuplicateUIDAcrossResourcesRejected", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		first := buildVCard("3.0", "UID:shared-uid", "FN:First Contact")
		req := newAddressBookPutRequest("/dav/addressbooks/5/first.vcf", strings.NewReader(first))
		req.Header.Set("If-None-Match", "*")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Put(rr, req)
		if rr.Code != http.StatusCreated {
			t.Fatalf("initial PUT should succeed, got %d", rr.Code)
		}

		second := buildVCard("3.0", "UID:shared-uid", "FN:Second Contact")
		req = newAddressBookPutRequest("/dav/addressbooks/5/second.vcf", strings.NewReader(second))
		req.Header.Set("If-None-Match", "*")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()
		h.Put(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusConflict, "no-uid-conflict")
	})

	t.Run("Section6_3_2_1_ChangingUIDOfExistingResourceRejected", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		initial := buildVCard("3.0", "UID:alice", "FN:Alice Example")
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(initial))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Put(rr, req)
		if rr.Code != http.StatusCreated {
			t.Fatalf("initial PUT should succeed, got %d", rr.Code)
		}
		etag := rr.Header().Get("ETag")
		if etag == "" {
			t.Fatalf("initial PUT should return ETag")
		}

		updated := buildVCard("3.0", "UID:different-uid", "FN:Alice Example")
		req = newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(updated))
		req.Header.Set("If-Match", etag)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr = httptest.NewRecorder()
		h.Put(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusConflict, "no-uid-conflict")
	})

	t.Run("Section5_1_Section6_3_2_1_ResourceHrefsPreserveDestinationNames", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		first := buildVCard("3.0", "UID:shared-uid", "FN:First Contact")
		req := newAddressBookPutRequest("/dav/addressbooks/5/first.vcf", strings.NewReader(first))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Put(rr, req)
		if rr.Code != http.StatusCreated {
			t.Fatalf("initial PUT should succeed, got %d", rr.Code)
		}

		getReq := httptest.NewRequest(http.MethodGet, "/dav/addressbooks/5/first.vcf", nil)
		getReq = getReq.WithContext(auth.WithUser(getReq.Context(), user))
		getRR := httptest.NewRecorder()
		h.Get(getRR, getReq)
		if getRR.Code != http.StatusOK || !strings.Contains(getRR.Body.String(), "UID:shared-uid") {
			t.Fatalf("RFC 6352 Section 5.1: address objects must remain retrievable at their request URI, got %d with %q", getRR.Code, getRR.Body.String())
		}

		propfindBody := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:getetag/>
  </d:prop>
</d:propfind>`
		propfindReq := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/first.vcf", strings.NewReader(propfindBody))
		propfindReq.Header.Set("Depth", "0")
		propfindReq = propfindReq.WithContext(auth.WithUser(propfindReq.Context(), user))
		propfindRR := httptest.NewRecorder()
		h.Propfind(propfindRR, propfindReq)
		if !strings.Contains(propfindRR.Body.String(), "/dav/addressbooks/5/first.vcf") {
			t.Fatalf("RFC 6352 Section 6.3.2.3: PROPFIND responses must use the stored resource href, got %s", propfindRR.Body.String())
		}

		queryBody := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop>
    <D:getetag/>
  </D:prop>
  <card:filter>
    <card:prop-filter name="UID">
      <card:text-match collation="i;unicode-casemap" match-type="equals">shared-uid</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`
		queryReq := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(queryBody))
		queryReq.Header.Set("Depth", "1")
		queryReq = queryReq.WithContext(auth.WithUser(queryReq.Context(), user))
		queryRR := httptest.NewRecorder()
		h.Report(queryRR, queryReq)
		if !strings.Contains(queryRR.Body.String(), "/dav/addressbooks/5/first.vcf") || strings.Contains(queryRR.Body.String(), "/dav/addressbooks/5/shared-uid.vcf") {
			t.Fatalf("RFC 6352 Section 8.6: query responses must preserve the destination resource name, got %s", queryRR.Body.String())
		}

		multigetBody := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:href>/dav/addressbooks/5/first.vcf</D:href>
</card:addressbook-multiget>`
		multigetReq := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(multigetBody))
		multigetReq.Header.Set("Depth", "0")
		multigetReq = multigetReq.WithContext(auth.WithUser(multigetReq.Context(), user))
		multigetRR := httptest.NewRecorder()
		h.Report(multigetRR, multigetReq)
		if !strings.Contains(multigetRR.Body.String(), "/dav/addressbooks/5/first.vcf") || strings.Contains(multigetRR.Body.String(), "404 Not Found") {
			t.Fatalf("RFC 6352 Section 8.7: multiget must resolve the requested href rather than UID-derived names, got %s", multigetRR.Body.String())
		}

		deleteReq := httptest.NewRequest(http.MethodDelete, "/dav/addressbooks/5/first.vcf", nil)
		deleteReq = deleteReq.WithContext(auth.WithUser(deleteReq.Context(), user))
		deleteRR := httptest.NewRecorder()
		h.Delete(deleteRR, deleteReq)
		if deleteRR.Code != http.StatusNoContent {
			t.Fatalf("RFC 6352 Section 6.3.2.1: DELETE must operate on the original resource href, got %d", deleteRR.Code)
		}
	})

	t.Run("Section6_3_2_1_COPYPreservesUIDAndUsesDestinationResourceName", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Source"},
				6: {ID: 6, UserID: 1, Name: "Destination"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:shared-uid": {AddressBookID: 5, UID: "shared-uid", ResourceName: "first", RawVCard: buildVCard("3.0", "UID:shared-uid", "FN:First Contact"), ETag: "etag-1"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest("COPY", "/dav/addressbooks/5/first.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
		req.Header.Set("Overwrite", "F")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("RFC 6352 Section 6.3.2.1: COPY to a new destination href should succeed, got %d", rr.Code)
		}
		copied, _ := contactRepo.GetByResourceName(req.Context(), 6, "renamed")
		if copied == nil || copied.UID != "shared-uid" {
			t.Fatalf("RFC 6352 Section 6.3.2.1: COPY must preserve UID while binding the destination resource name, got %#v", copied)
		}
	})

	t.Run("Section6_3_2_1_COPYRejectsDestinationUIDConflicts", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Source"},
				6: {ID: 6, UserID: 1, Name: "Destination"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:shared-uid": {AddressBookID: 5, UID: "shared-uid", ResourceName: "first", RawVCard: buildVCard("3.0", "UID:shared-uid", "FN:First Contact"), ETag: "etag-1"},
				"6:shared-uid": {AddressBookID: 6, UID: "shared-uid", ResourceName: "existing", RawVCard: buildVCard("3.0", "UID:shared-uid", "FN:Existing Contact"), ETag: "etag-2"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest("COPY", "/dav/addressbooks/5/first.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
		req.Header.Set("Overwrite", "F")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		assertCardDAVPreconditionStatus(t, rr, http.StatusConflict, "no-uid-conflict")
	})

	t.Run("Section6_3_2_1_MOVEPreservesUIDAndUsesDestinationResourceName", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Source"},
				6: {ID: 6, UserID: 1, Name: "Destination"},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:shared-uid": {AddressBookID: 5, UID: "shared-uid", ResourceName: "first", RawVCard: buildVCard("3.0", "UID:shared-uid", "FN:First Contact"), ETag: "etag-1"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest("MOVE", "/dav/addressbooks/5/first.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
		req.Header.Set("Overwrite", "F")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("RFC 6352 Section 6.3.2.1: MOVE to a new destination href should succeed, got %d", rr.Code)
		}
		moved, _ := contactRepo.GetByResourceName(req.Context(), 6, "renamed")
		if moved == nil || moved.UID != "shared-uid" {
			t.Fatalf("RFC 6352 Section 6.3.2.1: MOVE must preserve UID while rebinding to the destination resource name, got %#v", moved)
		}
		source, _ := contactRepo.GetByResourceName(req.Context(), 5, "first")
		if source != nil {
			t.Fatalf("RFC 6352 Section 6.3.2.1: MOVE must remove the source href, got %#v", source)
		}
	})

	t.Run("Section6_3_2_1_RejectsResourcesExceedingMaxResourceSize", func(t *testing.T) {
		contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		oversized := buildVCard("3.0", "UID:alice", "FN:"+strings.Repeat("A", int(maxDAVBodyBytes)))
		req := newAddressBookPutRequest("/dav/addressbooks/5/alice.vcf", strings.NewReader(oversized))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Put(rr, req)

		if rr.Code != http.StatusRequestEntityTooLarge && rr.Code != http.StatusForbidden {
			t.Errorf("RFC 6352 Section 6.3.2.1: PUT exceeding max-resource-size must return 413 or 403, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "max-resource-size")
	})

	t.Run("Section6_3_2_1_COPYRejectsResourcesExceedingMaxResourceSize", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Source"},
				6: {ID: 6, UserID: 1, Name: "Destination"},
			},
		}
		oversized := buildVCard("3.0", "UID:shared-uid", "FN:"+strings.Repeat("A", int(maxDAVBodyBytes)))
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:shared-uid": {AddressBookID: 5, UID: "shared-uid", ResourceName: "first", RawVCard: oversized, ETag: "etag-1"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest("COPY", "/dav/addressbooks/5/first.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Copy(rr, req)

		if rr.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("RFC 6352 Section 6.3.2.1: COPY exceeding max-resource-size must return 413, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "max-resource-size")
	})

	t.Run("Section6_3_2_1_MOVERejectsResourcesExceedingMaxResourceSize", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Source"},
				6: {ID: 6, UserID: 1, Name: "Destination"},
			},
		}
		oversized := buildVCard("3.0", "UID:shared-uid", "FN:"+strings.Repeat("A", int(maxDAVBodyBytes)))
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:shared-uid": {AddressBookID: 5, UID: "shared-uid", ResourceName: "first", RawVCard: oversized, ETag: "etag-1"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		req := httptest.NewRequest("MOVE", "/dav/addressbooks/5/first.vcf", nil)
		req.Header.Set("Destination", "https://example.com/dav/addressbooks/6/renamed.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Move(rr, req)

		if rr.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("RFC 6352 Section 6.3.2.1: MOVE exceeding max-resource-size must return 413, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "max-resource-size")
	})

	t.Run("Section6_3_2_3_ObjectResourcePropfindExposesGetETagContentTypeAndReports", func(t *testing.T) {
		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Example", "EMAIL:alice@example.com")
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: vcard, ETag: "etag-1"},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo}}

		body := `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:getetag/>
    <d:getcontenttype/>
    <d:supported-report-set/>
  </d:prop>
</d:propfind>`

		req := httptest.NewRequest("PROPFIND", "/dav/addressbooks/5/alice.vcf", strings.NewReader(body))
		req.Header.Set("Depth", "0")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()

		h.Propfind(rr, req)

		respBody := rr.Body.String()
		if !strings.Contains(respBody, "/dav/addressbooks/5/alice.vcf") {
			t.Errorf("RFC 6352 Sections 6.3.2.3 and 8: PROPFIND on an address object resource should respond for the resource itself, got %s", respBody)
		}
		if !strings.Contains(respBody, "getetag") {
			t.Errorf("RFC 6352 Section 6.3.2.3: DAV:getetag must be defined on address object resources, got %s", respBody)
		}
		if !strings.Contains(respBody, "text/vcard") {
			t.Errorf("RFC 6352 Section 5.1: address object resources should expose text/vcard content type, got %s", respBody)
		}
		for _, reportName := range []string{"addressbook-query", "addressbook-multiget", "expand-property"} {
			if !strings.Contains(respBody, reportName) {
				t.Errorf("RFC 6352 Section 8: address object resources must advertise %s support, got %s", reportName, respBody)
			}
		}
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

// ---------------------------------------------------------------------------
// COPY/MOVE cross-collection integration (RFC 4918 Sections 9.8/9.9)
// ---------------------------------------------------------------------------

func TestRFC6352_CopyMoveIntegration(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()
	aliceVCard := buildVCard("3.0", "UID:alice", "FN:Alice")

	t.Run("CopyContactToAnotherAddressBook", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Personal", UpdatedAt: now},
				6: {ID: 6, UserID: 1, Name: "Work", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: aliceVCard, ETag: "etag-a", LastModified: now},
			},
		}
		lockRepo := &fakeLockRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

		req := httptest.NewRequest("COPY", "/dav/addressbooks/5/alice.vcf", nil)
		req.Header.Set("Destination", "/dav/addressbooks/6/alice.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("RFC 4918 Section 9.8: COPY to a new resource MUST return 201, got %d: %s", rr.Code, rr.Body.String())
		}
		// Verify original still exists
		orig, _ := contactRepo.GetByResourceName(context.Background(), 5, "alice")
		if orig == nil {
			t.Error("RFC 4918 Section 9.8: COPY must not remove the source resource")
		}
		// Verify copy exists
		copied, _ := contactRepo.GetByResourceName(context.Background(), 6, "alice")
		if copied == nil {
			t.Error("RFC 4918 Section 9.8: COPY must create the destination resource")
		}
	})

	t.Run("MoveContactToAnotherAddressBook", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Personal", UpdatedAt: now},
				6: {ID: 6, UserID: 1, Name: "Work", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:bob": {AddressBookID: 5, UID: "bob", ResourceName: "bob", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "etag-b", LastModified: now},
			},
		}
		lockRepo := &fakeLockRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

		req := httptest.NewRequest("MOVE", "/dav/addressbooks/5/bob.vcf", nil)
		req.Header.Set("Destination", "/dav/addressbooks/6/bob.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("RFC 4918 Section 9.9: MOVE to a new resource MUST return 201, got %d: %s", rr.Code, rr.Body.String())
		}
		// Verify source is removed
		orig, _ := contactRepo.GetByResourceName(context.Background(), 5, "bob")
		if orig != nil {
			t.Error("RFC 4918 Section 9.9: MOVE must remove the source resource")
		}
		// Verify destination exists
		moved, _ := contactRepo.GetByResourceName(context.Background(), 6, "bob")
		if moved == nil {
			t.Error("RFC 4918 Section 9.9: MOVE must create the destination resource")
		}
	})

	t.Run("CopyOverwriteFalseFailsIfDestExists", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Personal", UpdatedAt: now},
				6: {ID: 6, UserID: 1, Name: "Work", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: aliceVCard, ETag: "etag-a", LastModified: now},
				"6:alice": {AddressBookID: 6, UID: "alice", ResourceName: "alice", RawVCard: aliceVCard, ETag: "etag-a2", LastModified: now},
			},
		}
		lockRepo := &fakeLockRepo{}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

		req := httptest.NewRequest("COPY", "/dav/addressbooks/5/alice.vcf", nil)
		req.Header.Set("Destination", "/dav/addressbooks/6/alice.vcf")
		req.Header.Set("Overwrite", "F")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Copy(rr, req)

		if rr.Code != http.StatusPreconditionFailed {
			t.Fatalf("RFC 4918 Section 9.8: COPY with Overwrite:F to existing resource MUST return 412, got %d", rr.Code)
		}
	})

	t.Run("MoveLockedSourceReturns423", func(t *testing.T) {
		bookRepo := &fakeAddressBookRepo{
			books: map[int64]*store.AddressBook{
				5: {ID: 5, UserID: 1, Name: "Personal", UpdatedAt: now},
				6: {ID: 6, UserID: 1, Name: "Work", UpdatedAt: now},
			},
		}
		contactRepo := &fakeContactRepo{
			contacts: map[string]*store.Contact{
				"5:carol": {AddressBookID: 5, UID: "carol", ResourceName: "carol", RawVCard: buildVCard("3.0", "UID:carol", "FN:Carol"), ETag: "etag-c", LastModified: now},
			},
		}
		lockRepo := &fakeLockRepo{
			locks: map[string]*store.Lock{
				"tok-src": {Token: "tok-src", ResourcePath: "/dav/addressbooks/5/carol", UserID: 1, LockScope: "exclusive", Depth: "0", ExpiresAt: time.Now().Add(time.Hour)},
			},
		}
		h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}

		req := httptest.NewRequest("MOVE", "/dav/addressbooks/5/carol.vcf", nil)
		req.Header.Set("Destination", "/dav/addressbooks/6/carol.vcf")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Move(rr, req)

		if rr.Code != http.StatusLocked {
			t.Fatalf("RFC 4918 Section 9.9: MOVE on a locked source without lock token MUST return 423, got %d", rr.Code)
		}
	})
}
