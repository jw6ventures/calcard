package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_GetAddressDataMediaType(t *testing.T) {
	t.Run("Section5_1_Section6_3_2_3_GetReturnsTextVCardAndStrongETag", func(t *testing.T) {
		vcard := buildVCard("3.0", "UID:alice", "FN:Alice Example", "EMAIL:alice@example.com")
		h := addressBookServer(0, map[string]*store.Contact{
			"5:alice": {AddressBookID: 5, UID: "alice", RawVCard: vcard, ETag: "etag-1"},
		})

		rr := serveDirectAs(h.Get, &store.User{ID: 1}, http.MethodGet, "/dav/addressbooks/5/alice.vcf", "", "")

		if rr.Code != http.StatusOK {
			t.Fatalf("GET on an address object resource must succeed with 200, got %d", rr.Code)
		}
		if rr.Header().Get("Content-Type") != "text/vcard" {
			t.Errorf("RFC 6352 Section 5.1: address object resources must be served as text/vcard, got %q", rr.Header().Get("Content-Type"))
		}
		if rr.Body.String() != vcard {
			t.Errorf("GET should return the stored vCard body verbatim, got %q", rr.Body.String())
		}
		assertStrongETag(t, rr.Header().Get("ETag"), "RFC 6352 Section 6.3.2.3: GET returns a strong ETag")
	})

	unconvertible := []struct {
		name    string
		uid     string
		version string
		etag    string
		accept  string
	}{
		{name: "Section5_1_1_1_GetRejectsUnsupportedAddressDataConversion", uid: "alice", version: "3.0", etag: "etag-1", accept: "application/json"},
		{name: "Section5_1_1_1_GetRejectsUnsupportedVCardVersionConversion", uid: "alice-v4", version: "4.0", etag: "etag-v4", accept: `text/vcard; version="2.1"`},
	}
	for _, tc := range unconvertible {
		t.Run(tc.name, func(t *testing.T) {
			h := addressBookServer(0, map[string]*store.Contact{
				"5:" + tc.uid: {AddressBookID: 5, UID: tc.uid, RawVCard: buildVCard(tc.version, "UID:"+tc.uid, "FN:Alice Example"), ETag: tc.etag},
			})

			rr := serveDirect(h.Get, &store.User{ID: 1}, newDAVRequest(http.MethodGet, "/dav/addressbooks/5/"+tc.uid+".vcf", nil, map[string]string{"Accept": tc.accept}))

			assertCardDAVPreconditionStatus(t, rr, http.StatusNotAcceptable, "supported-address-data-conversion")
		})
	}
}

func TestRFC6352_PutAddressDataMediaType(t *testing.T) {
	t.Run("Section6_3_2_1_RejectsUnsupportedMediaType", func(t *testing.T) {
		req := newDAVRequest(http.MethodPut, "/dav/addressbooks/5/alice.vcf", strings.NewReader(buildVCard("3.0", "UID:alice", "FN:Alice Example")),
			map[string]string{"Content-Type": "application/json"})

		rr := serveDirect(addressBookServer(0, nil).Put, &store.User{ID: 1}, req)

		if rr.Code == http.StatusCreated || rr.Code == http.StatusNoContent {
			t.Errorf("RFC 6352 Section 6.3.2.1: PUT with unsupported media type must fail with supported-address-data precondition, got %d", rr.Code)
		}
		assertCardDAVErrorBody(t, rr.Body.String(), "supported-address-data")
	})

	mediaTypes := []struct {
		name        string
		contentType string
		refused     bool
	}{
		{name: "accepted/the advertised type", contentType: "text/vcard"},
		{name: "accepted/with a charset parameter", contentType: "text/vcard; charset=utf-8"},
		{name: "accepted/an advertised version", contentType: "text/vcard; version=3.0"},
		{name: "accepted/the other advertised one", contentType: "text/vcard; version=4.0"},
		{name: "accepted/case-insensitive type", contentType: "TEXT/VCard"},
		{name: "refused/an unadvertised version", contentType: "text/vcard; version=2.1", refused: true},
		{name: "refused/a longer type sharing the prefix", contentType: "text/vcardjunk", refused: true},
		{name: "refused/the legacy directory type", contentType: "text/directory", refused: true},
		{name: "refused/calendar data", contentType: "text/calendar", refused: true},
		{name: "refused/an unparseable header", contentType: "text/vcard;;", refused: true},
	}
	card := buildVCard("3.0", "UID:media-type", "FN:Media Type")
	t.Run("Section6_3_2_1_MediaTypeMatchesTheAdvertisedAddressData", func(t *testing.T) {
		for _, tc := range mediaTypes {
			t.Run(tc.name, func(t *testing.T) {
				req := newDAVRequest(http.MethodPut, "/dav/addressbooks/5/media-type.vcf", strings.NewReader(card), map[string]string{"Content-Type": tc.contentType})
				rr := serveDirect(addressBookServer(0, nil).Put, &store.User{ID: 1}, req)
				if tc.refused {
					assertCardDAVPreconditionStatus(t, rr, http.StatusUnsupportedMediaType, "supported-address-data")
					return
				}
				if rr.Code != http.StatusCreated {
					t.Errorf("PUT with Content-Type %q = %d, want 201; body: %s", tc.contentType, rr.Code, rr.Body.String())
				}
			})
		}
	})
}
