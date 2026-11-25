package dav

import (
	"encoding/xml"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/store"
)

// storedContact is the card address book 5 of server h holds under uid, or
// nil.
func storedContact(h *DavServer, uid string) *store.Contact {
	return h.store.Contacts.(*fakeContactRepo).contacts["5:"+uid]
}

// RFC 6350 §3.1 makes UTF-8 the only charset of a vCard, and RFC 6352
// §6.3.2.1 refuses data that is not valid for text/vcard with
// CARDDAV:valid-address-data. PostgreSQL TEXT holds neither invalid UTF-8 nor
// a NUL, so these are refused before the store would fail on them.
func TestDAVVCardPutRefusesOctetsThatAreNotUTF8(t *testing.T) {
	tests := map[string]string{
		"Latin-1 octet in FN":  buildVCard("3.0", "UID:bad-octets", "FN:Ren\xe9"),
		"NUL in FN":            buildVCard("3.0", "UID:bad-octets", "FN:a\x00b"),
		"NUL in UID":           buildVCard("3.0", "UID:a\x00b", "FN:Nul UID"),
		"overlong encoding":    buildVCard("4.0", "UID:bad-octets", "FN:a\xc0\xafb"),
		"lone continuation":    buildVCard("4.0", "UID:bad-octets", "NOTE:a\x80b", "FN:Lone"),
		"invalid after unfold": buildVCard("4.0", "UID:bad-octets", "FN:Caf\xc3\r\n \xc3"),
	}
	for name, card := range tests {
		t.Run(name, func(t *testing.T) {
			h := addressBookServer(0, nil)
			rr := putVCardAs(h, &store.User{ID: 1}, "/dav/addressbooks/5/bad-octets.vcf", card, nil)
			assertCardDAVPreconditionStatus(t, rr, http.StatusBadRequest, "valid-address-data")
			if contacts := h.store.Contacts.(*fakeContactRepo).contacts; len(contacts) != 0 {
				t.Fatalf("refused card was stored: %v", contacts)
			}
		})
	}
}

// RFC 6350 §3.2 has a reader unfold a line so as to restore the sequence a
// fold split, so a fold between the octets of é is a valid card. Its folded
// octets are not UTF-8, so the server moves the fold to the boundary before
// the character and, having changed the octets, returns no strong ETag (RFC
// 6352 §6.3.2.3). A leading byte order mark is dropped the same way, as the
// calendar side drops it, so it is not replayed to every other client.
func TestDAVVCardPutNormalisesWhatTheStoreCannotKeepAsSent(t *testing.T) {
	tests := []struct {
		name, card, want string
	}{
		{"fold inside a character", buildVCard("3.0", "UID:normalised", "N:;Caf\xc3\r\n \xa9;;;", "FN:Caf\xc3\r\n \xa9"),
			buildVCard("3.0", "UID:normalised", "N:;Caf\r\n é;;;", "FN:Caf\r\n é")},
		{"byte order mark", "\xef\xbb\xbf" + buildVCard("4.0", "UID:normalised", "FN:Bom"),
			buildVCard("4.0", "UID:normalised", "FN:Bom")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := addressBookServer(0, nil)
			rr := putVCardAs(h, &store.User{ID: 1}, "/dav/addressbooks/5/normalised.vcf", tt.card, nil)
			if rr.Code != http.StatusCreated {
				t.Fatalf("PUT = %d, want 201; body: %s", rr.Code, rr.Body.String())
			}
			if etag := rr.Header().Get("ETag"); etag != "" {
				t.Errorf("PUT returned ETag %s for a card it changed", etag)
			}
			stored := storedContact(h, "normalised")
			if stored == nil || stored.RawVCard != tt.want || !utf8.ValidString(stored.RawVCard) {
				t.Fatalf("stored card = %+v, want body %q", stored, tt.want)
			}
			if stored.ETag == "" || strings.Contains(stored.ETag, `"`) {
				t.Errorf("stored ETag = %q, want the bare tag of the stored octets", stored.ETag)
			}
			get := serveDirect(h.Get, &store.User{ID: 1}, newDAVRequest(http.MethodGet, "/dav/addressbooks/5/normalised.vcf", nil, nil))
			if get.Code != http.StatusOK || get.Body.String() != tt.want {
				t.Errorf("GET = %d %q, want 200 with %q", get.Code, get.Body.String(), tt.want)
			}
		})
	}
}

// Deliberate deviation from RFC 6350 §3.3, whose VALUE-CHAR excludes C0
// controls: a card carrying one is stored as sent, as calendar data is, since
// refusing would lose the contact over an invisible character. RFC 6352 §10.4
// output stays well-formed because address-data is sanitised for XML.
func TestDAVVCardPutStoresControlCharactersAsSent(t *testing.T) {
	card := buildVCard("4.0", "UID:controls", "FN:a\x1bb", "NOTE:a\vb\fc")
	h := addressBookServer(0, nil)
	rr := putVCardAs(h, &store.User{ID: 1}, "/dav/addressbooks/5/controls.vcf", card, nil)
	if rr.Code != http.StatusCreated || rr.Header().Get("ETag") == "" {
		t.Fatalf("PUT = %d with ETag %q, want 201 with a strong ETag; body: %s", rr.Code, rr.Header().Get("ETag"), rr.Body.String())
	}
	if stored := storedContact(h, "controls"); stored == nil || stored.RawVCard != card {
		t.Fatalf("stored card = %+v, want it as sent", stored)
	}
	report := serveDirectAs(h.Report, &store.User{ID: 1}, "REPORT", queryCollection, "0",
		multigetBody(getetagAndAddressDataProp, "/dav/addressbooks/5/controls.vcf"))
	if report.Code != http.StatusMultiStatus {
		t.Fatalf("multiget = %d, want 207; body: %s", report.Code, report.Body.String())
	}
	assertStrictMultistatus(t, report.Body.Bytes(), []xml.Name{davQN("getetag"), qn(nsCardDAV, "address-data")})
}

// RFC 6350 §10.1: a version parameter on text/vcard names the VERSION every
// card in the body carries, and a charset other than UTF-8 MUST NOT be used.
// A card contradicting its version parameter is not valid data for the media
// type it was sent as (CARDDAV:valid-address-data); a charset that is not
// UTF-8 is a media type the server does not support
// (CARDDAV:supported-address-data).
func TestDAVVCardPutContentTypeParametersMatchTheBody(t *testing.T) {
	tests := []struct {
		name, contentType, version string
		status                     int
		precondition               string
	}{
		{"version parameter contradicts VERSION", "text/vcard; version=4.0", "3.0", http.StatusBadRequest, "valid-address-data"},
		{"version parameter matches VERSION", "text/vcard; version=4.0", "4.0", http.StatusCreated, ""},
		{"Latin-1 charset", "text/vcard; charset=iso-8859-1", "3.0", http.StatusUnsupportedMediaType, "supported-address-data"},
		{"UTF-8 charset in any case", `text/vcard; charset="UTF-8"`, "3.0", http.StatusCreated, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := addressBookServer(0, nil)
			rr := putVCardAs(h, &store.User{ID: 1}, "/dav/addressbooks/5/typed.vcf",
				buildVCard(tt.version, "UID:typed", "FN:Typed"), map[string]string{"Content-Type": tt.contentType})
			if tt.precondition == "" {
				if rr.Code != tt.status {
					t.Fatalf("PUT = %d, want %d; body: %s", rr.Code, tt.status, rr.Body.String())
				}
				return
			}
			assertCardDAVPreconditionStatus(t, rr, tt.status, tt.precondition)
			if storedContact(h, "typed") != nil {
				t.Fatal("refused card was stored")
			}
		})
	}
}
