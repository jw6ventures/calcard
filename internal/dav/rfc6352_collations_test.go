package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_UnicodeCollation(t *testing.T) {
	user := &store.User{ID: 1}
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now, CTag: 1},
		},
	}

	joseVCard := buildVCard("3.0", "UID:jose", "FN:José García", "EMAIL:jose@example.com")
	strasseVCard := buildVCard("3.0", "UID:strasse", "FN:Straße User", "EMAIL:strasse@example.com")
	contacts := map[string]*store.Contact{
		"5:jose":    {AddressBookID: 5, UID: "jose", ResourceName: "jose", RawVCard: joseVCard, ETag: "etag-jose", LastModified: now},
		"5:strasse": {AddressBookID: 5, UID: "strasse", ResourceName: "strasse", RawVCard: strasseVCard, ETag: "etag-strasse", LastModified: now},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{contacts: contacts}}}

	t.Run("UnicodeCasemapMatchesAccentedCharacters", func(t *testing.T) {
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="i;unicode-casemap" match-type="contains">josé</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "jose.vcf") {
			t.Errorf("i;unicode-casemap should match 'José' when searching for 'josé', got %s", rr.Body.String())
		}
	})

	t.Run("UnicodeCasemapFoldsGermanEszett", func(t *testing.T) {
		// Unicode case folding: ß folds to ss
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="i;unicode-casemap" match-type="contains">strasse</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "strasse.vcf") {
			t.Errorf("i;unicode-casemap should fold ß to ss so 'Straße' matches 'strasse', got %s", rr.Body.String())
		}
	})

	t.Run("AsciiCasemapDoesNotFoldUnicode", func(t *testing.T) {
		// i;ascii-casemap folds only US-ASCII letters (RFC 4790), so ß does not
		// fold to ss and "Straße" does not match "strasse".
		body := `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <card:filter>
    <card:prop-filter name="FN">
      <card:text-match collation="i;ascii-casemap" match-type="contains">strasse</card:text-match>
    </card:prop-filter>
  </card:filter>
</card:addressbook-query>`

		req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.Report(rr, req)

		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
		}
		// Under ascii-casemap, "Straße" uppercases to "STRAßE", and "strasse" uppercases to "STRASSE"
		// These don't match because ß is not SS under ASCII rules
		if strings.Contains(rr.Body.String(), "strasse.vcf") {
			t.Errorf("i;ascii-casemap must NOT fold ß to ss; 'Straße' should not match 'strasse' under ASCII collation, got %s", rr.Body.String())
		}
	})
}
