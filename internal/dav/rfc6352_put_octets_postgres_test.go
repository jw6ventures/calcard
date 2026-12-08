package dav

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 6350 §3.1 and RFC 6352 §6.3.2.1: a card PostgreSQL cannot store as text
// is refused as invalid address data rather than answered with a server error,
// and a fold inside a character, which unfolds to valid UTF-8, is stored with
// the fold moved to the boundary before the character.
func TestPostgres_DAVVCardPutGatesOctetsBeforeTheStore(t *testing.T) {
	database := newDAVPostgresStore(t)
	user, err := database.Users.UpsertOAuthUser(t.Context(), "vcard-octets", "vcard-octets@example.test", "vCard Octets", "Test")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	book, err := database.AddressBooks.Create(t.Context(), store.AddressBook{UserID: user.ID, Name: "Octets"})
	if err != nil {
		t.Fatalf("create address book: %v", err)
	}
	h := NewDavServer(Options{Store: database})
	target := func(name string) string { return fmt.Sprintf("/dav/addressbooks/%d/%s.vcf", book.ID, name) }

	refused := map[string]string{
		"latin1": buildVCard("3.0", "UID:latin1", "FN:Ren\xe9"),
		"nul-fn": buildVCard("3.0", "UID:nul-fn", "FN:a\x00b"),
		"nul-id": buildVCard("3.0", "UID:a\x00b", "FN:Nul UID"),
	}
	for name, card := range refused {
		rr := putResource(h, user, target(name), card, nil)
		assertCardDAVPreconditionStatus(t, rr, http.StatusBadRequest, "valid-address-data")
	}

	rr := putResource(h, user, target("split"), buildVCard("4.0", "UID:split", "FN:Caf\xc3\r\n \xa9"), nil)
	if rr.Code != http.StatusCreated || rr.Header().Get("ETag") != "" {
		t.Fatalf("PUT = %d with ETag %q, want 201 without one; body: %s", rr.Code, rr.Header().Get("ETag"), rr.Body.String())
	}
	stored, err := database.Contacts.GetByUID(t.Context(), book.ID, "split")
	if err != nil || stored == nil {
		t.Fatalf("load stored card: %v, %v", stored, err)
	}
	if !utf8.ValidString(stored.RawVCard) || !strings.Contains(stored.RawVCard, "FN:Caf\r\n é\r\n") {
		t.Errorf("stored card = %q", stored.RawVCard)
	}
}
