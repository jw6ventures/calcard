package contacts

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/vcard"
)

// A card stored before lines were held to the content-line grammar may still
// carry names and continuations the grammar refuses. The structured edit keeps
// it editable: the server keeps every line the edit does not own, and refusing
// the card would strand the contact. A card written whole, by the raw-vCard
// API or an import, is a submission, held to the grammar a CardDAV PUT is: a
// card the server accepted there could never be PUT back by a client.
var storedCardsWithOddLines = map[string]string{
	"underscore x-name":  "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:u1\r\nFN:Old\r\nN:Old;;;;\r\nX-CUSTOM_FIELD:kept\r\nEND:VCARD\r\n",
	"underscore group":   "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:u1\r\nFN:Old\r\nN:Old;;;;\r\nitem_1.X-ABLABEL:kept\r\nEND:VCARD\r\n",
	"qp continuation":    "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:u1\r\nFN:Old\r\nN:Old;;;;\r\nX-LEGACY;ENCODING=QUOTED-PRINTABLE:line one=0D=0A=\r\nline two\r\nEND:VCARD\r\n",
	"space before colon": "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:u1\r\nFN :Old\r\nN:Old;;;;\r\nX-LEGACY :kept\r\nEND:VCARD\r\n",
}

// cardsWithNonContentLines carry a line the CardDAV PUT refuses as
// valid-address-data.
var cardsWithNonContentLines = map[string]string{
	"qp continuation":    storedCardsWithOddLines["qp continuation"],
	"space before colon": storedCardsWithOddLines["space before colon"],
	"bare text":          "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:u1\r\nFN:Old\r\ngarbage\r\nEND:VCARD\r\n",
	"space in a name":    "BEGIN:VCARD\r\nVERSION:4.0\r\nUID:u1\r\nFN:Old\r\nX-BAD NAME:v\r\nEND:VCARD\r\n",
}

// unrelatedLegacyLines is, per stored card, the odd line a structured edit
// does not own and so must keep verbatim.
var unrelatedLegacyLines = map[string]string{
	"underscore x-name":  "X-CUSTOM_FIELD:kept\r\n",
	"underscore group":   "item_1.X-ABLABEL:kept\r\n",
	"qp continuation":    "X-LEGACY;ENCODING=QUOTED-PRINTABLE:line one=0D=0A=\r\nline two\r\n",
	"space before colon": "X-LEGACY :kept\r\n",
}

func TestStructuredEditKeepsOddLinesOfAStoredCard(t *testing.T) {
	for name, stored := range storedCardsWithOddLines {
		t.Run(name, func(t *testing.T) {
			kept := unrelatedLegacyLines[name]
			check := func(how, out string) {
				t.Helper()
				if !strings.Contains(out, kept) {
					t.Errorf("%s dropped legacy line %q:\n%s", how, kept, out)
				}
				if !strings.Contains(out, "\r\nFN:New\r\n") {
					t.Errorf("%s output lacks the new FN:\n%s", how, out)
				}
			}
			out, _, err := normalizeVCardPayload(UpsertInput{Structured: &StructuredInput{DisplayName: "New", LastName: "New"}}, "u1", stored)
			if err != nil {
				t.Errorf("normalizeVCardPayload refused a stored card: %v", err)
			} else {
				check("normalizeVCardPayload", out)
			}
			out, err = mergeStructuredContact(stored, "u1", contactForm{displayName: "New", lastName: "New"}, time.Unix(0, 0))
			if err != nil {
				t.Errorf("mergeStructuredContact refused a stored card: %v", err)
			} else {
				check("mergeStructuredContact", out)
			}
		})
	}
}

// The underscore the content-line grammar accepts for interoperability is
// accepted in a submitted card too.
func TestRawWriteAcceptsUnderscoreNames(t *testing.T) {
	for _, name := range []string{"underscore x-name", "underscore group"} {
		t.Run(name, func(t *testing.T) {
			card := storedCardsWithOddLines[name]
			if _, _, err := normalizeVCardPayload(UpsertInput{RawVCard: card}, "u1", card); err != nil {
				t.Errorf("raw write refused: %v", err)
			}
		})
	}
}

func TestRawWriteRefusesNonContentLinesAsCardDAVPutDoes(t *testing.T) {
	for name, card := range cardsWithNonContentLines {
		t.Run(name, func(t *testing.T) {
			if err := vcard.ValidateSubmitted(card, true); err == nil {
				t.Fatalf("CardDAV PUT validation accepts the card; the case does not test the shared rule")
			}

			_, _, err := normalizeVCardPayload(UpsertInput{RawVCard: card}, "u1", card)
			if !errors.Is(err, ErrBadRequest) || !errors.Is(err, vcard.ErrMalformed) {
				t.Errorf("raw edit error = %v, want ErrBadRequest wrapping ErrMalformed", err)
			}

			svc, _ := newTestService()
			_, _, err = svc.CreateContact(context.Background(), owner, 1, UpsertInput{RawVCard: card})
			if !errors.Is(err, ErrBadRequest) {
				t.Errorf("CreateContact() error = %v, want ErrBadRequest", err)
			}
			if StatusCode(err) != http.StatusBadRequest {
				t.Errorf("CreateContact() status = %d, want 400", StatusCode(err))
			}
		})
	}
}

func TestImportSkipsCardsWithNonContentLines(t *testing.T) {
	for name, card := range cardsWithNonContentLines {
		t.Run(name, func(t *testing.T) {
			svc, _ := newTestService()
			res, err := svc.ImportVCards(context.Background(), owner, 1, card)
			if err != nil {
				t.Fatalf("ImportVCards: %v", err)
			}
			if res.Imported != 0 || len(res.Skipped) != 1 || res.Skipped[0].Code != ImportSkipMalformed {
				t.Fatalf("import = imported %d, skipped %+v; want the card skipped as malformed", res.Imported, res.Skipped)
			}
			if c, _ := svc.store.Contacts.GetByUID(context.Background(), 1, "u1"); c != nil {
				t.Fatalf("skipped card was stored:\n%s", c.RawVCard)
			}
		})
	}
}
