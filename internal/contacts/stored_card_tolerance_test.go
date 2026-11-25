package contacts

import (
	"context"
	"testing"
	"time"
)

// A card stored before lines were held to the content-line grammar may still
// carry names and continuations the grammar refuses. It has to stay editable,
// replayable and importable: the server keeps every line the edit does not own,
// and refusing the card would strand the contact.
var storedCardsWithOddLines = map[string]string{
	"underscore x-name":  "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:u1\r\nFN:Old\r\nN:Old;;;;\r\nX-CUSTOM_FIELD:kept\r\nEND:VCARD\r\n",
	"underscore group":   "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:u1\r\nFN:Old\r\nN:Old;;;;\r\nitem_1.EMAIL:a@b\r\nEND:VCARD\r\n",
	"qp continuation":    "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:u1\r\nFN:Old\r\nN:Old;;;;\r\nNOTE;ENCODING=QUOTED-PRINTABLE:line one=0D=0A=\r\nline two\r\nEND:VCARD\r\n",
	"space before colon": "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:u1\r\nFN :Old\r\nN:Old;;;;\r\nEND:VCARD\r\n",
}

func TestStructuredEditKeepsOddLinesOfAStoredCard(t *testing.T) {
	for name, stored := range storedCardsWithOddLines {
		t.Run(name, func(t *testing.T) {
			if _, err := mergeStructuredContact(stored, "u1", contactForm{displayName: "New", lastName: "New"}, time.Unix(0, 0)); err != nil {
				t.Errorf("structured edit of a stored card refused: %v", err)
			}
		})
	}
}

func TestRawWriteOfAStoredCardWithOddLines(t *testing.T) {
	for name, stored := range storedCardsWithOddLines {
		t.Run(name, func(t *testing.T) {
			if _, _, err := normalizeVCardPayload(UpsertInput{RawVCard: stored}, "u1", stored); err != nil {
				t.Errorf("raw write of the stored card refused: %v", err)
			}
		})
	}
}

func TestImportOfACardTheServerExportedWithOddLines(t *testing.T) {
	for name, stored := range storedCardsWithOddLines {
		t.Run(name, func(t *testing.T) {
			svc, _ := newTestService()
			res, err := svc.ImportVCards(context.Background(), owner, 1, stored)
			if err != nil || res.Imported != 1 {
				t.Errorf("import: imported=%d skipped=%+v err=%v", res.Imported, res.Skipped, err)
			}
		})
	}
}
