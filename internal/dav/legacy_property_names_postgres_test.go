package dav

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	jw6_utils "github.com/jw6ventures/jw6-go-utils"

	"github.com/jw6ventures/calcard/internal/logging"
	"github.com/jw6ventures/calcard/internal/store"
)

// Releases before 1.3.0 stored property names outside the RFC 6350 Section 3.3
// grammar. A PUT holding one is refused whether or not the stored card already
// holds it, and the log names the line, since the response's precondition
// element cannot.
func TestPostgres_DAVPutNamesTheRefusedLegacyProperty(t *testing.T) {
	const legacyLine = "X-messaging/aim-All:joe"
	database := newDAVPostgresStore(t)
	user, err := database.Users.UpsertOAuthUser(t.Context(), "legacy-names", "legacy-names@example.test", "Legacy Names", "Test")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	book, err := database.AddressBooks.Create(t.Context(), store.AddressBook{UserID: user.ID, Name: "Legacy"})
	if err != nil {
		t.Fatalf("create address book: %v", err)
	}
	stored := buildVCard("3.0", "UID:legacy", "FN:Old", "N:Old;;;;", legacyLine)
	if _, err := database.Contacts.Upsert(t.Context(), store.Contact{
		AddressBookID: book.ID, UID: "legacy", ResourceName: "legacy", RawVCard: stored, ETag: "legacy-etag",
	}); err != nil {
		t.Fatalf("seed legacy contact: %v", err)
	}

	for _, tt := range []struct {
		name     string
		uid      string
		wantCard string
	}{
		{name: "edit of a stored card holding the line", uid: "legacy", wantCard: stored},
		{name: "new card", uid: "new"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			recorder := &levelRecorder{}
			h := NewDavServer(Options{Store: database})
			h.log = logging.New(recorder, logClass)
			card := buildVCard("3.0", "UID:"+tt.uid, "FN:New", "N:Old;;;;", legacyLine)

			rr := putResource(h, user, fmt.Sprintf("/dav/addressbooks/%d/%s.vcf", book.ID, tt.uid), card, nil)

			assertErrorConditions(t, rr, http.StatusBadRequest, qn(nsCardDAV, "valid-address-data"))
			if !recorder.logged(jw6_utils.Warn, `unfolded line 6, property name "X-messaging/aim-All"`) {
				t.Errorf("logged %q, want a warning naming the refused line", recorder.messages)
			}
			if strings.Contains(fmt.Sprint(recorder.messages), "joe") {
				t.Errorf("logged %q, want no property value", recorder.messages)
			}
			contact, err := database.Contacts.GetByUID(t.Context(), book.ID, tt.uid)
			if err != nil {
				t.Fatalf("load contact: %v", err)
			}
			got := ""
			if contact != nil {
				got = contact.RawVCard
			}
			if got != tt.wantCard {
				t.Errorf("stored card = %q, want %q", got, tt.wantCard)
			}
		})
	}
}
