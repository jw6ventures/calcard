package contacts

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

func newContactsPostgresStore(t *testing.T) *store.Store {
	t.Helper()
	return store.New(pgtest.Open(t, "calcard_contacts_test", pgtest.RepoPath(t, "db.sql"), 5))
}

// incompressibleText is n octets PostgreSQL cannot compress below its btree
// entry limit, as a real value of that length would be.
func incompressibleText(n int) string {
	var b strings.Builder
	seed := sha256.Sum256([]byte("calcard"))
	for b.Len() < n {
		b.WriteString(hex.EncodeToString(seed[:]))
		seed = sha256.Sum256(seed[:])
	}
	return b.String()[:n]
}

// A card whose values PostgreSQL's indexes cannot hold costs that card, never
// the rest of the import.
func TestPostgres_ImportContinuesPastOversizedValues(t *testing.T) {
	database := newContactsPostgresStore(t)
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "import-limits", "import@example.test", "Import", "Test")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Import"})
	if err != nil {
		t.Fatalf("create address book: %v", err)
	}
	long := incompressibleText(4096)
	card := func(uid, fn string) string {
		return "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nFN:" + fn + "\r\nEND:VCARD\r\n"
	}
	file := card("a", "A") + card("long-fn", long) + card(long, "Long UID") + card("c", "C")
	result, err := NewService(database).ImportVCards(ctx, user, book.ID, file)
	if err != nil {
		t.Fatalf("ImportVCards aborted: %v", err)
	}
	if result.Imported != 3 || len(result.Skipped) != 1 || result.Skipped[0].Card != 3 {
		t.Fatalf("result = %+v, want a, the long FN and c imported and the long UID skipped", result)
	}
	for _, uid := range []string{"a", "long-fn", "c"} {
		c, err := database.Contacts.GetByUID(ctx, book.ID, uid)
		if err != nil || c == nil {
			t.Fatalf("contact %q not stored: %v", uid, err)
		}
		if uid == "long-fn" && !strings.Contains(strings.ReplaceAll(c.RawVCard, "\r\n ", ""), long) {
			t.Fatal("the long FN was not kept whole in the card")
		}
	}
}
