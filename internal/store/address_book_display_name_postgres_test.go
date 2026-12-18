package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// An address book's display name is stored apart from its name, which is the
// URL segment it answers at: creating it with one, setting it by PROPPATCH or
// as the UI renames the book, and reading it back leave the name alone.
func TestPostgres_AddressBookDisplayNameIsStoredApartFromItsName(t *testing.T) {
	ctx := context.Background()
	f := newLockStateFixture(t)
	family := "Family"
	created, err := f.base.CreateAddressBookAndState(ctx, AddressBook{UserID: f.userID, Name: "3f0e9c1a", DisplayName: &family}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if created.Name != "3f0e9c1a" || created.Label() != "Family" {
		t.Fatalf("created = %q labelled %q, want 3f0e9c1a labelled Family", created.Name, created.Label())
	}
	friends := "Friends"
	if err := f.base.PatchAddressBookProperties(ctx, created.ID, AddressBookPatchBase{DisplayName: created.DisplayName, Description: created.Description}, &friends, nil, addressBookCollectionLockPath(created.ID), nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	book, err := f.base.AddressBooks.GetByID(ctx, created.ID)
	if err != nil || book.Name != "3f0e9c1a" || book.Label() != "Friends" || !book.UpdatedAt.After(created.UpdatedAt) {
		t.Fatalf("after setting the display name = %#v, %v; want 3f0e9c1a labelled Friends, updated", book, err)
	}
	listed, err := f.base.AddressBooks.ListByUser(ctx, f.userID)
	if err != nil || len(listed) != 1 || listed[0].Label() != "Friends" {
		t.Fatalf("listed = %#v, %v; want the book labelled Friends", listed, err)
	}
	patched := book
	if err := f.base.SetAddressBookDisplayNameAndState(ctx, f.userID, created.ID, "Neighbours", nil); err != nil {
		t.Fatal(err)
	}
	book, err = f.base.AddressBooks.GetByID(ctx, created.ID)
	if err != nil || book.Name != "3f0e9c1a" || book.Label() != "Neighbours" || !book.UpdatedAt.After(patched.UpdatedAt) {
		t.Fatalf("after the UI rename = %#v, %v; want 3f0e9c1a labelled Neighbours, updated", book, err)
	}
	if err := f.base.SetAddressBookDisplayNameAndState(ctx, f.userID+1, created.ID, "Stolen", nil); err != ErrNotFound {
		t.Fatalf("another user's UI rename = %v, want ErrNotFound", err)
	}
}

// A v1.2.0 database gains address_books.display_name through the startup
// migration runner, existing books keeping no display name, and the file can
// run again unchanged.
func TestV130MigrationAddsAddressBookDisplayName(t *testing.T) {
	pool := newPostgresPool(t)
	if _, err := pool.Exec(`
ALTER TABLE users DROP COLUMN week_start;
ALTER TABLE address_books DROP COLUMN display_name;
UPDATE application SET value = 'v1.2.0' WHERE key = 'version';
INSERT INTO users (oauth_subject, primary_email) VALUES ('existing', 'existing@example.com');
INSERT INTO address_books (user_id, name) SELECT id, 'Contacts' FROM users WHERE oauth_subject = 'existing';
`); err != nil {
		t.Fatalf("roll the schema back to v1.2.0: %v", err)
	}
	migrations := t.TempDir()
	contents, err := os.ReadFile(filepath.Join("..", "..", "migrations", "v1.3.0.sql"))
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	if err := os.WriteFile(filepath.Join(migrations, "v1.3.0.sql"), contents, 0o600); err != nil {
		t.Fatal(err)
	}
	migrateWithRunner(t, pool, migrations, "v1.3.0")
	var displayName *string
	if err := pool.QueryRow(`SELECT display_name FROM address_books WHERE name = 'Contacts'`).Scan(&displayName); err != nil || displayName != nil {
		t.Fatalf("existing book display_name = %v, %v; want NULL", displayName, err)
	}
	if _, err := pool.Exec(string(contents)); err != nil {
		t.Fatalf("migration is not idempotent: %v", err)
	}
}
