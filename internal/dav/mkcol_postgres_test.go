package dav

import (
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// The race of TestMkcolLosingTheRaceForItsRequestURIIsMethodNotAllowed
// against PostgreSQL: the MKCOL that read /A as unmapped finds A created once
// it holds /A's pending path, and creates nothing.
func TestPostgres_MkcolLosingTheRaceForItsRequestURIIsMethodNotAllowed(t *testing.T) {
	db := newDAVPostgresStore(t)
	user, err := db.Users.UpsertOAuthUser(t.Context(), "mkcol-race", "mkcol-race@example.test", "MKCOL Race", "MKCOL Race")
	if err != nil {
		t.Fatal(err)
	}
	racing := &racingAddressBookRepo{AddressBookRepository: db.AddressBooks}
	db.AddressBooks = racing
	assertMkcolRaceForTheRequestURI(t, NewDavServer(Options{Store: db}), user, racing)
}

// TestMkcolStoresTheDisplayNameApartFromTheRequestURI against PostgreSQL,
// which stores the display name in its own column.
func TestPostgres_MkcolStoresTheDisplayNameApartFromTheRequestURI(t *testing.T) {
	db := newDAVPostgresStore(t)
	user, err := db.Users.UpsertOAuthUser(t.Context(), "mkcol-displayname", "mkcol-displayname@example.test", "MKCOL Display Name", "MKCOL Display Name")
	if err != nil {
		t.Fatal(err)
	}
	assertAddressBookDisplayNameLifecycle(t, NewDavServer(Options{Store: db}), user, func() []store.AddressBook {
		books, err := db.AddressBooks.ListByUser(t.Context(), user.ID)
		if err != nil {
			t.Fatal(err)
		}
		return books
	})
}
