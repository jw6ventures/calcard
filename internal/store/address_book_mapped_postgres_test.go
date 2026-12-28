package store

import (
	"context"
	"errors"
	"testing"
)

// MKCOL /A reads /A as unmapped before it writes. When another MKCOL of /A
// creates A in the meantime, holding /A's pending path, the creation waits
// for it and then finds /A mapped: it is refused with ErrRequestURIMapped,
// which the DAV layer answers 405, rather than as a name conflict, and
// creates nothing.
func TestPostgres_AddressBookCreationRefusesARequestURIMappedWhileItWaited(t *testing.T) {
	ctx := context.Background()
	f := newLockStateFixture(t)
	segmentPath := pendingAddressBookLockPathPrefix(f.userID) + "A"

	tx, err := f.baseDB.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := acquireDAVPathLockSet(ctx, tx, []string{segmentPath}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := scanCreatedAddressBook(tx.QueryRowContext(ctx, createAddressBookQuery, f.userID, "A", nil, nil, nil, nil).Scan); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	go func() {
		created, err := f.base.CreateAddressBookAndState(ctx, AddressBook{UserID: f.userID, Name: "A"}, nil)
		if err == nil && created != nil {
			err = errors.New("created " + created.Name)
		}
		result <- err
	}()
	waitForAdvisoryWaiter(t, ctx, f.base)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	if err := <-result; !errors.Is(err, ErrRequestURIMapped) {
		t.Fatalf("CreateAddressBookAndState() error = %v, want ErrRequestURIMapped", err)
	}
	books, err := f.base.AddressBooks.ListByUser(ctx, f.userID)
	if err != nil || len(books) != 1 || books[0].Name != "A" {
		t.Fatalf("books = %#v, %v; want only A", books, err)
	}
}
