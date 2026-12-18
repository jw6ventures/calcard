package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

// prefixLocks is a lock repository whose lookups below a prefix return locks,
// the active ones as the repository's own clock judges them.
type prefixLocks struct {
	LockRepository
	locks []Lock
}

func (p *prefixLocks) ListByResourcePrefix(context.Context, string) ([]Lock, error) {
	return p.locks, nil
}

type deleteRecordingBooks struct {
	AddressBookRepository
	deleted bool
}

func (d *deleteRecordingBooks) Delete(context.Context, int64, int64) error {
	d.deleted = true
	return nil
}

// A store without a connection pool refuses an address book DELETE under any
// lock its repository reports below the book, though this process's clock,
// running ahead of the repository's, already has the lock's expiry past.
func TestDeleteAddressBookAndStateFallbackHonoursLocksReadAsActive(t *testing.T) {
	books := &deleteRecordingBooks{}
	s := &Store{AddressBooks: books, Locks: &prefixLocks{locks: []Lock{{
		Token: "opaquelocktoken:member", ResourcePath: addressBookCollectionLockPath(5) + "/alice", UserID: 2,
		Depth: "0", ExpiresAt: time.Now().Add(-time.Hour),
	}}}}

	if err := s.DeleteAddressBookAndState(context.Background(), 1, 5, nil); !errors.Is(err, ErrLockConflict) {
		t.Fatalf("DeleteAddressBookAndState() = %v, want ErrLockConflict", err)
	}
	if books.deleted {
		t.Fatal("the address book was deleted under a lock")
	}
}
