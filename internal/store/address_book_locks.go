package store

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
)

// CheckLocks reports ErrLockConflict when an active lock refuses a write that
// meets lockPreconditions. It is a read ahead of a write, which checks the
// same preconditions again under lock.
func (s *Store) CheckLocks(ctx context.Context, lockPreconditions []LockPrecondition) error {
	if s == nil {
		return nil
	}
	return validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions)
}

// ErrRequestURIMapped refuses an address book created at a Request-URI that
// already names an address book, as one a concurrent MKCOL created there
// after the request read it as unmapped.
var ErrRequestURIMapped = errors.New("the Request-URI already names an address book")

// CreateAddressBookAndState creates book as MKCOL does at the Request-URI
// its name is the last segment of, refused in the creating transaction when
// lockPreconditions fail, and moves the locks taken on that Request-URI
// before the book existed, held on its pending path, to the new book's
// canonical path in the same transaction. The transaction holds the pending
// path exclusively, so a LOCK of the Request-URI either commits first and is
// moved here, or waits and then finds the book
// (canonicalizePendingCollectionLockTx), and a MKCOL of the same Request-URI
// that commits first is found: a name that names a book by then is refused
// with ErrRequestURIMapped. A store without a connection pool checks the
// preconditions and the name, creates the book, and removes it again when the
// locks cannot be moved.
func (s *Store) CreateAddressBookAndState(ctx context.Context, book AddressBook, lockPreconditions []LockPrecondition) (*AddressBook, error) {
	if s == nil || s.AddressBooks == nil {
		return nil, ErrNotFound
	}
	pendingPath := pendingAddressBookLockPathPrefix(book.UserID) + book.Name
	if s.pool == nil {
		return s.createAddressBookFallback(ctx, book, pendingPath, lockPreconditions)
	}
	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, pendingPath); err != nil {
		return nil, err
	}
	if err := requestURIMappedTx(ctx, tx, book.UserID, book.Name); err != nil {
		return nil, err
	}
	created, err := scanCreatedAddressBook(tx.QueryRowContext(ctx, createAddressBookQuery, book.UserID, book.Name, book.DisplayName, book.DisplayNameLang, book.Description, book.DescriptionLang).Scan)
	if err != nil {
		return nil, err
	}
	if err := moveLocksTx(ctx, tx, pendingPath, addressBookCollectionLockPath(created.ID)); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return created, nil
}

// requestURIMappedTx is ErrRequestURIMapped when name names one of userID's
// address books as the DAV layer resolves a collection segment, by its exact
// name (canonicalizePendingCollectionLockTx).
func requestURIMappedTx(ctx context.Context, tx *sql.Tx, userID int64, name string) error {
	var mapped bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM address_books WHERE user_id=$1 AND name=$2)`, userID, name).Scan(&mapped); err != nil {
		return err
	}
	if mapped {
		return ErrRequestURIMapped
	}
	return nil
}

func (s *Store) createAddressBookFallback(ctx context.Context, book AddressBook, pendingPath string, lockPreconditions []LockPrecondition) (*AddressBook, error) {
	if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
		return nil, err
	}
	books, err := s.AddressBooks.ListByUser(ctx, book.UserID)
	if err != nil {
		return nil, err
	}
	if slices.ContainsFunc(books, func(existing AddressBook) bool { return existing.Name == book.Name }) {
		return nil, ErrRequestURIMapped
	}
	created, err := s.AddressBooks.Create(ctx, book)
	if err != nil || created == nil || s.Locks == nil {
		return created, err
	}
	statePath := addressBookCollectionLockPath(created.ID)
	if err := s.Locks.MoveResourcePath(ctx, pendingPath, statePath); err != nil {
		if deleteErr := s.AddressBooks.Delete(ctx, book.UserID, created.ID); deleteErr != nil && !errors.Is(deleteErr, ErrNotFound) {
			return nil, errors.Join(err, deleteErr)
		}
		return nil, err
	}
	return created, nil
}

// SetAddressBookDisplayNameAndState sets the display name of userID's address
// book, as the UI renames one: the label it is shown by and its
// DAV:displayname. A new display name has no language, so that of the one it
// replaces is cleared. The book keeps its name, the URL segment CardDAV clients
// reach it at. The write is refused with ErrLockConflict, in the transaction
// that makes it, when lockPreconditions fail, as a PROPPATCH of the display
// name is.
func (s *Store) SetAddressBookDisplayNameAndState(ctx context.Context, userID, addressBookID int64, displayName string, lockPreconditions []LockPrecondition) error {
	if s == nil || s.AddressBooks == nil {
		return ErrNotFound
	}
	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		book, err := s.AddressBooks.GetByID(ctx, addressBookID)
		if err != nil {
			return err
		}
		if book == nil || book.UserID != userID {
			return ErrNotFound
		}
		props := book.Properties()
		if !sameOptionalText(props.DisplayName, &displayName) {
			props.DisplayName, props.DisplayNameLang = &displayName, nil
		}
		return s.AddressBooks.UpdateProperties(ctx, addressBookID, props)
	}
	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, addressBookCollectionLockPath(addressBookID)); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE address_books SET display_name=$1, display_name_lang=CASE WHEN display_name=$1 THEN display_name_lang END, updated_at=NOW() WHERE id=$2 AND user_id=$3`, displayName, addressBookID, userID)
	if err != nil {
		return err
	}
	if err := requireAffectedRow(result); err != nil {
		return err
	}
	return tx.Commit()
}

// UpdateACLAndState is ACLRepository.UpdateACL refused with ErrLockConflict, in
// the transaction that writes the ACL, when lockPreconditions fail, as the ACL
// method is refused on a locked resource, and with ErrNotFound when the
// calendar or address book the resource is or lies in no longer exists, so no
// entries are written for it.
func (s *Store) UpdateACLAndState(ctx context.Context, resourcePath string, lockPreconditions []LockPrecondition, mutate func([]ACLEntry) ([]ACLEntry, error)) error {
	if s == nil || s.ACLEntries == nil {
		return ErrNotFound
	}
	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		return s.ACLEntries.UpdateACL(ctx, resourcePath, mutate)
	}
	return runNamingLockedTx(ctx, s.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		// The locks are taken, and the lock conditions checked, before the
		// ACL is read: mutate derives the new ACL from that read.
		if err := validateACLWriteLockPreconditionsTx(ctx, tx, lockPreconditions, resourcePath); err != nil {
			return err
		}
		if err := requireCollectionTx(ctx, tx, resourcePath); err != nil {
			return err
		}
		return updateACLTx(ctx, tx, resourcePath, mutate)
	})
}

// DeleteAddressBookAndState deletes the address book of userID as a collection
// DELETE is refused under a lock: with ErrLockConflict, in the deleting
// transaction, when lockPreconditions fail or any active lock lies on a
// resource below the book, a contact or a name no contact holds.
func (s *Store) DeleteAddressBookAndState(ctx context.Context, userID, addressBookID int64, lockPreconditions []LockPrecondition) error {
	if s == nil || s.AddressBooks == nil {
		return ErrNotFound
	}
	collection := addressBookCollectionLockPath(addressBookID)
	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		if s.Locks != nil {
			// The repository returns only the locks active by its own clock.
			below, err := s.Locks.ListByResourcePrefix(ctx, collection+"/")
			if err != nil {
				return err
			}
			if len(below) > 0 {
				return ErrLockConflict
			}
		}
		return s.AddressBooks.Delete(ctx, userID, addressBookID)
	}
	return runNamingLockedTx(ctx, s.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		naming, err := collectionNamingPathsTx(ctx, tx, collection)
		if err != nil {
			return err
		}
		if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, append(naming, collection)...); err != nil {
			return err
		}
		if err := checkCollectionNamingTx(ctx, tx, collection, naming); err != nil {
			return err
		}
		if err := validateLocksBelowTx(ctx, tx, []string{collection}, nil); err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, `DELETE FROM address_books WHERE id=$1 AND user_id=$2`, addressBookID, userID)
		if err != nil {
			return err
		}
		if err := requireAffectedRow(result); err != nil {
			return err
		}
		// No active lock lies below the book, so the lock rows left are expired.
		return deleteCalendarTreeStateTx(ctx, tx, collection, true)
	})
}

func pendingAddressBookLockPathPrefix(userID int64) string {
	return "/dav/addressbooks/.pending/" + strconv.FormatInt(userID, 10) + "/"
}
