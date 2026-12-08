package dav

import (
	"context"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

type fakeAddressBookRepo struct {
	books               map[int64]*store.AddressBook
	accessibleByUser    map[int64][]store.AddressBook
	listAccessibleCalls int
	getByIDCalls        int
	// readErr fails every GetByID and ListByUser call when set.
	readErr error
	// listByUserFailures fails the next N ListByUser calls with
	// errTransientLookup; a negative count fails every call.
	listByUserFailures int
}

func (f *fakeAddressBookRepo) hasDuplicateName(userID, excludeID int64, name string) bool {
	for id, book := range f.books {
		if id == excludeID || book.UserID != userID {
			continue
		}
		if strings.EqualFold(book.Name, name) {
			return true
		}
	}
	return false
}

func (f *fakeAddressBookRepo) GetByID(ctx context.Context, id int64) (*store.AddressBook, error) {
	f.getByIDCalls++
	if f.readErr != nil {
		return nil, f.readErr
	}
	if f.books == nil {
		return nil, nil
	}
	return f.books[id], nil
}

func (f *fakeAddressBookRepo) ListByUser(ctx context.Context, userID int64) ([]store.AddressBook, error) {
	if f.listByUserFailures != 0 {
		f.listByUserFailures--
		return nil, errTransientLookup
	}
	return f.listByUser(userID)
}

func (f *fakeAddressBookRepo) listByUser(userID int64) ([]store.AddressBook, error) {
	if f.readErr != nil {
		return nil, f.readErr
	}
	var res []store.AddressBook
	for _, b := range f.books {
		if b.UserID == userID {
			copy := *b
			res = append(res, copy)
		}
	}
	return res, nil
}

func (f *fakeAddressBookRepo) Create(ctx context.Context, book store.AddressBook) (*store.AddressBook, error) {
	if f.books == nil {
		f.books = map[int64]*store.AddressBook{}
	}
	if f.hasDuplicateName(book.UserID, 0, book.Name) {
		return nil, store.ErrConflict
	}
	book.ID = int64(len(f.books) + 1)
	copy := book
	f.books[copy.ID] = &copy
	return &copy, nil
}

func (f *fakeAddressBookRepo) Update(ctx context.Context, userID, id int64, name string, description *string) error {
	book, ok := f.books[id]
	if !ok {
		return store.ErrNotFound
	}
	if book.UserID != userID {
		return store.ErrNotFound
	}
	if f.hasDuplicateName(userID, id, name) {
		return store.ErrConflict
	}
	book.Name = name
	if description != nil {
		book.Description = description
	}
	return nil
}

func (f *fakeAddressBookRepo) UpdateProperties(ctx context.Context, id int64, name string, description *string) error {
	book, ok := f.books[id]
	if !ok {
		return store.ErrNotFound
	}
	if f.hasDuplicateName(book.UserID, id, name) {
		return store.ErrConflict
	}
	book.Name = name
	book.Description = description
	return nil
}

func (f *fakeAddressBookRepo) Rename(ctx context.Context, userID, id int64, name string) error {
	book, ok := f.books[id]
	if !ok {
		return store.ErrNotFound
	}
	if book.UserID != userID {
		return store.ErrNotFound
	}
	if f.hasDuplicateName(userID, id, name) {
		return store.ErrConflict
	}
	book.Name = name
	return nil
}

func (f *fakeAddressBookRepo) Delete(ctx context.Context, userID, id int64) error {
	book, ok := f.books[id]
	if !ok {
		return store.ErrNotFound
	}
	if book.UserID != userID {
		return store.ErrNotFound
	}
	delete(f.books, id)
	return nil
}

func (f *fakeAddressBookRepo) ListAccessible(ctx context.Context, userID int64) ([]store.AddressBook, error) {
	f.listAccessibleCalls++
	if f.accessibleByUser != nil {
		books := f.accessibleByUser[userID]
		return append([]store.AddressBook(nil), books...), nil
	}
	return f.listByUser(userID)
}
