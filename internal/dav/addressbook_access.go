package dav

import (
	"context"

	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) getAddressBook(ctx context.Context, id int64) (*store.AddressBook, error) {
	if h.store == nil || h.store.AddressBooks == nil {
		return nil, store.ErrNotFound
	}
	state := davRequestStateFromContext(ctx)
	if book, ok := state.addressBook(id); ok {
		return book, nil
	}
	book, err := h.store.AddressBooks.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if book == nil {
		return nil, store.ErrNotFound
	}
	state.putAddressBook(book)
	return book, nil
}

// ownAddressBooks lists the address books user owns, the only ones a
// non-numeric collection segment can bind.
func (h *DavServer) ownAddressBooks(ctx context.Context, user *store.User) ([]store.AddressBook, error) {
	if h.store == nil || h.store.AddressBooks == nil {
		return nil, store.ErrNotFound
	}
	return h.store.AddressBooks.ListByUser(ctx, user.ID)
}

// addressBookBoundBy is the address book of books, those one user owns, that
// the collection segment name binds.
func addressBookBoundBy(books []store.AddressBook, name string) (*store.AddressBook, error) {
	var match *store.AddressBook
	for _, book := range books {
		if book.Name != name {
			continue
		}
		if match != nil {
			return nil, errAmbiguousAddressBook
		}
		matched := book
		match = &matched
	}
	if match == nil {
		return nil, store.ErrNotFound
	}
	return match, nil
}

func (h *DavServer) loadAddressBookWithPrivilege(ctx context.Context, user *store.User, id int64, cleanPath, privilege string) (*store.AddressBook, error) {
	book, err := h.getAddressBook(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := h.requireAddressBookPrivilege(ctx, user, book, cleanPath, privilege); err != nil {
		return nil, err
	}
	return book, nil
}

// loadAddressBookForObjectRead loads address book addressBookID for a read of
// its object resourceName, refusing it unless user may read the object, whose
// own ACL can deny what the address book grants. The read is decided at the
// object's canonical path, built from addressBookID and resourceName
// (memberDecisionPath) rather than from the Request-URI.
func (h *DavServer) loadAddressBookForObjectRead(ctx context.Context, user *store.User, addressBookID int64, resourceName string) (*store.AddressBook, error) {
	decisionPath, err := memberDecisionPath(addressBookPrefix, addressBookID, resourceName)
	if err != nil {
		return nil, err
	}
	book, err := h.getAddressBook(ctx, addressBookID)
	if err != nil {
		return nil, err
	}
	pc, err := h.addressBookPrivilegeContextAt(ctx, user, book, decisionPath)
	if err := requirePrivilegeDecision(pc.decide("read"), err); err != nil {
		return nil, err
	}
	return book, nil
}

// addressBookPrivilegeNames is every privilege an address-book access decision
// can resolve, in DAV:acl document order.
var addressBookPrivilegeNames = []string{"read", "write", "write-content", "write-properties", "bind", "unbind"}

func (h *DavServer) addressBookPrivilegeDecision(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath, privilege string) (memberAccess, error) {
	pc, err := h.addressBookPrivilegeContextFor(ctx, user, book, cleanPath)
	return pc.decide(privilege), err
}

func (h *DavServer) requireAddressBookPrivilege(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath, privilege string) error {
	return requirePrivilegeDecision(h.addressBookPrivilegeDecision(ctx, user, book, cleanPath, privilege))
}

func (h *DavServer) requireAnyAddressBookPrivilege(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath string) error {
	return requireAnyPrivilege(h.addressBookPrivilegeContextFor(ctx, user, book, cleanPath))
}

func (h *DavServer) accessibleAddressBooks(ctx context.Context, user *store.User) ([]store.AddressBook, error) {
	if h.store == nil || h.store.AddressBooks == nil || user == nil {
		return nil, nil
	}
	books, err := h.store.AddressBooks.ListAccessible(ctx, user.ID)
	if err != nil {
		return nil, err
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		for i := range books {
			state.putAddressBook(&books[i])
		}
	}
	return books, nil
}
