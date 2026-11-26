package dav

import (
	"context"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

func addressBookCollectionPath(cleanPath string) string {
	return collectionPathForPrefix(cleanPath, addressBookPrefix)
}

func addressBookCollectionResourcePath(bookID int64) string {
	return collectionResourcePath(addressBookPrefix, bookID)
}

func (h *DavServer) getAddressBook(ctx context.Context, id int64) (*store.AddressBook, error) {
	if h == nil || h.store == nil || h.store.AddressBooks == nil {
		return nil, store.ErrNotFound
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		if book, ok := state.addressBook(id); ok {
			return book, nil
		}
	}
	book, err := h.store.AddressBooks.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if book == nil {
		return nil, store.ErrNotFound
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		state.putAddressBook(book)
	}
	return book, nil
}

func (h *DavServer) loadAddressBook(ctx context.Context, user *store.User, id int64) (*store.AddressBook, error) {
	book, err := h.getAddressBook(ctx, id)
	if err != nil {
		return nil, err
	}
	if book.UserID != user.ID {
		return nil, store.ErrNotFound
	}
	return book, nil
}

func (h *DavServer) loadAddressBookByName(ctx context.Context, user *store.User, name string) (*store.AddressBook, error) {
	if h.store == nil || h.store.AddressBooks == nil {
		return nil, store.ErrNotFound
	}
	books, err := h.store.AddressBooks.ListByUser(ctx, user.ID)
	if err != nil {
		return nil, err
	}
	var match *store.AddressBook
	for _, book := range books {
		if book.Name != name {
			continue
		}
		if match != nil {
			return nil, errAmbiguousAddressBook
		}
		copy := book
		match = &copy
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
	if err != nil {
		return nil, err
	}
	allowed, denied := pc.decide("read")
	if err := requirePrivilegeDecision(allowed, denied, nil); err != nil {
		return nil, err
	}
	return book, nil
}

// addressBookPrivilegeNames is every privilege an address-book access decision
// can resolve, in DAV:acl document order.
var addressBookPrivilegeNames = []string{"read", "write", "write-content", "write-properties", "bind", "unbind"}

var addressBookCurrentPrivilegeNames = []string{
	"all", "read", "read-free-busy", "read-acl", "read-current-user-privilege-set",
	"write", "write-content", "write-properties", "bind", "unbind", "write-acl", "unlock",
}

// addressBookPrivilegeContext mirrors calendarPrivilegeContext: one resolution
// of canonical path, ownership, and ACL entries that several privilege
// decisions can share. Unlike calendars there is no applicable-principal
// fallback — a non-owner with no applicable decision is simply not allowed.
type addressBookPrivilegeContext struct {
	owner             bool
	principals        map[string]struct{}
	resourceEntries   []store.ACLEntry
	collectionEntries []store.ACLEntry
	sameCollection    bool
}

func (h *DavServer) addressBookPrivilegeContextFor(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath string) (*addressBookPrivilegeContext, error) {
	if book == nil {
		return nil, nil
	}
	decisionPath, err := h.privilegeDecisionPath(ctx, user, cleanPath)
	if err != nil {
		return nil, err
	}
	return h.addressBookPrivilegeContextAt(ctx, user, book, decisionPath)
}

// addressBookPrivilegeContextAt is the privilege context of book's resource
// at the canonical decisionPath: the address book's own path or one of its
// members'.
func (h *DavServer) addressBookPrivilegeContextAt(ctx context.Context, user *store.User, book *store.AddressBook, decisionPath string) (*addressBookPrivilegeContext, error) {
	if book == nil {
		return nil, nil
	}
	// An address book is never a principal resource, so DAV:self cannot resolve
	// here; its owner is the row's user, which costs nothing to name.
	pc := &addressBookPrivilegeContext{principals: acl.ApplicablePrincipalsFor(user, acl.ResourcePrincipals{
		OwnerHref: acl.PrincipalHref(book.UserID),
	})}
	if user != nil && book.UserID == user.ID {
		pc.owner = true
		return pc, nil
	}

	hasACLStore := h != nil && h.store != nil && h.store.ACLEntries != nil
	if hasACLStore {
		entries, err := h.aclEntriesForResource(ctx, decisionPath)
		if err != nil {
			return nil, err
		}
		pc.resourceEntries = entries
	}

	collectionPath := addressBookCollectionPath(decisionPath)
	pc.sameCollection = collectionPath == decisionPath
	if !pc.sameCollection && hasACLStore {
		entries, err := h.aclEntriesForResource(ctx, collectionPath)
		if err != nil {
			return nil, err
		}
		pc.collectionEntries = entries
	}
	return pc, nil
}

func (pc *addressBookPrivilegeContext) decide(privilege string) (allowed, denied bool) {
	if pc.owner {
		return true, false
	}
	if granted, applicable := acl.DecisionThroughLayers(pc.principals, privilege, pc.resourceEntries, pc.collectionEntries); applicable {
		return granted, !granted
	}
	return false, false
}

// reports is whether current-user-privilege-set lists privilege, as
// acl.HeldThroughLayers decides it.
func (pc *addressBookPrivilegeContext) reports(privilege string) bool {
	return pc.owner || acl.HeldThroughLayers(pc.principals, privilege, pc.resourceEntries, pc.collectionEntries)
}

func (h *DavServer) addressBookPrivilegeDecision(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath, privilege string) (bool, bool, error) {
	pc, err := h.addressBookPrivilegeContextFor(ctx, user, book, cleanPath)
	if err != nil || pc == nil {
		return false, false, err
	}
	allowed, denied := pc.decide(privilege)
	return allowed, denied, nil
}

func (h *DavServer) requireAddressBookPrivilege(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath, privilege string) error {
	return requirePrivilegeDecision(h.addressBookPrivilegeDecision(ctx, user, book, cleanPath, privilege))
}

func (h *DavServer) requireAnyAddressBookPrivilege(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath string) error {
	pc, err := h.addressBookPrivilegeContextFor(ctx, user, book, cleanPath)
	if err != nil {
		return err
	}
	if pc == nil {
		return store.ErrNotFound
	}
	sawForbidden := false
	for _, privilege := range addressBookPrivilegeNames {
		allowed, denied := pc.decide(privilege)
		if allowed {
			return nil
		}
		if denied {
			sawForbidden = true
		}
	}
	if sawForbidden {
		return errForbidden
	}
	return errPrivilegeNotGranted
}

// addressBookPrivilegeDecisionFromEntries evaluates contact visibility from a
// prefetched ACL map, preserving the object-deny-over-collection-fallback
// semantics of addressBookPrivilegeDecision. Unlike calendars, address books
// have no EffectivePrivileges fallback: a non-owner with no applicable ACL is
// not allowed.
func addressBookPrivilegeDecisionFromEntries(user *store.User, book *store.AddressBook, resourceName, privilege string, entriesByPath map[string][]store.ACLEntry) (bool, bool) {
	if book == nil || user == nil {
		return false, false
	}
	decider := newBatchedObjectACLDecider(user, book.UserID, addressBookCollectionResourcePath(book.ID), entriesByPath)
	access := decider.decide(resourceName, privilege)
	return access == memberAccessGranted, access == memberAccessDenied
}

// prefetchAddressBookACLEntries loads the ACL entries for a book's collection
// and the supplied contact resource names in one query, mirroring
// prefetchCalendarACLEntries, so a REPORT or sync does not issue one ACL query
// per contact.
func (h *DavServer) prefetchAddressBookACLEntries(ctx context.Context, user *store.User, bookID int64, resourceNames []string) (map[string][]store.ACLEntry, error) {
	collectionPath := addressBookCollectionResourcePath(bookID)
	relevantPaths := make([]string, 0, 1+len(resourceNames))
	relevantPaths = append(relevantPaths, collectionPath)
	for _, resourceName := range resourceNames {
		relevantPaths = append(relevantPaths, objectStatePath(collectionPath, resourceName))
	}
	return h.prefetchACLEntries(ctx, user, relevantPaths)
}

// addressBookMemberAccess is what decider makes of privilege on the address
// book member resourceName: granted, denied or unaddressable. With no entry
// deciding it the member is denied; address books have no stored-share
// fallback.
func addressBookMemberAccess(resourceName, privilege string, decider *batchedObjectACLDecider) memberAccess {
	if access := decider.decide(resourceName, privilege); access != memberAccessUndecided {
		return access
	}
	return memberAccessDenied
}

func canReadAddressBookContactWithDecider(resourceName string, decider *batchedObjectACLDecider) bool {
	return addressBookMemberAccess(resourceName, "read", decider) == memberAccessGranted
}

func (h *DavServer) filterReadableAddressBookContacts(ctx context.Context, user *store.User, book *store.AddressBook, contacts []store.Contact) ([]store.Contact, error) {
	resourceNames := make([]string, 0, len(contacts))
	for _, contact := range contacts {
		resourceNames = append(resourceNames, contactResourceName(contact))
	}
	entriesByPath, err := h.prefetchAddressBookACLEntries(ctx, user, book.ID, resourceNames)
	if err != nil {
		return nil, err
	}
	decider := newBatchedObjectACLDecider(user, book.UserID, addressBookCollectionResourcePath(book.ID), entriesByPath)
	visible := make([]store.Contact, 0, len(contacts))
	for _, contact := range contacts {
		if canReadAddressBookContactWithDecider(contactResourceName(contact), decider) {
			visible = append(visible, contact)
		}
	}
	return visible, nil
}
