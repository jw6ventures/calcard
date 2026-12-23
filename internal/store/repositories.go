package store

import (
	"context"
	"time"
)

// UserRepository defines persistence operations for users.
type UserRepository interface {
	UpsertOAuthUser(ctx context.Context, subject, email, fullName, firstName string) (*User, error)
	GetByID(ctx context.Context, id int64) (*User, error)
	// ListByIDs lists the users with ids; an ID no user has is left out.
	ListByIDs(ctx context.Context, ids []int64) ([]User, error)
	GetByEmail(ctx context.Context, email string) (*User, error)
	ListActive(ctx context.Context) ([]User, error)
	// ListActiveContaining returns, in ListActive's order, exactly the active
	// users one of whose fields, lowered by strings.ToLower, holds one of the
	// terms search gives for that field (ActiveUserSearch). Terms must be
	// lowercase ASCII without NUL.
	ListActiveContaining(ctx context.Context, search ActiveUserSearch) ([]User, error)
	MarkOnboardingComplete(ctx context.Context, userID int64) error
	SetWeekStart(ctx context.Context, userID int64, weekStart time.Weekday) error
}

// CalendarRepository handles calendars lifecycle.
type CalendarRepository interface {
	GetByID(ctx context.Context, id int64) (*Calendar, error)
	ListByUser(ctx context.Context, userID int64) ([]Calendar, error)
	ListAccessible(ctx context.Context, userID int64) ([]CalendarAccess, error)
	GetAccessible(ctx context.Context, calendarID, userID int64) (*CalendarAccess, error)
	Create(ctx context.Context, cal Calendar) (*Calendar, error)
	Update(ctx context.Context, userID, id int64, name string, description, timezone, color *string) error
	UpdateProperties(ctx context.Context, id int64, props CalendarProperties) error
	Rename(ctx context.Context, userID, id int64, name string) error
	Delete(ctx context.Context, userID, id int64) error
}

// CalendarStateCreator is an atomic collection-creation backend for stores
// that do not use Store's PostgreSQL transaction. Implementations recheck the
// supplied lock conditions immediately before creating the collection.
type CalendarStateCreator interface {
	CreateCalendarAndState(ctx context.Context, cal Calendar, dead []DeadPropertyMutation, lockPreconditions []LockPrecondition, lockPath string, resourcePath func(calendarID int64) string) (*Calendar, error)
}

// EventRepository handles event storage.
type EventRepository interface {
	Upsert(ctx context.Context, event Event) (*Event, error)
	DeleteByUID(ctx context.Context, calendarID int64, uid string) error
	GetByUID(ctx context.Context, calendarID int64, uid string) (*Event, error)
	GetByResourceName(ctx context.Context, calendarID int64, resourceName string) (*Event, error)
	// ListMetadataByResourceNames reads the events the names address, each
	// without its body: it carries its identity, ETag, LastModified and
	// BodySize, and no RawICAL or derived columns.
	ListMetadataByResourceNames(ctx context.Context, calendarID int64, resourceNames []string) ([]Event, error)
	// ReadBodies reads the bodies of the events of the calendar whose row ids
	// are ids (MemberBodies), at most maxBytes of them by their current sizes
	// or a single larger one. The ids are those a metadata read returned, so
	// the bodies are those of the rows an access decision was taken on,
	// whatever their resource names. Each event also carries its identity,
	// ETag, LastModified, BodySize, DTStart, DTEnd and AllDay. It decides no
	// access: a caller pairs it with its access decision inside one
	// ReadSnapshot.
	ReadBodies(ctx context.Context, calendarID int64, ids []int64, maxBytes int) (MemberBodies[Event], error)
	ListForCalendar(ctx context.Context, calendarID int64) ([]Event, error)
	ListForCalendarPageAfter(ctx context.Context, calendarID, afterID int64, limit int, f EventFilter) ([]Event, error)
	// ListMetadataForCalendarPageAfter reads the page ListForCalendarPageAfter
	// reads, as ListMetadataByResourceNames reads an event: without its body.
	ListMetadataForCalendarPageAfter(ctx context.Context, calendarID, afterID int64, limit int, f EventFilter) ([]Event, error)
	ListForCalendarFiltered(ctx context.Context, calendarID int64, f EventFilter) ([]Event, error)
	ListForCalendarPaginated(ctx context.Context, calendarID int64, limit, offset int) (*PaginatedResult[Event], error)
	ListByUIDs(ctx context.Context, calendarID int64, uids []string) ([]Event, error)
	// ListChangesAfter reads up to limit changes of the calendar's change
	// stream following after, from one snapshot; tombstones are read only when
	// removals is set. Members are read as ListMetadataByResourceNames reads
	// them, without their bodies, so a page of thousands of changes holds no
	// stored object.
	ListChangesAfter(ctx context.Context, calendarID int64, after SyncCursor, removals bool, limit int) (SyncChanges[Event], error)
	ListRecentByUser(ctx context.Context, userID int64, limit int) ([]Event, error)
	MaxLastModified(ctx context.Context, calendarID int64) (time.Time, error)
	MoveToCalendar(ctx context.Context, fromCalendarID, toCalendarID int64, uid, destResourceName string) error
}

// AddressBookRepository manages address books.
type AddressBookRepository interface {
	GetByID(ctx context.Context, id int64) (*AddressBook, error)
	ListByUser(ctx context.Context, userID int64) ([]AddressBook, error)
	ListAccessible(ctx context.Context, userID int64) ([]AddressBook, error)
	Create(ctx context.Context, book AddressBook) (*AddressBook, error)
	UpdateProperties(ctx context.Context, id int64, displayName, description *string) error
	Delete(ctx context.Context, userID, id int64) error
}

// ContactRepository handles vCard storage.
type ContactRepository interface {
	Upsert(ctx context.Context, contact Contact) (*Contact, error)
	DeleteByUID(ctx context.Context, addressBookID int64, uid string) error
	GetByUID(ctx context.Context, addressBookID int64, uid string) (*Contact, error)
	ListForBook(ctx context.Context, addressBookID int64) ([]Contact, error)
	ListForBookPageAfter(ctx context.Context, addressBookID, afterID int64, limit int) ([]Contact, error)
	// ListMetadataForBookPageAfter reads the page ListForBookPageAfter reads,
	// each contact carrying its identity, ETag, LastModified and BodySize, and
	// no RawVCard or derived columns.
	ListMetadataForBookPageAfter(ctx context.Context, addressBookID, afterID int64, limit int) ([]Contact, error)
	// ListMetadataForBookPageAfterWithTerms reads the page
	// ListMetadataForBookPageAfter reads, every row of it, each contact marked
	// with whether its body may hold one of terms. MayHoldTerm is false only
	// when the body -- its folded lines unfolded as vcard.ContentLines unfolds
	// them and its ASCII letters lowercased -- contains none of terms with
	// their ASCII letters lowercased, so no property value of a contact marked
	// false holds a term, ASCII case aside. Terms are valid UTF-8 without NUL.
	ListMetadataForBookPageAfterWithTerms(ctx context.Context, addressBookID, afterID int64, limit int, terms []string) ([]ContactTermRow, error)
	ListForBookFiltered(ctx context.Context, addressBookID int64, f ContactFilter) ([]Contact, error)
	ListForBookPaginated(ctx context.Context, addressBookID int64, limit, offset int) (*PaginatedResult[Contact], error)
	// ListMetadataByUIDs reads the contacts holding the UIDs, as
	// ListMetadataForBookPageAfter reads them: without their bodies.
	ListMetadataByUIDs(ctx context.Context, addressBookID int64, uids []string) ([]Contact, error)
	// ListChangesAfter reads up to limit changes of the address book's change
	// stream following after, from one snapshot; tombstones are read only when
	// removals is set. Members are read as ListMetadataForBookPageAfter reads
	// them, without their bodies.
	ListChangesAfter(ctx context.Context, addressBookID int64, after SyncCursor, removals bool, limit int) (SyncChanges[Contact], error)
	ListRecentByUser(ctx context.Context, userID int64, limit int) ([]Contact, error)
	MaxLastModified(ctx context.Context, addressBookID int64) (time.Time, error)
	ListWithBirthdaysByUserLimit(ctx context.Context, userID int64, limit int) ([]Contact, error)
	// GetBirthdayContact reads the contact uid of the book as
	// ListWithBirthdaysByUserLimit lists it, without its stored vCard: nil
	// unless the user owns the book and the contact holds a birthday.
	GetBirthdayContact(ctx context.Context, userID, addressBookID int64, uid string) (*Contact, error)
	MoveToAddressBook(ctx context.Context, fromAddressBookID, toAddressBookID int64, uid, destResourceName string) error
	GetByResourceName(ctx context.Context, addressBookID int64, resourceName string) (*Contact, error)
	// ListMetadataByResourceNames reads the contacts the names address, as
	// ListMetadataForBookPageAfter reads them: without their bodies.
	ListMetadataByResourceNames(ctx context.Context, addressBookID int64, resourceNames []string) ([]Contact, error)
	// ReadBodies is EventRepository.ReadBodies for contacts; each contact
	// carries its identity, ETag, LastModified, BodySize and RawVCard.
	ReadBodies(ctx context.Context, addressBookID int64, ids []int64, maxBytes int) (MemberBodies[Contact], error)
	CopyToAddressBook(ctx context.Context, fromAddressBookID, toAddressBookID int64, uid, destResourceName, newETag string) (*Contact, error)
}

// AppPasswordRepository handles Basic Auth token storage.
type AppPasswordRepository interface {
	Create(ctx context.Context, token AppPassword) (*AppPassword, error)
	FindValidByUser(ctx context.Context, userID int64) ([]AppPassword, error)
	ListByUser(ctx context.Context, userID int64) ([]AppPassword, error)
	GetByID(ctx context.Context, id int64) (*AppPassword, error)
	// StillValid reports whether app password id still authenticates the user
	// userID signing in as email with the password tokenHash was issued for:
	// the row exists unrevoked and unexpired, it still holds tokenHash, and the
	// user's primary email is still email.
	StillValid(ctx context.Context, id, userID int64, email, tokenHash string) (bool, error)
	Revoke(ctx context.Context, id int64) error
	DeleteRevoked(ctx context.Context, id int64) error
	TouchLastUsed(ctx context.Context, id int64) error
	// ReplaceDigestCredentials swaps one app password's sealed HA1 columns in
	// a single compare-and-swap: it writes newMD5/newSHA256 (nil clears) only
	// while the row still holds oldMD5/oldSHA256, and reports whether it did.
	// A caller acting on a stale read therefore loses instead of overwriting.
	ReplaceDigestCredentials(ctx context.Context, id int64, newMD5, newSHA256, oldMD5, oldSHA256 *string) (bool, error)
	// PurgeDigestCredentials returns every app password's HA1 columns to NULL
	// and reports how many rows it changed. It never touches the token hash,
	// so no credential loses Basic access.
	PurgeDigestCredentials(ctx context.Context) (int64, error)
}

// DeletedResourceRepository handles tombstone tracking for sync.
type DeletedResourceRepository interface {
	DeleteByIdentity(ctx context.Context, resourceType string, collectionID int64, uid, resourceName string) error
	Cleanup(ctx context.Context, olderThan time.Duration) (int64, error)
}

// SessionRepository handles database-backed sessions.
type SessionRepository interface {
	Create(ctx context.Context, session Session) (*Session, error)
	GetByID(ctx context.Context, id string) (*Session, error)
	ListByUser(ctx context.Context, userID int64) ([]Session, error)
	TouchLastSeen(ctx context.Context, id string) error
	Delete(ctx context.Context, id string) error
	DeleteByUser(ctx context.Context, userID int64) error
	DeleteExpired(ctx context.Context) (int64, error)
}

// LockRepository handles WebDAV lock storage. It judges lock expiry by its own
// clock: its lookups return only the locks active by it, and a lock created
// with a zero ExpiresAt, or refreshed with a zero newExpiry, expires its
// timeout in seconds from it. Only ListByResourcesWithOwners, Create and
// Refresh return a lock's OwnerInfo: the other lookups serve decisions that
// never read it, so they do not fetch it.
type LockRepository interface {
	Create(ctx context.Context, lock Lock) (*Lock, error)
	GetByToken(ctx context.Context, token string) (*Lock, error)
	ListByResource(ctx context.Context, resourcePath string) ([]Lock, error)
	ListByResources(ctx context.Context, paths []string) ([]Lock, error)
	// ListByResourcesWithOwners is ListByResources with each lock's
	// OwnerInfo, for DAV:lockdiscovery.
	ListByResourcesWithOwners(ctx context.Context, paths []string) ([]Lock, error)
	ListByResourcePrefix(ctx context.Context, prefix string) ([]Lock, error)
	// ListByResourcePrefixes is ListByResourcePrefix for each of prefixes, no
	// one of which starts with another, in one read.
	ListByResourcePrefixes(ctx context.Context, prefixes []string) ([]Lock, error)
	MoveResourcePath(ctx context.Context, fromPath, toPath string) error
	DeleteByResourcePath(ctx context.Context, resourcePath string) error
	Delete(ctx context.Context, token string) error
	DeleteExpired(ctx context.Context) (int64, error)
	Refresh(ctx context.Context, token string, newTimeout int, newExpiry time.Time) (*Lock, error)
}

// DigestNonceRepository records the HTTP Digest nonce counts that have already
// been spent. The state is shared rather than per-process because a nonce this
// server issues verifies at every instance holding the configured session
// secret, and across a restart.
type DigestNonceRepository interface {
	// Consume claims one (nonce, count) pair for a token, reporting whether the
	// claim was the first. A false result is a replay.
	Consume(ctx context.Context, tokenID int64, nonce string, nonceCount uint32, expiresAt time.Time) (bool, error)
	DeleteExpired(ctx context.Context) (int64, error)
}

// LeadingACLEntries is one capped read of the ACLs of a list of resources.
type LeadingACLEntries struct {
	// Entries holds the whole ACL of each of the first Read resources, in
	// their order and each in ACE order.
	Entries []ACLEntry
	// Read is how many leading resources the read settled, at least one for a
	// read of any: the rest were left for a later read.
	Read int
}

// ACLRepository handles WebDAV access control entries.
type ACLRepository interface {
	SetACL(ctx context.Context, resourcePath string, entries []ACLEntry) error
	// UpdateACL replaces the resource's ACL with mutate's result. The ACL is
	// locked before it is read, so a caller that derives the new ACL from the old
	// one cannot lose a concurrent writer's entries. mutate runs inside the
	// transaction and must not block or touch the store.
	UpdateACL(ctx context.Context, resourcePath string, mutate func([]ACLEntry) ([]ACLEntry, error)) error
	// RevokePrincipalGrants removes, in one transaction, the principal's grants of
	// collectionPrivileges on collectionPath plus every grant the principal holds
	// on resources beneath it. The collection's other grants are the owner's to
	// manage through the ACL method on that collection. A member grant records
	// no origin, so one a share left behind cannot be told from one the owner
	// set through the ACL method on that resource, and both are taken: a revoked
	// principal keeps no access anywhere in the collection, even where the owner
	// had granted it separately. Deny entries are never removed: revoking access
	// must not widen it. When the principal is left without access to the
	// collection, the locks they hold on it and beneath it are deleted in the same
	// transaction, since they could only keep the owner from writing; the
	// collection's owner, and a principal another entry still admits, keep theirs.
	// No lock refuses the revocation.
	RevokePrincipalGrants(ctx context.Context, collectionPath, principalHref string, collectionPrivileges []string) error
	ListByResource(ctx context.Context, resourcePath string) ([]ACLEntry, error)
	ListByResources(ctx context.Context, resourcePaths []string) ([]ACLEntry, error)
	// ListByLeadingResources reads the ACLs of as many leading resourcePaths,
	// which are distinct, as hold at most maxEntries entries together, or of
	// the first alone when it holds more.
	ListByLeadingResources(ctx context.Context, resourcePaths []string, maxEntries int) (LeadingACLEntries, error)
	ListByResourcesAndPrincipals(ctx context.Context, resourcePaths, principalHrefs []string) ([]ACLEntry, error)
	ListByPrincipal(ctx context.Context, principalHref string) ([]ACLEntry, error)
	ListByPrincipals(ctx context.Context, principalHrefs []string) ([]ACLEntry, error)
	MoveResourcePath(ctx context.Context, fromPath, toPath string) error
	Delete(ctx context.Context, resourcePath string) error
}

// DeadPropertyRepository persists WebDAV properties that are not computed by
// the server.
type DeadPropertyRepository interface {
	ListByResources(ctx context.Context, resourcePaths []string) ([]DeadProperty, error)
	// ListByResourcesSelected reads one page of the dead properties of the
	// resources at paths -- only those named in names, or every one when
	// names is nil -- in order of their path's first position in paths, then
	// namespace and local name, starting after the property after when it is
	// set (one a previous read of the same paths and names returned). A page
	// holds at most DeadPropertyPageRows properties and, with a positive
	// maxBytes, the leading ones whose DeadPropertyReadSize totals at most
	// maxBytes; it reports any matching property it left out.
	ListByResourcesSelected(ctx context.Context, paths []string, names []QName, after *DeadProperty, maxBytes int) (DeadPropertyPage, error)
	// ListNamesByResources pages the dead properties of the resources at
	// paths as ListByResourcesSelected pages all of them, leaving InnerXML
	// empty: it never reads a value, which RFC 4918 §9.1's DAV:propname does
	// not send, so each is sized by its path and name alone.
	ListNamesByResources(ctx context.Context, paths []string, after *DeadProperty, maxBytes int) (DeadPropertyPage, error)
	// Apply applies mutations to the dead properties of resourcePath as one
	// unit, refusing with ErrDeadPropertyQuota, and writing nothing, a write
	// that sets a property past the per-resource quotas.
	Apply(ctx context.Context, resourcePath string, mutations []DeadPropertyMutation) error
}

// DeadPropertyPage is one page of DeadPropertyRepository.ListByResourcesSelected
// or ListNamesByResources.
type DeadPropertyPage struct {
	// Properties are the properties read, in the order the read takes them.
	Properties []DeadProperty
	// Truncated reports that a matching property was left out, by the row
	// or the byte cap; NextSize is then the DeadPropertyReadSize of the first
	// one left out, the property a read after the last of Properties starts
	// with, and -1 otherwise.
	Truncated bool
	NextSize  int
}
