package store

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
)

// DAVResourceState identifies the exact object state on which the HTTP layer
// based its conditional and privilege checks. It deliberately carries nothing
// else collection-wide: the collection ctag counts every member write, so
// requiring it to hold would fail an operation on one member whenever an
// unrelated sibling was written. ACL, when set, pins the ACL entries the
// privilege checks were decided on. LastModified, when set, pins the
// modification date an RFC 9110 §13.1.4 If-Unmodified-Since was evaluated
// against, which moves without the entity tag when the resource's ACL is
// changed.
//
// BodyUnread marks the state of a member a metadata read returned, without
// its body: RawData is empty and is not compared. The body is pinned instead
// by the ETag, which every write derives from the body it stores, together
// with the row's ID and LastModified, which every write of the row moves
// (db.sql's touch_last_modified trigger); the state holds only while all
// three are what the read found.
type DAVResourceState struct {
	Exists       bool
	ID           int64
	UID          string
	ResourceName string
	ETag         string
	RawData      string
	LastModified time.Time
	ACL          *ACLGuard
	BodyUnread   bool
}

type ContactTransferExpectation struct {
	Source      DAVResourceState
	Destination DAVResourceState
	ACL         *ACLGuard
	Overwrite   bool
}

// ACLGuard pins the ACL entries a request's privilege checks were decided on.
// A write that carries one re-reads those entries under its locks and fails
// with ErrResourceStateChanged if any changed, so an ACL change landing between
// the handler's check and the write is not bypassed; the HTTP layer retries,
// and the retry's check sees the new ACL. Every ACL write holds the DAV path
// locks of the resource it changes and of that resource's collection, which a
// member write holds as well, so the entries cannot change again before the
// guarded write commits.
type ACLGuard struct {
	paths       []string
	fingerprint [sha256.Size]byte
}

// NewACLGuard pins entries as everything stored for resourcePaths.
func NewACLGuard(resourcePaths []string, entries []ACLEntry) *ACLGuard {
	return &ACLGuard{paths: slices.Clone(resourcePaths), fingerprint: aclFingerprint(entries)}
}

// VisibilityPin pins whether a requester could read a resource, as decided
// from the ACL entries stored at its decision paths, its own and its
// collection's. Only the decision is pinned: an ACL change that leaves it as
// it was fails nothing, so the write's outcome tells the requester nothing of
// an ACL they may not read. Every ACL write holds the path of the resource it
// changes exclusively, which conflicts with the precondition's resource and
// ancestors held shared, so the decision cannot change again before the
// write commits.
type VisibilityPin struct {
	guard    ACLGuard
	readable bool
	// readableFrom decides, from the entries stored at the guarded paths,
	// whether the requester may read the resource, by the rules readable
	// was decided by.
	readableFrom func(entries []ACLEntry) bool
	// stale reports that the entries pinned decide otherwise than readable:
	// it was decided partly from state read before them, such as the
	// requester's stored access to a calendar, which an ACL write committed
	// in between left behind. The pin then never holds, so the request
	// decides again from fresh reads.
	stale bool
}

// NewVisibilityPin pins readable, decided by readableFrom from entries, all
// that is stored at resourcePaths.
func NewVisibilityPin(resourcePaths []string, entries []ACLEntry, readable bool, readableFrom func(entries []ACLEntry) bool) *VisibilityPin {
	return &VisibilityPin{
		guard:        *NewACLGuard(resourcePaths, entries),
		readable:     readable,
		readableFrom: readableFrom,
		stale:        readableFrom(entries) != readable,
	}
}

// visibilityPinHoldsTx reports whether pin's requester may still read its
// resource as it was pinned, decided again only once the entries it was
// decided from have changed.
func visibilityPinHoldsTx(ctx context.Context, tx *sql.Tx, pin VisibilityPin) (bool, error) {
	if pin.stale {
		return false, nil
	}
	entries, err := aclEntriesTx(ctx, tx, pin.guard.paths)
	if err != nil {
		return false, err
	}
	if aclFingerprint(entries) == pin.guard.fingerprint {
		return true, nil
	}
	return pin.readableFrom(entries) == pin.readable, nil
}

// aclFingerprint digests the parts of entries an ACL decision reads, in an
// order independent of how they were fetched.
func aclFingerprint(entries []ACLEntry) [sha256.Size]byte {
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b ACLEntry) int {
		return cmp.Or(
			cmp.Compare(a.ResourcePath, b.ResourcePath),
			cmp.Compare(a.Position, b.Position),
			cmp.Compare(a.PrincipalHref, b.PrincipalHref),
			cmp.Compare(a.Privilege, b.Privilege),
			compareBool(a.IsGrant, b.IsGrant),
		)
	})
	hash := sha256.New()
	for _, entry := range sorted {
		fmt.Fprintf(hash, "%q %d %q %q %t\n", entry.ResourcePath, entry.Position, entry.PrincipalHref, entry.Privilege, entry.IsGrant)
	}
	var sum [sha256.Size]byte
	hash.Sum(sum[:0])
	return sum
}

func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	default:
		return -1
	}
}

// validateACLGuardTx re-reads the guarded ACL inside tx. The caller must
// already hold the DAV path locks that exclude ACL writes to those paths.
func validateACLGuardTx(ctx context.Context, tx *sql.Tx, guard *ACLGuard) error {
	if guard == nil {
		return nil
	}
	const query = `SELECT resource_path, principal_href, is_grant, privilege, ace_order FROM acl_entries WHERE resource_path = ANY($1)`
	rows, err := tx.QueryContext(ctx, query, pq.Array(guard.paths))
	if err != nil {
		return err
	}
	defer rows.Close()
	var current []ACLEntry
	for rows.Next() {
		var entry ACLEntry
		if err := rows.Scan(&entry.ResourcePath, &entry.PrincipalHref, &entry.IsGrant, &entry.Privilege, &entry.Position); err != nil {
			return err
		}
		current = append(current, entry)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if aclFingerprint(current) != guard.fingerprint {
		return ErrResourceStateChanged
	}
	return nil
}

// aclEntriesTx reads the ACL entries stored at resourcePaths inside tx, as
// ListByResources reads them.
func aclEntriesTx(ctx context.Context, tx *sql.Tx, resourcePaths []string) ([]ACLEntry, error) {
	if len(resourcePaths) == 0 {
		return nil, nil
	}
	const query = `SELECT id, resource_path, principal_href, is_grant, privilege, ace_order, created_at FROM acl_entries WHERE resource_path = ANY($1) ORDER BY resource_path, ace_order, id`
	rows, err := tx.QueryContext(ctx, query, pq.Array(resourcePaths))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanACLEntries(rows)
}

// validateACLGuardFallback is validateACLGuardTx for a store without a
// connection pool, which has no transaction to hold the check in place.
func validateACLGuardFallback(ctx context.Context, acl ACLRepository, guard *ACLGuard) error {
	if guard == nil || acl == nil {
		return nil
	}
	current, err := acl.ListByResources(ctx, guard.paths)
	if err != nil {
		return err
	}
	if aclFingerprint(current) != guard.fingerprint {
		return ErrResourceStateChanged
	}
	return nil
}

// calendarCollectionLockPath and addressBookCollectionLockPath are the
// canonical DAV paths of a collection, which every write to one of its members
// serializes on whatever spelling its request used.
func calendarCollectionLockPath(calendarID int64) string {
	return "/dav/calendars/" + strconv.FormatInt(calendarID, 10)
}

func addressBookCollectionLockPath(addressBookID int64) string {
	return "/dav/addressbooks/" + strconv.FormatInt(addressBookID, 10)
}

// lockCollectionRowsTx takes the rows of the collections a member write
// changes, in ascending id order. The sync-stamp triggers read and advance
// those rows' updated_at, so the lock has to be held before the first member
// row is written: a writer that stamped first and waited for the row after
// could commit a stamp older than a token handed out while it waited. Taking
// the rows in one order also keeps two writes reaching the same pair in
// opposite orders, such as MOVEs in opposite directions, from deadlocking. FOR
// NO KEY UPDATE is the lock the triggers' UPDATEs take; FOR UPDATE would also
// block the foreign-key checks of member inserts. A collection that no longer
// exists is ErrResourceStateChanged, the same answer the HTTP layer retries on.
func lockCollectionRowsTx(ctx context.Context, tx *sql.Tx, table string, ids ...int64) error {
	ordered := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id > 0 {
			ordered = append(ordered, id)
		}
	}
	slices.Sort(ordered)
	query := `SELECT 1 FROM ` + table + ` WHERE id=$1 FOR NO KEY UPDATE`
	for _, id := range slices.Compact(ordered) {
		var present int
		if err := tx.QueryRowContext(ctx, query, id).Scan(&present); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrResourceStateChanged
			}
			return err
		}
	}
	return nil
}

// EventDAVResourceState is the state a decision taken on event pins. An event
// a metadata read returned, its RawICAL empty and its BodySize set, has its
// body pinned as BodyUnread describes.
func EventDAVResourceState(event *Event) DAVResourceState {
	if event == nil {
		return DAVResourceState{}
	}
	state := DAVResourceState{
		Exists: true, ID: event.ID, UID: event.UID, ResourceName: storedResourceName(*event),
		ETag: event.ETag, RawData: event.RawICAL,
	}
	if event.RawICAL == "" && event.BodySize > 0 {
		state.BodyUnread, state.LastModified = true, event.LastModified
	}
	return state
}

// ContactDAVResourceState is the state a decision taken on contact pins. A
// contact a metadata read returned, its RawVCard empty and its BodySize set,
// has its body pinned as BodyUnread describes.
func ContactDAVResourceState(contact *Contact) DAVResourceState {
	if contact == nil {
		return DAVResourceState{}
	}
	state := DAVResourceState{
		Exists: true, ID: contact.ID, UID: contact.UID, ResourceName: storedContactResourceName(*contact),
		ETag: contact.ETag, RawData: contact.RawVCard,
	}
	if contact.RawVCard == "" && contact.BodySize > 0 {
		state.BodyUnread, state.LastModified = true, contact.LastModified
	}
	return state
}

// CreateCalendarAndState creates a calendar collection together with the DAV
// state bound to it at creation time: the dead properties the request set, and
// any lock held on the Request-URI, which moves to the new collection's
// canonical path. The transaction serializes and rechecks the supplied lock
// conditions before writing. RFC 4791 §5.3.1 makes MKCALENDAR all-or-none, so
// every state change shares one transaction; a failure anywhere leaves no
// collection, no dead property rows, and the lock still on its original path.
// resourcePath maps the new calendar's ID to that canonical path, which the
// insert is what determines. A store without a connection pool must provide an
// atomic CalendarState backend whenever dead properties or locks are part of
// the operation; best-effort compensation cannot satisfy the all-or-none rule.
func (s *Store) CreateCalendarAndState(ctx context.Context, cal Calendar, dead []DeadPropertyMutation, lockPreconditions []LockPrecondition, lockPath string, resourcePath func(calendarID int64) string) (*Calendar, error) {
	if s == nil || s.Calendars == nil {
		return nil, ErrNotFound
	}
	if s.pool == nil {
		if s.CalendarState != nil {
			return s.CalendarState.CreateCalendarAndState(ctx, cal, dead, lockPreconditions, lockPath, resourcePath)
		}
		if len(dead) != 0 || len(lockPreconditions) != 0 || s.Locks != nil {
			return nil, ErrAtomicStateUnsupported
		}
		return s.Calendars.Create(ctx, cal)
	}

	tx, err := s.BeginTx(ctx, DeadPropertyQuotaTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, collectionNamingLockPaths(CollectionKindCalendar, cal.Name, cal.Slug)...); err != nil {
		return nil, err
	}
	if cal.Slug != nil {
		if err := calendarSegmentTakenTx(ctx, tx, cal.UserID, *cal.Slug); err != nil {
			return nil, err
		}
	}
	created, err := createCalendarTx(ctx, tx, cal)
	if err != nil {
		return nil, err
	}
	statePath := resourcePath(created.ID)
	if len(dead) != 0 {
		if err := applyDeadPropertyMutationsTx(ctx, tx, statePath, dead); err != nil {
			return nil, err
		}
	}
	if err := moveLocksTx(ctx, tx, lockPath, statePath); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return created, nil
}

// calendarSegmentTakenTx is ErrConflict when one of userID's own calendars
// already answers at segment, by its slug or its name, matched without regard
// to case as MKCALENDAR checks the location before it creates: a calendar
// another request created while this one waited for the naming locks, as the
// user's default calendar, which has no slug, is. The segment would otherwise
// name both.
func calendarSegmentTakenTx(ctx context.Context, tx *sql.Tx, userID int64, segment string) error {
	var taken bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM calendars WHERE user_id=$1 AND (LOWER(slug)=LOWER($2) OR LOWER(name)=LOWER($2)))`, userID, segment).Scan(&taken); err != nil {
		return err
	}
	if taken {
		return ErrConflict
	}
	return nil
}

// validateLockPreconditionsTx serializes the transaction on the precondition
// paths and then checks that the request may write under the locks on them,
// that every lock token a precondition requires is still active
// (CheckLockPreconditions), and that every resource state a precondition pins
// still holds (validateStatePinsTx). UNLOCK deletes a lock under the path
// locks of the resource it is on, so a token found here is not unlocked
// before the commit. The reads see what an earlier holder of the paths
// committed only under pathLockedTxOptions.
//
// A precondition path that is an ancestor of another one is named so that a
// depth-infinity lock there is honoured, not because the request targets it.
// It is therefore not a target of its own, and davPathLocks decides how it is
// held as the other path's ancestor: exclusively when it is the collection
// directly containing that path, shared when it is further up. A member write
// thereby excludes its siblings without also excluding every collection of its
// kind, which the per-kind root it names as its collection's parent would do.
//
// alsoSerialize names paths a later step of the same transaction takes
// exclusively in its own right, so no precondition below one of them needs a
// lock of its own. They join this acquisition so the transaction
// settles its whole exclusive set in one ordered pass: a path taken shared here
// as an ancestor and exclusively later would be an upgrade that two
// transactions holding it shared can deadlock on. That later step writes them
// whether or not the request carried any precondition, so they are acquired
// even when there is nothing to validate.
func validateLockPreconditionsTx(ctx context.Context, tx *sql.Tx, preconditions []LockPrecondition, alsoSerialize ...string) error {
	return validateLockPreconditionsHoldingTx(ctx, tx, preconditions, nil, alsoSerialize...)
}

// validateLockPreconditionsHoldingTx is validateLockPreconditionsTx for a
// member write that also holds the identity locks identityKeys names, which it
// takes in the statement taking the path locks, after them, saving the round
// trip of acquireDAVObjectIdentityLocks inside the collection's critical
// section.
func validateLockPreconditionsHoldingTx(ctx context.Context, tx *sql.Tx, preconditions []LockPrecondition, identityKeys []string, alsoSerialize ...string) error {
	if err := serializeLockPreconditionsTx(ctx, tx, preconditions, identityKeys, alsoSerialize...); err != nil {
		return err
	}
	if len(preconditions) == 0 {
		return nil
	}
	locks, err := activeLocksForPreconditionsTx(ctx, tx, preconditions)
	if err != nil {
		return err
	}
	if err := CheckLockPreconditions(preconditions, locks); err != nil {
		return err
	}
	return validateStatePinsTx(ctx, tx, preconditions)
}

// pathLockedTxOptions are the options of every transaction that reads state
// once it holds DAV path or identity advisory locks and relies on seeing what
// the lock's previous holder committed: a lock token an UNLOCK withdrew, a
// collection a MKCOL created, a lock's expiry. Only READ COMMITTED takes a
// snapshot per statement. Under a session default of REPEATABLE READ or
// SERIALIZABLE the transaction's first statement fixes its snapshot, ahead of
// the wait for the lock, and every later read would see the state from before
// the wait.
func pathLockedTxOptions() *sql.TxOptions {
	return &sql.TxOptions{Isolation: sql.LevelReadCommitted}
}

// validateStatePinsTx fails with ErrLockTokenWithdrawn when a resource a
// precondition's StatePin names is no longer in the pinned state, the URL
// its Binding records no longer names it, or its Visibility no longer holds.
func validateStatePinsTx(ctx context.Context, tx *sql.Tx, preconditions []LockPrecondition) error {
	for _, precondition := range preconditions {
		if precondition.Binding != nil {
			holds, err := urlBindingHoldsTx(ctx, tx, *precondition.Binding)
			if err != nil {
				return err
			}
			if !holds {
				return ErrLockTokenWithdrawn
			}
		}
		if precondition.Visibility != nil {
			holds, err := visibilityPinHoldsTx(ctx, tx, *precondition.Visibility)
			if err != nil {
				return err
			}
			if !holds {
				return ErrLockTokenWithdrawn
			}
		}
		if precondition.StatePin == nil {
			continue
		}
		holds, err := statePinHoldsTx(ctx, tx, precondition.ResourcePath, *precondition.StatePin)
		if err != nil {
			return err
		}
		if !holds {
			return ErrLockTokenWithdrawn
		}
	}
	return nil
}

// urlBindingHoldsTx reports whether the URL binding records still names what
// it named: the collection its segment resolves to by the rules the DAV layer
// resolves it by, and the member its member segment reaches there, or another
// member the requester may no more read than the one it named
// (URLBinding.Concealed).
func urlBindingHoldsTx(ctx context.Context, tx *sql.Tx, binding URLBinding) (bool, error) {
	if binding.Segment != "" {
		collectionID, err := boundCollectionTx(ctx, tx, binding)
		if err != nil || collectionID != binding.CollectionID {
			return false, err
		}
	}
	if len(binding.MemberNames) == 0 {
		return true, nil
	}
	members, collectionColumn := "events", "calendar_id"
	if binding.Kind == CollectionKindAddressBook {
		members, collectionColumn = "contacts", "address_book_id"
	}
	rows, err := tx.QueryContext(ctx, `SELECT resource_name FROM `+members+` WHERE `+collectionColumn+`=$1 AND resource_name = ANY($2)`,
		binding.CollectionID, pq.Array(binding.MemberNames))
	if err != nil {
		return false, err
	}
	defer rows.Close()
	stored := make(map[string]struct{}, len(binding.MemberNames))
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return false, err
		}
		stored[name] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	named := binding.MemberFallback
	for _, name := range binding.MemberNames {
		if _, ok := stored[name]; ok {
			named = name
			break
		}
	}
	if named == binding.Member {
		return true, nil
	}
	pin, ok := binding.Concealed[named]
	if !ok {
		return false, nil
	}
	return visibilityPinHoldsTx(ctx, tx, *pin)
}

// boundCollectionTx is the collection binding's segment names for its user
// now, 0 for none or for one it names ambiguously: an address book of theirs
// by name, or a calendar they can reach ranked by BindCalendarSegment.
func boundCollectionTx(ctx context.Context, tx *sql.Tx, binding URLBinding) (int64, error) {
	if binding.Kind == CollectionKindAddressBook {
		rows, err := tx.QueryContext(ctx, `SELECT id FROM address_books WHERE user_id=$1 AND name=$2`, binding.UserID, binding.Segment)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return 0, err
			}
			ids = append(ids, id)
		}
		if len(ids) != 1 {
			return 0, rows.Err()
		}
		return ids[0], rows.Err()
	}
	rows, err := tx.QueryContext(ctx, boundCalendarCandidatesQuery, binding.UserID, binding.Segment, strings.ToLower(binding.Segment))
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var named int64
	best, ambiguous := CalendarUnbound, false
	for rows.Next() {
		var id int64
		var own bool
		var slug sql.NullString
		var name string
		if err := rows.Scan(&id, &own, &slug, &name); err != nil {
			return 0, err
		}
		switch rank := BindCalendarSegment(own, nullableString(slug), name, binding.Segment); {
		case rank < best:
			named, best, ambiguous = id, rank, false
		case rank == best && rank != CalendarUnbound:
			ambiguous = true
		}
	}
	if ambiguous {
		return 0, rows.Err()
	}
	return named, rows.Err()
}

// boundCalendarCandidatesQuery reads the calendars a segment ($2, lowercased
// $3) could name for user $1 by slug or name among those ListAccessible
// lists. Like that listing, it narrows to the calendars the user owns or a
// grant entry naming them is stored at (sharedCalendarCandidateIDsExpr)
// before the access predicates decide, so a segment every tenant has a
// calendar of does not evaluate them for each of those calendars.
var boundCalendarCandidatesQuery = `
SELECT c.id, c.user_id = $1, c.slug, c.name
FROM calendars c
WHERE c.id IN (
          SELECT owned.id FROM calendars owned WHERE owned.user_id = $1
          UNION ALL
          ` + sharedCalendarCandidateIDsExpr("$1") + `
      )
  AND (c.slug = $3 OR c.name = $2)
  AND (c.user_id = $1 OR ` + calendarACLAnyAccessExpr("$1") + ` OR ` + calendarObjectACLAnyAccessExpr("$1") + `)`

// CalendarSegmentBinding ranks how a collection segment that is not an ID
// names a calendar a user can reach, strongest first. A slug is the URL a
// client bound by MKCALENDAR (RFC 4791 §5.3.1), so it outranks any display
// name, and the user's own calendars outrank those shared with them.
type CalendarSegmentBinding int

const (
	CalendarBoundByOwnSlug CalendarSegmentBinding = iota
	CalendarBoundByOwnName
	CalendarBoundBySharedSlug
	CalendarBoundBySharedName
	CalendarUnbound
)

// BindCalendarSegment ranks how segment names a calendar with slug and name,
// own when the user it is resolved for owns it.
func BindCalendarSegment(own bool, slug *string, name, segment string) CalendarSegmentBinding {
	slugMatches := slug != nil && *slug == strings.ToLower(segment)
	switch {
	case slugMatches && own:
		return CalendarBoundByOwnSlug
	case name == segment && own:
		return CalendarBoundByOwnName
	case slugMatches:
		return CalendarBoundBySharedSlug
	case name == segment:
		return CalendarBoundBySharedName
	}
	return CalendarUnbound
}

// urlBindingPaths are the paths a write rebinding binding's collection segment
// holds exclusively: the pending path a MKCOL of a collection under that
// segment takes, and the segment's naming locks, which every write giving a
// collection a name or slug the segment could match takes
// (collectionNamingLockPaths). A rename of the bound collection away holds its
// own path, which a precondition's resource lies in.
func urlBindingPaths(binding URLBinding) []string {
	if binding.Segment == "" {
		return nil
	}
	prefix := "/dav/calendars/.pending/"
	if binding.Kind == CollectionKindAddressBook {
		prefix = "/dav/addressbooks/.pending/"
	}
	paths := []string{prefix + strconv.FormatInt(binding.UserID, 10) + "/" + binding.Segment, collectionSegmentLockPath(binding.Kind, binding.Segment)}
	if lower := strings.ToLower(binding.Segment); binding.Kind == CollectionKindCalendar && lower != binding.Segment {
		paths = append(paths, collectionSegmentLockPath(binding.Kind, lower))
	}
	return paths
}

// collectionNamingLockPaths are the naming locks a write giving a collection of
// kind name, and a calendar slug, holds exclusively: those of the segments
// that could name it by them, the name itself and the slug, which a calendar
// segment matches lowercased. They are no paths of any user's, so a rename of
// a collection shared with others serializes against their URLs as well.
func collectionNamingLockPaths(kind, name string, slug *string) []string {
	paths := []string{collectionSegmentLockPath(kind, name)}
	if slug != nil && *slug != name {
		paths = append(paths, collectionSegmentLockPath(kind, *slug))
	}
	return paths
}

// collectionSegmentLockPath is the naming lock of segment among collections of
// kind. It holds no slash, so it has no ancestors to lock with it.
func collectionSegmentLockPath(kind, segment string) string {
	return kind + "-segment:" + url.PathEscape(segment)
}

// collectionNamingPathsTx are the naming locks (collectionNamingLockPaths) of
// the stored calendar or address book resourcePath is or lies in, none for a
// path in no stored collection. A write that changes what a segment naming
// that collection names without renaming it, an ACL write on a calendar,
// which can make it reachable to a user whose segment then names it, or a
// delete, which can leave a segment naming another collection or none, holds
// them exclusively with its other locks. They are read before any lock is
// held, so the write follows its acquisition with checkCollectionNamingTx.
func collectionNamingPathsTx(ctx context.Context, tx *sql.Tx, resourcePath string) ([]string, error) {
	kind, name, slug, found, err := collectionNamesTx(ctx, tx, resourcePath)
	if err != nil || !found {
		return nil, err
	}
	return collectionNamingLockPaths(kind, name, slug), nil
}

// collectionNamesTx reads the kind, name and, for a calendar, slug of the
// stored calendar or address book resourcePath is or lies in; found is false
// for a path in no stored collection.
func collectionNamesTx(ctx context.Context, tx *sql.Tx, resourcePath string) (kind, name string, slug *string, found bool, err error) {
	table, id, ok := collectionOfPath(resourcePath)
	if !ok {
		return "", "", nil, false, nil
	}
	kind = CollectionKindAddressBook
	var storedSlug sql.NullString
	if table == "calendars" {
		kind = CollectionKindCalendar
		err = tx.QueryRowContext(ctx, `SELECT name, slug FROM calendars WHERE id=$1`, id).Scan(&name, &storedSlug)
	} else {
		err = tx.QueryRowContext(ctx, `SELECT name FROM address_books WHERE id=$1`, id).Scan(&name)
	}
	if collectionNamingReadHook != nil {
		collectionNamingReadHook()
	}
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", "", nil, false, nil
	case err != nil:
		return "", "", nil, false, err
	}
	return kind, name, nullableString(storedSlug), true, nil
}

// collectionNamingReadHook, set only by tests, runs after each read of a
// collection's names, so a test can commit a rename between that read and
// the locks taken by it.
var collectionNamingReadHook func()

// errCollectionRenamed reports that a collection was renamed between the read
// of its names and the acquisition of their naming locks with its path.
var errCollectionRenamed = errors.New("collection renamed while its naming locks were taken")

// namingLockAttempts bounds how often a transaction taking a collection's
// naming locks starts over after finding it renamed meanwhile.
const namingLockAttempts = 3

// retryRenamedCollection runs attempt, one whole transaction that takes
// collections' naming locks, and runs it again from its start while it fails
// with errCollectionRenamed, so it reads the names again and takes all its
// locks in one ordered pass. It never waits for a lock while holding others,
// which a write holding the new name's lock and waiting for the collection's
// path would close a deadlock with. A collection renamed on every attempt
// fails the write with ErrResourceStateChanged.
func retryRenamedCollection(attempt func() error) error {
	for range namingLockAttempts {
		if err := attempt(); !errors.Is(err, errCollectionRenamed) {
			return err
		}
	}
	return ErrResourceStateChanged
}

// checkCollectionNamingTx fails with errCollectionRenamed when the collection
// resourcePath is or lies in has a name or slug whose naming lock is not among
// held, the locks the caller took with the collection's path from the names
// collectionNamingPathsTx read before. No rename commits while that path is
// held, so names that check stay the collection's until the caller commits.
func checkCollectionNamingTx(ctx context.Context, tx *sql.Tx, resourcePath string, held []string) error {
	current, err := collectionNamingPathsTx(ctx, tx, resourcePath)
	if err != nil {
		return err
	}
	for _, namingPath := range current {
		if !slices.Contains(held, namingPath) {
			return errCollectionRenamed
		}
	}
	return nil
}

// renameNamingPathsTx are the naming locks a write giving the collection at
// collectionPath, of kind, the name name holds exclusively: none when the
// collection carries that name already, since a write keeping its name
// changes nothing a segment names and would otherwise wait for every write on
// a URL naming any user's collection of that name; otherwise the new name's
// and the old name's and slug's, since a segment matching the old name can
// name another collection once this one leaves it, as when two calendars tie
// for it, or none, though its new name matches a segment it answered to
// already. They are returned with the names read, which the write checks
// again once its locks are held (checkCollectionUnrenamedTx).
func renameNamingPathsTx(ctx context.Context, tx *sql.Tx, kind, collectionPath, name string) (lock, read []string, err error) {
	_, current, slug, found, err := collectionNamesTx(ctx, tx, collectionPath)
	if err != nil {
		return nil, nil, err
	}
	if found {
		read = collectionNamingLockPaths(kind, current, slug)
		if current == name {
			return nil, read, nil
		}
	}
	lock = slices.Clone(read)
	for _, namingPath := range collectionNamingLockPaths(kind, name, nil) {
		if !slices.Contains(lock, namingPath) {
			lock = append(lock, namingPath)
		}
	}
	return lock, read, nil
}

// checkCollectionUnrenamedTx fails with errCollectionRenamed when the
// collection at collectionPath no longer has the names renameNamingPathsTx
// read before the caller took its path: a rename committed in between could
// have given it the name the caller then took no naming lock for.
func checkCollectionUnrenamedTx(ctx context.Context, tx *sql.Tx, collectionPath string, read []string) error {
	current, err := collectionNamingPathsTx(ctx, tx, collectionPath)
	if err != nil {
		return err
	}
	if !slices.Equal(current, read) {
		return errCollectionRenamed
	}
	return nil
}

// memberACLNamingPathsTx are the naming locks a write moving the event at
// fromStatePath in calendar fromCalendarID to toStatePath in calendar
// toCalendarID, or removing the one at toStatePath, holds: those of both
// calendars when ACL entries leave one of them. An entry granting a user
// access to a member makes its calendar reachable to them (aclNamingPathsTx),
// so a member carrying entries that moves to another calendar, or one carrying
// entries that a delete, a COPY or a MOVE onto it removes, can change what one
// of their URL segments names. A removal passes no fromStatePath and the
// calendar it removes from as both. They are read before any lock is held, so
// the write checks them again with checkMemberACLNamingTx once its locks are.
func memberACLNamingPathsTx(ctx context.Context, tx *sql.Tx, fromCalendarID, toCalendarID int64, fromStatePath, toStatePath string) ([]string, error) {
	var leaving []string
	if fromCalendarID != toCalendarID && fromStatePath != "" {
		leaving = append(leaving, fromStatePath)
	}
	if toStatePath != "" && toStatePath != fromStatePath {
		leaving = append(leaving, toStatePath)
	}
	if len(leaving) == 0 {
		return nil, nil
	}
	var carried bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM acl_entries WHERE resource_path = ANY($1))`,
		pq.Array(leaving)).Scan(&carried); err != nil || !carried {
		return nil, err
	}
	calendars := []int64{fromCalendarID}
	if toCalendarID != fromCalendarID {
		calendars = append(calendars, toCalendarID)
	}
	var naming []string
	for _, calendarID := range calendars {
		paths, err := collectionNamingPathsTx(ctx, tx, calendarCollectionLockPath(calendarID))
		if err != nil {
			return nil, err
		}
		naming = append(naming, paths...)
	}
	return naming, nil
}

// checkMemberACLNamingTx fails with errCollectionRenamed when the write
// memberACLNamingPathsTx describes needs a naming lock that is not among held,
// read again once the write holds the calendars it touches: an ACL write or
// rename committed in between could have changed what it needs.
func checkMemberACLNamingTx(ctx context.Context, tx *sql.Tx, fromCalendarID, toCalendarID int64, fromStatePath, toStatePath string, held []string) error {
	needed, err := memberACLNamingPathsTx(ctx, tx, fromCalendarID, toCalendarID, fromStatePath, toStatePath)
	if err != nil {
		return err
	}
	for _, namingPath := range needed {
		if !slices.Contains(held, namingPath) {
			return errCollectionRenamed
		}
	}
	return nil
}

// aclNamingPathsTx are the naming locks an ACL write at resourcePath holds:
// those of the calendar it is or lies in, which an entry granting access to it
// or to one of its members can make reachable to a user whose segment then
// names it, or unreachable to one whose segment named it. An address book
// segment names one of the user's own books whatever their ACLs, so an ACL
// write on one holds none.
func aclNamingPathsTx(ctx context.Context, tx *sql.Tx, resourcePath string) ([]string, error) {
	if !strings.HasPrefix(resourcePath, "/dav/calendars/") {
		return nil, nil
	}
	return collectionNamingPathsTx(ctx, tx, resourcePath)
}

// checkACLNamingTx is checkCollectionNamingTx for an ACL write at
// resourcePaths that held the naming locks aclNamingPathsTx read.
func checkACLNamingTx(ctx context.Context, tx *sql.Tx, held []string, resourcePaths ...string) error {
	for _, resourcePath := range resourcePaths {
		if !strings.HasPrefix(resourcePath, "/dav/calendars/") {
			continue
		}
		if err := checkCollectionNamingTx(ctx, tx, resourcePath, held); err != nil {
			return err
		}
	}
	return nil
}

// validateACLWriteLockPreconditionsTx is validateLockPreconditionsTx for an ACL
// write at resourcePath, which also holds the naming locks aclNamingPathsTx
// names. It fails with errCollectionRenamed as checkCollectionNamingTx does,
// so its transaction runs under retryRenamedCollection.
func validateACLWriteLockPreconditionsTx(ctx context.Context, tx *sql.Tx, preconditions []LockPrecondition, resourcePath string) error {
	naming, err := aclNamingPathsTx(ctx, tx, resourcePath)
	if err != nil {
		return err
	}
	if err := validateLockPreconditionsTx(ctx, tx, preconditions, append(naming, resourcePath)...); err != nil {
		return err
	}
	return checkACLNamingTx(ctx, tx, naming, resourcePath)
}

// statePinTarget is the stored row a canonical state path names: a calendar
// or address book, or a member of one when resourceName is set.
type statePinTarget struct {
	prefix, collections, members, collectionColumn string
	collectionID                                   int64
	resourceName                                   string
}

func parseStatePinTarget(statePath string) (statePinTarget, bool) {
	for _, target := range []statePinTarget{
		{prefix: "/dav/calendars/", collections: "calendars", members: "events", collectionColumn: "calendar_id"},
		{prefix: "/dav/addressbooks/", collections: "address_books", members: "contacts", collectionColumn: "address_book_id"},
	} {
		rest, found := strings.CutPrefix(statePath, target.prefix)
		if !found {
			continue
		}
		segment, resourceName, _ := strings.Cut(rest, "/")
		id, err := strconv.ParseInt(segment, 10, 64)
		if err != nil || id <= 0 {
			return statePinTarget{}, false
		}
		target.collectionID, target.resourceName = id, resourceName
		return target, true
	}
	return statePinTarget{}, false
}

// statePinHoldsTx reports whether the resource at the canonical statePath is
// in pin's state: a member by its stored entity tag, a collection by its
// updated_at, and a generated resource by the address books it is derived
// from. A resource that is not there has neither, which holds a pin only of
// states ruled out; so does a path naming no stored collection or member,
// which never takes either.
func statePinHoldsTx(ctx context.Context, tx *sql.Tx, statePath string, pin ResourceStatePin) (bool, error) {
	if pin.AddressBooks != nil {
		return addressBooksStateHoldsTx(ctx, tx, *pin.AddressBooks)
	}
	target, ok := parseStatePinTarget(statePath)
	if !ok {
		if pin.ETag != "" || !pin.UpdatedAt.IsZero() {
			return false, fmt.Errorf("state pin on %q, which names no stored collection or member", statePath)
		}
		return true, nil
	}
	if target.resourceName == "" {
		var updatedAt time.Time
		err := tx.QueryRowContext(ctx, `SELECT updated_at FROM `+target.collections+` WHERE id=$1`, target.collectionID).Scan(&updatedAt)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			return pin.UpdatedAt.IsZero(), nil
		case err != nil:
			return false, err
		}
		return pin.UpdatedAt.IsZero() || updatedAt.Equal(pin.UpdatedAt), nil
	}
	var etag string
	err := tx.QueryRowContext(ctx, `SELECT etag FROM `+target.members+` WHERE `+target.collectionColumn+`=$1 AND resource_name=$2`,
		target.collectionID, target.resourceName).Scan(&etag)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return pin.ETag == "", nil
	case err != nil:
		return false, err
	}
	return (pin.ETag == "" || etag == pin.ETag) && !slices.Contains(pin.NotETags, etag), nil
}

// addressBooksStateHoldsTx reports whether the user's address books are
// still exactly those of state, each at its pinned version, in the UTC year
// the state was read in.
func addressBooksStateHoldsTx(ctx context.Context, tx *sql.Tx, state AddressBooksState) (bool, error) {
	if state.Year != time.Now().UTC().Year() {
		return false, nil
	}
	pinned := slices.SortedFunc(slices.Values(state.Books), func(a, b AddressBookVersion) int { return cmp.Compare(a.ID, b.ID) })
	rows, err := tx.QueryContext(ctx, `SELECT id, ctag, updated_at FROM address_books WHERE user_id=$1 ORDER BY id`, state.UserID)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	matched := 0
	for rows.Next() {
		var book AddressBookVersion
		if err := rows.Scan(&book.ID, &book.CTag, &book.UpdatedAt); err != nil {
			return false, err
		}
		if matched == len(pinned) || pinned[matched].ID != book.ID || pinned[matched].CTag != book.CTag || !pinned[matched].UpdatedAt.Equal(book.UpdatedAt) {
			return false, nil
		}
		matched++
	}
	return matched == len(pinned), rows.Err()
}

// addressBooksStatePaths are the paths a write changing state holds
// exclusively: a book's own, which every write to its contacts or properties
// and its removal hold, and the parent of the pending paths a MKCOL of a new
// book of the user holds.
func addressBooksStatePaths(state AddressBooksState) []string {
	paths := make([]string, 0, len(state.Books)+1)
	paths = append(paths, strings.TrimSuffix(pendingAddressBookLockPathPrefix(state.UserID), "/"))
	for _, book := range state.Books {
		paths = append(paths, addressBookCollectionLockPath(book.ID))
	}
	return paths
}

// serializeLockPreconditionsTx takes the path locks validateLockPreconditionsTx
// documents, without reading any lock, followed by the identity locks
// identityKeys names. A ReadOnly precondition's path is held
// shared, with its ancestors, unless it lies below a path of alsoSerialize: an
// UNLOCK of a lock covering it holds the lock's own path exclusively and every
// ancestor of it at least shared, which conflicts with either. The address
// books a state pin is derived from are held shared too, against the writes
// that would change them.
func serializeLockPreconditionsTx(ctx context.Context, tx *sql.Tx, preconditions []LockPrecondition, identityKeys []string, alsoSerialize ...string) error {
	if len(preconditions) == 0 && len(alsoSerialize) == 0 && len(identityKeys) == 0 {
		return nil
	}
	var writes []LockPrecondition
	var shared []string
	held := heldPathSet(alsoSerialize)
	for _, precondition := range preconditions {
		switch {
		case !precondition.ReadOnly:
			writes = append(writes, precondition)
		case !hasHeldAncestor(path.Clean(precondition.ResourcePath), held):
			shared = append(shared, precondition.ResourcePath)
		}
		if pin := precondition.StatePin; pin != nil && pin.AddressBooks != nil {
			shared = append(shared, addressBooksStatePaths(*pin.AddressBooks)...)
		}
		if precondition.Binding != nil {
			shared = append(shared, urlBindingPaths(*precondition.Binding)...)
		}
	}
	exclusive := append(slices.Clone(alsoSerialize), lockPreconditionTargets(writes, alsoSerialize)...)
	return acquireDAVPathAndIdentityLocks(ctx, tx, davPathLockSet(exclusive, shared), identityKeys)
}

// activeLocksForPreconditionsTx reads the active locks on every path the
// preconditions look up. Expiry is judged by PostgreSQL's clock, the one that
// stamps expires_at when a lock is created or refreshed, read as the query
// runs: the transaction has waited for its path locks by then, and NOW(), its
// start, would still count a lock that expired during the wait, which a LOCK
// granted meanwhile already treats as gone.
func activeLocksForPreconditionsTx(ctx context.Context, tx *sql.Tx, preconditions []LockPrecondition) ([]Lock, error) {
	lookupSet := make(map[string]struct{})
	var lookupPaths []string
	for _, precondition := range preconditions {
		for _, resourcePath := range precondition.LookupPaths {
			resourcePath = path.Clean(resourcePath)
			if resourcePath == "." {
				continue
			}
			if _, seen := lookupSet[resourcePath]; seen {
				continue
			}
			lookupSet[resourcePath] = struct{}{}
			lookupPaths = append(lookupPaths, resourcePath)
		}
	}
	if len(lookupPaths) == 0 {
		return nil, nil
	}

	const query = `SELECT token, resource_path, user_id, depth, expires_at FROM locks WHERE resource_path = ANY($1) AND expires_at > clock_timestamp() ORDER BY created_at`
	rows, err := tx.QueryContext(ctx, query, pq.Array(lookupPaths))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var locks []Lock
	for rows.Next() {
		var lock Lock
		if err := rows.Scan(&lock.Token, &lock.ResourcePath, &lock.UserID, &lock.Depth, &lock.ExpiresAt); err != nil {
			return nil, err
		}
		locks = append(locks, lock)
	}
	return locks, rows.Err()
}

// lockPreconditionTargets returns the paths of the preconditions that are no
// strict ancestor of another precondition's path; davPathLocks already covers
// such an ancestor as the other path's. Every path that has a given prefix
// sorts directly at or after it, so one search per path finds whether any has.
//
// A path below one of heldExclusively is left out too. Every write below a
// collection takes the collection's path lock, exclusively when it writes one
// of its members, so holding the collection exclusively already excludes it,
// and a write to the whole collection needs no lock per member: thousands of
// them would exhaust PostgreSQL's shared lock table.
func lockPreconditionTargets(preconditions []LockPrecondition, heldExclusively []string) []string {
	held := heldPathSet(heldExclusively)
	cleaned := make([]string, len(preconditions))
	for i, precondition := range preconditions {
		cleaned[i] = path.Clean(precondition.ResourcePath)
	}
	sorted := slices.Clone(cleaned)
	slices.Sort(sorted)
	targets := make([]string, 0, len(preconditions))
	for i, precondition := range preconditions {
		prefix := strings.TrimSuffix(cleaned[i], "/") + "/"
		next, _ := slices.BinarySearch(sorted, prefix)
		if next < len(sorted) && strings.HasPrefix(sorted[next], prefix) {
			continue
		}
		if hasHeldAncestor(cleaned[i], held) {
			continue
		}
		targets = append(targets, precondition.ResourcePath)
	}
	return targets
}

// heldPathSet is the set of the cleaned heldPaths.
func heldPathSet(heldPaths []string) map[string]struct{} {
	held := make(map[string]struct{}, len(heldPaths))
	for _, heldPath := range heldPaths {
		held[path.Clean(heldPath)] = struct{}{}
	}
	return held
}

// hasHeldAncestor reports whether a strict ancestor of the cleaned resourcePath
// is in held.
func hasHeldAncestor(resourcePath string, held map[string]struct{}) bool {
	if len(held) == 0 {
		return false
	}
	for _, ancestor := range lockAncestorPaths(resourcePath) {
		if _, ok := held[ancestor]; ok {
			return true
		}
	}
	return false
}

func validateLockPreconditionsFallback(ctx context.Context, locks LockRepository, preconditions []LockPrecondition) error {
	if len(preconditions) == 0 || locks == nil {
		return nil
	}
	seen := make(map[string]struct{})
	var paths []string
	for _, precondition := range preconditions {
		for _, resourcePath := range precondition.LookupPaths {
			resourcePath = path.Clean(resourcePath)
			if resourcePath == "." {
				continue
			}
			if _, ok := seen[resourcePath]; ok {
				continue
			}
			seen[resourcePath] = struct{}{}
			paths = append(paths, resourcePath)
		}
	}
	if len(paths) == 0 {
		return nil
	}
	active, err := locks.ListByResources(ctx, paths)
	if err != nil {
		return err
	}
	return CheckLockPreconditions(preconditions, active)
}

// ACLResourceExpectation is the state an ACL request was authorized against:
// the collection it is in, the member's state when it targets a member, and
// the ACL entries the privilege check read. A write to a sibling member leaves
// all of it untouched, so it cannot fail the request.
type ACLResourceExpectation struct {
	CollectionKind string
	CollectionID   int64
	ResourceState  *DAVResourceState
	ACL            *ACLGuard
}

func (s *Store) SetACLAndState(ctx context.Context, resourcePath string, entries []ACLEntry, expected ACLResourceExpectation, lockPreconditions []LockPrecondition) error {
	if s == nil || s.ACLEntries == nil {
		return ErrNotFound
	}
	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, expected.ACL); err != nil {
			return err
		}
		if expected.ResourceState != nil {
			switch expected.CollectionKind {
			case CollectionKindCalendar:
				if s.Events == nil {
					return ErrNotFound
				}
				current, err := s.Events.GetByResourceName(ctx, expected.CollectionID, expected.ResourceState.ResourceName)
				if err != nil {
					return err
				}
				if !eventDAVStateMatches(*expected.ResourceState, current) {
					return ErrResourceStateChanged
				}
			case CollectionKindAddressBook:
				if s.Contacts == nil {
					return ErrNotFound
				}
				current, err := s.Contacts.GetByResourceName(ctx, expected.CollectionID, expected.ResourceState.ResourceName)
				if err != nil {
					return err
				}
				if !contactDAVStateMatches(*expected.ResourceState, current) {
					return ErrResourceStateChanged
				}
			}
		}
		return s.ACLEntries.SetACL(ctx, resourcePath, entries)
	}
	return runNamingLockedTx(ctx, s.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		if err := validateACLWriteLockPreconditionsTx(ctx, tx, lockPreconditions, resourcePath); err != nil {
			return err
		}
		if err := validateACLGuardTx(ctx, tx, expected.ACL); err != nil {
			return err
		}
		if err := validateTargetStateTx(ctx, tx, expected.CollectionKind, expected.CollectionID, expected.ResourceState); err != nil {
			return err
		}
		return setACLTx(ctx, tx, resourcePath, entries)
	})
}

// CreateLockAndState creates lock like LockRepository.Create and additionally
// refuses it with ErrResourceStateChanged when the ACL entries acl pins have
// changed since the request's privilege check, or a member has taken the
// name lock.ExpectedAbsentMember names, and with ErrLockConflict when
// lockPreconditions fail, as a lock creating a member fails without its
// collection's lock token. A lock with no ExpiresAt, as a LOCK creates,
// expires TimeoutSeconds after it is recorded. A store without a connection
// pool checks the same and then delegates to its lock repository.
func (s *Store) CreateLockAndState(ctx context.Context, lock Lock, acl *ACLGuard, lockPreconditions []LockPrecondition) (*Lock, error) {
	if s == nil || s.Locks == nil {
		return nil, ErrNotFound
	}
	if err := validateLockDepth(lock.Depth); err != nil {
		return nil, err
	}
	if s.pool == nil {
		if err := validateACLGuardFallback(ctx, s.ACLEntries, acl); err != nil {
			return nil, err
		}
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return nil, err
		}
		if err := s.validateMemberAbsentFallback(ctx, lock.ExpectedCollection, lock.ExpectedCollectionID, lock.ExpectedAbsentMember); err != nil {
			return nil, err
		}
		// A zero ExpiresAt is left for the repository to set from its own
		// clock, the one that judges the lock's expiry.
		return s.Locks.Create(ctx, lock)
	}
	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if len(lockPreconditions) > 0 {
		// The lock's own path joins this acquisition, so the transaction takes
		// its whole exclusive set in one ordered pass, which createLockTx then
		// finds already held.
		if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, lock.ResourcePath); err != nil {
			return nil, err
		}
	}
	created, err := createLockTx(ctx, tx, lock, acl)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return created, nil
}

// validateMemberAbsentFallback is validateMemberAbsentTx for a store without
// a connection pool, read through its repositories.
func (s *Store) validateMemberAbsentFallback(ctx context.Context, kind string, collectionID int64, name string) error {
	if name == "" {
		return nil
	}
	exists := false
	switch kind {
	case CollectionKindCalendar:
		if s.Events == nil {
			return nil
		}
		event, err := s.Events.GetByResourceName(ctx, collectionID, name)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		exists = event != nil
	case CollectionKindAddressBook:
		if s.Contacts == nil {
			return nil
		}
		contact, err := s.Contacts.GetByResourceName(ctx, collectionID, name)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		exists = contact != nil
	}
	if exists {
		return ErrResourceStateChanged
	}
	return nil
}

// DeleteLockAndState deletes the lock token names as UNLOCK does, under the
// path locks of the resource it is on, once lockPreconditions hold in the same
// transaction: they carry the lock tokens the request's If header held
// through, and fail it with ErrLockTokenWithdrawn when one is gone. Unlike
// LockRepository.Delete it fails with ErrNotFound when no active lock has the
// token by then: a concurrent UNLOCK removed it first or it expired, and this
// one removed nothing and checked nothing. The UNLOCK was authorized against
// the lock rooted at root; a lock moved to another resource since fails it
// with ErrResourceStateChanged and stays. A store without a connection pool
// checks the same and then delegates to its lock repository.
func (s *Store) DeleteLockAndState(ctx context.Context, token, root string, lockPreconditions []LockPrecondition) error {
	if s == nil || s.Locks == nil {
		return ErrNotFound
	}
	if s.pool == nil {
		if err := activeLockRootedAtFallback(ctx, s.Locks, token, root); err != nil {
			return err
		}
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		return s.Locks.Delete(ctx, token)
	}
	return deleteLock(ctx, s, token, root, lockPreconditions)
}

// RefreshLockAndState gives the lock token names newTimeout seconds from the
// moment it is refreshed, as a LOCK refresh does, under the path locks of the
// resource it is on, once lockPreconditions hold in the same transaction:
// they carry the lock tokens the request's If header held through, and fail
// it with ErrLockTokenWithdrawn when one is gone. It fails with ErrNotFound
// when no active lock has the token by then. The refresh was authorized
// against the lock rooted at root; a lock moved to another resource since
// fails it with ErrResourceStateChanged and is left as it was. A store
// without a connection pool checks the same and then delegates to its lock
// repository.
func (s *Store) RefreshLockAndState(ctx context.Context, token, root string, newTimeout int, lockPreconditions []LockPrecondition) (*Lock, error) {
	if s == nil || s.Locks == nil {
		return nil, ErrNotFound
	}
	if s.pool == nil {
		if err := activeLockRootedAtFallback(ctx, s.Locks, token, root); err != nil {
			return nil, err
		}
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return nil, err
		}
		// A zero expiry has the repository count newTimeout from its own
		// clock, the one that judges the lock's expiry.
		return s.Locks.Refresh(ctx, token, newTimeout, time.Time{})
	}
	return refreshLock(ctx, s, token, root, newTimeout, nil, lockPreconditions)
}

// activeLockRootedAtFallback fails with ErrNotFound when no active lock has
// token, and with ErrResourceStateChanged when its lock is no longer rooted
// at root.
func activeLockRootedAtFallback(ctx context.Context, locks LockRepository, token, root string) error {
	lock, err := locks.GetByToken(ctx, token)
	if err != nil {
		return err
	}
	if lock == nil {
		return ErrNotFound
	}
	if lock.ResourcePath != root {
		return ErrResourceStateChanged
	}
	return nil
}

// validateTargetStateTx checks, inside tx, that the collection named by kind
// and collectionID still exists and, when state is given, that its member is
// still in that state. The collection row is only share-locked against its
// deletion: sibling writes update it for the ctag, and nothing here should wait
// for or fail on them.
func validateTargetStateTx(ctx context.Context, tx *sql.Tx, kind string, collectionID int64, state *DAVResourceState) error {
	var table string
	switch kind {
	case CollectionKindCalendar:
		table = "calendars"
	case CollectionKindAddressBook:
		table = "address_books"
	default:
		return nil
	}
	var present int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM `+table+` WHERE id=$1 FOR KEY SHARE`, collectionID).Scan(&present)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrResourceStateChanged
	}
	if err != nil {
		return err
	}
	if state == nil {
		return nil
	}
	if kind == CollectionKindCalendar {
		current, err := selectEventTx(ctx, tx, `resource_name`, collectionID, state.ResourceName)
		if err != nil {
			return err
		}
		if !eventDAVStateMatches(*state, current) {
			return ErrResourceStateChanged
		}
		return nil
	}
	current, err := selectContactTx(ctx, tx, `resource_name`, collectionID, state.ResourceName)
	if err != nil {
		return err
	}
	if !contactDAVStateMatches(*state, current) {
		return ErrResourceStateChanged
	}
	return nil
}

// NewLockPrecondition is the condition a write to resourcePath meets when it
// submits no lock token: an active lock on the path itself, at any depth, or a
// depth-infinity lock on one of its ancestors, refuses it. resourcePath is the
// canonical state path DAV stores locks under.
func NewLockPrecondition(resourcePath string) LockPrecondition {
	resourcePath = path.Clean(resourcePath)
	return LockPrecondition{
		ResourcePath: resourcePath,
		LookupPaths:  append([]string{resourcePath}, lockAncestorPaths(resourcePath)...),
	}
}

// NewLockTokenRequirement is the ReadOnly precondition that tokens, the lock
// tokens a request's If header held through on the resource at the canonical
// resourcePath, still name active locks whose scope includes it.
func NewLockTokenRequirement(resourcePath string, tokens []string) LockPrecondition {
	requirement := NewLockPrecondition(resourcePath)
	requirement.RequiredTokens = tokens
	requirement.ReadOnly = true
	return requirement
}

// CheckLockPreconditions checks preconditions against locks, the active locks
// read for them: ErrLockTokenWithdrawn when a required token names no lock
// whose scope includes its precondition's resource, or a forbidden token one
// that does, and otherwise ErrLockConflict when the locks that apply to a
// write precondition's resource do not let the write through. A withdrawn
// token is reported first: the request's If header held through it, so the
// request evaluates the header again before the remaining locks decide its
// answer. Atomic non-PostgreSQL backends make the same check immediately
// before they write.
//
// Whether a lock is still active is the reader's decision, made by the clock
// that set its expiry (PostgreSQL's, for the store's own reads). Every lock
// passed binds whatever its ExpiresAt says by this process's clock, which may
// run ahead of that one and would otherwise drop a lock just granted.
func CheckLockPreconditions(preconditions []LockPrecondition, locks []Lock) error {
	return newLockIndex(locks).check(preconditions)
}

// lockIndex is the active locks a write's preconditions are checked against.
// Its work is linear in the locks and in the preconditions' lookup paths and
// tokens, not in their product: the locks are indexed once, and the locks on
// an ancestor, which bind every member below it alike, are weighed against
// the submitted tokens once for all of them.
type lockIndex struct {
	byPath  map[string][]*Lock
	byToken map[string][]*Lock
	// submitted is the set of the tokens of submittedFrom, a precondition's
	// Tokens, and ancestors how the locks on each ancestor path bear on a
	// write submitting them.
	submittedFrom []string
	submitted     map[string]struct{}
	ancestors     map[string]lockDecision
	// examined counts the locks compared with a precondition.
	examined int
}

// lockDecision is how locks bear on a write: whether any of them binds it,
// and whether it submits the token of one that does.
type lockDecision struct {
	binds, submitted bool
}

func newLockIndex(locks []Lock) *lockIndex {
	index := &lockIndex{byPath: make(map[string][]*Lock, len(locks))}
	for i := range locks {
		lock := &locks[i]
		lockPath := path.Clean(lock.ResourcePath)
		index.byPath[lockPath] = append(index.byPath[lockPath], lock)
	}
	return index
}

func (ix *lockIndex) check(preconditions []LockPrecondition) error {
	for _, precondition := range preconditions {
		if !ix.holdsTokens(precondition) {
			return ErrLockTokenWithdrawn
		}
	}
	if len(ix.byPath) == 0 {
		return nil
	}
	for _, precondition := range preconditions {
		if !precondition.ReadOnly && !ix.admits(precondition) {
			return ErrLockConflict
		}
	}
	return nil
}

// holdsTokens reports whether every required token of precondition names an
// active lock whose scope includes its resource, and no forbidden token names
// one of ForbiddenOwner's, or with none set anyone's.
func (ix *lockIndex) holdsTokens(precondition LockPrecondition) bool {
	for _, token := range precondition.RequiredTokens {
		if !ix.tokenApplies(token, 0, precondition) {
			return false
		}
	}
	for _, token := range precondition.ForbiddenTokens {
		if ix.tokenApplies(token, precondition.ForbiddenOwner, precondition) {
			return false
		}
	}
	return true
}

// tokenApplies reports whether token names an active lock, of owner when it
// is nonzero, at one of precondition's lookup paths whose scope includes its
// resource: a lock on the resource itself binds at any depth, one on an
// ancestor only at infinity.
func (ix *lockIndex) tokenApplies(token string, owner int64, precondition LockPrecondition) bool {
	if ix.byToken == nil {
		ix.byToken = make(map[string][]*Lock)
		for _, locks := range ix.byPath {
			for _, lock := range locks {
				ix.byToken[lock.Token] = append(ix.byToken[lock.Token], lock)
			}
		}
	}
	target := path.Clean(precondition.ResourcePath)
	for _, lock := range ix.byToken[token] {
		ix.examined++
		lockPath := path.Clean(lock.ResourcePath)
		if (owner != 0 && lock.UserID != owner) || (lockPath != target && lock.Depth != "infinity") {
			continue
		}
		for _, lookupPath := range precondition.LookupPaths {
			if path.Clean(lookupPath) == lockPath {
				return true
			}
		}
	}
	return false
}

// admits reports whether the locks that apply to the write precondition
// describes let it through: none of them binds it, or it submits the token of
// one that does.
func (ix *lockIndex) admits(precondition LockPrecondition) bool {
	ix.submit(precondition.Tokens)
	target := path.Clean(precondition.ResourcePath)
	binds := false
	for _, lookupPath := range precondition.LookupPaths {
		lookupPath = path.Clean(lookupPath)
		locks := ix.byPath[lookupPath]
		if len(locks) == 0 {
			continue
		}
		var decision lockDecision
		if lookupPath == target {
			decision = ix.decide(locks, false)
		} else {
			decision = ix.ancestorDecision(lookupPath, locks)
		}
		if decision.submitted {
			return true
		}
		binds = binds || decision.binds
	}
	return !binds
}

// submit makes tokens the ones locks are weighed against. The preconditions
// of one request share one Tokens slice, and the writes of one batch carry
// equal ones, so its set, and the decisions on ancestors made against it, are
// built once for them all.
func (ix *lockIndex) submit(tokens []string) {
	if ix.submitted != nil && (sameTokenSlice(tokens, ix.submittedFrom) || slices.Equal(tokens, ix.submittedFrom)) {
		return
	}
	ix.submittedFrom = tokens
	ix.submitted = make(map[string]struct{}, len(tokens))
	for _, token := range tokens {
		ix.submitted[token] = struct{}{}
	}
	ix.ancestors = make(map[string]lockDecision)
}

// sameTokenSlice reports whether a and b are one slice, the same elements of
// one backing array, which is cheaper to tell than whether they are equal.
func sameTokenSlice(a, b []string) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

// ancestorDecision is how locks, those on the ancestor path, bear on a write
// below it: only a lock at depth infinity binds there.
func (ix *lockIndex) ancestorDecision(ancestor string, locks []*Lock) lockDecision {
	decision, ok := ix.ancestors[ancestor]
	if !ok {
		decision = ix.decide(locks, true)
		ix.ancestors[ancestor] = decision
	}
	return decision
}

func (ix *lockIndex) decide(locks []*Lock, infinityOnly bool) lockDecision {
	var decision lockDecision
	for _, lock := range locks {
		ix.examined++
		if infinityOnly && lock.Depth != "infinity" {
			continue
		}
		decision.binds = true
		if _, ok := ix.submitted[lock.Token]; ok {
			decision.submitted = true
			break
		}
	}
	return decision
}

func moveLocksTx(ctx context.Context, tx execContext, fromPath, toPath string) error {
	if fromPath == "" || toPath == "" || fromPath == toPath {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM locks WHERE resource_path=$1 AND expires_at > clock_timestamp()`, toPath); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE locks SET resource_path=$1 WHERE resource_path=$2 AND expires_at > clock_timestamp()`, toPath, fromPath)
	return err
}

func (s *Store) DeleteEventAndState(ctx context.Context, calendarID int64, expected DAVResourceState, resourcePath string, lockPreconditions []LockPrecondition) error {
	if s == nil || s.pool == nil {
		if s == nil || s.Events == nil {
			return ErrNotFound
		}
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, expected.ACL); err != nil {
			return err
		}
		current, err := s.Events.GetByResourceName(ctx, calendarID, expected.ResourceName)
		if err != nil {
			return err
		}
		if current == nil || !eventDAVStateMatches(expected, current) {
			return ErrResourceStateChanged
		}
		if err := s.Events.DeleteByUID(ctx, calendarID, expected.UID); err != nil {
			return err
		}
		return s.deleteDAVStateFallback(ctx, resourcePath, true)
	}

	// A member's ACL entries go with it, which can change what a URL segment
	// naming its calendar names (memberACLNamingPathsTx).
	return runNamingLockedTx(ctx, s.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		naming, err := memberACLNamingPathsTx(ctx, tx, calendarID, calendarID, "", resourcePath)
		if err != nil {
			return err
		}
		if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, append([]string{calendarCollectionLockPath(calendarID)}, naming...)...); err != nil {
			return err
		}
		if err := checkMemberACLNamingTx(ctx, tx, calendarID, calendarID, "", resourcePath, naming); err != nil {
			return err
		}
		if err := validateACLGuardTx(ctx, tx, expected.ACL); err != nil {
			return err
		}
		if err := acquireDAVObjectIdentityLocks(ctx, tx, "calendar-object", calendarID, expected); err != nil {
			return err
		}
		if err := lockCollectionRowsTx(ctx, tx, "calendars", calendarID); err != nil {
			return err
		}
		current, err := lockEventToDeleteTx(ctx, tx, calendarID, expected)
		if err != nil {
			return err
		}
		if current == nil || !eventDAVStateMatches(expected, current) {
			return ErrResourceStateChanged
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM events WHERE id=$1`, current.ID); err != nil {
			return err
		}
		return deleteDAVStateTx(ctx, tx, resourcePath, true)
	})
}

func (s *Store) DeleteContactAndState(ctx context.Context, addressBookID int64, expected DAVResourceState, resourcePath string, lockPreconditions []LockPrecondition) error {
	if s == nil || s.pool == nil {
		if s == nil || s.Contacts == nil {
			return ErrNotFound
		}
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, expected.ACL); err != nil {
			return err
		}
		current, err := s.Contacts.GetByResourceName(ctx, addressBookID, expected.ResourceName)
		if err != nil {
			return err
		}
		if current == nil || !contactDAVStateMatches(expected, current) {
			return ErrResourceStateChanged
		}
		if err := s.Contacts.DeleteByUID(ctx, addressBookID, expected.UID); err != nil {
			return err
		}
		return s.deleteDAVStateFallback(ctx, resourcePath, true)
	}

	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, addressBookCollectionLockPath(addressBookID)); err != nil {
		return err
	}
	if err := validateACLGuardTx(ctx, tx, expected.ACL); err != nil {
		return err
	}
	if err := acquireDAVObjectIdentityLocks(ctx, tx, "contact-object", addressBookID, expected); err != nil {
		return err
	}
	if err := lockCollectionRowsTx(ctx, tx, "address_books", addressBookID); err != nil {
		return err
	}
	current, err := lockContactToDeleteTx(ctx, tx, addressBookID, expected)
	if err != nil {
		return err
	}
	if current == nil || !contactDAVStateMatches(expected, current) {
		return ErrResourceStateChanged
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM contacts WHERE id=$1`, current.ID); err != nil {
		return err
	}
	if err := deleteDAVStateTx(ctx, tx, resourcePath, true); err != nil {
		return err
	}
	return tx.Commit()
}

// lockEventToDeleteTx locks for update the event stored as
// expected.ResourceName in calendarID, which a delete over expected removes.
// A state pinned BodyUnread is compared without the body, so the row is
// locked and read without it, however large the body.
func lockEventToDeleteTx(ctx context.Context, tx *sql.Tx, calendarID int64, expected DAVResourceState) (*Event, error) {
	if !expected.BodyUnread {
		return selectEventTx(ctx, tx, `resource_name`, calendarID, expected.ResourceName)
	}
	const query = `SELECT ` + eventMetadataColumns + ` FROM events WHERE calendar_id=$1 AND resource_name=$2 FOR UPDATE`
	return lockedRowTx(ctx, tx, query, scanEventMetadata, calendarID, expected.ResourceName)
}

// lockContactToDeleteTx is lockEventToDeleteTx for contacts.
func lockContactToDeleteTx(ctx context.Context, tx *sql.Tx, addressBookID int64, expected DAVResourceState) (*Contact, error) {
	if !expected.BodyUnread {
		return selectContactTx(ctx, tx, `resource_name`, addressBookID, expected.ResourceName)
	}
	const query = `SELECT ` + contactMetadataColumns + ` FROM contacts WHERE address_book_id=$1 AND resource_name=$2 FOR UPDATE`
	return lockedRowTx(ctx, tx, query, scanContactMetadata, addressBookID, expected.ResourceName)
}

// lockedRowTx is the row query reads in tx, scanned by scan, or nil for none.
func lockedRowTx[T any](ctx context.Context, tx *sql.Tx, query string, scan func(rowScanner) (T, error), args ...any) (*T, error) {
	row, err := scan(tx.QueryRowContext(ctx, query, args...).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func eventDAVStateMatches(expected DAVResourceState, event *Event) bool {
	if expected.Exists != (event != nil) {
		return false
	}
	if event == nil {
		return true
	}
	if expected.ID != 0 && expected.ID != event.ID {
		return false
	}
	if !expected.LastModified.IsZero() && !expected.LastModified.Equal(event.LastModified) {
		return false
	}
	return expected.UID == event.UID && expected.ResourceName == storedResourceName(*event) &&
		expected.ETag == event.ETag && (expected.BodyUnread || expected.RawData == event.RawICAL)
}

func contactDAVStateMatches(expected DAVResourceState, contact *Contact) bool {
	if expected.Exists != (contact != nil) {
		return false
	}
	if contact == nil {
		return true
	}
	if expected.ID != 0 && expected.ID != contact.ID {
		return false
	}
	if !expected.LastModified.IsZero() && !expected.LastModified.Equal(contact.LastModified) {
		return false
	}
	return expected.UID == contact.UID && expected.ResourceName == storedContactResourceName(*contact) &&
		expected.ETag == contact.ETag && (expected.BodyUnread || expected.RawData == contact.RawVCard)
}

func storedContactResourceName(contact Contact) string {
	if contact.ResourceName != "" {
		return contact.ResourceName
	}
	return contact.UID
}

func acquireDAVObjectIdentityLocks(ctx context.Context, tx execContext, kind string, collectionID int64, states ...DAVResourceState) error {
	keys := davObjectIdentityLockKeys(kind, collectionID, states...)
	if len(keys) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, davObjectIdentityLockQuery, pq.Array(keys))
	return err
}

// davObjectIdentityLockKeys are the identity locks of the objects of states,
// sorted, in the order every writer takes them.
func davObjectIdentityLockKeys(kind string, collectionID int64, states ...DAVResourceState) []string {
	var keys []string
	for _, state := range states {
		if state.ResourceName != "" {
			keys = append(keys, fmt.Sprintf("%s:%d:name:%s", kind, collectionID, state.ResourceName))
		}
		if state.UID != "" {
			keys = append(keys, fmt.Sprintf("%s:%d:uid:%s", kind, collectionID, state.UID))
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// davObjectIdentityLockQuery takes a set of identity locks in one round trip,
// in the order of the array, for the reason davPathLockQuery gives.
const davObjectIdentityLockQuery = `SELECT pg_advisory_xact_lock(hashtext(k)) FROM unnest($1::text[]) AS k`

const contactDAVColumns = `id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified`

func selectContactTx(ctx context.Context, tx *sql.Tx, column string, addressBookID int64, value string) (*Contact, error) {
	query := `SELECT ` + contactDAVColumns + ` FROM contacts WHERE address_book_id=$1 AND ` + column + `=$2 FOR UPDATE`
	contact, err := scanContact(tx.QueryRowContext(ctx, query, addressBookID, value).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &contact, nil
}

func deleteDAVStateTx(ctx context.Context, tx execContext, statePath string, deleteACL bool) error {
	if statePath == "" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM locks WHERE resource_path=$1`, statePath); err != nil {
		return err
	}
	if deleteACL {
		if _, err := tx.ExecContext(ctx, `DELETE FROM acl_entries WHERE resource_path=$1`, statePath); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM dav_dead_properties WHERE resource_path=$1`, statePath)
	return err
}

func (s *Store) deleteDAVStateFallback(ctx context.Context, statePath string, deleteACL bool) error {
	if statePath == "" || s == nil {
		return nil
	}
	if s.Locks != nil {
		if err := s.Locks.DeleteByResourcePath(ctx, statePath); err != nil {
			return err
		}
	}
	if deleteACL && s.ACLEntries != nil {
		if err := s.ACLEntries.Delete(ctx, statePath); err != nil {
			return err
		}
	}
	return s.clearDeadPropertiesFallback(ctx, statePath)
}

// MemberStatePath is the path under which the ACL entries, locks and dead
// properties of the member resourceName of the collection at collectionPath
// are stored: the collection's canonical path and the stored name, joined as
// they are. RFC 3986 section 6.2.2.1 makes a path case-sensitive and gives an
// extension no meaning, so X, X.ics and X.ICS name three resources, and no
// spelling of one name reaches another's state. The name is neither cleaned
// nor trimmed, so padding cannot reach another resource's state either. A name
// ValidMemberName refuses would: "<collection>/." is the collection's own path
// once cleaned, which is why no writer stores one.
func MemberStatePath(collectionPath, resourceName string) string {
	if resourceName == "" {
		return ""
	}
	return strings.TrimSuffix(collectionPath, "/") + "/" + resourceName
}

type execContext interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type queryExecContext interface {
	execContext
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// MoveEventAndState moves an event between calendars and, in the same
// transaction, rebinds DAV lock/ACL state from fromStatePath to toStatePath
// and clears any tombstone left by a previously deleted resource at the
// destination. Without a
// connection pool (unit-test fakes) it falls back to sequential repository
// calls with no rollback.
func (s *Store) MoveEventAndState(ctx context.Context, fromCalendarID, toCalendarID int64, uid, destResourceName, fromStatePath, toStatePath, replacedUID string) error {
	if s == nil || s.Events == nil {
		return ErrNotFound
	}
	if s.pool == nil {
		if err := s.Events.MoveToCalendar(ctx, fromCalendarID, toCalendarID, uid, destResourceName); err != nil {
			return err
		}
		return s.moveDAVStateFallback(ctx, fromStatePath, toStatePath, "event", toCalendarID, replacedUID, destResourceName)
	}

	if destResourceName == "" {
		destResourceName = uid
	}
	return runNamingLockedTx(ctx, s.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		naming, err := memberACLNamingPathsTx(ctx, tx, fromCalendarID, toCalendarID, fromStatePath, toStatePath)
		if err != nil {
			return err
		}
		if err := lockEventMoveTx(ctx, tx, fromCalendarID, toCalendarID, uid, "", destResourceName, fromStatePath, toStatePath, naming); err != nil {
			return err
		}
		if err := moveEventTx(ctx, tx, fromCalendarID, toCalendarID, uid, destResourceName); err != nil {
			return err
		}
		if err := moveDAVStateTx(ctx, tx, fromStatePath, toStatePath); err != nil {
			return err
		}
		return clearDestinationTombstonesTx(ctx, tx, "event", toCalendarID, destResourceName)
	})
}

// UpdateAndMoveEventAndState updates an event while moving it to another
// calendar, keeping the event row and DAV resource state in one transaction.
// The move applies only to the source event as expected describes it, the
// state the new content was built from, and only while the ACL entries
// expected pins are unchanged; otherwise it is ErrResourceStateChanged and
// nothing is written. It also meets lockPreconditions, checked under the move's
// path locks, or it is ErrLockConflict: a lock on the paths they name is never
// dropped with the state the move rebinds.
func (s *Store) UpdateAndMoveEventAndState(ctx context.Context, fromCalendarID int64, expected DAVResourceState, event Event, fromStatePath, toStatePath string, lockPreconditions []LockPrecondition) error {
	if s == nil || s.Events == nil {
		return ErrNotFound
	}
	if event.CalendarID == fromCalendarID {
		return errors.New("the event must be moved to another calendar")
	}
	if event.ResourceName == "" {
		event.ResourceName = event.UID
	}

	var metadata EventWriteMetadata
	if event.WriteMetadata != nil {
		metadata = *event.WriteMetadata
	} else {
		metadata.Summary, metadata.Description, metadata.Location, metadata.DTStart, metadata.DTEnd, metadata.AllDay = parseICalFields(event.RawICAL)
		metadata.RecurrenceStart, metadata.RecurrenceUntil = recurrenceBoundsFromICal(event.RawICAL)
	}

	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, expected.ACL); err != nil {
			return err
		}
		current, err := s.Events.GetByResourceName(ctx, fromCalendarID, expected.ResourceName)
		if err != nil {
			return err
		}
		if current == nil || !eventDAVStateMatches(expected, current) {
			return ErrResourceStateChanged
		}
		sourceEvent := event
		sourceEvent.CalendarID = fromCalendarID
		if _, err := s.Events.Upsert(ctx, sourceEvent); err != nil {
			return err
		}
		return s.MoveEventAndState(
			ctx,
			fromCalendarID,
			event.CalendarID,
			event.UID,
			event.ResourceName,
			fromStatePath,
			toStatePath,
			"",
		)
	}

	return runNamingLockedTx(ctx, s.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		return updateAndMoveEventTx(ctx, tx, fromCalendarID, expected, event, metadata, fromStatePath, toStatePath, lockPreconditions)
	})
}

// updateAndMoveEventTx is one attempt of UpdateAndMoveEventAndState within
// tx, which the caller commits when it succeeds.
func updateAndMoveEventTx(ctx context.Context, tx *sql.Tx, fromCalendarID int64, expected DAVResourceState, event Event, metadata EventWriteMetadata, fromStatePath, toStatePath string, lockPreconditions []LockPrecondition) error {
	naming, err := memberACLNamingPathsTx(ctx, tx, fromCalendarID, event.CalendarID, fromStatePath, toStatePath)
	if err != nil {
		return err
	}
	// The paths the preconditions name join the move's exclusive set in one
	// ordered pass, so a precondition's ancestor held shared is never upgraded.
	if len(lockPreconditions) != 0 {
		if err := serializeLockPreconditionsTx(ctx, tx, lockPreconditions, nil, eventMoveLockPaths(fromCalendarID, event.CalendarID, fromStatePath, toStatePath, naming)...); err != nil {
			return err
		}
	}
	if err := lockEventMoveTx(ctx, tx, fromCalendarID, event.CalendarID, event.UID, expected.ResourceName, event.ResourceName, fromStatePath, toStatePath, naming); err != nil {
		return err
	}
	if len(lockPreconditions) != 0 {
		locks, err := activeLocksForPreconditionsTx(ctx, tx, lockPreconditions)
		if err != nil {
			return err
		}
		if err := CheckLockPreconditions(lockPreconditions, locks); err != nil {
			return err
		}
		if err := validateStatePinsTx(ctx, tx, lockPreconditions); err != nil {
			return err
		}
	}
	if err := validateACLGuardTx(ctx, tx, expected.ACL); err != nil {
		return err
	}
	current, err := selectEventTx(ctx, tx, `resource_name`, fromCalendarID, expected.ResourceName)
	if err != nil {
		return err
	}
	if current == nil || !eventDAVStateMatches(expected, current) {
		return ErrResourceStateChanged
	}
	const updateQuery = `UPDATE events SET
calendar_id=$1, resource_name=$2, raw_ical=$3, etag=$4,
summary=$5, description=$6, location=$7, dtstart=$8, dtend=$9,
all_day=$10, recurrence_start=$11, recurrence_until=$12, last_modified=NOW()
WHERE calendar_id=$13 AND uid=$14`
	result, err := tx.ExecContext(
		ctx,
		updateQuery,
		event.CalendarID,
		event.ResourceName,
		event.RawICAL,
		event.ETag,
		metadata.Summary,
		metadata.Description,
		metadata.Location,
		metadata.DTStart,
		metadata.DTEnd,
		metadata.AllDay,
		metadata.RecurrenceStart,
		metadata.RecurrenceUntil,
		fromCalendarID,
		event.UID,
	)
	if err != nil {
		if isEventIdentityConflict(err) {
			return ErrConflict
		}
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}

	const tombstoneQuery = `INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('event', $1, $2, $3)`
	if _, err := tx.ExecContext(ctx, tombstoneQuery, fromCalendarID, event.UID, expected.ResourceName); err != nil {
		return err
	}
	const incrementSourceCTagQuery = `UPDATE calendars SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`
	if _, err := tx.ExecContext(ctx, incrementSourceCTagQuery, fromCalendarID); err != nil {
		return err
	}
	if err := moveDAVStateTx(ctx, tx, fromStatePath, toStatePath); err != nil {
		return err
	}
	if err := clearDestinationTombstonesTx(ctx, tx, "event", event.CalendarID, event.ResourceName); err != nil {
		return err
	}
	return nil
}

// eventMoveLockPaths are the DAV paths a move of an event between calendars
// holds exclusively: both collections and both resources' state paths, with
// the naming locks memberACLNamingPathsTx read.
func eventMoveLockPaths(fromCalendarID, toCalendarID int64, fromStatePath, toStatePath string, naming []string) []string {
	lockPaths := []string{calendarCollectionLockPath(fromCalendarID), calendarCollectionLockPath(toCalendarID)}
	for _, statePath := range []string{fromStatePath, toStatePath} {
		if statePath != "" {
			lockPaths = append(lockPaths, statePath)
		}
	}
	return append(lockPaths, naming...)
}

// lockEventMoveTx takes what a DAV MOVE of the same event takes, in the same
// order: the DAV path locks of both resources and both collections, the object
// identity locks, and the two collection rows by ascending id. A move skipping
// any of them could reach the collection rows in the opposite order from a DAV
// MOVE going the other way and deadlock against it, or stamp its moved member
// before it waited for the destination and commit behind a sync token handed
// out meanwhile. sourceResourceName and destResourceName may be empty when the
// caller has not resolved them yet; the UID keys still serialize the move
// against every other write to the event. naming are the naming locks
// memberACLNamingPathsTx read; once the move holds its paths it fails with
// errCollectionRenamed when it needs others, so it runs under
// retryRenamedCollection.
func lockEventMoveTx(ctx context.Context, tx *sql.Tx, fromCalendarID, toCalendarID int64, uid, sourceResourceName, destResourceName, fromStatePath, toStatePath string, naming []string) error {
	if err := acquireDAVPathLocks(ctx, tx, eventMoveLockPaths(fromCalendarID, toCalendarID, fromStatePath, toStatePath, naming)...); err != nil {
		return err
	}
	if err := checkMemberACLNamingTx(ctx, tx, fromCalendarID, toCalendarID, fromStatePath, toStatePath, naming); err != nil {
		return err
	}
	keys := []string{
		fmt.Sprintf("calendar-object:%d:uid:%s", fromCalendarID, uid),
		fmt.Sprintf("calendar-object:%d:uid:%s", toCalendarID, uid),
	}
	if destResourceName != "" {
		keys = append(keys, fmt.Sprintf("calendar-object:%d:name:%s", toCalendarID, destResourceName))
	}
	if sourceResourceName != "" {
		keys = append(keys, fmt.Sprintf("calendar-object:%d:name:%s", fromCalendarID, sourceResourceName))
	}
	slices.Sort(keys)
	for _, key := range slices.Compact(keys) {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, key); err != nil {
			return err
		}
	}
	return lockCollectionRowsTx(ctx, tx, "calendars", fromCalendarID, toCalendarID)
}

// MoveContactAndState is the contact counterpart of MoveEventAndState.
func (s *Store) MoveContactAndState(ctx context.Context, fromAddressBookID, toAddressBookID int64, uid, destResourceName, fromStatePath, toStatePath, replacedUID string, expected ContactTransferExpectation, lockPreconditions []LockPrecondition) error {
	if s == nil || s.Contacts == nil {
		return ErrNotFound
	}
	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, expected.ACL); err != nil {
			return err
		}
		if err := validateContactTransferViaRepository(ctx, s.Contacts, fromAddressBookID, toAddressBookID, destResourceName, expected); err != nil {
			return err
		}
		if err := s.Contacts.MoveToAddressBook(ctx, fromAddressBookID, toAddressBookID, uid, destResourceName); err != nil {
			return err
		}
		return s.moveDAVStateFallback(ctx, fromStatePath, toStatePath, "contact", toAddressBookID, replacedUID, destResourceName)
	}

	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions,
		addressBookCollectionLockPath(fromAddressBookID), addressBookCollectionLockPath(toAddressBookID)); err != nil {
		return err
	}
	if err := validateACLGuardTx(ctx, tx, expected.ACL); err != nil {
		return err
	}
	if err := acquireContactTransferIdentityLocks(ctx, tx, fromAddressBookID, toAddressBookID, uid, destResourceName, expected); err != nil {
		return err
	}
	if err := lockCollectionRowsTx(ctx, tx, "address_books", fromAddressBookID, toAddressBookID); err != nil {
		return err
	}
	if _, _, err := transferContactTx(ctx, tx, contactTransferMove, fromAddressBookID, toAddressBookID, uid, destResourceName, "", "", expected); err != nil {
		return err
	}
	if err := moveDAVStateTx(ctx, tx, fromStatePath, toStatePath); err != nil {
		return err
	}
	if err := clearDestinationTombstonesTx(ctx, tx, "contact", toAddressBookID, destResourceName); err != nil {
		return err
	}
	return tx.Commit()
}

// moveDAVStateTx rebinds the ACL entries and dead properties at the moved
// resource's state path to its destination's, replacing whatever the
// destination held, and drops the source's locks, which a MOVE does not carry
// (RFC 4918 section 7.7).
func moveDAVStateTx(ctx context.Context, tx execContext, fromPath, toPath string) error {
	if fromPath == "" || toPath == "" || fromPath == toPath {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM acl_entries WHERE resource_path=$1`, toPath); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE acl_entries SET resource_path=$1 WHERE resource_path=$2`, toPath, fromPath); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM locks WHERE resource_path=$1`, fromPath); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM dav_dead_properties WHERE resource_path=$1`, toPath); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE dav_dead_properties SET resource_path=$1, updated_at=NOW() WHERE resource_path=$2`, toPath, fromPath)
	return err
}

func clearDestinationTombstonesTx(ctx context.Context, tx execContext, resourceType string, collectionID int64, resourceName string) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM deleted_resources WHERE resource_type=$1 AND collection_id=$2 AND resource_name=$3`, resourceType, collectionID, resourceName)
	return err
}

func (s *Store) moveDAVStateFallback(ctx context.Context, fromPath, toPath, resourceType string, collectionID int64, replacedUID, resourceName string) error {
	if fromPath != "" && toPath != "" && fromPath != toPath {
		if s.ACLEntries != nil {
			if err := s.ACLEntries.Delete(ctx, toPath); err != nil {
				return err
			}
			if err := s.ACLEntries.MoveResourcePath(ctx, fromPath, toPath); err != nil {
				return err
			}
		}
		if s.Locks != nil {
			if err := s.Locks.DeleteByResourcePath(ctx, fromPath); err != nil {
				return err
			}
		}
		if err := s.moveDeadPropertiesFallback(ctx, fromPath, toPath); err != nil {
			return err
		}
	}
	if replacedUID != "" && s.DeletedResources != nil {
		return s.DeletedResources.DeleteByIdentity(ctx, resourceType, collectionID, replacedUID, resourceName)
	}
	return nil
}

func (s *Store) clearDeadPropertiesFallback(ctx context.Context, resourcePath string) error {
	if s == nil || s.DeadProperties == nil || resourcePath == "" {
		return nil
	}
	properties, err := s.DeadProperties.ListByResources(ctx, []string{resourcePath})
	if err != nil {
		return err
	}
	mutations := make([]DeadPropertyMutation, 0, len(properties))
	for _, property := range properties {
		mutations = append(mutations, DeadPropertyMutation{
			NamespaceURI: property.NamespaceURI,
			LocalName:    property.LocalName,
			Remove:       true,
		})
	}
	return s.DeadProperties.Apply(ctx, resourcePath, mutations)
}

func (s *Store) moveDeadPropertiesFallback(ctx context.Context, fromPath, toPath string) error {
	if s == nil || s.DeadProperties == nil || fromPath == "" || toPath == "" || fromPath == toPath {
		return nil
	}
	properties, err := s.DeadProperties.ListByResources(ctx, []string{fromPath, toPath})
	if err != nil {
		return err
	}
	var clearDestination, clearSource, setDestination []DeadPropertyMutation
	for _, property := range properties {
		remove := DeadPropertyMutation{NamespaceURI: property.NamespaceURI, LocalName: property.LocalName, Remove: true}
		switch property.ResourcePath {
		case toPath:
			clearDestination = append(clearDestination, remove)
		case fromPath:
			clearSource = append(clearSource, remove)
			setDestination = append(setDestination, DeadPropertyMutation{
				NamespaceURI: property.NamespaceURI,
				LocalName:    property.LocalName,
				InnerXML:     property.InnerXML,
				Lang:         property.Lang,
			})
		}
	}
	if err := s.DeadProperties.Apply(ctx, toPath, clearDestination); err != nil {
		return err
	}
	if err := s.DeadProperties.Apply(ctx, toPath, setDestination); err != nil {
		return err
	}
	return s.DeadProperties.Apply(ctx, fromPath, clearSource)
}

func (s *Store) CopyContactAndState(ctx context.Context, fromAddressBookID, toAddressBookID int64, uid, destResourceName, newETag, fromStatePath, toStatePath, replacedUID string, expected ContactTransferExpectation, lockPreconditions []LockPrecondition) (*Contact, error) {
	if s == nil || s.Contacts == nil {
		return nil, ErrNotFound
	}
	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return nil, err
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, expected.ACL); err != nil {
			return nil, err
		}
		if err := validateContactTransferViaRepository(ctx, s.Contacts, fromAddressBookID, toAddressBookID, destResourceName, expected); err != nil {
			return nil, err
		}
		contact, err := s.Contacts.CopyToAddressBook(ctx, fromAddressBookID, toAddressBookID, uid, destResourceName, newETag)
		if err != nil {
			return nil, err
		}
		if err := s.copyDAVStateFallback(ctx, fromStatePath, toStatePath, "contact", toAddressBookID, replacedUID, destResourceName); err != nil {
			return nil, err
		}
		return contact, nil
	}

	tx, err := s.BeginTx(ctx, DeadPropertyQuotaTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions,
		addressBookCollectionLockPath(fromAddressBookID), addressBookCollectionLockPath(toAddressBookID)); err != nil {
		return nil, err
	}
	if err := validateACLGuardTx(ctx, tx, expected.ACL); err != nil {
		return nil, err
	}
	if err := acquireContactTransferIdentityLocks(ctx, tx, fromAddressBookID, toAddressBookID, uid, destResourceName, expected); err != nil {
		return nil, err
	}
	if err := lockCollectionRowsTx(ctx, tx, "address_books", fromAddressBookID, toAddressBookID); err != nil {
		return nil, err
	}
	// The source is held to the quotas only when its state is copied
	// (copyDAVStateTx).
	quotaSource := ""
	if toStatePath != "" && fromStatePath != toStatePath {
		quotaSource = fromStatePath
	}
	contact, _, err := transferContactTx(ctx, tx, contactTransferCopy, fromAddressBookID, toAddressBookID, uid, destResourceName, newETag, quotaSource, expected)
	if err != nil {
		return nil, err
	}
	if err := copyDAVStateTx(ctx, tx, fromStatePath, toStatePath); err != nil {
		return nil, err
	}
	if err := clearDestinationTombstonesTx(ctx, tx, "contact", toAddressBookID, destResourceName); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return contact, nil
}

type contactTransferOperation string

const (
	contactTransferCopy contactTransferOperation = "copy"
	contactTransferMove contactTransferOperation = "move"
)

func validateContactTransferViaRepository(ctx context.Context, contacts ContactRepository, fromAddressBookID, toAddressBookID int64, destResourceName string, expected ContactTransferExpectation) error {
	source, err := contacts.GetByResourceName(ctx, fromAddressBookID, expected.Source.ResourceName)
	if err != nil {
		return err
	}
	if source == nil || !contactDAVStateMatches(expected.Source, source) {
		return ErrResourceStateChanged
	}
	destination, err := contacts.GetByResourceName(ctx, toAddressBookID, destResourceName)
	if err != nil {
		return err
	}
	if source != nil && destination != nil && source.ID != 0 && source.ID == destination.ID {
		if !expected.Overwrite {
			return ErrPreconditionFailed
		}
		return nil
	}
	if !contactDAVStateMatches(expected.Destination, destination) {
		return ErrResourceStateChanged
	}
	if destination != nil && !expected.Overwrite {
		return ErrPreconditionFailed
	}
	return nil
}

func acquireContactTransferIdentityLocks(ctx context.Context, tx execContext, fromAddressBookID, toAddressBookID int64, uid, destResourceName string, expected ContactTransferExpectation) error {
	keys := []string{
		fmt.Sprintf("contact-object:%d:name:%s", fromAddressBookID, expected.Source.ResourceName),
		fmt.Sprintf("contact-object:%d:uid:%s", fromAddressBookID, uid),
		fmt.Sprintf("contact-object:%d:name:%s", toAddressBookID, destResourceName),
		fmt.Sprintf("contact-object:%d:uid:%s", toAddressBookID, uid),
	}
	if expected.Destination.UID != "" {
		keys = append(keys, fmt.Sprintf("contact-object:%d:uid:%s", toAddressBookID, expected.Destination.UID))
	}
	slices.Sort(keys)
	for _, key := range slices.Compact(keys) {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, key); err != nil {
			return err
		}
	}
	return nil
}

// transferContactTx copies or moves a contact. A copy is held to the
// per-resource dead-property quotas at fromStatePath, the source's state
// path, once the identity and overwrite checks pass and before the
// destination is deleted or written (checkCopySourceDeadPropertiesTx).
func transferContactTx(ctx context.Context, tx *sql.Tx, operation contactTransferOperation, fromAddressBookID, toAddressBookID int64, uid, destResourceName, newETag, fromStatePath string, expected ContactTransferExpectation) (*Contact, bool, error) {
	source, err := selectContactTx(ctx, tx, `resource_name`, fromAddressBookID, expected.Source.ResourceName)
	if err != nil {
		return nil, false, err
	}
	if source == nil || !contactDAVStateMatches(expected.Source, source) || source.UID != uid {
		return nil, false, ErrResourceStateChanged
	}

	destination, err := selectContactTx(ctx, tx, `resource_name`, toAddressBookID, destResourceName)
	if err != nil {
		return nil, false, err
	}
	sameResource := destination != nil && destination.ID == source.ID
	if sameResource {
		if !expected.Overwrite {
			return nil, false, ErrPreconditionFailed
		}
		return source, false, nil
	}
	if !contactDAVStateMatches(expected.Destination, destination) {
		return nil, false, ErrResourceStateChanged
	}
	if destination != nil && !expected.Overwrite {
		return nil, false, ErrPreconditionFailed
	}

	byUID, err := selectContactTx(ctx, tx, `uid`, toAddressBookID, source.UID)
	if err != nil {
		return nil, false, err
	}
	if byUID != nil && byUID.ID != source.ID && byUID.ID != contactID(destination) && storedContactResourceName(*byUID) != destResourceName {
		return nil, false, ErrConflict
	}
	if operation == contactTransferCopy && fromAddressBookID == toAddressBookID {
		return nil, false, ErrConflict
	}

	if operation == contactTransferCopy && fromStatePath != "" {
		if err := checkCopySourceDeadPropertiesTx(ctx, tx, []string{fromStatePath}); err != nil {
			return nil, false, err
		}
	}
	created := destination == nil
	if destination != nil {
		if _, err := tx.ExecContext(ctx, `DELETE FROM contacts WHERE id=$1`, destination.ID); err != nil {
			return nil, false, err
		}
	}

	switch operation {
	case contactTransferCopy:
		const insert = `
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
RETURNING ` + contactDAVColumns
		copied, err := scanContact(tx.QueryRowContext(ctx, insert,
			toAddressBookID, source.UID, destResourceName, source.RawVCard, newETag,
			source.DisplayName, source.PrimaryEmail, source.Birthday,
		).Scan)
		if err != nil {
			if isContactIdentityConflict(err) {
				return nil, false, ErrResourceStateChanged
			}
			return nil, false, err
		}
		return &copied, created, nil
	case contactTransferMove:
		const update = `UPDATE contacts SET address_book_id=$1, resource_name=$2, last_modified=NOW() WHERE id=$3 RETURNING ` + contactDAVColumns
		moved, err := scanContact(tx.QueryRowContext(ctx, update, toAddressBookID, destResourceName, source.ID).Scan)
		if err != nil {
			if isContactIdentityConflict(err) {
				return nil, false, ErrResourceStateChanged
			}
			return nil, false, err
		}
		if storedContactResourceName(*source) != destResourceName || fromAddressBookID != toAddressBookID {
			if _, err := tx.ExecContext(ctx, `INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`, fromAddressBookID, source.UID, storedContactResourceName(*source)); err != nil {
				return nil, false, err
			}
		}
		if fromAddressBookID != toAddressBookID {
			if _, err := tx.ExecContext(ctx, `UPDATE address_books SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`, fromAddressBookID); err != nil {
				return nil, false, err
			}
		}
		return &moved, created, nil
	default:
		return nil, false, fmt.Errorf("unsupported contact transfer operation %q", operation)
	}
}

func contactID(contact *Contact) int64 {
	if contact == nil {
		return 0
	}
	return contact.ID
}

// copyDAVStateTx gives the copy at toPath the dead properties stored at
// fromPath and no ACL entries, replacing whatever the destination held, so
// the copy's collection decides its access. The caller has held the source to
// the per-resource quotas (checkCopySourceDeadPropertiesTx) before writing
// the copy.
func copyDAVStateTx(ctx context.Context, tx queryExecContext, fromPath, toPath string) error {
	if toPath == "" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM acl_entries WHERE resource_path=$1`, toPath); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM dav_dead_properties WHERE resource_path=$1`, toPath); err != nil {
		return err
	}
	if fromPath == "" || fromPath == toPath {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml, lang, created_at, updated_at)
SELECT $1, namespace_uri, local_name, inner_xml, lang, NOW(), NOW()
FROM dav_dead_properties
WHERE resource_path = $2`, toPath, fromPath)
	return err
}

func (s *Store) copyDAVStateFallback(ctx context.Context, fromPath, toPath, resourceType string, collectionID int64, replacedUID, resourceName string) error {
	if toPath != "" {
		if s.ACLEntries != nil {
			if err := s.ACLEntries.Delete(ctx, toPath); err != nil {
				return err
			}
		}
		if err := s.clearDeadPropertiesFallback(ctx, toPath); err != nil {
			return err
		}
		if err := s.copyDeadPropertiesFallback(ctx, fromPath, toPath); err != nil {
			return err
		}
	}
	if replacedUID != "" && s.DeletedResources != nil {
		return s.DeletedResources.DeleteByIdentity(ctx, resourceType, collectionID, replacedUID, resourceName)
	}
	return nil
}

func (s *Store) copyDeadPropertiesFallback(ctx context.Context, fromPath, toPath string) error {
	if s == nil || s.DeadProperties == nil || fromPath == "" || toPath == "" || fromPath == toPath {
		return nil
	}
	properties, err := s.DeadProperties.ListByResources(ctx, []string{fromPath})
	if err != nil {
		return err
	}
	setDestination := make([]DeadPropertyMutation, 0, len(properties))
	for _, property := range properties {
		setDestination = append(setDestination, DeadPropertyMutation{NamespaceURI: property.NamespaceURI, LocalName: property.LocalName, InnerXML: property.InnerXML, Lang: property.Lang})
	}
	return s.DeadProperties.Apply(ctx, toPath, setDestination)
}

// Collection kinds a DAV state expectation or dead-property patch names.
const (
	CollectionKindCalendar    = "calendar"
	CollectionKindAddressBook = "addressbook"
)
