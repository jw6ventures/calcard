package store

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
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
type DAVResourceState struct {
	Exists       bool
	ID           int64
	UID          string
	ResourceName string
	ETag         string
	RawData      string
	LastModified time.Time
	ACL          *ACLGuard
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

func EventDAVResourceState(event *Event) DAVResourceState {
	if event == nil {
		return DAVResourceState{}
	}
	return DAVResourceState{
		Exists: true, ID: event.ID, UID: event.UID, ResourceName: storedResourceName(*event),
		ETag: event.ETag, RawData: event.RawICAL,
	}
}

func ContactDAVResourceState(contact *Contact) DAVResourceState {
	if contact == nil {
		return DAVResourceState{}
	}
	return DAVResourceState{
		Exists: true, ID: contact.ID, UID: contact.UID, ResourceName: storedContactResourceName(*contact),
		ETag: contact.ETag, RawData: contact.RawVCard,
	}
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

	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions); err != nil {
		return nil, err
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

// validateLockPreconditionsTx serializes the transaction on the precondition
// paths and then checks that the request may write under the locks on them.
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
	if err := serializeLockPreconditionsTx(ctx, tx, preconditions, alsoSerialize...); err != nil {
		return err
	}
	if len(preconditions) == 0 {
		return nil
	}
	locks, err := activeLocksForPreconditionsTx(ctx, tx, preconditions)
	if err != nil {
		return err
	}
	if !LockPreconditionsSatisfied(preconditions, locks) {
		return ErrLockConflict
	}
	return nil
}

// serializeLockPreconditionsTx takes the path locks validateLockPreconditionsTx
// documents, without reading any lock.
func serializeLockPreconditionsTx(ctx context.Context, tx *sql.Tx, preconditions []LockPrecondition, alsoSerialize ...string) error {
	if len(preconditions) == 0 && len(alsoSerialize) == 0 {
		return nil
	}
	serializationTargets := append(slices.Clone(alsoSerialize), lockPreconditionTargets(preconditions, alsoSerialize)...)
	return acquireDAVPathLocks(ctx, tx, serializationTargets...)
}

// activeLocksForPreconditionsTx reads the active locks on every path the
// preconditions look up.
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

	const query = `SELECT token, resource_path, depth, expires_at FROM locks WHERE resource_path = ANY($1) AND expires_at > NOW() ORDER BY created_at`
	rows, err := tx.QueryContext(ctx, query, pq.Array(lookupPaths))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var locks []Lock
	for rows.Next() {
		var lock Lock
		if err := rows.Scan(&lock.Token, &lock.ResourcePath, &lock.Depth, &lock.ExpiresAt); err != nil {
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
	held := make(map[string]struct{}, len(heldExclusively))
	for _, heldPath := range heldExclusively {
		held[path.Clean(heldPath)] = struct{}{}
	}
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
	active, err := locks.ListByResources(ctx, paths)
	if err != nil {
		return err
	}
	if !LockPreconditionsSatisfied(preconditions, active) {
		return ErrLockConflict
	}
	return nil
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
	tx, err := s.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, resourcePath); err != nil {
		return err
	}
	if err := validateACLGuardTx(ctx, tx, expected.ACL); err != nil {
		return err
	}
	if err := validateTargetStateTx(ctx, tx, expected.CollectionKind, expected.CollectionID, expected.ResourceState); err != nil {
		return err
	}
	if err := setACLTx(ctx, tx, resourcePath, entries); err != nil {
		return err
	}
	return tx.Commit()
}

// CreateLockAndState creates lock like LockRepository.Create and additionally
// refuses it with ErrResourceStateChanged when the ACL entries acl pins have
// changed since the request's privilege check, and with ErrLockConflict when
// lockPreconditions fail, as a lock creating a member fails without its
// collection's lock token. A store without a connection pool checks both and
// then delegates to its lock repository.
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
		return s.Locks.Create(ctx, lock)
	}
	tx, err := s.BeginTx(ctx, nil)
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

// LockPreconditionsSatisfied applies the write-lock conditions captured by the
// DAV layer. Atomic non-PostgreSQL CalendarStateCreator implementations use the
// same check immediately before they create the collection. Its work is linear
// in the locks and in the preconditions' lookup paths and tokens: the locks
// are indexed by path once, and a precondition's tokens are read only when a
// lock applies to it.
func LockPreconditionsSatisfied(preconditions []LockPrecondition, locks []Lock) bool {
	now := time.Now()
	activeByPath := make(map[string][]*Lock, len(locks))
	for i := range locks {
		lock := &locks[i]
		if !lock.ExpiresAt.IsZero() && lock.ExpiresAt.Before(now) {
			continue
		}
		lockPath := path.Clean(lock.ResourcePath)
		activeByPath[lockPath] = append(activeByPath[lockPath], lock)
	}
	if len(activeByPath) == 0 {
		return true
	}
	var applicable []*Lock
	for _, precondition := range preconditions {
		// A lock on the target itself binds at any depth; one on an ancestor
		// binds only at infinity.
		target := path.Clean(precondition.ResourcePath)
		applicable = applicable[:0]
		for _, lookupPath := range precondition.LookupPaths {
			lookupPath = path.Clean(lookupPath)
			for _, lock := range activeByPath[lookupPath] {
				if lookupPath == target || lock.Depth == "infinity" {
					applicable = append(applicable, lock)
				}
			}
		}
		if len(applicable) == 0 {
			continue
		}
		if !submitsAnyLockToken(precondition.Tokens, applicable) {
			return false
		}
	}
	return true
}

// submitsAnyLockToken reports whether tokens holds the token of any of locks.
func submitsAnyLockToken(tokens []string, locks []*Lock) bool {
	for _, token := range tokens {
		for _, lock := range locks {
			if lock.Token == token {
				return true
			}
		}
	}
	return false
}

func moveLocksTx(ctx context.Context, tx execContext, fromPath, toPath string) error {
	if fromPath == "" || toPath == "" || fromPath == toPath {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM locks WHERE resource_path=$1 AND expires_at > NOW()`, toPath); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE locks SET resource_path=$1 WHERE resource_path=$2 AND expires_at > NOW()`, toPath, fromPath)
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

	tx, err := s.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, calendarCollectionLockPath(calendarID)); err != nil {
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
	current, err := selectEventTx(ctx, tx, `resource_name`, calendarID, expected.ResourceName)
	if err != nil {
		return err
	}
	if current == nil || !eventDAVStateMatches(expected, current) {
		return ErrResourceStateChanged
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM events WHERE id=$1`, current.ID); err != nil {
		return err
	}
	if err := deleteDAVStateTx(ctx, tx, resourcePath, true); err != nil {
		return err
	}
	return tx.Commit()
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

	tx, err := s.BeginTx(ctx, nil)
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
	current, err := selectContactTx(ctx, tx, `resource_name`, addressBookID, expected.ResourceName)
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
		expected.ETag == event.ETag && expected.RawData == event.RawICAL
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
		expected.ETag == contact.ETag && expected.RawData == contact.RawVCard
}

func storedContactResourceName(contact Contact) string {
	if contact.ResourceName != "" {
		return contact.ResourceName
	}
	return contact.UID
}

func acquireDAVObjectIdentityLocks(ctx context.Context, tx execContext, kind string, collectionID int64, states ...DAVResourceState) error {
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
	for _, key := range slices.Compact(keys) {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, key); err != nil {
			return err
		}
	}
	return nil
}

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

	tx, err := s.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if destResourceName == "" {
		destResourceName = uid
	}
	if err := lockEventMoveTx(ctx, tx, fromCalendarID, toCalendarID, uid, "", destResourceName, fromStatePath, toStatePath); err != nil {
		return err
	}
	if err := moveEventTx(ctx, tx, fromCalendarID, toCalendarID, uid, destResourceName); err != nil {
		return err
	}
	if err := moveDAVStateTx(ctx, tx, fromStatePath, toStatePath); err != nil {
		return err
	}
	if err := clearDestinationTombstonesTx(ctx, tx, "event", toCalendarID, destResourceName); err != nil {
		return err
	}
	return tx.Commit()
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

	tx, err := s.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// The paths the preconditions name join the move's exclusive set in one
	// ordered pass, so a precondition's ancestor held shared is never upgraded.
	if len(lockPreconditions) != 0 {
		if err := serializeLockPreconditionsTx(ctx, tx, lockPreconditions, eventMoveLockPaths(fromCalendarID, event.CalendarID, fromStatePath, toStatePath)...); err != nil {
			return err
		}
	}
	if err := lockEventMoveTx(ctx, tx, fromCalendarID, event.CalendarID, event.UID, expected.ResourceName, event.ResourceName, fromStatePath, toStatePath); err != nil {
		return err
	}
	if len(lockPreconditions) != 0 {
		locks, err := activeLocksForPreconditionsTx(ctx, tx, lockPreconditions)
		if err != nil {
			return err
		}
		if !LockPreconditionsSatisfied(lockPreconditions, locks) {
			return ErrLockConflict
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
	return tx.Commit()
}

// eventMoveLockPaths are the DAV paths a move of an event between calendars
// holds exclusively: both collections and both resources' state paths.
func eventMoveLockPaths(fromCalendarID, toCalendarID int64, fromStatePath, toStatePath string) []string {
	lockPaths := []string{calendarCollectionLockPath(fromCalendarID), calendarCollectionLockPath(toCalendarID)}
	for _, statePath := range []string{fromStatePath, toStatePath} {
		if statePath != "" {
			lockPaths = append(lockPaths, statePath)
		}
	}
	return lockPaths
}

// lockEventMoveTx takes what a DAV MOVE of the same event takes, in the same
// order: the DAV path locks of both resources and both collections, the object
// identity locks, and the two collection rows by ascending id. A move skipping
// any of them could reach the collection rows in the opposite order from a DAV
// MOVE going the other way and deadlock against it, or stamp its moved member
// before it waited for the destination and commit behind a sync token handed
// out meanwhile. sourceResourceName and destResourceName may be empty when the
// caller has not resolved them yet; the UID keys still serialize the move
// against every other write to the event.
func lockEventMoveTx(ctx context.Context, tx *sql.Tx, fromCalendarID, toCalendarID int64, uid, sourceResourceName, destResourceName, fromStatePath, toStatePath string) error {
	if err := acquireDAVPathLocks(ctx, tx, eventMoveLockPaths(fromCalendarID, toCalendarID, fromStatePath, toStatePath)...); err != nil {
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

	tx, err := s.BeginTx(ctx, nil)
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
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml, created_at, updated_at)
SELECT $1, namespace_uri, local_name, inner_xml, NOW(), NOW()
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
		setDestination = append(setDestination, DeadPropertyMutation{NamespaceURI: property.NamespaceURI, LocalName: property.LocalName, InnerXML: property.InnerXML})
	}
	return s.DeadProperties.Apply(ctx, toPath, setDestination)
}

// Collection kinds a DAV state expectation or dead-property patch names.
const (
	CollectionKindCalendar    = "calendar"
	CollectionKindAddressBook = "addressbook"
)
