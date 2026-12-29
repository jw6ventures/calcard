package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/lib/pq"
)

// CalendarCollectionTransferOperation names the whole-collection mutations that
// have to commit atomically across the calendar row, its members, and their DAV
// state.
type CalendarCollectionTransferOperation string

const (
	// CalendarCollectionCopy duplicates the collection, and at Depth infinity
	// its members, leaving the source intact.
	CalendarCollectionCopy CalendarCollectionTransferOperation = "copy"
	// CalendarCollectionMove rebinds the collection to a new location.
	CalendarCollectionMove CalendarCollectionTransferOperation = "move"
	// CalendarCollectionDelete removes the collection and everything bound
	// beneath it.
	CalendarCollectionDelete CalendarCollectionTransferOperation = "delete"
)

// CalendarCollectionMember is one calendar object resource the HTTP layer has
// already read, authorized, and validated against the destination's storage
// preconditions. It names its body by hash, so a transfer holds no collection's
// bodies in memory. BodyHash and ETag are the member exactly as it was read,
// which a COPY or MOVE stores unchanged; the store rejects the transfer if the
// stored member no longer matches them. A DELETE, which stores no member,
// leaves BodyHash zero. NewETag is the ETag a COPY gives the member's copy, and
// Metadata the columns its body reads as, which a COPY or MOVE requires.
type CalendarCollectionMember struct {
	ID           int64
	UID          string
	ResourceName string
	BodyHash     CalendarBodyHash
	ETag         string
	NewETag      string
	Metadata     *EventWriteMetadata
	// TextOmitted reports that Metadata leaves out the body's summary,
	// description and location, which can be nearly as large as the body. The
	// store reads them from the stored body as it writes the member.
	TextOmitted bool
}

// CalendarBodyHash is the SHA-256 of a calendar object's stored octets.
type CalendarBodyHash [sha256.Size]byte

// HashCalendarBody hashes raw as calendarBodyHashColumn hashes it when stored.
func HashCalendarBody(raw string) CalendarBodyHash {
	return sha256.Sum256([]byte(raw))
}

const calendarBodyHashColumn = `sha256(convert_to(raw_ical, 'UTF8'))`

// transferBodyBatchBytes bounds the stored bodies a transfer holds at once
// while it reads the text of members that omit it.
const transferBodyBatchBytes = 4 << 20

// CalendarBodyReader reads the bodies of a calendar's members as
// EventRepository.ReadBodies does.
type CalendarBodyReader func(ctx context.Context, ids []int64, maxBytes int) (MemberBodies[Event], error)

// ListCalendarMemberMetadata reads every event of the calendar in id order,
// without their bodies, as EventRepository.ListMetadataForCalendarPageAfter
// reads them.
func (s *Store) ListCalendarMemberMetadata(ctx context.Context, calendarID int64) ([]Event, error) {
	return s.Events.ListMetadataForCalendarPageAfter(ctx, calendarID, 0, math.MaxInt32, EventFilter{})
}

// CalendarCollectionState is the destination collection as the HTTP layer found
// it, carried so the store can refuse a transfer whose overwrite decision was
// made against a collection that has since changed.
type CalendarCollectionState struct {
	Exists bool
	ID     int64
	CTag   int64
}

// CalendarCollectionTransfer is one COPY, MOVE or DELETE of a whole calendar
// collection. Members are preflighted by the caller so that a member which
// cannot be stored at the destination fails the request before anything is
// written, which is what makes the operation all-or-nothing.
type CalendarCollectionTransfer struct {
	Operation CalendarCollectionTransferOperation
	Depth     string
	Overwrite bool

	SourceID           int64
	ExpectedSourceCTag int64
	SourceStatePath    string

	DestinationOwnerID   int64
	DestinationSlug      string
	ExpectedDestination  CalendarCollectionState
	DestinationStatePath string
	DestinationLockPath  string

	Members           []CalendarCollectionMember
	LockPreconditions []LockPrecondition

	// ExpectedACL pins the ACL entries the source and destination privilege
	// checks read.
	ExpectedACL *ACLGuard

	// AuthorizeMembers, when set, decides whether a Depth: infinity COPY may
	// read the source's members, and returns the error the transfer fails with
	// if it may not. It is called once the transfer's locks, which exclude
	// every ACL write to the source and its members, are held, with every
	// stored member, without its body, and the ACL entries stored at their
	// paths. A member's ACL changes without the member changing, so matching
	// Members does not show that a member may still be read. It must not reach
	// the database.
	AuthorizeMembers func(stored []Event, acl []ACLEntry) error

	// RevalidateMembers, when set, lets a transfer of the source's members
	// proceed from the members stored once its locks are held instead of
	// failing because they differ from Members. Those locks keep every member
	// writer of the source and of an existing destination out until the
	// transfer commits, so it transfers the source as it stands and replaces
	// the destination as it stands: neither ExpectedSourceCTag nor the CTag of
	// ExpectedDestination is compared, while the destination's identity still
	// is. It is called with each stored member that Members does not match
	// exactly, without its body, and returns each of them as a member to
	// transfer, or an error that the transfer fails with. It does not decide
	// whether they may be read, which AuthorizeMembers does. It runs while the
	// collection's writers wait on the transaction, so it must reach the
	// database only through readBodies, which reads the changed members'
	// bodies in the transaction.
	RevalidateMembers func(ctx context.Context, changed []Event, readBodies CalendarBodyReader) ([]CalendarCollectionMember, error)
}

// CalendarCollectionTransferResult reports the resulting collection, if the
// operation produced one, and whether it was newly created rather than an
// overwrite -- the difference between a 201 and a 204.
type CalendarCollectionTransferResult struct {
	Calendar *Calendar
	Created  bool
}

// CalendarCollectionTransferBackend is the seam a non-PostgreSQL store
// implements to answer TransferCalendarCollection itself.
type CalendarCollectionTransferBackend interface {
	TransferCalendarCollection(context.Context, CalendarCollectionTransfer) (*CalendarCollectionTransferResult, error)
}

// TransferCalendarCollection performs one whole-collection COPY, MOVE or DELETE
// in a single transaction. The source is verified against the ctag and member
// set the caller preflighted, so a collection that changed underneath the
// request fails with ErrResourceStateChanged instead of transferring a mixture
// of old and new state, unless the transfer carries RevalidateMembers, which
// brings the members that changed up to date under the transaction's locks.
func (s *Store) TransferCalendarCollection(ctx context.Context, transfer CalendarCollectionTransfer) (*CalendarCollectionTransferResult, error) {
	if s == nil || s.Calendars == nil {
		return nil, ErrNotFound
	}
	if transfer.Operation != CalendarCollectionCopy && transfer.Operation != CalendarCollectionMove && transfer.Operation != CalendarCollectionDelete {
		return nil, fmt.Errorf("unsupported calendar collection transfer operation %q", transfer.Operation)
	}
	if err := checkCalendarCollectionMembersStorable(transfer, transfer.Members); err != nil {
		return nil, err
	}
	if s.pool == nil {
		if s.CalendarCollections == nil {
			return nil, ErrAtomicStateUnsupported
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, transfer.ExpectedACL); err != nil {
			return nil, err
		}
		if err := validateLockPreconditionsFallback(ctx, s.Locks, transfer.LockPreconditions); err != nil {
			return nil, err
		}
		return s.CalendarCollections.TransferCalendarCollection(ctx, transfer)
	}

	var result *CalendarCollectionTransferResult
	err := runNamingLockedTx(ctx, s.BeginTx, DeadPropertyQuotaTxOptions(), func(tx *sql.Tx) error {
		// The source is held even by a COPY, which leaves it in place: the
		// member set and the ACL the request was checked against must not
		// change before the copy commits. A collection whose members are
		// removed is held too, so no lock appears below it once its locks are
		// checked.
		removedRoots := calendarCollectionTransferRemovedRoots(transfer)
		serialized := append([]string{calendarCollectionLockPath(transfer.SourceID)}, removedRoots...)
		// What the transfer creates and removes changes what a segment naming
		// the source's, the destination's or the new collection's name names.
		namedPaths := []string{calendarCollectionLockPath(transfer.SourceID)}
		if transfer.Operation != CalendarCollectionDelete && transfer.ExpectedDestination.Exists {
			namedPaths = append(namedPaths, transfer.DestinationStatePath)
		}
		var naming []string
		for _, namedPath := range namedPaths {
			paths, err := collectionNamingPathsTx(ctx, tx, namedPath)
			if err != nil {
				return err
			}
			naming = append(naming, paths...)
		}
		if transfer.Operation != CalendarCollectionDelete {
			naming = append(naming, collectionSegmentLockPath(CollectionKindCalendar, strings.ToLower(transfer.DestinationSlug)))
		}
		if err := validateLockPreconditionsTx(ctx, tx, transfer.LockPreconditions, append(serialized, naming...)...); err != nil {
			return err
		}
		for _, namedPath := range namedPaths {
			if err := checkCollectionNamingTx(ctx, tx, namedPath, naming); err != nil {
				return err
			}
		}
		if err := validateLocksBelowTx(ctx, tx, removedRoots, transfer.LockPreconditions); err != nil {
			return err
		}
		if err := validateACLGuardTx(ctx, tx, transfer.ExpectedACL); err != nil {
			return err
		}
		for _, key := range calendarCollectionTransferLockKeys(transfer) {
			if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, key); err != nil {
				return err
			}
		}
		var err error
		result, err = transferCalendarCollectionTx(ctx, tx, transfer)
		return err
	})
	return result, err
}

func transferCalendarCollectionTx(ctx context.Context, tx *sql.Tx, transfer CalendarCollectionTransfer) (*CalendarCollectionTransferResult, error) {
	source, err := selectCalendarForUpdate(ctx, tx, transfer.SourceID)
	if err != nil {
		return nil, err
	}
	if source == nil {
		return nil, ErrNotFound
	}
	if source.CTag != transfer.ExpectedSourceCTag && transfer.RevalidateMembers == nil {
		return nil, ErrResourceStateChanged
	}
	transfer.Members, err = lockCalendarCollectionMembersTx(ctx, tx, source.ID, transfer)
	if err != nil {
		return nil, err
	}

	if transfer.Operation == CalendarCollectionDelete {
		if err := deleteCalendarTreeStateTx(ctx, tx, transfer.SourceStatePath, true); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM calendars WHERE id=$1`, source.ID); err != nil {
			return nil, err
		}
		if err := deleteCalendarTombstonesTx(ctx, tx, source.ID); err != nil {
			return nil, err
		}
		return &CalendarCollectionTransferResult{}, nil
	}

	var destination *Calendar
	if transfer.ExpectedDestination.Exists {
		destination, err = selectCalendarForUpdate(ctx, tx, transfer.ExpectedDestination.ID)
		if err == nil && destination != nil && (destination.UserID != transfer.DestinationOwnerID || !calendarMatchesSlug(destination, transfer.DestinationSlug)) {
			return nil, ErrResourceStateChanged
		}
	} else {
		destination, err = selectCalendarBySlugForUpdate(ctx, tx, transfer.DestinationOwnerID, transfer.DestinationSlug)
	}
	if err != nil {
		return nil, err
	}
	if !calendarCollectionStateMatches(transfer.ExpectedDestination, destination, transfer.RevalidateMembers == nil) {
		return nil, ErrResourceStateChanged
	}
	if destination != nil && destination.ID == source.ID {
		return nil, ErrPreconditionFailed
	}
	if destination != nil && !transfer.Overwrite {
		return nil, ErrPreconditionFailed
	}
	if transfer.Operation == CalendarCollectionCopy {
		// Each resource the COPY duplicates -- the collection and, at depth
		// infinity, every member -- is held to the per-resource
		// dead-property quotas before anything is written, the destination
		// it would replace included.
		fromPaths := []string{transfer.SourceStatePath}
		if transfer.Depth == "infinity" {
			for _, member := range transfer.Members {
				fromPaths = append(fromPaths, MemberStatePath(transfer.SourceStatePath, member.ResourceName))
			}
		}
		if err := checkCopySourceDeadPropertiesTx(ctx, tx, fromPaths); err != nil {
			return nil, err
		}
	}
	created := destination == nil
	if destination != nil {
		if err := deleteCalendarTreeStateTx(ctx, tx, transfer.DestinationStatePath, false); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM calendars WHERE id=$1`, destination.ID); err != nil {
			return nil, err
		}
		if err := deleteCalendarTombstonesTx(ctx, tx, destination.ID); err != nil {
			return nil, err
		}
	}

	slug := strings.ToLower(transfer.DestinationSlug)
	switch transfer.Operation {
	case CalendarCollectionMove:
		// A calendar's numeric ID is itself an advertised binding. Reusing the
		// source row would leave that binding alive after MOVE, so create a new
		// destination identity, rebind the members/state, then remove the source.
		// The display name travels with the collection: only the binding moves,
		// and the sole uniqueness constraint is on the slug the new row carries.
		movedTemplate := *source
		movedTemplate.ID = 0
		movedTemplate.UserID = transfer.DestinationOwnerID
		movedTemplate.Slug = &slug
		moved, err := createCalendarTx(ctx, tx, movedTemplate)
		if err != nil {
			return nil, err
		}
		// Members move with their octets and ETags, and with their columns set
		// to what their bodies read as, as a MOVE of one object sets them. Each
		// row is written once, so its triggers fire as for one write of it.
		if err := deferCalendarCTagTx(ctx, tx, moved.ID, func() error {
			if err := writeMemberBatchesTx(ctx, tx, source.ID, transfer.Members, func(batch []CalendarCollectionMember) error {
				return moveEventsWithColumnsTx(ctx, tx, source.ID, moved.ID, batch)
			}); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, `UPDATE events SET calendar_id=$1, last_modified=NOW() WHERE calendar_id=$2`, moved.ID, source.ID)
			return err
		}); err != nil {
			return nil, err
		}
		if err := moveTransferredCalendarCTagTx(ctx, tx, moved.ID, len(transfer.Members), destination); err != nil {
			return nil, err
		}
		if err := moveCalendarTreeStateTx(ctx, tx, transfer.SourceStatePath, calendarCollectionStatePath(moved.ID)); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE deleted_resources SET collection_id=$1 WHERE resource_type='event' AND collection_id=$2`, moved.ID, source.ID); err != nil {
			return nil, err
		}
		if err := deleteLockTreeTx(ctx, tx, transfer.SourceStatePath); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM calendars WHERE id=$1`, source.ID); err != nil {
			return nil, err
		}
		if err := moveLockTreeTx(ctx, tx, transfer.DestinationLockPath, calendarCollectionStatePath(moved.ID)); err != nil {
			return nil, err
		}
		moved, err = selectCalendarForUpdate(ctx, tx, moved.ID)
		if err != nil {
			return nil, err
		}
		return &CalendarCollectionTransferResult{Calendar: moved, Created: created}, nil
	case CalendarCollectionCopy:
		copy := *source
		copy.ID = 0
		copy.UserID = transfer.DestinationOwnerID
		copy.Slug = &slug
		copied, err := createCalendarTx(ctx, tx, copy)
		if err != nil {
			return nil, err
		}
		if err := copyCalendarDeadPropertiesTx(ctx, tx, transfer.SourceStatePath, calendarCollectionStatePath(copied.ID)); err != nil {
			return nil, err
		}
		if err := moveLockTreeTx(ctx, tx, transfer.DestinationLockPath, calendarCollectionStatePath(copied.ID)); err != nil {
			return nil, err
		}
		written := 0
		if transfer.Depth == "infinity" {
			if err := deferCalendarCTagTx(ctx, tx, copied.ID, func() error {
				return writeMemberBatchesTx(ctx, tx, source.ID, transfer.Members, func(batch []CalendarCollectionMember) error {
					return copyEventsTx(ctx, tx, source.ID, copied.ID, batch)
				})
			}); err != nil {
				return nil, err
			}
			if err := copyCalendarMemberDeadPropertiesTx(ctx, tx, transfer.SourceStatePath, calendarCollectionStatePath(copied.ID), transfer.Members); err != nil {
				return nil, err
			}
			written = len(transfer.Members)
		}
		if err := moveTransferredCalendarCTagTx(ctx, tx, copied.ID, written, destination); err != nil {
			return nil, err
		}
		copied, err = selectCalendarForUpdate(ctx, tx, copied.ID)
		if err != nil {
			return nil, err
		}
		return &CalendarCollectionTransferResult{Calendar: copied, Created: created}, nil
	}
	return nil, ErrNotFound
}

// writeMemberBatchesTx hands write every one of members, each with its text:
// those that carry it first, all at once, and then those that omit it, in
// batches whose bodies, read from calendar from, are bounded together by
// transferBodyBatchBytes. write may move a batch's rows out of from.
func writeMemberBatchesTx(ctx context.Context, tx *sql.Tx, from int64, members []CalendarCollectionMember, write func(batch []CalendarCollectionMember) error) error {
	var complete, omitted []CalendarCollectionMember
	for _, member := range members {
		if member.TextOmitted {
			omitted = append(omitted, member)
		} else {
			complete = append(complete, member)
		}
	}
	if err := write(complete); err != nil {
		return err
	}
	for len(omitted) > 0 {
		batch, err := readOmittedTextTx(ctx, tx, from, omitted)
		if err != nil {
			return err
		}
		if err := write(batch); err != nil {
			return err
		}
		omitted = omitted[len(batch):]
	}
	return nil
}

// readOmittedTextTx returns the leading members whose bodies one read of at
// most transferBodyBatchBytes settles, at least one, with the text their
// bodies carry.
func readOmittedTextTx(ctx context.Context, tx *sql.Tx, calendarID int64, members []CalendarCollectionMember) ([]CalendarCollectionMember, error) {
	const maxMembers = 256
	ids := make([]int64, min(len(members), maxMembers))
	for i := range ids {
		ids[i] = members[i].ID
	}
	bodies, err := readEventBodies(ctx, newTxReader(tx), calendarID, ids, transferBodyBatchBytes)
	if err != nil {
		return nil, err
	}
	if bodies.Read < 1 || len(bodies.Members) != bodies.Read {
		return nil, ErrResourceStateChanged
	}
	batch := slices.Clone(members[:bodies.Read])
	for i, body := range bodies.Members {
		metadata := *batch[i].Metadata
		metadata.Summary, metadata.Description, metadata.Location = parseICalText(body.Row.RawICAL)
		batch[i].Metadata, batch[i].TextOmitted = &metadata, false
	}
	return batch, nil
}

// moveEventsWithColumnsTx moves, in one statement, each of members still in
// from whose indexed columns differ from the metadata its body reads as into
// to, setting those columns. The rows whose columns already agree are left in
// from for the caller to move.
func moveEventsWithColumnsTx(ctx context.Context, tx *sql.Tx, from, to int64, members []CalendarCollectionMember) error {
	if len(members) == 0 {
		return nil
	}
	columns := newMemberColumns(members)
	const update = `
UPDATE events AS e
SET calendar_id = $11, summary = m.summary, description = m.description, location = m.location,
    dtstart = m.dtstart::timestamptz, dtend = m.dtend::timestamptz, all_day = m.all_day,
    recurrence_start = m.recurrence_start::timestamptz, recurrence_until = m.recurrence_until::timestamptz
FROM unnest($2::bigint[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::boolean[], $9::text[], $10::text[])
    AS m(id, summary, description, location, dtstart, dtend, all_day, recurrence_start, recurrence_until)
WHERE e.id = m.id AND e.calendar_id = $1
  AND (e.summary IS DISTINCT FROM m.summary OR e.description IS DISTINCT FROM m.description
    OR e.location IS DISTINCT FROM m.location OR e.dtstart IS DISTINCT FROM m.dtstart::timestamptz
    OR e.dtend IS DISTINCT FROM m.dtend::timestamptz OR e.all_day IS DISTINCT FROM m.all_day
    OR e.recurrence_start IS DISTINCT FROM m.recurrence_start::timestamptz
    OR e.recurrence_until IS DISTINCT FROM m.recurrence_until::timestamptz)`
	_, err := tx.ExecContext(ctx, update, from, pq.Array(columns.ids),
		pq.Array(columns.summary), pq.Array(columns.description), pq.Array(columns.location), pq.Array(columns.dtstart), pq.Array(columns.dtend),
		pq.Array(columns.allDay), pq.Array(columns.recurrenceStart), pq.Array(columns.recurrenceUntil), to)
	return err
}

// deferCalendarCTagTx runs write, which writes members of calendar calendarID,
// with their triggers leaving that calendar's CTag alone. The caller moves the
// CTag itself once write is done, which keeps a write of many members of one
// calendar linear in their number.
func deferCalendarCTagTx(ctx context.Context, tx *sql.Tx, calendarID int64, write func() error) error {
	if _, err := tx.ExecContext(ctx, `SELECT set_config('calcard.defer_calendar_ctag', $1::bigint::text, true)`, calendarID); err != nil {
		return err
	}
	if err := write(); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `SELECT set_config('calcard.defer_calendar_ctag', '', true)`)
	return err
}

// deferAddressBookCTagTx is deferCalendarCTagTx for the contacts of address
// book addressBookID.
func deferAddressBookCTagTx(ctx context.Context, tx *sql.Tx, addressBookID int64, write func() error) error {
	if _, err := tx.ExecContext(ctx, `SELECT set_config('calcard.defer_address_book_ctag', $1::bigint::text, true)`, addressBookID); err != nil {
		return err
	}
	if err := write(); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `SELECT set_config('calcard.defer_address_book_ctag', '', true)`)
	return err
}

// moveTransferredCalendarCTagTx moves the CTag of calendar calendarID, which a
// transfer created and wrote written members into, as far as those member
// writes would have one by one, and past the CTag of the calendar it replaced
// at the same location, if any: a client polling that location would otherwise
// be shown a value it already holds. The update also moves the calendar's sync
// token past every member stamp, each of which was read from the clock before
// it.
func moveTransferredCalendarCTagTx(ctx context.Context, tx *sql.Tx, calendarID int64, written int, replaced *Calendar) error {
	floor := int64(0)
	if replaced != nil {
		floor = replaced.CTag + 1
	}
	if written == 0 && floor == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `UPDATE calendars SET ctag = GREATEST(ctag + $2, $3) WHERE id = $1`, calendarID, written, floor)
	return err
}

// copyEventsTx inserts, in one statement, a copy of each of members into
// calendar to, under its new ETag and with its columns set to what its body
// reads as. The body is read from the member's row in from, which the caller
// has locked and checked against the member.
func copyEventsTx(ctx context.Context, tx *sql.Tx, from, to int64, members []CalendarCollectionMember) error {
	if len(members) == 0 {
		return nil
	}
	columns := newMemberColumns(members)
	uids := make([]string, len(members))
	names := make([]string, len(members))
	etags := make([]string, len(members))
	for i, member := range members {
		uids[i], names[i], etags[i] = member.UID, member.ResourceName, member.NewETag
	}
	const insert = `
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, recurrence_start, recurrence_until, last_modified)
SELECT $1, m.uid, m.resource_name, e.raw_ical, m.etag, m.summary, m.description, m.location,
       m.dtstart::timestamptz, m.dtend::timestamptz, m.all_day, m.recurrence_start::timestamptz, m.recurrence_until::timestamptz, NOW()
FROM unnest($3::bigint[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::boolean[], $13::text[], $14::text[])
    WITH ORDINALITY AS m(id, uid, resource_name, etag, summary, description, location, dtstart, dtend, all_day, recurrence_start, recurrence_until, position)
JOIN events e ON e.id = m.id AND e.calendar_id = $2
ORDER BY m.position`
	result, err := tx.ExecContext(ctx, insert, to, from, pq.Array(columns.ids), pq.Array(uids), pq.Array(names), pq.Array(etags),
		pq.Array(columns.summary), pq.Array(columns.description), pq.Array(columns.location), pq.Array(columns.dtstart), pq.Array(columns.dtend),
		pq.Array(columns.allDay), pq.Array(columns.recurrenceStart), pq.Array(columns.recurrenceUntil))
	if err != nil {
		return err
	}
	copied, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if copied != int64(len(members)) {
		return ErrResourceStateChanged
	}
	return nil
}

// copyCalendarMemberDeadPropertiesTx copies, in one statement, each member's
// dead properties from beneath fromRoot to the same name beneath toRoot, as
// copyCalendarDeadPropertiesTx copies one resource's.
func copyCalendarMemberDeadPropertiesTx(ctx context.Context, tx *sql.Tx, fromRoot, toRoot string, members []CalendarCollectionMember) error {
	var toPaths, fromPaths []string
	for _, member := range members {
		toPaths = append(toPaths, MemberStatePath(toRoot, member.ResourceName))
		fromPaths = append(fromPaths, MemberStatePath(fromRoot, member.ResourceName))
	}
	if len(toPaths) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml, lang, created_at, updated_at)
SELECT m.to_path, d.namespace_uri, d.local_name, d.inner_xml, d.lang, NOW(), NOW()
FROM unnest($1::text[], $2::text[]) AS m(to_path, from_path)
JOIN dav_dead_properties d ON d.resource_path = m.from_path`,
		pq.Array(toPaths), pq.Array(fromPaths))
	return err
}

// memberColumns holds, one array per column, the row ids of members and the
// columns their bodies read as, for a statement that writes them all at once.
type memberColumns struct {
	ids                              []int64
	allDay                           []bool
	summary, description, location   []sql.NullString
	dtstart, dtend                   []sql.NullString
	recurrenceStart, recurrenceUntil []sql.NullString
}

func newMemberColumns(members []CalendarCollectionMember) memberColumns {
	columns := memberColumns{
		ids:             make([]int64, len(members)),
		allDay:          make([]bool, len(members)),
		summary:         make([]sql.NullString, len(members)),
		description:     make([]sql.NullString, len(members)),
		location:        make([]sql.NullString, len(members)),
		dtstart:         make([]sql.NullString, len(members)),
		dtend:           make([]sql.NullString, len(members)),
		recurrenceStart: make([]sql.NullString, len(members)),
		recurrenceUntil: make([]sql.NullString, len(members)),
	}
	for i, member := range members {
		metadata := member.Metadata
		columns.ids[i], columns.allDay[i] = member.ID, metadata.AllDay
		columns.summary[i], columns.description[i], columns.location[i] = nullableText(metadata.Summary), nullableText(metadata.Description), nullableText(metadata.Location)
		columns.dtstart[i], columns.dtend[i] = nullableInstant(metadata.DTStart), nullableInstant(metadata.DTEnd)
		columns.recurrenceStart[i], columns.recurrenceUntil[i] = nullableInstant(metadata.RecurrenceStart), nullableInstant(metadata.RecurrenceUntil)
	}
	return columns
}

func nullableText(value *string) sql.NullString {
	if value == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: *value, Valid: true}
}

func nullableInstant(value *time.Time) sql.NullString {
	if value == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: value.UTC().Format(time.RFC3339Nano), Valid: true}
}

func selectCalendarForUpdate(ctx context.Context, tx *sql.Tx, id int64) (*Calendar, error) {
	const query = `SELECT id, user_id, name, name_lang, slug, description, description_lang, timezone, color, supported_components, ctag, created_at, updated_at FROM calendars WHERE id=$1 FOR UPDATE`
	calendar, err := scanCalendar(tx.QueryRowContext(ctx, query, id).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &calendar, nil
}

func selectCalendarBySlugForUpdate(ctx context.Context, tx *sql.Tx, userID int64, slug string) (*Calendar, error) {
	const query = `SELECT id, user_id, name, name_lang, slug, description, description_lang, timezone, color, supported_components, ctag, created_at, updated_at FROM calendars WHERE user_id=$1 AND LOWER(COALESCE(slug, name))=LOWER($2) ORDER BY id FOR UPDATE`
	rows, err := tx.QueryContext(ctx, query, userID, slug)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var match *Calendar
	for rows.Next() {
		calendar, err := scanCalendar(rows.Scan)
		if err != nil {
			return nil, err
		}
		if match != nil {
			return nil, ErrConflict
		}
		match = &calendar
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return match, nil
}

func calendarMatchesSlug(calendar *Calendar, slug string) bool {
	if calendar == nil {
		return false
	}
	if calendar.Slug != nil {
		return strings.EqualFold(*calendar.Slug, slug)
	}
	return strings.EqualFold(calendar.Name, slug)
}

func scanCalendar(scan rowScanner) (Calendar, error) {
	var calendar Calendar
	var nameLang, slug, description, descriptionLang, timezone, color sql.NullString
	var components pq.StringArray
	if err := scan(&calendar.ID, &calendar.UserID, &calendar.Name, &nameLang, &slug, &description, &descriptionLang, &timezone, &color, &components, &calendar.CTag, &calendar.CreatedAt, &calendar.UpdatedAt); err != nil {
		return Calendar{}, err
	}
	calendar.NameLang = nullableString(nameLang)
	calendar.Slug = nullableString(slug)
	calendar.Description = nullableString(description)
	calendar.DescriptionLang = nullableString(descriptionLang)
	calendar.Timezone = nullableString(timezone)
	calendar.Color = nullableString(color)
	calendar.SupportedComponents = components
	return calendar, nil
}

// storedCalendarMember is a locked member row, read without its body.
type storedCalendarMember struct {
	Event
	bodyHash CalendarBodyHash
}

// lockCalendarCollectionMembersTx locks the members of calendar calendarID and
// returns the members transfer moves, copies or guards on: its own Members
// when they match what is stored, and otherwise, when it can revalidate them,
// the stored members, reusing each of its Members that still matches.
func lockCalendarCollectionMembersTx(ctx context.Context, tx *sql.Tx, calendarID int64, transfer CalendarCollectionTransfer) ([]CalendarCollectionMember, error) {
	stored, err := selectCalendarMembersForUpdate(ctx, tx, calendarID, calendarCollectionTransferStoresMembers(transfer))
	if err != nil {
		return nil, err
	}
	exact := transfer.Operation != CalendarCollectionCopy || transfer.Depth != "0"
	if transfer.Operation == CalendarCollectionCopy && transfer.Depth != "0" && transfer.AuthorizeMembers != nil {
		if err := authorizeCalendarCollectionMembersTx(ctx, tx, stored, transfer); err != nil {
			return nil, err
		}
	}
	members := transfer.Members
	if exact && transfer.RevalidateMembers != nil {
		if members, err = revalidateCalendarCollectionMembersTx(ctx, tx, stored, transfer); err != nil {
			return nil, err
		}
	}
	if err := validateCalendarCollectionMembers(stored, members, exact); err != nil {
		return nil, err
	}
	return members, nil
}

// selectCalendarMembersForUpdate locks the members of calendar calendarID and
// reads them without their bodies. PostgreSQL hashes each body when hashBodies
// is set; the hashes are zero otherwise.
func selectCalendarMembersForUpdate(ctx context.Context, tx *sql.Tx, calendarID int64, hashBodies bool) ([]storedCalendarMember, error) {
	hash := `NULL::bytea`
	if hashBodies {
		hash = calendarBodyHashColumn
	}
	query := `SELECT ` + eventMetadataColumns + `, ` + hash + ` FROM events WHERE calendar_id=$1 ORDER BY id FOR UPDATE`
	return queryMembers(ctx, newTxReader(tx), query, func(scan rowScanner) (storedCalendarMember, error) {
		var member storedCalendarMember
		var sum []byte
		event, err := scanEventMetadata(func(dest ...any) error { return scan(append(dest, &sum)...) })
		if err != nil {
			return storedCalendarMember{}, err
		}
		member.Event = event
		copy(member.bodyHash[:], sum)
		return member, nil
	}, calendarID)
}

// authorizeCalendarCollectionMembersTx fails with the error transfer's
// AuthorizeMembers returns for stored and the ACL entries at their paths. The
// caller holds the source's DAV path lock, which every ACL write to a member
// takes, so the entries cannot change again before the transfer commits.
func authorizeCalendarCollectionMembersTx(ctx context.Context, tx *sql.Tx, stored []storedCalendarMember, transfer CalendarCollectionTransfer) error {
	events := make([]Event, len(stored))
	paths := make([]string, len(stored))
	for i, member := range stored {
		events[i] = member.Event
		paths[i] = MemberStatePath(transfer.SourceStatePath, storedResourceName(member.Event))
	}
	entries, err := aclEntriesTx(ctx, tx, paths)
	if err != nil {
		return err
	}
	return transfer.AuthorizeMembers(events, entries)
}

// revalidateCalendarCollectionMembersTx returns stored as members, in stored
// order: each of transfer's Members that still matches its stored row as it
// is, and the rest as transfer's RevalidateMembers returns them.
func revalidateCalendarCollectionMembersTx(ctx context.Context, tx *sql.Tx, stored []storedCalendarMember, transfer CalendarCollectionTransfer) ([]CalendarCollectionMember, error) {
	supplied := make(map[int64]CalendarCollectionMember, len(transfer.Members))
	for _, member := range transfer.Members {
		supplied[member.ID] = member
	}
	var changed []Event
	for _, event := range stored {
		if member, ok := supplied[event.ID]; !ok || !calendarCollectionMemberMatches(event, member) {
			changed = append(changed, event.Event)
		}
	}
	if len(changed) == 0 && len(stored) == len(transfer.Members) {
		return transfer.Members, nil
	}
	revalidated := make(map[int64]CalendarCollectionMember, len(changed))
	if len(changed) != 0 {
		members, err := transfer.RevalidateMembers(ctx, changed, func(ctx context.Context, ids []int64, maxBytes int) (MemberBodies[Event], error) {
			return readEventBodies(ctx, newTxReader(tx), transfer.SourceID, ids, maxBytes)
		})
		if err != nil {
			return nil, err
		}
		if err := checkCalendarCollectionMembersStorable(transfer, members); err != nil {
			return nil, err
		}
		for _, member := range members {
			revalidated[member.ID] = member
		}
	}
	members := make([]CalendarCollectionMember, 0, len(stored))
	for _, event := range stored {
		member, ok := revalidated[event.ID]
		if !ok {
			member = supplied[event.ID]
		}
		members = append(members, member)
	}
	return members, nil
}

// validateCalendarCollectionMembers refuses members that do not each match a
// stored member exactly, or, when exact, do not name every stored member.
func validateCalendarCollectionMembers(stored []storedCalendarMember, members []CalendarCollectionMember, exact bool) error {
	storedByName := make(map[string]storedCalendarMember, len(stored))
	for _, event := range stored {
		storedByName[storedResourceName(event.Event)] = event
	}
	if exact && len(storedByName) != len(members) {
		return ErrResourceStateChanged
	}
	seen := make(map[string]struct{}, len(members))
	for _, member := range members {
		if _, duplicate := seen[member.ResourceName]; duplicate {
			return ErrResourceStateChanged
		}
		seen[member.ResourceName] = struct{}{}
		event, exists := storedByName[member.ResourceName]
		if !exists || !calendarCollectionMemberMatches(event, member) {
			return ErrResourceStateChanged
		}
	}
	return nil
}

func calendarCollectionMemberMatches(event storedCalendarMember, member CalendarCollectionMember) bool {
	return event.ID == member.ID && event.UID == member.UID && event.ETag == member.ETag && event.bodyHash == member.BodyHash &&
		storedResourceName(event.Event) == member.ResourceName
}

func calendarCollectionStateMatches(expected CalendarCollectionState, calendar *Calendar, compareCTag bool) bool {
	if expected.Exists != (calendar != nil) {
		return false
	}
	return calendar == nil || expected.ID == calendar.ID && (!compareCTag || expected.CTag == calendar.CTag)
}

// RemovedCalendarCollectionMembers is the RevalidateMembers of a DELETE, which
// stores none of the members it removes and so takes each changed member as
// it is stored.
func RemovedCalendarCollectionMembers(_ context.Context, changed []Event, _ CalendarBodyReader) ([]CalendarCollectionMember, error) {
	members := make([]CalendarCollectionMember, 0, len(changed))
	for _, event := range changed {
		members = append(members, CalendarCollectionMember{
			ID: event.ID, UID: event.UID, ResourceName: storedResourceName(event), ETag: event.ETag,
		})
	}
	return members, nil
}

// checkCalendarCollectionMembersStorable refuses members that transfer stores
// when one has no body hash or metadata, or, for a COPY, no ETag for its copy.
func checkCalendarCollectionMembersStorable(transfer CalendarCollectionTransfer, members []CalendarCollectionMember) error {
	if !calendarCollectionTransferStoresMembers(transfer) {
		return nil
	}
	for _, member := range members {
		if member.BodyHash == (CalendarBodyHash{}) || member.Metadata == nil || transfer.Operation == CalendarCollectionCopy && member.NewETag == "" {
			return fmt.Errorf("calendar collection member %q has no body hash, metadata or ETag to store", member.ResourceName)
		}
	}
	return nil
}

// calendarCollectionTransferStoresMembers reports whether the transfer writes
// its members, as opposed to only guarding on them.
func calendarCollectionTransferStoresMembers(transfer CalendarCollectionTransfer) bool {
	return transfer.Operation == CalendarCollectionMove ||
		transfer.Operation == CalendarCollectionCopy && transfer.Depth == "infinity"
}

func calendarCollectionTransferLockKeys(transfer CalendarCollectionTransfer) []string {
	keys := []string{fmt.Sprintf("calendar-collection:id:%d", transfer.SourceID)}
	if transfer.Operation != CalendarCollectionDelete {
		keys = append(keys, fmt.Sprintf("calendar-collection:user:%d:slug:%s", transfer.DestinationOwnerID, strings.ToLower(transfer.DestinationSlug)))
		if transfer.ExpectedDestination.Exists {
			keys = append(keys, fmt.Sprintf("calendar-collection:id:%d", transfer.ExpectedDestination.ID))
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// calendarCollectionTransferRemovedRoots names the collections whose members
// transfer removes: the source of a DELETE or MOVE, and the destination a COPY
// or MOVE overwrites.
func calendarCollectionTransferRemovedRoots(transfer CalendarCollectionTransfer) []string {
	var roots []string
	if transfer.Operation != CalendarCollectionCopy {
		roots = append(roots, transfer.SourceStatePath)
	}
	if transfer.Operation != CalendarCollectionDelete && transfer.ExpectedDestination.Exists {
		roots = append(roots, transfer.DestinationStatePath)
	}
	return roots
}

// locksBelowQuery lists the tokens of the active locks whose paths fall in
// any of the byte ranges [$1[i], $2[i]). The ~>=~ and ~<~ operators compare
// bytewise, as the resource path pattern index orders, so each range is read
// from that index. Expiry is judged when the statement runs, after the
// transaction holds its path locks, as activeLocksForPreconditionsTx judges
// it: statement_timestamp() rather than NOW(), the transaction's start. It is
// not clock_timestamp(), whose volatility would keep the planner from
// reading the ranges through the index.
const locksBelowQuery = `SELECT l.token FROM unnest($1::text[], $2::text[]) AS r(low, high)
JOIN locks l ON l.resource_path ~>=~ r.low AND l.resource_path ~<~ r.high
WHERE l.expires_at > statement_timestamp()`

// locksBelowRanges turns each root into the byte range holding exactly the
// paths below it: those starting with root + "/", which sort at or after it
// and before root + "0", "0" being the byte after "/".
func locksBelowRanges(roots []string) (low, high []string) {
	for _, root := range roots {
		if root = strings.TrimSuffix(root, "/"); root != "" {
			low = append(low, root+"/")
			high = append(high, root+"0")
		}
	}
	return low, high
}

// validateLocksBelowTx refuses with ErrLockConflict when an active lock below
// any of roots carries a token no precondition submits. The preconditions name
// the members a request found, while a lock-null resource below a collection
// has no member to be found by, and one locked after the request's own check
// is found only here. The caller holds the roots' path locks, which a LOCK
// below them waits on.
func validateLocksBelowTx(ctx context.Context, tx *sql.Tx, roots []string, preconditions []LockPrecondition) error {
	low, high := locksBelowRanges(roots)
	if len(low) == 0 {
		return nil
	}
	submitted := make(map[string]struct{})
	var previous []string
	for _, precondition := range preconditions {
		// The preconditions of one request share one Tokens slice, which a
		// collection's thousands of members would otherwise each read again.
		if sameTokenSlice(precondition.Tokens, previous) {
			continue
		}
		previous = precondition.Tokens
		for _, token := range precondition.Tokens {
			submitted[token] = struct{}{}
		}
	}
	rows, err := tx.QueryContext(ctx, locksBelowQuery, pq.Array(low), pq.Array(high))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var token string
		if err := rows.Scan(&token); err != nil {
			return err
		}
		if _, ok := submitted[token]; !ok {
			return ErrLockConflict
		}
	}
	return rows.Err()
}

// treeStateBounds is the byte range [low, high) holding exactly the paths
// beneath root, those starting with root + "/": they sort at or after it and
// before root + "0", "0" being the byte after "/". root is taken as it is,
// trailing slash included.
func treeStateBounds(root string) (low, high string) {
	return root + "/", root + "0"
}

// treeStateScope selects the rows of table at $1 and beneath it, given $2 and
// $3 as treeStateBounds gives them for $1. The ~>=~ and ~<~ operators compare
// byte-wise, as the table's text_pattern_ops index on resource_path orders,
// so the range is read from that index under a generic plan as well as a
// custom one, and a %, _ or \ in a path is only itself.
const treeStateScope = `resource_path = $1 OR (resource_path ~>=~ $2 AND resource_path ~<~ $3)`

func treeStateDeleteQuery(table string) string {
	return `DELETE FROM ` + table + ` WHERE ` + treeStateScope
}

// treeStateMoveQuery rebinds the rows treeStateScope selects to the same
// place beneath $4.
func treeStateMoveQuery(table string) string {
	return `UPDATE ` + table + `
SET resource_path = CASE WHEN resource_path = $1 THEN $4 ELSE $4 || SUBSTRING(resource_path FROM LENGTH($1) + 1) END
WHERE ` + treeStateScope
}

func deleteCalendarTreeStateTx(ctx context.Context, tx execContext, root string, deleteLocks bool) error {
	if root == "" {
		return nil
	}
	tables := []string{"acl_entries", "dav_dead_properties"}
	if deleteLocks {
		tables = append(tables, "locks")
	}
	low, high := treeStateBounds(root)
	for _, table := range tables {
		if _, err := tx.ExecContext(ctx, treeStateDeleteQuery(table), root, low, high); err != nil {
			return err
		}
	}
	return nil
}

func deleteLockTreeTx(ctx context.Context, tx execContext, root string) error {
	if root == "" {
		return nil
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM locks WHERE resource_path=$1 OR resource_path LIKE $2`, root, root+"/%")
	return err
}

func moveCalendarTreeStateTx(ctx context.Context, tx execContext, fromRoot, toRoot string) error {
	if fromRoot == "" || toRoot == "" || fromRoot == toRoot {
		return nil
	}
	low, high := treeStateBounds(fromRoot)
	for _, table := range []string{"acl_entries", "dav_dead_properties"} {
		if _, err := tx.ExecContext(ctx, treeStateMoveQuery(table), fromRoot, low, high, toRoot); err != nil {
			return err
		}
	}
	return nil
}

func moveLockTreeTx(ctx context.Context, tx execContext, fromRoot, toRoot string) error {
	if fromRoot == "" || toRoot == "" || fromRoot == toRoot {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
UPDATE locks
SET resource_path = CASE
    WHEN resource_path=$1 THEN $2
    ELSE $2 || SUBSTRING(resource_path FROM LENGTH($1) + 1)
END
WHERE (resource_path=$1 OR resource_path LIKE $1 || '/%') AND expires_at > clock_timestamp()`, fromRoot, toRoot)
	return err
}

func deleteCalendarTombstonesTx(ctx context.Context, tx execContext, calendarID int64) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM deleted_resources WHERE resource_type='event' AND collection_id=$1`, calendarID)
	return err
}

func copyCalendarDeadPropertiesTx(ctx context.Context, tx execContext, fromPath, toPath string) error {
	if fromPath == "" || toPath == "" || fromPath == toPath {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml, lang, created_at, updated_at)
SELECT $1, namespace_uri, local_name, inner_xml, lang, NOW(), NOW()
FROM dav_dead_properties
WHERE resource_path = $2`, toPath, fromPath)
	return err
}

func calendarCollectionStatePath(id int64) string {
	return fmt.Sprintf("/dav/calendars/%d", id)
}
