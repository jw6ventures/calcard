package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/lib/pq"
)

// ContactObjectOutcome is what one write of a PutContactObjects batch came to:
// the result and error PutContactObject would have returned for it.
type ContactObjectOutcome struct {
	Result *ContactObjectWriteResult
	Err    error
}

// MaxContactObjectBatch is the most writes PutContactObjects takes. Each write
// that changes a row takes a subtransaction ID, and PostgreSQL caches 64 per
// backend: a transaction with more overflows the cache, and every snapshot taken
// in the database meanwhile has to consult pg_subtrans. A batch stays below it.
const MaxContactObjectBatch = 50

// ErrContactBatchTooLarge refuses a PutContactObjects batch of more than
// MaxContactObjectBatch writes.
var ErrContactBatchTooLarge = errors.New("contact batch exceeds the subtransaction bound")

const (
	contactBatchSavepoint = "SAVEPOINT contact_batch"
	contactBatchRelease   = "RELEASE SAVEPOINT contact_batch"
	contactBatchRollback  = "ROLLBACK TO SAVEPOINT contact_batch"
)

// PutContactObjects writes the contacts of one address book in a single
// transaction, each under a savepoint, so one write the store refuses costs
// that write and not the batch. A batch of more than MaxContactObjectBatch
// writes is refused with ErrContactBatchTooLarge. Every write gets what
// PutContactObject gives it: the lock, ACL and state preconditions checked under lock, and the
// CTag step, ETag and sync stamp the database assigns, the CTag steps of a
// batch taken together after its writes where they can be
// (writeAdmittedContactObjectsTx). The identity locks of the
// whole batch are taken in sorted order before the collection row, as a DAV
// write takes its own, so a batch cannot deadlock with one.
//
// The writes are decided in batch order, each as it would be written alone
// after the ones before it. The locks are checked for every write at once,
// since no write of the batch takes or releases one; a write's state pins and
// ACL guard are checked as the write comes up, so a write before it that
// changes the pinned resource, or clears the ACL entries at the path it
// creates, refuses it as it would refuse a single write made after it.
//
// A write refused for a reason PutContactObject reports as an error is
// reported in its outcome. An error is returned only when the batch itself
// cannot be run, and then nothing is stored. A store without a connection pool
// has no transaction to hold the batch in: it writes one at a time, and an
// error there leaves the writes before it stored.
func (s *Store) PutContactObjects(ctx context.Context, writes []ContactObjectWrite) ([]ContactObjectOutcome, error) {
	if len(writes) == 0 {
		return nil, nil
	}
	if s == nil || s.Contacts == nil {
		return nil, ErrNotFound
	}
	if len(writes) > MaxContactObjectBatch {
		return nil, fmt.Errorf("%w: %d writes", ErrContactBatchTooLarge, len(writes))
	}
	addressBookID := writes[0].AddressBookID
	batch := make([]ContactObjectWrite, len(writes))
	for i, write := range writes {
		if write.AddressBookID != addressBookID {
			return nil, fmt.Errorf("contact batch spans address books %d and %d", addressBookID, write.AddressBookID)
		}
		if write.ResourceName == "" {
			write.ResourceName = write.UID
		}
		batch[i] = write
	}
	outcomes := make([]ContactObjectOutcome, len(batch))

	if s.pool == nil {
		for i, write := range batch {
			result, err := s.PutContactObject(ctx, write)
			if err != nil && !isContactBatchRefusal(err) {
				return nil, err
			}
			outcomes[i] = ContactObjectOutcome{Result: result, Err: err}
		}
		return outcomes, nil
	}

	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var preconditions []LockPrecondition
	for _, write := range batch {
		preconditions = append(preconditions, write.LockPreconditions...)
	}
	if err := serializeLockPreconditionsTx(ctx, tx, preconditions, nil, addressBookCollectionLockPath(addressBookID)); err != nil {
		return nil, err
	}
	locks, err := activeLocksForPreconditionsTx(ctx, tx, preconditions)
	if err != nil {
		return nil, err
	}
	activeLocks := newLockIndex(locks)

	var admitted []int
	var admittedWrites []ContactObjectWrite
	var states []DAVResourceState
	for i, write := range batch {
		if err := activeLocks.check(write.LockPreconditions); err != nil {
			outcomes[i].Err = err
			continue
		}
		admitted = append(admitted, i)
		admittedWrites = append(admittedWrites, write)
		states = append(states, DAVResourceState{UID: write.UID, ResourceName: write.ResourceName})
	}
	if err := lockContactWritesTx(ctx, tx, addressBookID, states...); err != nil {
		return nil, err
	}
	rows, err := lockContactBatchRowsTx(ctx, tx, addressBookID, admittedWrites)
	if err != nil {
		return nil, err
	}

	if len(admitted) > 0 {
		if err := writeAdmittedContactObjectsTx(ctx, tx, batch, admitted, rows, outcomes); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return outcomes, nil
}

// writeAdmittedContactObjectsTx writes the admitted writes of batch and
// reports each in outcomes. The contacts' triggers leave the book's row alone
// and moveContactBatchCTagTx moves it once, after them all, unless a write
// relies on the state of a resource: that state may be the book's version,
// which such a write meets as each write before it moved it, so the triggers
// move the row as they do for a write alone.
func writeAdmittedContactObjectsTx(ctx context.Context, tx *sql.Tx, batch []ContactObjectWrite, admitted []int, rows *contactBatchRows, outcomes []ContactObjectOutcome) error {
	write := func() error { return writeContactBatchTx(ctx, tx, batch, admitted, rows, outcomes) }
	if slices.ContainsFunc(admitted, func(i int) bool { return reliesOnResourceState(batch[i].LockPreconditions) }) {
		return write()
	}
	addressBookID := batch[admitted[0]].AddressBookID
	// The deferral is set before the batch savepoint is first established: a
	// setting made under the savepoint would be undone by rolling back to it.
	if err := deferAddressBookCTagTx(ctx, tx, addressBookID, write); err != nil {
		return err
	}
	return moveContactBatchCTagTx(ctx, tx, addressBookID, outcomes)
}

// writeContactBatchTx writes the admitted writes of batch, each under the
// batch savepoint, and reports each in outcomes.
func writeContactBatchTx(ctx context.Context, tx *sql.Tx, batch []ContactObjectWrite, admitted []int, rows *contactBatchRows, outcomes []ContactObjectOutcome) error {
	if _, err := tx.ExecContext(ctx, contactBatchSavepoint); err != nil {
		return err
	}
	pending, err := createIndependentContactObjectsTx(ctx, tx, batch, admitted, rows, outcomes)
	if err != nil {
		return err
	}
	for _, i := range pending {
		refusal, err := contactWriteStateRefusalTx(ctx, tx, batch[i])
		if err != nil {
			return err
		}
		if refusal != nil {
			outcomes[i].Err = refusal
			continue
		}
		result, err := writeContactObjectTx(ctx, tx, batch[i], rows)
		if err == nil {
			outcomes[i] = ContactObjectOutcome{Result: result}
			rows.record(result.Contact)
			// Releasing and re-establishing the savepoint in one statement saves a
			// round trip. The released savepoint's subtransaction ID stays with
			// the transaction until it commits, so the batch's size, not this
			// statement, bounds how many a transaction holds.
			if _, err := tx.ExecContext(ctx, contactBatchRelease+"; "+contactBatchSavepoint); err != nil {
				return err
			}
			continue
		}
		if !isContactBatchRefusal(err) {
			return err
		}
		if _, err := tx.ExecContext(ctx, contactBatchRollback); err != nil {
			return err
		}
		outcomes[i] = ContactObjectOutcome{Result: result, Err: err}
	}
	_, err = tx.ExecContext(ctx, contactBatchRelease)
	return err
}

// moveContactBatchCTagTx moves the CTag of the address book a batch wrote, its
// contact triggers deferred, as far as the contacts it stored would have one
// by one. The move has to follow them: each contact was stamped past the sync
// token the book held when it was written, and the update moves the token
// past every stamp. A batch that stored nothing leaves the book alone.
func moveContactBatchCTagTx(ctx context.Context, tx *sql.Tx, addressBookID int64, outcomes []ContactObjectOutcome) error {
	written := 0
	for _, outcome := range outcomes {
		if outcome.Err == nil {
			written++
		}
	}
	if written == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `UPDATE address_books SET ctag = ctag + $2 WHERE id = $1`, addressBookID, written)
	return err
}

// contactWriteStateRefusalTx checks the state pins and the ACL guard of write
// against what tx holds now, and returns the refusal of the write when one no
// longer holds: ErrLockTokenWithdrawn for a pin, ErrResourceStateChanged for
// the ACL. err is the database failing.
func contactWriteStateRefusalTx(ctx context.Context, tx *sql.Tx, write ContactObjectWrite) (refusal, err error) {
	if err := validateStatePinsTx(ctx, tx, write.LockPreconditions); err != nil {
		if errors.Is(err, ErrLockTokenWithdrawn) {
			return err, nil
		}
		return nil, err
	}
	if err := validateACLGuardTx(ctx, tx, write.ExpectedState.ACL); err != nil {
		if errors.Is(err, ErrResourceStateChanged) {
			return err, nil
		}
		return nil, err
	}
	return nil, nil
}

// reliesOnResourceState reports whether preconditions hold only while a
// resource stays in a state another write of a batch can change: a state pin,
// a URL binding or a visibility pin is among them.
func reliesOnResourceState(preconditions []LockPrecondition) bool {
	return slices.ContainsFunc(preconditions, func(precondition LockPrecondition) bool {
		return precondition.StatePin != nil || precondition.Binding != nil || precondition.Visibility != nil
	})
}

// lockContactWritesTx takes what a write of the contacts in states holds for
// the rest of its transaction: their identity locks in sorted order, then the
// address book's row. Every contact write takes them in this order, so writes
// to overlapping contacts cannot deadlock.
func lockContactWritesTx(ctx context.Context, tx *sql.Tx, addressBookID int64, states ...DAVResourceState) error {
	if err := acquireDAVObjectIdentityLocks(ctx, tx, "contact-object", addressBookID, states...); err != nil {
		return err
	}
	return lockCollectionRowsTx(ctx, tx, "address_books", addressBookID)
}

// contactBatchRows is the contacts the writes of a transaction, a batch's or
// PutContactObject's one, are decided against, selected and locked in one
// statement, and kept up to date with what its writes store so each write
// meets the ones before it as it would written after them alone. Selecting
// them once is what selecting them write by write
// would find because the batch holds its address book's row before it
// selects: every contact writer locks that row before it writes a contact
// (lockCollectionRowsTx, lockRepositoryCollectionsTx), and the rows it selects
// stay locked until it commits. No other transaction changes a
// contact of the book until the batch commits.
type contactBatchRows struct {
	byName map[string]*Contact
	byUIDs map[string]*Contact
}

// lockContactBatchRowsTx selects for update the contacts of the address book
// holding a name or UID of writes. A row's body is read only under the name of
// a write whose expected state compares RawData, which needs it; every other
// row is read with an empty RawVCard. A write pinning a contact as BodyUnread,
// or meeting one only by its UID, so fetches no stored body, however large.
func lockContactBatchRowsTx(ctx context.Context, tx *sql.Tx, addressBookID int64, writes []ContactObjectWrite) (*contactBatchRows, error) {
	batchRows := &contactBatchRows{byName: map[string]*Contact{}, byUIDs: map[string]*Contact{}}
	if len(writes) == 0 {
		return batchRows, nil
	}
	names := make([]string, len(writes))
	uids := make([]string, len(writes))
	var bodyNames []string
	for i, write := range writes {
		names[i], uids[i] = write.ResourceName, write.UID
		if write.ExpectedState.Exists && !write.ExpectedState.BodyUnread {
			bodyNames = append(bodyNames, write.ResourceName)
		}
	}
	// The columns of contactDAVColumns, the body read under bodyNames alone.
	const query = `SELECT id, address_book_id, uid, resource_name,
	CASE WHEN resource_name = ANY($4::text[]) THEN raw_vcard ELSE '' END,
	etag, display_name, primary_email, birthday, last_modified
FROM contacts
WHERE address_book_id=$1 AND (resource_name = ANY($2::text[]) OR uid = ANY($3::text[]))
FOR UPDATE`
	rows, err := tx.QueryContext(ctx, query, addressBookID, pq.Array(names), pq.Array(uids), pq.Array(bodyNames))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		contact, err := scanContact(rows.Scan)
		if err != nil {
			return nil, err
		}
		batchRows.record(&contact)
	}
	return batchRows, rows.Err()
}

// record makes contact, as a write of the batch stored it, what later writes
// find under its name and UID.
func (r *contactBatchRows) record(contact *Contact) {
	r.byName[contact.ResourceName] = contact
	r.byUIDs[contact.UID] = contact
}

// createIndependentContactObjectsTx creates, in one statement, the contacts of
// the admitted writes that create one and share no name or UID with another
// write of the batch, reports each in outcomes, and returns the admitted
// writes left to write one at a time, in batch order. It is entered and left
// with the batch savepoint established.
//
// Such a write is decided by the rows lockContactBatchRowsTx found alone, and
// by state the writes before it in the batch do not change (see
// independentContactCreates), so creating it ahead of them is what writing
// them in order would do; its ACL guard is checked here, where it is written.
// Each created row takes its own sync stamp through the contacts triggers, and
// its CTag step from moveContactBatchCTagTx. When the statement fails or a row of it conflicts,
// it is rolled back to the savepoint and every write it held is left to be
// written one at a time, which refuses each write that cannot be stored for
// its own reason and keeps the others. The statement takes one subtransaction
// ID besides those of the writes, which keeps a batch of
// MaxContactObjectBatch below PostgreSQL's cache of them.
func createIndependentContactObjectsTx(ctx context.Context, tx *sql.Tx, batch []ContactObjectWrite, admitted []int, rows *contactBatchRows, outcomes []ContactObjectOutcome) ([]int, error) {
	creates := independentContactCreates(batch, admitted, rows)
	if len(creates) < 2 {
		return admitted, nil
	}
	settled := make(map[int]bool, len(creates))
	held := make([]int, 0, len(creates))
	for _, i := range creates {
		refusal, err := contactWriteStateRefusalTx(ctx, tx, batch[i])
		if err != nil {
			return nil, err
		}
		if refusal != nil {
			outcomes[i].Err = refusal
			settled[i] = true
			continue
		}
		held = append(held, i)
	}
	inserted := false
	if len(held) >= 2 {
		created, err := insertContactObjectsTx(ctx, tx, batch, held)
		if err != nil || len(created) != len(held) {
			if _, rollbackErr := tx.ExecContext(ctx, contactBatchRollback); rollbackErr != nil {
				return nil, errors.Join(err, rollbackErr)
			}
		} else {
			byName := make(map[string]*Contact, len(created))
			for i := range created {
				byName[created[i].ResourceName] = &created[i]
			}
			for _, i := range held {
				contact := byName[batch[i].ResourceName]
				outcomes[i] = ContactObjectOutcome{Result: &ContactObjectWriteResult{Contact: contact, Created: true}}
				rows.record(contact)
				settled[i] = true
			}
			inserted = true
		}
	}
	var pending []int
	for _, i := range admitted {
		if !settled[i] {
			pending = append(pending, i)
		}
	}
	if inserted && len(pending) > 0 {
		if _, err := tx.ExecContext(ctx, contactBatchRelease+"; "+contactBatchSavepoint); err != nil {
			return nil, err
		}
	}
	return pending, nil
}

// independentContactCreates returns the admitted writes that create a contact
// as writeContactObjectTx would, decided by rows alone, or none when two
// admitted writes share a name or a UID and so may decide each other. A write
// is created ahead of the writes before it only when none of them can meet
// it: none relies on the state of a resource (reliesOnResourceState), which
// the create could change, none guards the ACL at the path whose entries the
// create clears, and none may clear, as a create does at its own state path,
// the entries of a path whose ACL the create guards. A write that relies on
// the state of a resource is decided at its own turn, so neither it nor any
// write after it is returned; one that meets an earlier write's ACL change is
// decided at its own turn alone.
func independentContactCreates(batch []ContactObjectWrite, admitted []int, rows *contactBatchRows) []int {
	names := make(map[string]bool, len(admitted))
	uids := make(map[string]bool, len(admitted))
	guarded := map[string]bool{}
	cleared := map[string]bool{}
	dependent := false
	var creates []int
	for _, i := range admitted {
		write := batch[i]
		if names[write.ResourceName] || uids[write.UID] {
			return nil
		}
		names[write.ResourceName], uids[write.UID] = true, true
		dependent = dependent || reliesOnResourceState(write.LockPreconditions)
		var aclPaths []string
		if write.ExpectedState.ACL != nil {
			aclPaths = write.ExpectedState.ACL.paths
		}
		guardsCleared := slices.ContainsFunc(aclPaths, func(path string) bool { return cleared[path] })
		if !dependent && !guarded[write.StatePath] && !guardsCleared &&
			rows.byName[write.ResourceName] == nil && rows.byUIDs[write.UID] == nil &&
			contactDAVStateMatches(write.ExpectedState, nil) && contactPreconditionSatisfied(write.Precondition, nil) {
			creates = append(creates, i)
		}
		for _, path := range aclPaths {
			guarded[path] = true
		}
		if write.StatePath != "" {
			cleared[write.StatePath] = true
		}
	}
	return creates
}

// insertContactObjectsTx inserts the contacts of the writes at creates as the
// insert of writeContactObjectTx inserts each, clearing the DAV state at their
// state paths with them, and returns the rows it inserted.
func insertContactObjectsTx(ctx context.Context, tx *sql.Tx, batch []ContactObjectWrite, creates []int) ([]Contact, error) {
	uids := make([]string, len(creates))
	names := make([]string, len(creates))
	bodies := make([]string, len(creates))
	etags := make([]string, len(creates))
	displayNames := make([]sql.NullString, len(creates))
	primaryEmails := make([]sql.NullString, len(creates))
	birthdays := make([]sql.NullString, len(creates))
	var statePaths []string
	for k, i := range creates {
		write := batch[i]
		uids[k], names[k], bodies[k], etags[k] = write.UID, write.ResourceName, write.RawVCard, write.ETag
		displayName, primaryEmail, birthday := parseVCardFields(write.RawVCard)
		if displayName != nil {
			displayNames[k] = sql.NullString{String: *displayName, Valid: true}
		}
		if primaryEmail != nil {
			primaryEmails[k] = sql.NullString{String: *primaryEmail, Valid: true}
		}
		if birthday != nil {
			// The text lib/pq sends for a time.Time parameter.
			birthdays[k] = sql.NullString{String: string(pq.FormatTimestamp(*birthday)), Valid: true}
		}
		if write.StatePath != "" {
			statePaths = append(statePaths, write.StatePath)
		}
	}
	const insert = `
WITH cleared_acl AS (
	DELETE FROM acl_entries WHERE resource_path = ANY($9::text[])
), cleared_properties AS (
	DELETE FROM dav_dead_properties WHERE resource_path = ANY($9::text[])
)
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified)
SELECT $1, w.uid, w.resource_name, w.raw_vcard, w.etag, w.display_name, w.primary_email, w.birthday, NOW()
FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::date[])
	AS w(uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday)
ON CONFLICT DO NOTHING
RETURNING ` + contactDAVColumns
	result, err := tx.QueryContext(ctx, insert, batch[creates[0]].AddressBookID, pq.Array(uids), pq.Array(names),
		pq.Array(bodies), pq.Array(etags), pq.Array(displayNames), pq.Array(primaryEmails), pq.Array(birthdays), pq.Array(statePaths))
	if err != nil {
		return nil, err
	}
	defer result.Close()
	created := make([]Contact, 0, len(creates))
	for result.Next() {
		contact, err := scanContact(result.Scan)
		if err != nil {
			return nil, err
		}
		created = append(created, contact)
	}
	return created, result.Err()
}

// isContactBatchRefusal reports whether err is a write the store refuses, as
// opposed to the database or the batch failing.
func isContactBatchRefusal(err error) bool {
	return errors.Is(err, ErrLockConflict) || errors.Is(err, ErrResourceStateChanged) ||
		errors.Is(err, ErrUIDConflict) || errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrPreconditionFailed) || IsDataError(err)
}
