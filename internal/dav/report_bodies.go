package dav

import (
	"context"
	"errors"
	"fmt"

	"github.com/jw6ventures/calcard/internal/store"
)

// A REPORT reads a collection's members as metadata first -- identity, entity
// tag and body size -- decides which the requester may read, and reads the
// bodies of those it must judge or send afterwards, a bounded batch at a time.
//
// Every read a DAV read request makes runs in one read-only snapshot
// (store.Store.ReadSnapshot, opened by ServeHTTP), so the metadata read,
// the ACL entries the decision reads and the body reads all see the same
// database state: a concurrent MOVE, rewrite or ACL change is either wholly
// visible to the request or not at all. A body read addresses each member by
// the row id its metadata read found, not by the name it is served under, so
// a body can only belong to the row its decision was taken on -- including a
// legacy row with no stored resource name, which is served and authorized
// under its UID. A member the metadata read found is
// therefore always present in the body read; one that is missing means the
// snapshot did not hold, and the request fails rather than omitting it (an
// omission would also let a sync-collection token advance past it, RFC 6578
// section 3.6). The store caps each read by the bodies' sizes, so one batch
// holds at most the cap's worth of bodies, or a single larger one.

// memberKind adapts one kind of stored member -- events of a calendar,
// contacts of an address book -- to the reads a REPORT makes of it.
type memberKind[T any] struct {
	// id is the row id a member's metadata read found it under, which its
	// body read addresses it by: the row the access decision was taken on,
	// whatever resource name it is served under.
	id func(T) int64
	// authorize decides read on rows from the ACL entries it reads for them,
	// returning what it made of each row.
	authorize func(ctx context.Context, rows []T) ([]memberAccess, error)
	// readBodies is the collection's store ReadBodies.
	readBodies func(ctx context.Context, ids []int64, maxBytes int) (store.MemberBodies[T], error)
}

// calendarMemberKind reads the events of cal as user sees them, deciding
// privilege on each: DAV:read for the reports that return members, and
// CALDAV:read-free-busy (RFC 4791 §6.1.1), which DAV:read aggregates, for
// free-busy-query.
func (h *DavServer) calendarMemberKind(user *store.User, cal *store.CalendarAccess, privilege string) memberKind[store.Event] {
	collectionPath, policy := calendarCollectionResourcePath(cal.ID), calendarMemberPolicy(cal)
	return memberKind[store.Event]{
		id: func(ev store.Event) int64 { return ev.ID },
		authorize: func(ctx context.Context, events []store.Event) ([]memberAccess, error) {
			return authorizeMembers(ctx, h, user, cal.UserID, collectionPath, events, eventResourceName, policy, privilege)
		},
		readBodies: func(ctx context.Context, ids []int64, maxBytes int) (store.MemberBodies[store.Event], error) {
			return h.store.Events.ReadBodies(ctx, cal.ID, ids, maxBytes)
		},
	}
}

// addressBookMemberKind reads the contacts of book as user sees them.
func (h *DavServer) addressBookMemberKind(user *store.User, book *store.AddressBook) memberKind[store.Contact] {
	collectionPath := addressBookCollectionResourcePath(book.ID)
	return memberKind[store.Contact]{
		id: func(c store.Contact) int64 { return c.ID },
		authorize: func(ctx context.Context, contacts []store.Contact) ([]memberAccess, error) {
			return authorizeMembers(ctx, h, user, book.UserID, collectionPath, contacts, contactResourceName, addressBookMemberPolicy, "read")
		},
		readBodies: func(ctx context.Context, ids []int64, maxBytes int) (store.MemberBodies[store.Contact], error) {
			return h.store.Contacts.ReadBodies(ctx, book.ID, ids, maxBytes)
		},
	}
}

// readable decides read on rows and returns, in order, the members the
// requester may read, besides what was made of every row.
func (k memberKind[T]) readable(ctx context.Context, rows []T) ([]T, []memberAccess, error) {
	if len(rows) == 0 {
		return nil, nil, nil
	}
	access, err := k.authorize(ctx, rows)
	if err != nil {
		return nil, nil, err
	}
	members := make([]T, 0, len(rows))
	for i := range rows {
		if access[i] == memberAccessGranted {
			members = append(members, rows[i])
		}
	}
	return members, access, nil
}

// bodyOutcome is one member's row as a body read found it, with its body.
type bodyOutcome[T any] struct {
	// member is the member's index in the stream.
	member int
	row    T
}

// memberBodyStream reads the bodies of a run of readable members in order, a
// bounded batch per read.
type memberBodyStream[T any] struct {
	kind     memberKind[T]
	maxBytes int
	members  []T
	next     int
}

func newMemberBodyStream[T any](kind memberKind[T], members []T, maxBytes int) *memberBodyStream[T] {
	return &memberBodyStream[T]{kind: kind, maxBytes: maxBytes, members: members}
}

// done reports whether every member has been settled.
func (s *memberBodyStream[T]) done() bool { return s.next >= len(s.members) }

// read settles the next members in order and returns their outcomes: at least
// one unless the stream is done. One read holds at most the stream's byte cap
// of bodies, or a single larger one. A member the read does not find is an
// error: the request's snapshot guarantees every member its metadata read
// found is still there.
func (s *memberBodyStream[T]) read(ctx context.Context) ([]bodyOutcome[T], error) {
	if s.done() {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	end := min(len(s.members), s.next+multistatusPageSize)
	ids := make([]int64, end-s.next)
	for i := range ids {
		ids[i] = s.kind.id(s.members[s.next+i])
	}
	bodies, err := s.kind.readBodies(ctx, ids, s.maxBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to read member bodies: %w", err)
	}
	if bodies.Read < 1 || bodies.Read > len(ids) {
		return nil, fmt.Errorf("member body read settled %d of %d members", bodies.Read, len(ids))
	}
	if len(bodies.Members) != bodies.Read {
		return nil, fmt.Errorf("member body read found %d of %d members its snapshot listed", len(bodies.Members), bodies.Read)
	}
	settled := make([]bodyOutcome[T], bodies.Read)
	for i, member := range bodies.Members {
		if member.Ref != i {
			return nil, fmt.Errorf("member body read missing member %d its snapshot listed", ids[i])
		}
		settled[i] = bodyOutcome[T]{member: s.next + i, row: member.Row}
	}
	s.next += bodies.Read
	return settled, nil
}

// addressableMembers keeps the rows whose names address them
// (addressableMemberName), in order.
func addressableMembers[T any](rows []T, name func(T) string) []T {
	kept := make([]T, 0, len(rows))
	for _, row := range rows {
		if addressableMemberName(name(row)) {
			kept = append(kept, row)
		}
	}
	return kept
}

// foundRows lists the rows of the outcomes, in order.
func foundRows[T any](outcomes []bodyOutcome[T]) []T {
	rows := make([]T, len(outcomes))
	for i, outcome := range outcomes {
		rows[i] = outcome.row
	}
	return rows
}

// rowOverflow is what pageThroughMetadata does when a scan passes its
// candidate-row budget.
type rowOverflow uint8

const (
	// overflowFails ends the scan with errNumberOfMatchesExceeded.
	overflowFails rowOverflow = iota
	// overflowTrims delivers the rows the budget allows, then stops with
	// truncated set.
	overflowTrims
)

// pageThroughMetadata reads a collection's member metadata in keyset pages of
// multistatusPageSize after the last row id seen, handing each page to page,
// until a short or empty page ends the listing. rowLimit bounds the rows the
// scan reads: list is asked for no more rows than are left of it, and policy
// says how a scan ends when rows lie past it. beyond reports whether the
// listing holds a row after afterID; when nil, list is asked for one. more,
// when non-nil, is checked before each read, and ends the scan early when it
// reports false.
func pageThroughMetadata[T any](ctx context.Context, rowLimit int, policy rowOverflow, more func() bool,
	list func(ctx context.Context, afterID int64, limit int) ([]T, error),
	beyond func(ctx context.Context, afterID int64) (bool, error), id func(T) int64,
	page func(ctx context.Context, rows []T) error) (truncated bool, err error) {
	if beyond == nil {
		beyond = func(ctx context.Context, afterID int64) (bool, error) {
			rows, err := list(ctx, afterID, 1)
			return len(rows) > 0, err
		}
	}
	overflows := func(afterID int64) (bool, error) {
		found, err := beyond(ctx, afterID)
		if err != nil || !found {
			return false, err
		}
		if policy == overflowFails {
			return false, errNumberOfMatchesExceeded
		}
		return true, nil
	}
	afterID, scanned := int64(0), 0
	for more == nil || more() {
		limit := min(multistatusPageSize, rowLimit-scanned)
		if limit <= 0 {
			return overflows(afterID)
		}
		rows, err := list(ctx, afterID, limit)
		if err != nil {
			return false, err
		}
		if len(rows) == 0 {
			return false, nil
		}
		scanned += len(rows)
		last := id(rows[len(rows)-1])
		// A full read the budget cut short of a page ends the scan whatever
		// more reports, and a row past it fails the scan before the page is
		// handed on.
		if len(rows) == limit && limit < multistatusPageSize {
			if truncated, err = overflows(last); err != nil {
				return false, err
			}
		}
		if err := page(ctx, rows); err != nil {
			return false, err
		}
		if truncated {
			return true, nil
		}
		if last <= afterID || len(rows) < multistatusPageSize {
			return false, nil
		}
		afterID = last
	}
	return false, nil
}

// putRows builds, finishes and keeps the responses of rows, in order, reading
// their decoration in one pass first. With stopWhenFull -- sync pages and
// calendar matches -- a response past out's byte budget ends the run without
// error, leaving out overflowed; otherwise errMultistatusTooLarge is returned
// (addressbook-query).
func putRows[T any](ctx context.Context, out *reportResponseBuilder, rows []T, href func(T) string, build func(href string, row T) (response, error), stopWhenFull bool) error {
	if len(rows) == 0 || (stopWhenFull && out.overflowed) {
		return nil
	}
	tolerated := func(err error) error {
		if stopWhenFull && errors.Is(err, errMultistatusTooLarge) {
			return nil
		}
		return err
	}
	hrefs := make([]string, len(rows))
	for i := range rows {
		hrefs[i] = href(rows[i])
	}
	if err := out.prepare(ctx, hrefs); err != nil {
		return tolerated(err)
	}
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		resp, err := build(hrefs[i], row)
		if err == nil {
			err = out.put(ctx, resp)
		}
		if err != nil {
			return tolerated(err)
		}
		if stopWhenFull && out.overflowed {
			return nil
		}
	}
	return nil
}

// addSyncMembers adds the responses of a sync page's readable members to out
// until the multistatus ceiling is passed: in metadata batches when no body is
// sent, otherwise reading the bodies in bounded batches.
func addSyncMembers[T any](ctx context.Context, h *DavServer, kind memberKind[T], out *reportResponseBuilder, members []T, withBodies bool, putMetadata, putBodies func(rows []T) error) error {
	if !withBodies {
		for start := 0; start < len(members) && !out.overflowed; start += multistatusPageSize {
			if err := putMetadata(members[start:min(start+multistatusPageSize, len(members))]); err != nil {
				return err
			}
		}
		return nil
	}
	bodies := newMemberBodyStream(kind, members, h.reportBodyBatchBytes())
	for !bodies.done() && !out.overflowed {
		outcomes, err := bodies.read(ctx)
		if err != nil {
			return err
		}
		if err := putBodies(foundRows(outcomes)); err != nil {
			return err
		}
	}
	return nil
}
