package dav

import (
	"context"
	"fmt"

	"github.com/jw6ventures/calcard/internal/store"
)

// A REPORT reads a collection's members as metadata first -- identity, entity
// tag and body size -- decides which the requester may read, and reads the
// bodies of those it must judge or send afterwards, a bounded batch at a time.
//
// Every read a DAV read request makes runs in one read-only snapshot
// (store.Store.ReadSnapshot, opened by serveRequest), so the metadata read,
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

// reportMember is a stored member a REPORT decided the requester may read:
// its row as the metadata read found it.
type reportMember[T any] struct {
	row T
}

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

// calendarMemberKind reads the events of cal as user sees them.
func (h *DavServer) calendarMemberKind(user *store.User, cal *store.CalendarAccess) memberKind[store.Event] {
	collectionPath := calendarCollectionResourcePath(cal.ID)
	return memberKind[store.Event]{
		id: func(ev store.Event) int64 { return ev.ID },
		authorize: func(ctx context.Context, events []store.Event) ([]memberAccess, error) {
			entries, err := h.prefetchCalendarACLEntries(ctx, user, cal.ID, events)
			if err != nil {
				return nil, err
			}
			decider := newBatchedObjectACLDecider(user, cal.UserID, collectionPath, entries)
			return decideMembers(events, eventResourceName, func(name string) memberAccess {
				return calendarPrivilegeDecisionWithDecider(cal, name, "read", decider)
			}), nil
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
			names := make([]string, len(contacts))
			for i := range contacts {
				names[i] = contactResourceName(contacts[i])
			}
			entries, err := h.prefetchAddressBookACLEntries(ctx, user, book.ID, names)
			if err != nil {
				return nil, err
			}
			decider := newBatchedObjectACLDecider(user, book.UserID, collectionPath, entries)
			return decideMembers(contacts, contactResourceName, func(name string) memberAccess {
				return addressBookMemberAccess(name, "read", decider)
			}), nil
		},
		readBodies: func(ctx context.Context, ids []int64, maxBytes int) (store.MemberBodies[store.Contact], error) {
			return h.store.Contacts.ReadBodies(ctx, book.ID, ids, maxBytes)
		},
	}
}

// decideMembers applies decide to each row's name.
func decideMembers[T any](rows []T, name func(T) string, decide func(string) memberAccess) []memberAccess {
	access := make([]memberAccess, len(rows))
	for i := range rows {
		access[i] = decide(name(rows[i]))
	}
	return access
}

// readable decides read on rows and returns, in order, the members the
// requester may read, besides what was made of every row.
func (k memberKind[T]) readable(ctx context.Context, rows []T) ([]reportMember[T], []memberAccess, error) {
	if len(rows) == 0 {
		return nil, nil, nil
	}
	access, err := k.authorize(ctx, rows)
	if err != nil {
		return nil, nil, err
	}
	members := make([]reportMember[T], 0, len(rows))
	for i := range rows {
		if access[i] == memberAccessGranted {
			members = append(members, reportMember[T]{row: rows[i]})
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
	members  []reportMember[T]
	next     int
}

func newMemberBodyStream[T any](kind memberKind[T], members []reportMember[T], maxBytes int) *memberBodyStream[T] {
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
		ids[i] = s.kind.id(s.members[s.next+i].row)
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
