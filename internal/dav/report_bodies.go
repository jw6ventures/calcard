package dav

import (
	"context"
	"fmt"

	"github.com/jw6ventures/calcard/internal/store"
)

// A REPORT reads a collection's members as metadata first -- identity, entity
// tag and body size -- decides which the requester may read, and reads the
// bodies of those it must judge or send afterwards, a bounded batch at a time.
// Between the two reads the owner can rewrite a member, MOVE another resource
// onto its name, or change the ACL entries the decision read, so a body read
// by name alone could carry a resource the decision never saw: a read-denied
// event moved onto a readable one's name would be sent under the readable
// one's authorization.
//
// Each body is therefore read bound to its decision (store.ReadBoundBodies):
// the read returns a body only while the name still holds the very row the
// metadata read found, at the same entity tag, under the very ACL entries the
// decision read, all checked in the snapshot the body comes from. The
// decision is then the one that snapshot itself gives. A member that changed
// in between comes back without its body and is decided afresh, from its new
// row and the entries now stored; one that changes yet again before it can be
// read is left out, as one deleted in between is, so every report reaches its
// end. The store caps each read by the bodies' current sizes, so rows grown
// since the metadata read cannot take a batch past the cap by more than one
// body.

// reportMember is a stored member a REPORT decided the requester may read:
// its row as the metadata read found it, and the fingerprint
// (store.MemberACLFingerprint) of the ACL entries the decision read.
type reportMember[T any] struct {
	row T
	acl string
}

// memberKind adapts one kind of stored member -- events of a calendar,
// contacts of an address book -- to the reads a REPORT makes of it.
type memberKind[T any] struct {
	name func(T) string
	id   func(T) int64
	etag func(T) string
	// authorize decides read on rows from the ACL entries it reads for them,
	// returning what it made of each row and the fingerprint of the entries
	// each decision read.
	authorize func(ctx context.Context, rows []T) ([]memberAccess, []string, error)
	// readBodies is the collection's store.ReadBoundBodies.
	readBodies func(ctx context.Context, refs []store.MemberBodyRef, maxBytes int) (store.MemberBodies[T], error)
}

// calendarMemberKind reads the events of cal as user sees them.
func (h *DavServer) calendarMemberKind(user *store.User, cal *store.CalendarAccess) memberKind[store.Event] {
	collectionPath := calendarCollectionResourcePath(cal.ID)
	return memberKind[store.Event]{
		name: eventResourceName,
		id:   func(event store.Event) int64 { return event.ID },
		etag: func(event store.Event) string { return event.ETag },
		authorize: func(ctx context.Context, events []store.Event) ([]memberAccess, []string, error) {
			entries, err := h.prefetchCalendarACLEntries(ctx, user, cal.ID, events)
			if err != nil {
				return nil, nil, err
			}
			decider := newBatchedObjectACLDecider(user, cal.UserID, collectionPath, entries)
			return decideMembers(events, eventResourceName, collectionPath, entries, func(name string) memberAccess {
				return calendarPrivilegeDecisionWithDecider(cal, name, "read", decider)
			})
		},
		readBodies: func(ctx context.Context, refs []store.MemberBodyRef, maxBytes int) (store.MemberBodies[store.Event], error) {
			return h.store.Events.ReadBoundBodies(ctx, cal.ID, collectionPath, refs, maxBytes)
		},
	}
}

// addressBookMemberKind reads the contacts of book as user sees them.
func (h *DavServer) addressBookMemberKind(user *store.User, book *store.AddressBook) memberKind[store.Contact] {
	collectionPath := addressBookCollectionResourcePath(book.ID)
	return memberKind[store.Contact]{
		name: contactResourceName,
		id:   func(contact store.Contact) int64 { return contact.ID },
		etag: func(contact store.Contact) string { return contact.ETag },
		authorize: func(ctx context.Context, contacts []store.Contact) ([]memberAccess, []string, error) {
			names := make([]string, len(contacts))
			for i := range contacts {
				names[i] = contactResourceName(contacts[i])
			}
			entries, err := h.prefetchAddressBookACLEntries(ctx, user, book.ID, names)
			if err != nil {
				return nil, nil, err
			}
			decider := newBatchedObjectACLDecider(user, book.UserID, collectionPath, entries)
			return decideMembers(contacts, contactResourceName, collectionPath, entries, func(name string) memberAccess {
				return addressBookMemberAccess(name, "read", decider)
			})
		},
		readBodies: func(ctx context.Context, refs []store.MemberBodyRef, maxBytes int) (store.MemberBodies[store.Contact], error) {
			return h.store.Contacts.ReadBoundBodies(ctx, book.ID, collectionPath, refs, maxBytes)
		},
	}
}

// decideMembers applies decide to each row's name, and fingerprints the
// entries at the collection's path and the row's that the decision read.
func decideMembers[T any](rows []T, name func(T) string, collectionPath string, entries map[string][]store.ACLEntry, decide func(string) memberAccess) ([]memberAccess, []string, error) {
	access := make([]memberAccess, len(rows))
	acls := make([]string, len(rows))
	for i := range rows {
		resourceName := name(rows[i])
		access[i] = decide(resourceName)
		acls[i] = store.MemberACLFingerprint(collectionPath, entries[collectionPath], entries[objectStatePath(collectionPath, resourceName)])
	}
	return access, acls, nil
}

// readable decides read on rows and returns, in order, the members the
// requester may read, besides what was made of every row.
func (k memberKind[T]) readable(ctx context.Context, rows []T) ([]reportMember[T], []memberAccess, error) {
	if len(rows) == 0 {
		return nil, nil, nil
	}
	access, acls, err := k.authorize(ctx, rows)
	if err != nil {
		return nil, nil, err
	}
	members := make([]reportMember[T], 0, len(rows))
	for i := range rows {
		if access[i] == memberAccessGranted {
			members = append(members, reportMember[T]{row: rows[i], acl: acls[i]})
		}
	}
	return members, access, nil
}

// bodyOutcome is what a body read made of one member: found with its body,
// as it is now and under a decision its own snapshot gives, or not found --
// deleted, no longer readable, or changed again after it was decided afresh.
type bodyOutcome[T any] struct {
	// member is the member's index in the stream.
	member int
	row    T
	found  bool
}

// memberBodyStream reads the bodies of a run of readable members in order, a
// bounded batch per read.
type memberBodyStream[T any] struct {
	kind     memberKind[T]
	maxBytes int
	members  []reportMember[T]
	// redecided marks a member decided afresh after it changed; dropped one
	// whose fresh decision refused it.
	redecided []bool
	dropped   []bool
	next      int
}

func newMemberBodyStream[T any](kind memberKind[T], members []reportMember[T], maxBytes int) *memberBodyStream[T] {
	return &memberBodyStream[T]{
		kind:      kind,
		maxBytes:  maxBytes,
		members:   append([]reportMember[T](nil), members...),
		redecided: make([]bool, len(members)),
		dropped:   make([]bool, len(members)),
	}
}

// done reports whether every member has been settled.
func (s *memberBodyStream[T]) done() bool { return s.next >= len(s.members) }

// read settles the next members in order and returns their outcomes: at least
// one unless the stream is done. One read holds at most the stream's byte cap
// of bodies, or a single larger one.
func (s *memberBodyStream[T]) read(ctx context.Context) ([]bodyOutcome[T], error) {
	var settled []bodyOutcome[T]
	for len(settled) == 0 && !s.done() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for !s.done() && s.dropped[s.next] {
			settled = append(settled, bodyOutcome[T]{member: s.next})
			s.next++
		}
		if len(settled) > 0 || s.done() {
			break
		}
		end := s.next
		for end < len(s.members) && end-s.next < multistatusPageSize && !s.dropped[end] {
			end++
		}
		refs := make([]store.MemberBodyRef, end-s.next)
		for i := range refs {
			member := s.members[s.next+i]
			refs[i] = store.MemberBodyRef{ResourceName: s.kind.name(member.row), ID: s.kind.id(member.row), ETag: s.kind.etag(member.row), ACL: member.acl}
		}
		bodies, err := s.kind.readBodies(ctx, refs, s.maxBytes)
		if err != nil {
			return nil, fmt.Errorf("failed to read member bodies: %w", err)
		}
		if bodies.Read < 1 || bodies.Read > len(refs) {
			return nil, fmt.Errorf("member body read settled %d of %d members", bodies.Read, len(refs))
		}
		found := make(map[int]store.BoundMember[T], len(bodies.Members))
		for _, member := range bodies.Members {
			found[member.Ref] = member
		}
		// A member that changed since it was decided is decided afresh once:
		// the read stops short of it, and it is read again under its new
		// decision.
		var stale []int
		for ref := range bodies.Read {
			if member, ok := found[ref]; ok && !member.Bound && !s.redecided[s.next+ref] {
				stale = append(stale, ref)
			}
		}
		read := bodies.Read
		if len(stale) > 0 {
			read = stale[0]
		}
		for ref := range read {
			member, ok := found[ref]
			settled = append(settled, bodyOutcome[T]{member: s.next + ref, row: member.Row, found: ok && member.Bound})
		}
		if err := s.redecide(ctx, stale, found); err != nil {
			return nil, err
		}
		s.next += read
	}
	return settled, nil
}

// redecide decides afresh the members at the stale refs of the read starting
// at s.next, from the rows the read found under their names.
func (s *memberBodyStream[T]) redecide(ctx context.Context, stale []int, found map[int]store.BoundMember[T]) error {
	if len(stale) == 0 {
		return nil
	}
	rows := make([]T, len(stale))
	for i, ref := range stale {
		rows[i] = found[ref].Row
	}
	access, acls, err := s.kind.authorize(ctx, rows)
	if err != nil {
		return err
	}
	for i, ref := range stale {
		member := s.next + ref
		s.redecided[member] = true
		if access[i] != memberAccessGranted {
			s.dropped[member] = true
			continue
		}
		s.members[member] = reportMember[T]{row: rows[i], acl: acls[i]}
	}
	return nil
}
