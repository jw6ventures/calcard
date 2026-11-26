package dav

import (
	"sort"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// fakeMemberFields reads the identity and change stamp of a collection member,
// so the event and contact fakes share one implementation of each lookup over
// rows keyed by collection and UID.
type fakeMemberFields[T any] struct {
	id           func(T) int64
	collectionID func(T) int64
	uid          func(T) string
	resourceName func(T) string
	lastModified func(T) time.Time
	etag         func(T) string
	// body and bodySize address a row's stored body and the size a metadata
	// read reports for it.
	body     func(*T) *string
	bodySize func(*T) *int
}

var (
	fakeEventFields = fakeMemberFields[store.Event]{
		id:           func(ev store.Event) int64 { return ev.ID },
		collectionID: func(ev store.Event) int64 { return ev.CalendarID },
		uid:          func(ev store.Event) string { return ev.UID },
		resourceName: eventResourceName,
		lastModified: func(ev store.Event) time.Time { return ev.LastModified },
		etag:         func(ev store.Event) string { return ev.ETag },
		body:         func(ev *store.Event) *string { return &ev.RawICAL },
		bodySize:     func(ev *store.Event) *int { return &ev.BodySize },
	}
	fakeContactFields = fakeMemberFields[store.Contact]{
		id:           func(c store.Contact) int64 { return c.ID },
		collectionID: func(c store.Contact) int64 { return c.AddressBookID },
		uid:          func(c store.Contact) string { return c.UID },
		resourceName: contactResourceName,
		lastModified: func(c store.Contact) time.Time { return c.LastModified },
		etag:         func(c store.Contact) string { return c.ETag },
		body:         func(c *store.Contact) *string { return &c.RawVCard },
		bodySize:     func(c *store.Contact) *int { return &c.BodySize },
	}
)

// boundBodies reads the bodies of the members refs name the way
// store.ReadBoundBodies does: the row a name holds is bound, and carries its
// body, only while it has the ref's id and entity tag -- and, when acl is
// set, the ACL entries the ref's fingerprint names -- and bound bodies are
// taken in ref order while their current sizes stay within maxBytes, the
// first whatever its size. It returns the octets of the bodies it read.
func (m fakeMemberFields[T]) boundBodies(rows map[string]*T, collectionID int64, collectionACLPath string, refs []store.MemberBodyRef, maxBytes int, acl *fakeACLRepo) (store.MemberBodies[T], int) {
	result := store.MemberBodies[T]{Read: len(refs)}
	total, bound := 0, 0
	for i, ref := range refs {
		row := m.byName(rows, collectionID, ref.ResourceName)
		if row == nil {
			continue
		}
		size := len(*m.body(row))
		*m.bodySize(row) = size
		isBound := m.id(*row) == ref.ID && m.etag(*row) == ref.ETag && (acl == nil || acl.fingerprint(collectionACLPath, ref.ResourceName) == ref.ACL)
		if !isBound {
			*m.body(row) = ""
			result.Members = append(result.Members, store.BoundMember[T]{Ref: i, Row: *row})
			continue
		}
		if bound > 0 && total+size > maxBytes {
			result.Read = i
			break
		}
		total += size
		bound++
		result.Members = append(result.Members, store.BoundMember[T]{Ref: i, Row: *row, Bound: true})
	}
	return result, total
}

// inCollection copies every member of one collection.
func (m fakeMemberFields[T]) inCollection(rows map[string]*T, collectionID int64) []T {
	var result []T
	for _, row := range rows {
		if m.collectionID(*row) == collectionID {
			result = append(result, *row)
		}
	}
	return result
}

// byName copies the member of a collection a resource name addresses, or
// returns nil when none does.
func (m fakeMemberFields[T]) byName(rows map[string]*T, collectionID int64, name string) *T {
	for _, row := range rows {
		if m.collectionID(*row) == collectionID && m.resourceName(*row) == name {
			copy := *row
			return &copy
		}
	}
	return nil
}

// byNames copies every member of a collection whose resource name is listed.
func (m fakeMemberFields[T]) byNames(rows map[string]*T, collectionID int64, names []string) []T {
	wanted := make(map[string]struct{}, len(names))
	for _, name := range names {
		wanted[name] = struct{}{}
	}
	var result []T
	for _, row := range rows {
		if m.collectionID(*row) != collectionID {
			continue
		}
		if _, ok := wanted[m.resourceName(*row)]; ok {
			result = append(result, *row)
		}
	}
	return result
}

// evict deletes every member of a collection named name except the one whose
// UID is keepUID, the rows an overwrite replaces, and returns them.
func (m fakeMemberFields[T]) evict(rows map[string]*T, collectionID int64, keepUID, name string) []T {
	var evicted []T
	for key, row := range rows {
		if m.collectionID(*row) != collectionID || m.uid(*row) == keepUID || m.resourceName(*row) != name {
			continue
		}
		evicted = append(evicted, *row)
		delete(rows, key)
	}
	return evicted
}

// nextScriptedLookup consumes the next answer of a scripted lookup sequence,
// reporting false once the sequence is exhausted.
func nextScriptedLookup[T any](sequence *[]*T) (*T, bool) {
	if len(*sequence) == 0 {
		return nil, false
	}
	next := (*sequence)[0]
	*sequence = (*sequence)[1:]
	if next == nil {
		return nil, true
	}
	copy := *next
	return &copy, true
}

// scriptedLookupErr is err when it applies to the lookup of key: an empty
// onlyKey applies it to every lookup.
func scriptedLookupErr(err error, onlyKey, key string) error {
	if onlyKey != "" && onlyKey != key {
		return nil
	}
	return err
}

type fakeChange[T any] struct {
	at        store.SyncCursor
	member    *T
	tombstone *store.DeletedResource
}

// changesAfter pages members and tombstones the way the store's change stream
// does: members by (last modified, id), tombstones by (deleted_at, id), a
// member before a tombstone of the same instant, and a tombstone whose name a
// member holds left out of Removals while still counting toward the page.
func (m fakeMemberFields[T]) changesAfter(members []T, tombstones []store.DeletedResource, after store.SyncCursor, limit int) store.SyncChanges[T] {
	page := store.SyncChanges[T]{Last: after}
	if limit <= 0 {
		return page
	}
	changes := append(m.memberChanges(members, after), fakeTombstoneChanges[T](tombstones, after)...)
	sort.Slice(changes, func(i, j int) bool { return syncCursorBefore(changes[i].at, changes[j].at) })
	if len(changes) > limit {
		changes, page.More = changes[:limit], true
	}
	held := m.heldNames(members)
	for _, c := range changes {
		page.Last = c.at
		if c.member != nil {
			page.Members = append(page.Members, *c.member)
			continue
		}
		if _, ok := held[deletedResourceName(*c.tombstone)]; !ok {
			page.Removals = append(page.Removals, *c.tombstone)
		}
	}
	return page
}

func (m fakeMemberFields[T]) memberChanges(members []T, after store.SyncCursor) []fakeChange[T] {
	var changes []fakeChange[T]
	for i := range members {
		at := store.SyncCursor{Stamp: m.lastModified(members[i]), ID: m.id(members[i])}
		if fakeCursorAdmits(after, at) {
			changes = append(changes, fakeChange[T]{at: at, member: &members[i]})
		}
	}
	return changes
}

func fakeTombstoneChanges[T any](tombstones []store.DeletedResource, after store.SyncCursor) []fakeChange[T] {
	var changes []fakeChange[T]
	for i := range tombstones {
		at := store.SyncCursor{Stamp: tombstones[i].DeletedAt, Removal: true, ID: tombstones[i].ID}
		if fakeCursorAdmits(after, at) {
			changes = append(changes, fakeChange[T]{at: at, tombstone: &tombstones[i]})
		}
	}
	return changes
}

// fakeCursorAdmits reports whether a change at position at follows after. The
// store's zero cursor precedes every row, whose ids and stamps are never zero;
// fixtures here may leave either unset, so the zero cursor admits every row
// outright.
func fakeCursorAdmits(after, at store.SyncCursor) bool {
	return after == store.SyncCursor{} || syncCursorBefore(after, at)
}

func (m fakeMemberFields[T]) heldNames(members []T) map[string]struct{} {
	held := make(map[string]struct{}, len(members))
	for _, member := range members {
		held[m.resourceName(member)] = struct{}{}
	}
	return held
}

// syncCursorBefore reports whether position a of a change stream precedes b:
// by stamp, then members before removals at one stamp, then by id.
func syncCursorBefore(a, b store.SyncCursor) bool {
	if !a.Stamp.Equal(b.Stamp) {
		return a.Stamp.Before(b.Stamp)
	}
	if a.Removal != b.Removal {
		return !a.Removal
	}
	return a.ID < b.ID
}
