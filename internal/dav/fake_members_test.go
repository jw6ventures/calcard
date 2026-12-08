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
	setID        func(*T, int64)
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
		setID:        func(ev *store.Event, id int64) { ev.ID = id },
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
		setID:        func(c *store.Contact, id int64) { c.ID = id },
		collectionID: func(c store.Contact) int64 { return c.AddressBookID },
		uid:          func(c store.Contact) string { return c.UID },
		resourceName: contactResourceName,
		lastModified: func(c store.Contact) time.Time { return c.LastModified },
		etag:         func(c store.Contact) string { return c.ETag },
		body:         func(c *store.Contact) *string { return &c.RawVCard },
		bodySize:     func(c *store.Contact) *int { return &c.BodySize },
	}
)

// ensureIDs gives every stored row whose fixture left its id unset a unique
// one, as the database's row ids are: the body reads address rows by the id
// their metadata read returned. The rows are numbered past the largest id set,
// in collection and resource-name order, so a fake paging by id keeps the
// name order fixtures without ids page in.
func (m fakeMemberFields[T]) ensureIDs(rows map[string]*T) {
	var unset []*T
	next := int64(0)
	for _, row := range rows {
		if id := m.id(*row); id == 0 {
			unset = append(unset, row)
		} else if id > next {
			next = id
		}
	}
	sort.Slice(unset, func(i, j int) bool {
		a, b := *unset[i], *unset[j]
		if m.collectionID(a) != m.collectionID(b) {
			return m.collectionID(a) < m.collectionID(b)
		}
		if m.resourceName(a) != m.resourceName(b) {
			return m.resourceName(a) < m.resourceName(b)
		}
		return m.uid(a) < m.uid(b)
	})
	for _, row := range unset {
		next++
		m.setID(row, next)
	}
}

// readBodies reads the bodies of the members ids identify the way
// store.ReadBodies does: ids the collection does not hold are absent, and
// bodies are taken in id order while their current sizes stay within
// maxBytes, the first whatever its size. It returns the octets of the bodies
// it read.
func (m fakeMemberFields[T]) readBodies(rows map[string]*T, collectionID int64, ids []int64, maxBytes int) (store.MemberBodies[T], int) {
	m.ensureIDs(rows)
	byID := make(map[int64]*T)
	for _, row := range rows {
		if m.collectionID(*row) == collectionID {
			byID[m.id(*row)] = row
		}
	}
	result := store.MemberBodies[T]{Read: len(ids)}
	total, taken := 0, 0
	for i, id := range ids {
		stored, ok := byID[id]
		if !ok {
			continue
		}
		row := *stored
		size := len(*m.body(&row))
		*m.bodySize(&row) = size
		if taken > 0 && total+size > maxBytes {
			result.Read = i
			break
		}
		total += size
		taken++
		result.Members = append(result.Members, store.BoundMember[T]{Ref: i, Row: row})
	}
	return result, total
}

// inCollection copies every member of one collection.
func (m fakeMemberFields[T]) inCollection(rows map[string]*T, collectionID int64) []T {
	m.ensureIDs(rows)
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
	m.ensureIDs(rows)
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
	m.ensureIDs(rows)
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

// truncateToLimit mirrors what every paged repository in internal/store does
// with limit: a non-positive one reads nothing, which is the guard each
// PostgreSQL implementation opens with. A fake reading it as "no limit" instead
// would answer in full where storage answers with nothing, and hide a caller
// that computed the limit wrongly.
func truncateToLimit[T any](rows []T, limit int) []T {
	if limit <= 0 {
		return nil
	}
	if len(rows) > limit {
		return rows[:limit]
	}
	return rows
}

// deleteListed deletes the rows whose ids are listed.
func deleteListed[T any](rows map[string]*T, ids []int64, id func(T) int64) {
	listed := make(map[int64]bool, len(ids))
	for _, i := range ids {
		listed[i] = true
	}
	for key, row := range rows {
		if listed[id(*row)] {
			delete(rows, key)
		}
	}
}
