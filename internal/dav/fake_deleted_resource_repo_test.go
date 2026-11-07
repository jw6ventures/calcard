package dav

import (
	"context"
	"sort"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

type fakeDeletedResourceRepo struct {
	deleted []store.DeletedResource
}

// collectionTombstones is every tombstone of one collection. A nil repository
// holds none.
func (f *fakeDeletedResourceRepo) collectionTombstones(resourceType string, collectionID int64) []store.DeletedResource {
	if f == nil {
		return nil
	}
	var result []store.DeletedResource
	for _, d := range f.deleted {
		if d.ResourceType == resourceType && d.CollectionID == collectionID {
			result = append(result, d)
		}
	}
	return result
}

// fakeChangesAfter pages members and tombstones the way the store's change
// stream does: members by (stamp, id), tombstones by (deleted_at, id), a
// member before a tombstone of the same instant, and a tombstone whose name a
// member holds left out of Removals while still counting toward the page.
func fakeChangesAfter[T any](members []T, stamp func(T) time.Time, id func(T) int64, name func(T) string, tombstones []store.DeletedResource, after store.SyncCursor, limit int) store.SyncChanges[T] {
	page := store.SyncChanges[T]{Last: after}
	if limit <= 0 {
		return page
	}
	type change struct {
		at        store.SyncCursor
		member    *T
		tombstone *store.DeletedResource
	}
	// The store's zero cursor precedes every row, whose ids and stamps are
	// never zero; fixtures here may leave either unset, so the zero cursor
	// admits every row outright.
	first := after == store.SyncCursor{}
	held := make(map[string]struct{}, len(members))
	var changes []change
	for i := range members {
		held[name(members[i])] = struct{}{}
		at := store.SyncCursor{Stamp: stamp(members[i]), ID: id(members[i])}
		if first || syncCursorBefore(after, at) {
			changes = append(changes, change{at: at, member: &members[i]})
		}
	}
	for i := range tombstones {
		at := store.SyncCursor{Stamp: tombstones[i].DeletedAt, Removal: true, ID: tombstones[i].ID}
		if first || syncCursorBefore(after, at) {
			changes = append(changes, change{at: at, tombstone: &tombstones[i]})
		}
	}
	sort.Slice(changes, func(i, j int) bool { return syncCursorBefore(changes[i].at, changes[j].at) })
	if len(changes) > limit {
		changes, page.More = changes[:limit], true
	}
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

func (f *fakeDeletedResourceRepo) DeleteByIdentity(ctx context.Context, resourceType string, collectionID int64, uid, resourceName string) error {
	filtered := f.deleted[:0]
	for _, d := range f.deleted {
		if d.ResourceType == resourceType && d.CollectionID == collectionID && d.UID == uid && d.ResourceName == resourceName {
			continue
		}
		filtered = append(filtered, d)
	}
	f.deleted = filtered
	return nil
}

func (f *fakeDeletedResourceRepo) Cleanup(ctx context.Context, olderThan time.Duration) (int64, error) {
	return 0, nil
}
