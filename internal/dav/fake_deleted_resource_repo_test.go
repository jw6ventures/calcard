package dav

import (
	"context"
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

// recordRemoval stores the tombstone of a member an overwrite removed. A nil
// repository records nothing.
func (f *fakeDeletedResourceRepo) recordRemoval(tombstone store.DeletedResource) {
	if f == nil {
		return
	}
	f.deleted = append(f.deleted, tombstone)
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
