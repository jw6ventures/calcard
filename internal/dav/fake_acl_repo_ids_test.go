package dav

import (
	"context"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// The fake replaces an ACL as the store does: the old entries are deleted and
// the replacements inserted as new rows, so no replacement keeps the id an
// entry it was copied from had, and no id is ever issued twice.
func TestFakeACLRepoSetACLAssignsFreshIDs(t *testing.T) {
	repo := &fakeACLRepo{entries: []store.ACLEntry{withACEID(7, delegateACE("/dav/calendars/5", "read", true))}}
	ctx := context.Background()
	seen := map[int64]bool{7: true}
	for range 3 {
		current, _ := repo.ListByResource(ctx, "/dav/calendars/5")
		if err := repo.SetACL(ctx, "/dav/calendars/5", current); err != nil {
			t.Fatal(err)
		}
		next, _ := repo.ListByResource(ctx, "/dav/calendars/5")
		if len(next) != 1 || seen[next[0].ID] {
			t.Fatalf("replacement entries = %+v, want one with an id never issued before %v", next, seen)
		}
		seen[next[0].ID] = true
	}
}

func withACEID(id int64, entry store.ACLEntry) store.ACLEntry {
	entry.ID = id
	return entry
}
