package dav

import (
	"context"
	"sync"

	"github.com/jw6ventures/calcard/internal/store"
)

// aclEntryCache memoizes ACL entry lookups for one request. Entries change
// within a request only at the ACL method, MOVE rebind and DELETE cleanup,
// each of which invalidates the request state.
type aclEntryCache struct {
	mu      sync.Mutex
	entries map[string][]store.ACLEntry
}

func newACLEntryCache() *aclEntryCache {
	return &aclEntryCache{entries: make(map[string][]store.ACLEntry)}
}

func aclEntryCacheFromContext(ctx context.Context) *aclEntryCache {
	if state := davRequestStateFromContext(ctx); state != nil {
		return state.aclEntries
	}
	return nil
}

func (c *aclEntryCache) get(key string) ([]store.ACLEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entries, ok := c.entries[key]
	return entries, ok
}

func (c *aclEntryCache) put(key string, entries []store.ACLEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = entries
}

func (c *aclEntryCache) invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.entries)
}
