package dav

import (
	"context"
	"sync"

	"github.com/jw6ventures/calcard/internal/store"
)

// aclEntryCache memoizes ACL entry lookups for one request. Entries change
// within a request only at the ACL method, MOVE rebind and DELETE cleanup,
// each of which invalidates the request state.
//
// Every answer it holds is what ACLEntries.ListByResources returned for its
// key, a path aclCacheKey admits, in ACE order (acl.SortEntries), however many
// other paths the read named: the read matches resource_path exactly.
type aclEntryCache struct {
	mu      sync.Mutex
	entries map[string][]store.ACLEntry
	// members holds the member entries the last batched member decision read
	// or used (putMemberBatch), for the decoration of the same members that
	// follows it. The next batch replaces them, so a REPORT paging through a
	// large collection holds one page of them, not every page's.
	members map[string][]store.ACLEntry
	// inherited holds, by collection path, the entries of the collection as
	// inheritedACEs encodes them for its members.
	inherited map[string][]byte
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

// aclCacheKey reports whether the ACL of resourcePath may be cached under
// resourcePath itself: the key aclEntriesForResource reads and caches it by
// is the cleaned path, and it reads nothing for a virtual DAV root. A path
// that is not already clean, such as the uncleaned path of a member served at
// no URL, names other entries than the cleaned one.
func aclCacheKey(resourcePath string) bool {
	return resourcePath != "" && cleanDAVPath(resourcePath) == resourcePath && !isProtectedVirtualDAVRoot(resourcePath)
}

func (c *aclEntryCache) get(key string) ([]store.ACLEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entries, ok := c.entries[key]; ok {
		return entries, true
	}
	entries, ok := c.members[key]
	return entries, ok
}

func (c *aclEntryCache) put(key string, entries []store.ACLEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = entries
}

func (c *aclEntryCache) inheritedACEs(collectionPath string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	encoded, ok := c.inherited[collectionPath]
	return encoded, ok
}

func (c *aclEntryCache) putInheritedACEs(collectionPath string, encoded []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inherited == nil {
		c.inherited = make(map[string][]byte)
	}
	c.inherited[collectionPath] = encoded
}

// putMemberBatch replaces the member entries of the last batch with members.
func (c *aclEntryCache) putMemberBatch(members map[string][]store.ACLEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.members = members
}

func (c *aclEntryCache) invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.entries)
	c.members = nil
	c.inherited = nil
}

// cacheACLEntries reads, in one query, the ACL of each of paths the request's
// ACL cache does not hold, and caches it. Each path must be one aclCacheKey
// admits.
func (h *DavServer) cacheACLEntries(ctx context.Context, paths []string) error {
	cache := aclEntryCacheFromContext(ctx)
	if !h.hasACLStore() || cache == nil {
		return nil
	}
	queryPaths := make([]string, 0, len(paths))
	for _, resourcePath := range paths {
		if _, cached := cache.get(resourcePath); !cached {
			queryPaths = append(queryPaths, resourcePath)
		}
	}
	if len(queryPaths) == 0 {
		return nil
	}
	entries, err := h.store.ACLEntries.ListByResources(ctx, queryPaths)
	if err != nil {
		return err
	}
	byPath := groupACLEntriesByPath(entries, len(queryPaths))
	for _, resourcePath := range queryPaths {
		cache.put(resourcePath, byPath[resourcePath])
	}
	return nil
}
