package dav

import (
	"context"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) lockDiscoveryForPath(ctx context.Context, resourcePath string) (*lockDiscoveryProp, error) {
	if h == nil || h.store == nil || h.store.Locks == nil {
		return &lockDiscoveryProp{}, nil
	}
	resourcePath, paths := h.lockLookupPathsForResource(ctx, resourcePath)

	locks, err := h.locksForLookupPaths(ctx, paths)
	if err != nil {
		return nil, err
	}

	// Only the creator is told the token. Every other reader still sees the
	// activelock element, so a client can tell the resource is locked and that
	// it does not hold the lock.
	user, _ := auth.UserFromContext(ctx)

	now := time.Now()
	activeLocks := make([]activeLock, 0, len(locks))
	for i := range locks {
		lock := locks[i]
		if lock.ExpiresAt.Before(now) {
			continue
		}
		if !sameLockRoot(lock.ResourcePath, resourcePath) && lock.Depth != depthInfinity {
			continue
		}
		activeLocks = append(activeLocks, activeLockFromStoreLock(&lock, user != nil && lock.UserID == user.ID))
	}

	return &lockDiscoveryProp{ActiveLocks: activeLocks}, nil
}

// lockLookupPathsForResource canonicalizes resourcePath (best effort) and
// returns the canonical path together with the set of paths whose locks could
// apply to it: the resource itself and its ancestors.
func (h *DavServer) lockLookupPathsForResource(ctx context.Context, resourcePath string) (string, []string) {
	if user, ok := auth.UserFromContext(ctx); ok {
		if canonicalPath, err := h.canonicalDAVPath(ctx, user, resourcePath); err == nil && canonicalPath != "" {
			resourcePath = canonicalPath
		}
	}
	return resourcePath, lockLookupPaths(resourcePath)
}

// locksForLookupPaths returns the active locks for the given lookup paths,
// served from the request's lock index for the paths it has read and read from
// the store, then indexed, for the rest. A request without a lock index state
// reads the store each time.
func (h *DavServer) locksForLookupPaths(ctx context.Context, paths []string) ([]store.Lock, error) {
	idx := lockBatchIndexFromContext(ctx)
	if idx == nil || idx.isStale() {
		locks, err := h.store.Locks.ListByResources(ctx, paths)
		if err != nil {
			return nil, err
		}
		if state := davRequestStateFromContext(ctx); state != nil {
			state.setLockIndex(newLockBatchIndex(paths, locks))
		}
		return locks, nil
	}
	if missing := idx.unfetched(paths); len(missing) > 0 {
		locks, err := h.store.Locks.ListByResources(ctx, missing)
		if err != nil {
			return nil, err
		}
		idx.add(missing, locks)
	}
	return idx.locksForPaths(paths), nil
}

// prefetchLockBatchIndex fetches, in a single query, every lock that could
// apply to any response in the batch and returns a context carrying the
// resulting index. Per-response lockDiscoveryForPath calls then read from the
// index instead of issuing a query each, collapsing a Depth: 1 N+1 to one query.
func (h *DavServer) prefetchLockBatchIndex(ctx context.Context, responses []response) (context.Context, error) {
	if h == nil || h.store == nil || h.store.Locks == nil {
		return ctx, nil
	}
	seen := make(map[string]struct{})
	var union []string
	for i := range responses {
		if len(responses[i].Propstat) == 0 {
			continue
		}
		resourcePath := normalizeDAVHref(responses[i].Href)
		if resourcePath == "" || !strings.HasPrefix(resourcePath, davRootPath) {
			continue
		}
		_, paths := h.lockLookupPathsForResource(ctx, resourcePath)
		for _, p := range paths {
			if _, ok := seen[p]; ok {
				continue
			}
			seen[p] = struct{}{}
			union = append(union, p)
		}
	}
	if len(union) == 0 {
		return ctx, nil
	}
	locks, err := h.store.Locks.ListByResources(ctx, union)
	if err != nil {
		return nil, err
	}
	return withLockBatchIndex(ctx, newLockBatchIndex(union, locks)), nil
}

// sameLockRoot reports whether a lock stored at lockPath is rooted at the
// canonical requestPath: whether both are one resource's state path.
func sameLockRoot(lockPath, requestPath string) bool {
	return cleanDAVPath(lockPath) == cleanDAVPath(requestPath)
}

// ancestorPaths returns all parent paths of p, excluding p itself.
// For example, "/dav/addressbooks/5/contact.vcf" returns
// ["/dav/addressbooks/5", "/dav/addressbooks", "/dav"].
func ancestorPaths(p string) []string {
	p = strings.TrimSuffix(p, "/")
	var ancestors []string
	for {
		parent := path.Dir(p)
		if parent == p || parent == "." || parent == "/" {
			break
		}
		ancestors = append(ancestors, parent)
		p = parent
	}
	return ancestors
}

func lockLookupPaths(canonicalPath string) []string {
	seen := map[string]struct{}{}
	var paths []string
	addPath := func(p string) {
		p = cleanDAVPath(p)
		if p == "" {
			return
		}
		if _, ok := seen[p]; ok {
			return
		}
		seen[p] = struct{}{}
		paths = append(paths, p)
	}

	addPath(canonicalPath)
	for _, ancestor := range ancestorPaths(canonicalPath) {
		addPath(ancestor)
	}
	return paths
}

func defaultSupportedLock() *supportedLockProp {
	return &supportedLockProp{
		LockEntries: []lockEntry{
			{
				LockScope: activeLockScope{Exclusive: &struct{}{}},
				LockType:  activeLockType{Write: &struct{}{}},
			},
			{
				LockScope: activeLockScope{Shared: &struct{}{}},
				LockType:  activeLockType{Write: &struct{}{}},
			},
		},
	}
}

// activeLockFromStoreLock renders lock as a DAV:activelock, reporting its
// DAV:locktoken only when revealToken is set. RFC 4918 Section 15.8 leaves the
// token optional in DAV:lockdiscovery, and it has to stay out of a response to
// any principal but the creator: the write check treats a submitted token as
// proof the request comes from the lock's owner.
func activeLockFromStoreLock(lock *store.Lock, revealToken bool) activeLock {
	scopeEl := activeLockScope{Exclusive: &struct{}{}}
	if lock.LockScope == "shared" {
		scopeEl = activeLockScope{Shared: &struct{}{}}
	}

	var owner *lockOwnerResp
	if lock.OwnerInfo != "" {
		if strings.HasPrefix(lock.OwnerInfo, "/") || strings.HasPrefix(lock.OwnerInfo, "http") {
			owner = &lockOwnerResp{Href: lock.OwnerInfo}
		} else {
			owner = &lockOwnerResp{Text: lock.OwnerInfo}
		}
	}

	var lockToken *lockTokenProp
	if revealToken {
		lockToken = &lockTokenProp{Href: lock.Token}
	}

	return activeLock{
		LockScope: scopeEl,
		LockType:  activeLockType{Write: &struct{}{}},
		Depth:     lock.Depth,
		Owner:     owner,
		Timeout:   fmt.Sprintf("Second-%d", lock.TimeoutSeconds),
		LockToken: lockToken,
		LockRoot:  &hrefProp{Href: escapeDAVPath(publicDAVLockRoot(lock.ResourcePath))},
	}
}

// publicDAVLockRoot is the path a client names the resource a lock stored at
// resourcePath is on by: a pending collection's public path, a member's state
// path with the extension a request strips, and any other path as it is.
func publicDAVLockRoot(resourcePath string) string {
	canonicalPath := cleanDAVPath(resourcePath)
	if publicPath, ok := publicPendingCollectionPath(canonicalPath); ok {
		return publicPath
	}
	return requestPathForCanonical(canonicalPath)
}
