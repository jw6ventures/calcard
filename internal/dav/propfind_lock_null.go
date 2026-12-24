package dav

import (
	"context"
	"errors"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

// lockNullFallback answers cleanPath as a lock-null resource when the
// builder found nothing there: it failed, or answered a single 404. A build
// that already finished responses found the resource, so its failure stands.
func (b *propfindBuild) lockNullFallback(ctx context.Context, cleanPath string, responses []response, err error) ([]response, error) {
	if b.finished > 0 {
		return responses, err
	}
	if err != nil {
		lockNull, lockErr := b.h.lockNullResourceResponse(ctx, b.user, cleanPath, "")
		if lockErr != nil {
			return nil, lockErr
		}
		if lockNull == nil {
			return nil, err
		}
		return []response{*lockNull}, nil
	}
	if len(responses) == 1 && responses[0].Status == httpStatusNotFound {
		lockNull, lockErr := b.h.lockNullResourceResponse(ctx, b.user, cleanPath, responses[0].Href)
		if lockErr != nil {
			return nil, lockErr
		}
		if lockNull != nil {
			return []response{*lockNull}, nil
		}
	}
	return responses, nil
}

// lockNullResourceResponse answers a PROPFIND of cleanPath when it is a
// lock-null resource. A non-empty href is the one the answer for an absent
// member at cleanPath carried, so the resource is named as a mapped member at
// that spelling would be; with none, the lock's root names it.
func (h *DavServer) lockNullResourceResponse(ctx context.Context, user *store.User, cleanPath, href string) (*response, error) {
	if h.store == nil || h.store.Locks == nil || user == nil {
		return nil, nil
	}
	canonicalPath, err := h.canonicalDAVPath(ctx, user, cleanPath)
	if err != nil {
		return nil, collectionLookupFailure(err)
	}
	locks, err := h.store.Locks.ListByResource(ctx, canonicalPath)
	if err != nil {
		return nil, err
	}
	for i := range locks {
		lock := &locks[i]
		// A lock on a mapped URL is its resource's state, which the
		// resource's own answer reports or withholds.
		if exists, err := h.lockTargetExists(ctx, user, cleanPath); err != nil || exists {
			return nil, err
		}
		publicPath := publicDAVLockRoot(lock.ResourcePath)
		allowed, err := h.checkACLPrivilege(ctx, user, path.Dir(publicPath), "read")
		if err != nil {
			return nil, err
		}
		if !allowed {
			return nil, nil
		}
		if href == "" {
			href = escapeDAVPath(publicPath)
		}
		result := resourceResponse(href, statusOKProp(path.Base(publicPath), resourceType{}))
		return &result, nil
	}
	return nil, nil
}

// appendLockNullMembers appends to responses the lock-null resources below
// the collection at cleanPath that user may list there, at depth. Locks are
// stored at canonical paths, so they are looked up below the collection
// cleanPath resolves to, and named below cleanPath as the request spelled it,
// like the collection's other members.
func (h *DavServer) appendLockNullMembers(ctx context.Context, user *store.User, cleanPath, depth string, responses []response) ([]response, error) {
	if !depthIncludesChildren(depth) || h.store == nil || h.store.Locks == nil || user == nil {
		return responses, nil
	}
	requestPath := cleanDAVPath(cleanPath)
	parentPath, err := h.canonicalDAVPath(ctx, user, requestPath)
	if err != nil {
		return nil, err
	}
	locks, err := h.locksBelow(ctx, user, parentPath, depth)
	if err != nil {
		return nil, err
	}
	memberPath := func(candidate string) string {
		return path.Join(requestPath, strings.TrimPrefix(candidate, parentPath))
	}
	seen := make(map[string]struct{}, len(responses))
	for i := range responses {
		seen[normalizeDAVHref(responses[i].Href)] = struct{}{}
	}
	readable := make(map[string]bool)
	var candidates []string
	for i := range locks {
		if _, pending := publicPendingCollectionPath(locks[i].ResourcePath); pending && locks[i].UserID != user.ID {
			continue
		}
		candidate := cleanDAVPath(publicDAVLockRoot(locks[i].ResourcePath))
		if _, ok := seen[memberPath(candidate)]; ok {
			continue
		}
		parent := path.Dir(candidate)
		if depth == "1" && parent != parentPath {
			continue
		}
		allowed, decided := readable[parent]
		if !decided {
			if allowed, err = h.checkACLPrivilege(ctx, user, parent, "read"); err != nil {
				return nil, err
			}
			readable[parent] = allowed
		}
		if allowed {
			candidates = append(candidates, candidate)
			seen[memberPath(candidate)] = struct{}{}
		}
	}
	mapped, err := h.mappedPaths(ctx, user, candidates)
	if err != nil {
		return nil, err
	}
	for _, candidate := range candidates {
		if !mapped[candidate] {
			responses = h.appendMultistatusResponses(responses, []response{
				resourceResponse(escapeDAVPath(memberPath(candidate)), statusOKProp(path.Base(candidate), resourceType{})),
			})
		}
	}
	return responses, nil
}

// locksBelow reads the active locks a listing at depth of the collection at
// parentPath could answer with. Every user's locks lie below the calendar and
// address book homes, so there only user's own pending collections and, at
// Depth infinity, the collections user can access are read: what other users
// lock costs this listing nothing.
func (h *DavServer) locksBelow(ctx context.Context, user *store.User, parentPath, depth string) ([]store.Lock, error) {
	var collections []int64
	switch {
	case parentPath != calendarPrefix && parentPath != addressBookPrefix:
		return h.store.Locks.ListByResourcePrefix(ctx, strings.TrimSuffix(parentPath, "/")+"/")
	case depth != depthInfinity:
	case parentPath == calendarPrefix:
		calendars, err := h.accessibleCalendars(ctx, user)
		if err != nil {
			return nil, err
		}
		for i := range calendars {
			collections = append(collections, calendars[i].ID)
		}
	default:
		books, err := h.accessibleAddressBooks(ctx, user)
		if err != nil {
			return nil, err
		}
		for i := range books {
			collections = append(collections, books[i].ID)
		}
	}
	prefixes := []string{pendingCollectionPath(parentPath, user.ID, "") + "/"}
	for _, id := range collections {
		prefixes = append(prefixes, collectionResourcePath(parentPath, id)+"/")
	}
	return h.store.Locks.ListByResourcePrefixes(ctx, prefixes)
}

// mappedPaths reports which of paths, the request paths of locked resources,
// name a resource that exists, as lockTargetExists decides it for one path,
// reading each collection once however many of paths lie in it.
func (h *DavServer) mappedPaths(ctx context.Context, user *store.User, paths []string) (map[string]bool, error) {
	type collectionKey struct {
		domain davPathDomain
		id     int64
	}
	mapped := make(map[string]bool, len(paths))
	pending := make(map[davPathDomain][]davTarget)
	members := make(map[collectionKey][]davTarget)
	for _, candidate := range paths {
		target := parseDAVTarget(candidate)
		id, err := strconv.ParseInt(target.CollectionSegment, 10, 64)
		switch {
		case !target.Resource && err != nil:
			pending[target.Domain] = append(pending[target.Domain], target)
		case !target.Resource:
			// The by-ID namespace holds no collection still to be created.
			mapped[candidate] = true
		case err == nil:
			key := collectionKey{target.Domain, id}
			members[key] = append(members[key], target)
		}
	}
	for domain, targets := range pending {
		bound, err := h.boundCollectionSegments(ctx, user, domain)
		if err != nil {
			return nil, err
		}
		for _, target := range targets {
			mapped[target.CleanPath] = bound(target.CollectionSegment)
			if !mapped[target.CleanPath] {
				// The listing's DAV:lockdiscovery resolves the segment again.
				key := collectionResolutionKey{userID: user.ID, prefix: prefixForDomain(domain), segment: target.CollectionSegment}
				davRequestStateFromContext(ctx).putCollectionResolution(key, collectionResolutionResult{err: store.ErrNotFound})
			}
		}
	}
	for key, targets := range members {
		var names []string
		for _, target := range targets {
			names = append(names, memberNameCandidates(target.MemberSegment, key.domain)...)
		}
		stored, err := h.storedMemberNames(ctx, key.domain, key.id, names)
		if err != nil {
			return nil, err
		}
		for _, target := range targets {
			mapped[target.CleanPath] = slices.ContainsFunc(memberNameCandidates(target.MemberSegment, key.domain), func(name string) bool {
				_, ok := stored[name]
				return ok
			})
		}
	}
	return mapped, nil
}

// boundCollectionSegments reads user's collections of domain once and returns
// whether a collection segment binds any of them.
func (h *DavServer) boundCollectionSegments(ctx context.Context, user *store.User, domain davPathDomain) (func(segment string) bool, error) {
	if domain == davPathCalendar {
		calendars, err := h.accessibleCalendars(ctx, user)
		return func(segment string) bool {
			_, err := calendarBoundBy(calendars, user, segment)
			return !errors.Is(err, store.ErrNotFound)
		}, err
	}
	if h.store.AddressBooks == nil {
		return func(string) bool { return false }, nil
	}
	books, err := h.store.AddressBooks.ListByUser(ctx, user.ID)
	return func(segment string) bool {
		_, err := addressBookBoundBy(books, segment)
		return !errors.Is(err, store.ErrNotFound)
	}, err
}
