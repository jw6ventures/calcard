package dav

import (
	"context"
	"path"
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
// cleanPath that depth reaches. Locks are stored at canonical paths, so they
// are looked up below the collection cleanPath resolves to, and named below
// cleanPath as the request spelled it, like the collection's other members.
func (h *DavServer) appendLockNullMembers(ctx context.Context, user *store.User, cleanPath, depth string, responses []response) ([]response, error) {
	if !depthIncludesChildren(depth) || h.store == nil || h.store.Locks == nil || user == nil {
		return responses, nil
	}
	requestPath := cleanDAVPath(cleanPath)
	parentPath, err := h.canonicalDAVPath(ctx, user, requestPath)
	if err != nil {
		return nil, err
	}
	locks, err := h.store.Locks.ListByResourcePrefix(ctx, strings.TrimSuffix(parentPath, "/")+"/")
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(responses))
	for i := range responses {
		seen[normalizeDAVHref(responses[i].Href)] = struct{}{}
	}
	for i := range locks {
		lock := &locks[i]
		if _, pending := publicPendingCollectionPath(lock.ResourcePath); pending && lock.UserID != user.ID {
			continue
		}
		publicPath := publicDAVLockRoot(lock.ResourcePath)
		candidatePath := cleanDAVPath(publicPath)
		if depth == "1" {
			if path.Dir(candidatePath) != parentPath {
				continue
			}
		} else if !strings.HasPrefix(candidatePath, strings.TrimSuffix(parentPath, "/")+"/") {
			continue
		}
		memberPath := path.Join(requestPath, strings.TrimPrefix(candidatePath, parentPath))
		if _, ok := seen[memberPath]; ok {
			continue
		}
		exists, err := h.lockTargetExists(ctx, user, publicPath)
		if err != nil {
			return nil, err
		}
		if exists {
			continue
		}
		allowed, err := h.checkACLPrivilege(ctx, user, path.Dir(publicPath), "read")
		if err != nil {
			return nil, err
		}
		if !allowed {
			continue
		}
		responses = h.appendMultistatusResponses(responses, []response{
			resourceResponse(escapeDAVPath(memberPath), statusOKProp(path.Base(publicPath), resourceType{})),
		})
		seen[memberPath] = struct{}{}
	}
	return responses, nil
}
