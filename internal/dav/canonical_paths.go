package dav

import (
	"context"
	"errors"
	"path"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

const pendingCollectionSegment = ".pending"

// canonicalDAVPath resolves an already-decoded path; canonicalDAVHref resolves
// a percent-encoded href.
func (h *DavServer) canonicalDAVPath(ctx context.Context, user *store.User, decodedPath string) (string, error) {
	return h.resolveCanonicalDAVPath(ctx, user, cleanDAVPath(decodedPath))
}

func (h *DavServer) canonicalDAVHref(ctx context.Context, user *store.User, href string) (string, error) {
	return h.resolveCanonicalDAVPath(ctx, user, normalizeDAVHref(href))
}

func (h *DavServer) resolveCanonicalDAVPath(ctx context.Context, user *store.User, cleanPath string) (string, error) {
	switch {
	case cleanPath == "", cleanPath == "/":
		return cleanPath, nil
	case isDAVRootPath(cleanPath):
		return cleanPath, nil
	case strings.HasPrefix(cleanPath, addressBookPrefix+"/"):
		return h.canonicalCollectionPath(ctx, user, cleanPath, addressBookPrefix, h.resolveAddressBookID)
	case strings.HasPrefix(cleanPath, calendarPrefix+"/"):
		return h.canonicalCollectionPath(ctx, user, cleanPath, calendarPrefix, h.resolveCalendarID)
	default:
		return cleanPath, nil
	}
}

func (h *DavServer) canonicalCollectionPath(ctx context.Context, user *store.User, cleanPath, prefix string, resolve func(context.Context, *store.User, string) (int64, bool, error)) (string, error) {
	trimmed := strings.Trim(strings.TrimPrefix(cleanPath, prefix), "/")
	if trimmed == "" {
		return prefix, nil
	}
	// Collections do not nest, so everything below the collection segment of
	// a decoded path is one member's name: a name holding a slash, as a
	// decoded %2F href spells it, keeps it. A Request-URI reaching such a
	// path other than by %2F is refused before dispatch
	// (unservableTargetStatus).
	//
	// The segment is resolved exactly as written, as every other lookup of it
	// is: "Team " and "Team" can be two users' calendars, and a path resolved
	// to one while the request acts on the other would authorize it by the
	// wrong ACL.
	segment, memberSegment, member := strings.Cut(trimmed, "/")
	// A collection still to be created is stored under its trimmed name, so
	// that is the name its pending locks are kept at. White space alone, "."
	// and ".." would clean pendingCollectionPath into the requester's or every
	// user's pending scope, which no request may address: they name no
	// collection.
	pendingName := strings.TrimSpace(segment)
	if pendingName == "" || isDotSegment(pendingName) {
		return "", store.ErrNotFound
	}

	id, ok, err := resolve(ctx, user, segment)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) && !member {
			if user != nil {
				return pendingCollectionPath(prefix, user.ID, pendingName), nil
			}
			return cleanPath, nil
		}
		return "", err
	}
	if !ok {
		if !member && user != nil {
			return pendingCollectionPath(prefix, user.ID, pendingName), nil
		}
		return cleanPath, nil
	}

	canonical := path.Join(prefix, strconv.FormatInt(id, 10))
	if !member {
		return canonical, nil
	}
	resourceName, err := h.resolveMemberName(ctx, domainForPrefix(prefix), id, memberSegment)
	if err != nil {
		return "", err
	}
	if resourceName == "" {
		return cleanPath, nil
	}
	if !addressableMemberName(resourceName) {
		// Its state path would be read as another resource's once cleaned.
		return "", store.ErrNotFound
	}
	return objectStatePath(canonical, resourceName), nil
}

// privilegeDecisionPath is the canonical path a privilege on the resource at
// the decoded cleanPath is decided at, or cleanPath when it has none.
func (h *DavServer) privilegeDecisionPath(ctx context.Context, user *store.User, cleanPath string) (string, error) {
	canonicalPath, err := h.canonicalDAVPath(ctx, user, cleanPath)
	if err != nil {
		return "", err
	}
	if canonicalPath == "" {
		return cleanPath, nil
	}
	return canonicalPath, nil
}

// collectionDecisionPath is privilegeDecisionPath for the resource at
// cleanPath, collection id under prefix or one of its members, where the
// caller has resolved id itself. A path that resolves outside that collection
// is not found: a privilege on one collection is never decided by the ACL of
// another.
func (h *DavServer) collectionDecisionPath(ctx context.Context, user *store.User, prefix string, id int64, cleanPath string) (string, error) {
	decisionPath, err := h.privilegeDecisionPath(ctx, user, cleanPath)
	if err != nil {
		return "", err
	}
	collectionPath := collectionResourcePath(prefix, id)
	if decisionPath != collectionPath && !strings.HasPrefix(decisionPath, collectionPath+"/") {
		return "", store.ErrNotFound
	}
	return decisionPath, nil
}

// memberDecisionPath is the canonical path a privilege on the member
// resourceName of collection id, in the collections under prefix, is decided
// at. It is built from that identity, the collection's id and the member's
// stored name, never from the decoded Request-URI: two Request-URIs can decode
// and clean to one path while naming two members (RFC 3986 §2.2 keeps %2F
// apart from "/"), and a member is decided by its own entries only. A member
// with no path of its own (addressableMemberName) has nothing to be decided
// at and is not found.
func memberDecisionPath(prefix string, id int64, resourceName string) (string, error) {
	if resourceName == "" || !addressableMemberName(resourceName) {
		return "", store.ErrNotFound
	}
	return objectStatePath(collectionResourcePath(prefix, id), resourceName), nil
}

func pendingCollectionPath(prefix string, userID int64, segment string) string {
	return path.Join(prefix, pendingCollectionSegment, strconv.FormatInt(userID, 10), segment)
}

func publicPendingCollectionPath(canonicalPath string) (string, bool) {
	cleanPath := cleanDAVPath(canonicalPath)
	for _, prefix := range []string{addressBookPrefix, calendarPrefix} {
		if !strings.HasPrefix(cleanPath, prefix+"/"+pendingCollectionSegment+"/") {
			continue
		}
		trimmed := strings.Trim(strings.TrimPrefix(cleanPath, prefix), "/")
		parts := strings.Split(trimmed, "/")
		if len(parts) != 3 || parts[0] != pendingCollectionSegment || parts[2] == "" {
			continue
		}
		return path.Join(prefix, parts[2]), true
	}
	return "", false
}

// moveStatePaths resolves the canonical DAV state paths a MOVE rebinds
// lock/ACL state between; the store performs the rebind inside the move
// transaction.
func (h *DavServer) moveStatePaths(ctx context.Context, user *store.User, fromPath, toPath string) (string, string, error) {
	fromCanonical, err := h.canonicalDAVPath(ctx, user, fromPath)
	if err != nil {
		return "", "", err
	}
	toCanonical, err := h.canonicalDAVPath(ctx, user, toPath)
	if err != nil {
		return "", "", err
	}
	return fromCanonical, toCanonical, nil
}
