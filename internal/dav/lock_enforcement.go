package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// resolvedLockTarget carries one write target's canonical path and the lookup
// paths whose locks could block a write to it.
type resolvedLockTarget struct {
	canonicalPath string
	lookupPaths   []string
}

// resolveLockTarget resolves resourcePath to the canonical path its locks are
// stored at. A path that cannot be resolved is an error: looking its locks up
// under the request's spelling would find none.
func (h *DavServer) resolveLockTarget(r *http.Request, resourcePath string) (resolvedLockTarget, error) {
	canonicalPath := cleanDAVPath(resourcePath)
	if user, ok := auth.UserFromContext(r.Context()); ok {
		canonical, err := h.canonicalDAVPath(r.Context(), user, canonicalPath)
		if err != nil {
			return resolvedLockTarget{}, fmt.Errorf("resolve lock target %q: %w", resourcePath, err)
		}
		if canonical != "" {
			canonicalPath = canonical
		}
	}
	return resolvedLockTarget{canonicalPath: canonicalPath, lookupPaths: lockLookupPaths(canonicalPath)}, nil
}

// resolveLockTargets resolves each distinct write target among resourcePaths
// and returns them with the union of their lookup paths.
func (h *DavServer) resolveLockTargets(r *http.Request, resourcePaths []string) ([]resolvedLockTarget, []string, error) {
	seen := make(map[string]struct{}, len(resourcePaths))
	targets := make([]resolvedLockTarget, 0, len(resourcePaths))
	seenLookup := make(map[string]struct{})
	var union []string
	for _, resourcePath := range resourcePaths {
		resourcePath = path.Clean(resourcePath)
		if resourcePath == "." || resourcePath == "/" {
			continue
		}
		if _, ok := seen[resourcePath]; ok {
			continue
		}
		seen[resourcePath] = struct{}{}
		target, err := h.resolveLockTarget(r, resourcePath)
		if err != nil {
			return nil, nil, err
		}
		targets = append(targets, target)
		for _, p := range target.lookupPaths {
			if _, ok := seenLookup[p]; ok {
				continue
			}
			seenLookup[p] = struct{}{}
			union = append(union, p)
		}
	}
	return targets, union, nil
}

// lockAllowsWrite reports whether the write may proceed given the locks that
// could apply to the target: active locks on the resource itself and
// depth-infinity locks on its ancestors block the write unless the request's
// If header submits the token of one of them that the requester holds.
func (h *DavServer) lockAllowsWrite(r *http.Request, target resolvedLockTarget, locks []store.Lock) bool {
	if len(locks) == 0 {
		return true
	}
	now := time.Now()
	ifHeader := h.parseIfHeader(r)
	// RFC 4918 Section 6.4 requires the authenticated principal to match the
	// lock creator as well as the token to be submitted. Token possession alone
	// cannot carry the decision: DAV:lockdiscovery reports a lock to every
	// principal that can read the resource, so on a shared collection the token
	// is not a secret the creator holds.
	user, _ := auth.UserFromContext(r.Context())

	hasActiveLock := false
	targetPath := cleanDAVPath(target.canonicalPath)
	for _, lock := range locks {
		if lock.ExpiresAt.Before(now) {
			continue
		}
		// Ancestor locks only apply if they have depth-infinity.
		if cleanDAVPath(lock.ResourcePath) != targetPath && lock.Depth != "infinity" {
			continue
		}
		hasActiveLock = true
		if user != nil && lock.UserID == user.ID && ifHeader.submitsLockToken(lock.Token) {
			return true
		}
	}

	// If there are active locks but none matched the token, block the write.
	return !hasActiveLock
}

// checkLocks verifies several write targets at once, fetching the union of
// their lock lookup paths in a single query instead of one query per target.
func (h *DavServer) checkLocks(r *http.Request, resourcePaths ...string) (bool, error) {
	if h == nil || h.store == nil || h.store.Locks == nil {
		return true, nil
	}
	targets, union, err := h.resolveLockTargets(r, resourcePaths)
	if err != nil {
		return false, err
	}
	if len(targets) == 0 {
		return true, nil
	}

	locks, err := h.locksForLookupPaths(r.Context(), union)
	if err != nil {
		return false, err
	}
	byPath := make(map[string][]store.Lock, len(locks))
	for i := range locks {
		key := cleanDAVPath(locks[i].ResourcePath)
		byPath[key] = append(byPath[key], locks[i])
	}
	for _, target := range targets {
		var targetLocks []store.Lock
		for _, p := range target.lookupPaths {
			targetLocks = append(targetLocks, byPath[p]...)
		}
		if !h.lockAllowsWrite(r, target, targetLocks) {
			return false, nil
		}
	}
	return true, nil
}

// lockPreconditions captures the lock conditions of a write to resourcePaths
// for the store to check again in the write's transaction. Every precondition
// carries the same tokens: those the If header submits that name an active
// lock the requester holds on one of the targets' lookup paths. A token naming
// no such lock could satisfy nothing the store finds, since a lock created
// later has a token the request could not have known, so the store is not
// handed the rest of a header that may carry many thousands of them.
func (h *DavServer) lockPreconditions(r *http.Request, resourcePaths ...string) ([]store.LockPrecondition, error) {
	if h == nil || h.store == nil || h.store.Locks == nil {
		return nil, nil
	}
	targets, union, err := h.resolveLockTargets(r, resourcePaths)
	if err != nil || len(targets) == 0 {
		return nil, err
	}
	tokens, err := h.submittedOwnLockTokens(r, union)
	if err != nil {
		return nil, err
	}
	preconditions := make([]store.LockPrecondition, 0, len(targets))
	for _, target := range targets {
		preconditions = append(preconditions, store.LockPrecondition{
			ResourcePath: target.canonicalPath,
			LookupPaths:  target.lookupPaths,
			Tokens:       tokens,
		})
	}
	return preconditions, nil
}

// submittedOwnLockTokens lists the tokens of the active locks at lookupPaths
// that the requester holds and r's If header submits.
func (h *DavServer) submittedOwnLockTokens(r *http.Request, lookupPaths []string) ([]string, error) {
	user, ok := auth.UserFromContext(r.Context())
	ifHeader := h.parseIfHeader(r)
	if !ok || len(ifHeader.tokens) == 0 {
		return nil, nil
	}
	locks, err := h.locksForLookupPaths(r.Context(), lookupPaths)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	seen := make(map[string]struct{})
	var tokens []string
	for i := range locks {
		lock := &locks[i]
		if lock.UserID != user.ID || lock.ExpiresAt.Before(now) || !ifHeader.submitsLockToken(lock.Token) {
			continue
		}
		if _, ok := seen[lock.Token]; ok {
			continue
		}
		seen[lock.Token] = struct{}{}
		tokens = append(tokens, lock.Token)
	}
	return tokens, nil
}

// lockedPathsBelow lists, as request paths, the resources below the collection
// at the canonical collectionPath that hold an active lock, members and
// unmapped URLs alike. A request that removes or replaces the collection's
// members removes a lock-null resource with them, so it must satisfy that
// resource's lock as it does a member's (RFC 4918 §9.6.1, §9.9.2, §7.3).
func (h *DavServer) lockedPathsBelow(ctx context.Context, collectionPath string) ([]string, error) {
	if h == nil || h.store == nil || h.store.Locks == nil {
		return nil, nil
	}
	locks, err := h.store.Locks.ListByResourcePrefix(ctx, strings.TrimSuffix(collectionPath, "/")+"/")
	if err != nil {
		return nil, err
	}
	now := time.Now()
	paths := make([]string, 0, len(locks))
	for i := range locks {
		if !locks[i].ExpiresAt.Before(now) {
			paths = append(paths, requestPathForCanonical(locks[i].ResourcePath))
		}
	}
	return paths, nil
}

// writeLockStateError answers a lock check that could not be made: 404 or 409
// for a target whose collection is missing or ambiguous, as LOCK answers such
// a path, and for any other failure 503 while the store is unavailable and
// 500 otherwise.
func writeLockStateError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		http.Error(w, "not found", http.StatusNotFound)
	case errors.Is(err, errAmbiguousAddressBook), errors.Is(err, errAmbiguousCalendar):
		http.Error(w, "ambiguous path", http.StatusConflict)
	default:
		writeServerFailure(w, err, "failed to verify lock state")
	}
}

// writeLockPreconditions is lockPreconditions for a handler: it answers the
// failure and reports false when the preconditions cannot be captured.
func (h *DavServer) writeLockPreconditions(w http.ResponseWriter, r *http.Request, resourcePaths ...string) ([]store.LockPrecondition, bool) {
	preconditions, err := h.lockPreconditions(r, resourcePaths...)
	if err != nil {
		writeLockStateError(w, err)
		return nil, false
	}
	return preconditions, true
}

func (h *DavServer) requireLock(w http.ResponseWriter, r *http.Request, resourcePath, lockedMessage string) bool {
	return h.requireLocks(w, r, lockedMessage, resourcePath)
}

// requireLocks answers a malformed If header with 400 before checking any
// lock: the tokens a lock check needs are read from it.
func (h *DavServer) requireLocks(w http.ResponseWriter, r *http.Request, lockedMessage string, resourcePaths ...string) bool {
	if h.parseIfHeader(r).malformed {
		http.Error(w, errMalformedIfHeader.Error(), http.StatusBadRequest)
		return false
	}
	allowed, err := h.checkLocks(r, resourcePaths...)
	if err != nil {
		writeLockStateError(w, err)
		return false
	}
	if !allowed {
		http.Error(w, lockedMessage, http.StatusLocked)
		return false
	}
	return true
}

func (h *DavServer) rebindCollectionLocks(ctx context.Context, fromPath, toPath string) error {
	if fromPath == "" || toPath == "" || fromPath == toPath {
		return nil
	}
	if h == nil || h.store == nil || h.store.Locks == nil {
		return nil
	}
	defer invalidateDAVRequestState(ctx)
	return h.store.Locks.MoveResourcePath(ctx, fromPath, toPath)
}
