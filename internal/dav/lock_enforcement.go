package dav

import (
	"context"
	"fmt"
	"net/http"
	"path"
	"strings"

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
	var resources, lookups orderedSet
	targets := make([]resolvedLockTarget, 0, len(resourcePaths))
	for _, resourcePath := range resourcePaths {
		resourcePath = path.Clean(resourcePath)
		if resourcePath == "." || resourcePath == "/" || !resources.add(resourcePath) {
			continue
		}
		target, err := h.resolveLockTarget(r, resourcePath)
		if err != nil {
			return nil, nil, err
		}
		targets = append(targets, target)
		for _, p := range target.lookupPaths {
			lookups.add(p)
		}
	}
	return targets, lookups.items, nil
}

// writeLockDecider decides whether the locks that could apply to each write
// target of one request let it write there: active locks on the resource
// itself and depth-infinity locks on its ancestors block the write unless the
// request's If header submits the token of one of them that the requester
// holds. Every lock it is given is active: the lock repository judges expiry
// by the clock that set it (PostgreSQL's), and this process's clock, which may
// run ahead of that one, must not drop a lock just granted. The locks on an
// ancestor bind every member below it alike, so they are weighed once for all
// of a request's targets: a collection with many shared locks costs its
// members no more than one.
type writeLockDecider struct {
	byPath   map[string][]store.Lock
	ifHeader *ifHeaderState
	user     *store.User
	// ancestors is how the locks on each ancestor path bear on the request.
	ancestors map[string]writeLockDecision
	// examined counts the locks weighed against the request.
	examined int
}

// writeLockDecision is how locks bear on a write: whether any of them binds
// it, and whether the request may write through one that does.
type writeLockDecision struct {
	binds, allowed bool
}

func (h *DavServer) newWriteLockDecider(r *http.Request, locks []store.Lock) *writeLockDecider {
	// RFC 4918 Section 6.4 requires the authenticated principal to match the
	// lock creator as well as the token to be submitted. Token possession alone
	// cannot carry the decision: DAV:lockdiscovery reports a lock to every
	// principal that can read the resource, so on a shared collection the token
	// is not a secret the creator holds.
	user, _ := auth.UserFromContext(r.Context())
	d := &writeLockDecider{
		byPath:    make(map[string][]store.Lock, len(locks)),
		ifHeader:  h.parseIfHeader(r),
		user:      user,
		ancestors: make(map[string]writeLockDecision),
	}
	for i := range locks {
		key := cleanDAVPath(locks[i].ResourcePath)
		d.byPath[key] = append(d.byPath[key], locks[i])
	}
	return d
}

// allows reports whether the request may write target.
func (d *writeLockDecider) allows(target resolvedLockTarget) bool {
	targetPath := cleanDAVPath(target.canonicalPath)
	binds := false
	for _, lookupPath := range target.lookupPaths {
		locks := d.byPath[lookupPath]
		if len(locks) == 0 {
			continue
		}
		var decision writeLockDecision
		if lookupPath == targetPath {
			decision = d.decide(locks, false)
		} else if cached, ok := d.ancestors[lookupPath]; ok {
			decision = cached
		} else {
			decision = d.decide(locks, true)
			d.ancestors[lookupPath] = decision
		}
		if decision.allowed {
			return true
		}
		binds = binds || decision.binds
	}
	return !binds
}

// decide weighs locks against the request; on an ancestor, infinityOnly, only
// a depth-infinity lock binds.
func (d *writeLockDecider) decide(locks []store.Lock, infinityOnly bool) writeLockDecision {
	var decision writeLockDecision
	for i := range locks {
		d.examined++
		lock := &locks[i]
		if infinityOnly && lock.Depth != depthInfinity {
			continue
		}
		decision.binds = true
		if d.user != nil && lock.UserID == d.user.ID && d.ifHeader.submitsLockToken(lock.Token) {
			decision.allowed = true
			break
		}
	}
	return decision
}

// checkLocks verifies several write targets at once, fetching the union of
// their lock lookup paths in a single query instead of one query per target.
func (h *DavServer) checkLocks(r *http.Request, resourcePaths ...string) (bool, error) {
	if h.store == nil || h.store.Locks == nil {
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
	decider := h.newWriteLockDecider(r, locks)
	for _, target := range targets {
		if !decider.allows(target) {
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
	if h.store == nil || h.store.Locks == nil {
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
	var tokens orderedSet
	for i := range locks {
		lock := &locks[i]
		if lock.UserID != user.ID || !ifHeader.submitsLockToken(lock.Token) {
			continue
		}
		tokens.add(lock.Token)
	}
	return tokens.items, nil
}

// lockedPathsBelow lists, as request paths, the resources below the collection
// at the canonical collectionPath that hold an active lock, members and
// unmapped URLs alike. A request that removes or replaces the collection's
// members removes a lock-null resource with them, so it must satisfy that
// resource's lock as it does a member's (RFC 4918 §9.6.1, §9.9.2, §7.3).
func (h *DavServer) lockedPathsBelow(ctx context.Context, collectionPath string) ([]string, error) {
	if h.store == nil || h.store.Locks == nil {
		return nil, nil
	}
	locks, err := h.store.Locks.ListByResourcePrefix(ctx, strings.TrimSuffix(collectionPath, "/")+"/")
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0, len(locks))
	for i := range locks {
		paths = append(paths, requestPathForCanonical(locks[i].ResourcePath))
	}
	return paths, nil
}

// requireLockPreconditions is lockPreconditions for a handler, with the
// requirement of held, the If header list the request's preconditions held
// through: it answers the failure and reports false when the preconditions
// cannot be captured.
func (h *DavServer) requireLockPreconditions(w http.ResponseWriter, r *http.Request, held heldIfList, resourcePaths ...string) ([]store.LockPrecondition, bool) {
	preconditions, err := h.lockPreconditions(r, resourcePaths...)
	if err != nil {
		writeResolutionError(w, err, "failed to verify lock state")
		return nil, false
	}
	return held.require(preconditions), true
}

func (h *DavServer) requireLock(w http.ResponseWriter, r *http.Request, resourcePath string) bool {
	return h.requireLocks(w, r, resourceLockedMessage, resourcePath)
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
		writeResolutionError(w, err, "failed to verify lock state")
		return false
	}
	if !allowed {
		http.Error(w, lockedMessage, http.StatusLocked)
		return false
	}
	return true
}
