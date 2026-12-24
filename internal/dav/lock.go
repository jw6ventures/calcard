package dav

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

const (
	defaultLockTimeout = time.Hour
	maxLockTimeout     = 7 * 24 * time.Hour
)

// conditionLockTokenMatchesRequestURI is the RFC 4918 precondition for a lock
// token that names no lock covering the Request-URI. The status depends on the
// method, and the two statements in the specification differ: §16 and §9.11.1
// give UNLOCK 409, while §9.10.6 gives a LOCK refresh 412 for the same
// condition. Each call site carries the status its own section names.
const conditionLockTokenMatchesRequestURI = "lock-token-matches-request-uri"

func generateLockToken() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return fmt.Sprintf("opaquelocktoken:%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func parseLockTimeout(header string) time.Duration {
	if header == "" {
		return defaultLockTimeout
	}
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, "Second-") {
			if secs, err := strconv.Atoi(strings.TrimPrefix(part, "Second-")); err == nil && secs > 0 {
				if secs > int(maxLockTimeout/time.Second) {
					return maxLockTimeout
				}
				return time.Duration(secs) * time.Second
			}
		}
		if part == "Infinite" {
			return maxLockTimeout
		}
	}
	return defaultLockTimeout
}

func parseLockDepth(header string) (string, error) {
	depth := strings.ToLower(strings.TrimSpace(header))
	if depth == "" {
		return depthInfinity, nil
	}
	switch depth {
	case "0", depthInfinity:
		return depth, nil
	default:
		return "", errors.New("invalid lock depth")
	}
}

func (h *DavServer) lock(w http.ResponseWriter, r *http.Request) {
	h.logger().Trace("Lock", "LOCK %s", r.URL.Path)
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	cleanPath := path.Clean(r.URL.Path)
	canonicalPath, err := h.canonicalDAVPath(r.Context(), user, cleanPath)
	if err != nil {
		writeResolutionError(w, err, "failed to resolve path")
		return
	}
	depth, err := parseLockDepth(r.Header.Get("Depth"))
	if err != nil {
		http.Error(w, "invalid Depth header", http.StatusBadRequest)
		return
	}
	attempt, ok := h.authorizeLock(w, r, user, cleanPath)
	if !ok {
		return
	}
	timeout := parseLockTimeout(r.Header.Get("Timeout"))

	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		writeBodyReadError(w, err)
		return
	}
	// The target was resolved and authorized before the body was read, so a
	// client that may not lock it is refused before uploading it. The upload
	// may take long enough for another request to rebind the Request-URI --
	// a member taking the exact name of the legacy member it resolved to, a
	// collection taking its segment -- which is refused as a retry finding it
	// rebound is, and to change the target, which is read and authorized
	// again, as PROPPATCH decides its update after the upload.
	//
	// RFC 4918 §9.10.2 makes a LOCK without a body a refresh of the lock its If
	// header names, and one with a body a request for a new lock. A refresh
	// is bound to the URL as its lock's scope covers it (lockScopeStillBound),
	// as a retried refresh is: one of a lock rooted at the member's collection
	// goes on whichever member the URL now reaches, once authorized for it.
	if len(bytes.Trim(body, xmlWhitespace)) == 0 {
		current, ok := h.refreshTargetStillBound(w, r, user, cleanPath, canonicalPath)
		if !ok {
			return
		}
		h.refreshLock(w, r, user, current, timeout, maxResourceStateRetries)
		return
	}
	if !h.lockTargetStillBound(w, r, user, cleanPath, canonicalPath) {
		return
	}
	if attempt, ok = h.authorizeLock(w, r, user, cleanPath); !ok {
		return
	}
	h.createLock(w, r, user, cleanPath, canonicalPath, newLockRequest{depth: depth, timeout: timeout, body: body}, attempt, maxResourceStateRetries)
}

// lockAttempt is what a LOCK reads of its target before it locks it: whether
// it exists, its state and ACL as the request was authorized against them,
// and whether locking it creates a member of its collection.
type lockAttempt struct {
	targetExists  bool
	targetState   *store.DAVResourceState
	aclGuard      *store.ACLGuard
	createsMember bool
}

// authorizeLock reads the LOCK's attempt and checks that user may lock the
// target, answering the request itself when it may not.
func (h *DavServer) authorizeLock(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string) (lockAttempt, bool) {
	targetExists, targetState, err := h.lockTargetState(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve lock target")
		return lockAttempt{}, false
	}
	aclGuard, err := h.aclGuard(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to authorize lock")
		return lockAttempt{}, false
	}
	allowed, err := h.canLockPath(r.Context(), user, cleanPath, targetExists)
	if err != nil {
		writeServerFailure(w, err, "failed to authorize lock")
		return lockAttempt{}, false
	}
	if !allowed {
		_ = writePrivilegeRequirementError(w, h.lockRefusal(r.Context(), user, cleanPath, targetExists))
		return lockAttempt{}, false
	}
	target := parsedDAVTarget(r.Context(), cleanPath)
	if refusedMemberName(w, target) {
		return lockAttempt{}, false
	}
	return lockAttempt{
		targetExists:  targetExists,
		targetState:   targetState,
		aclGuard:      aclGuard,
		createsMember: !targetExists && target.Valid && target.Resource,
	}, true
}

// newLockRequest is a LOCK asking for a new lock: its Depth, timeout, and the
// lockinfo body. The store starts the timeout when it records the lock, which
// may be well after the request arrived when it waited for the lock's path.
type newLockRequest struct {
	depth   string
	timeout time.Duration
	body    []byte
}

// createLock answers a LOCK with a body over attempt. When a lock the If
// header held through is withdrawn before the new lock is created, the target
// is read and authorized again and the preconditions evaluated against it,
// while retries remain.
func (h *DavServer) createLock(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath, canonicalPath string, req newLockRequest, attempt lockAttempt, retries int) {
	held, ok := h.requireRequestWritePreconditions(w, r)
	if !ok {
		return
	}

	info, scope, ok := readLockInfo(w, req.body)
	if !ok {
		return
	}
	// Some clients resend the lockinfo body when they refresh. As a leniency
	// RFC 4918 does not ask for, a LOCK with a body that submits the
	// requester's own lock rooted at the Request-URI, and whose lockinfo asks
	// for that lock's scope, refreshes it rather than conflicting with it. The
	// scope is all the lockinfo can differ in: the type is write for every
	// lock, an owner is not something a refresh changes, and §9.10.2 has a
	// refresh ignore the Depth header. Any other LOCK with a body asks for a
	// new lock, and the tokens it submits are for locks it has to get past,
	// such as its collection's when it creates a member.
	own, err := h.ownLockRootedAt(r, user, canonicalPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve lock token")
		return
	}
	if own != nil && own.LockScope == scope {
		preconditions, ok := h.requireRequestURIBinding(w, r, cleanPath, canonicalPath, own.ResourcePath, held.require(nil))
		if !ok {
			return
		}
		if h.writeLockRefresh(w, r, own, req.timeout, preconditions) {
			h.retryCreateLock(w, r, user, cleanPath, canonicalPath, req, retries)
		}
		return
	}

	token := generateLockToken()
	newLock := store.Lock{
		Token:          token,
		ResourcePath:   canonicalPath,
		UserID:         user.ID,
		LockScope:      scope,
		LockType:       "write",
		Depth:          req.depth,
		OwnerInfo:      ownerInfoText(info.Owner),
		TimeoutSeconds: int(req.timeout / time.Second),

		ExpectedTargetExists: &attempt.targetExists,
	}
	if err := h.populateLockExpectation(r.Context(), user, cleanPath, attempt.targetState, &newLock); err != nil {
		writeServerFailure(w, err, "failed to resolve lock target state")
		return
	}
	// RFC 4918 §9.10.4 has a LOCK of an unmapped URL create the resource, which
	// changes its collection's membership and so needs the collection's lock
	// (§7.5), held by this principal (§6.4), as a PUT creating it does. The
	// store re-checks the collection's locks as it creates this one.
	lockPreconditions := held.require(nil)
	if attempt.createsMember {
		if !h.requireLock(w, r, path.Dir(cleanPath)) {
			return
		}
		if lockPreconditions, ok = h.requireLockPreconditions(w, r, held, path.Dir(cleanPath)); !ok {
			return
		}
	}
	if lockPreconditions, ok = h.requireRequestURIBinding(w, r, cleanPath, canonicalPath, canonicalPath, lockPreconditions); !ok {
		return
	}

	defer invalidateDAVRequestState(r.Context())
	created, err := h.store.CreateLockAndState(r.Context(), newLock, attempt.aclGuard, lockPreconditions)
	if err != nil {
		// The store refuses the lock, ErrResourceStateChanged, once the state
		// it was decided on is gone: a lock token the If header held through,
		// the ACL or the target's state, or the Request-URI's binding. The
		// LOCK is decided again from the state as it now stands.
		if errors.Is(err, store.ErrResourceStateChanged) {
			h.retryCreateLock(w, r, user, cleanPath, canonicalPath, req, retries)
			return
		}
		if errors.Is(err, store.ErrLockConflict) {
			http.Error(w, "resource is already locked", http.StatusLocked)
			return
		}
		if errors.Is(err, store.ErrLockLimit) {
			writeInsufficientStorage(w)
			return
		}
		writeServerFailure(w, err, "failed to create lock")
		return
	}
	status := http.StatusOK
	if !attempt.targetExists && created.ResourcePath == canonicalPath {
		status = http.StatusCreated
	}

	w.Header().Set("Lock-Token", "<"+token+">")
	writeLockResponse(w, created, status)
}

// retryCreateLock answers a LOCK with a body again, from its target as it now
// stands, after the store refused the lock because the state it was decided
// on changed, or the lock it refreshes moved, while retries remain.
func (h *DavServer) retryCreateLock(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath, canonicalPath string, req newLockRequest, retries int) {
	if retries <= 0 {
		http.Error(w, "resource changed while locking; retry the request", http.StatusConflict)
		return
	}
	if !h.lockTargetStillBound(w, r, user, cleanPath, canonicalPath) {
		return
	}
	next, ok := h.authorizeLock(w, r, user, cleanPath)
	if !ok {
		return
	}
	h.createLock(w, r, user, cleanPath, canonicalPath, req, next, retries-1)
}

// lockTargetStillBound drops what the retried LOCK or UNLOCK has read and
// resolved, resolves cleanPath, its Request-URI, again and reports whether it
// still names canonicalPath, the resource the request was first decided for.
// A retry whose URL has since been bound to another collection, by a rename,
// a new collection taking the name or the pending name being created, or to
// another member, as when a member taking the URL's exact name displaces the
// legacy member it resolved to, would act on one resource on the
// authorization of another, so it is refused: with 409, as PUT and COPY/MOVE
// retries are, when the URL names another resource, and as the resolution
// failure maps it (writeResolutionError), 404 for a collection segment that
// names no collection any more, when it names none. On false it has answered
// the request.
func (h *DavServer) lockTargetStillBound(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath, canonicalPath string) bool {
	current, ok := h.resolveRetriedLockTarget(w, r, user, cleanPath)
	if ok && current != canonicalPath {
		http.Error(w, "resource changed; retry the request", http.StatusConflict)
		return false
	}
	return ok
}

// lockScopeStillBound is lockTargetStillBound for a refresh or a retried
// UNLOCK of the lock rooted at lockRoot, and returns the canonical path the
// Request-URI now names. A lock rooted at the collection of the member
// canonicalPath names covers the URL by that collection, whichever member the
// URL reaches, so the request only needs the URL still to name a member of
// it: a member taking the URL from another, or one removed, leaves it within
// the lock's scope as it would for a request sent afterwards. Any other lock
// -- rooted at the resource itself, or at an ancestor above its collection,
// whose scope a collection segment rebinding to another collection would not
// leave -- needs the URL still to name that resource.
func (h *DavServer) lockScopeStillBound(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath, canonicalPath, lockRoot string) (string, bool) {
	if !sameLockRoot(lockRoot, path.Dir(canonicalPath)) || !parsedDAVTarget(r.Context(), cleanPath).Resource {
		return canonicalPath, h.lockTargetStillBound(w, r, user, cleanPath, canonicalPath)
	}
	current, ok := h.resolveRetriedLockTarget(w, r, user, cleanPath)
	if ok && path.Dir(current) != path.Dir(canonicalPath) {
		http.Error(w, "resource changed; retry the request", http.StatusConflict)
		return "", false
	}
	return current, ok
}

// refreshTargetStillBound is refreshScopeStillAuthorized for a refresh's
// first look at its Request-URI after the upload, scoped by the lock its If
// header names when that is the requester's own lock and its scope covers
// canonicalPath. For any other token the URL must still name canonicalPath
// exactly, and refreshLock answers for the token.
func (h *DavServer) refreshTargetStillBound(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath, canonicalPath string) (string, bool) {
	lockRoot := canonicalPath
	if token := h.parseIfHeader(r).firstLockToken(); token != "" {
		existing, err := h.store.Locks.GetByToken(r.Context(), token)
		if err != nil {
			writeServerFailure(w, err, "failed to resolve lock token")
			return "", false
		}
		if existing != nil && existing.UserID == user.ID && lockScopeIncludes(existing, canonicalPath) {
			lockRoot = existing.ResourcePath
		}
	}
	return h.refreshScopeStillAuthorized(w, r, user, cleanPath, canonicalPath, lockRoot)
}

// refreshScopeStillAuthorized is lockScopeStillBound for a refresh. The
// refresh was authorized for canonicalPath; when the URL now names another
// member within the lock's scope, user is authorized again to lock that
// member, as a new lock is after its upload, so a lock is not refreshed
// through a resource the requester may not lock. On false it has answered
// the request.
func (h *DavServer) refreshScopeStillAuthorized(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath, canonicalPath, lockRoot string) (string, bool) {
	current, ok := h.lockScopeStillBound(w, r, user, cleanPath, canonicalPath, lockRoot)
	if !ok || current == canonicalPath {
		return current, ok
	}
	_, ok = h.authorizeLock(w, r, user, cleanPath)
	return current, ok
}

// resolveRetriedLockTarget drops what a retried LOCK or UNLOCK has read and
// resolved and returns the canonical path cleanPath, its Request-URI, now
// names. On false it has answered the request.
func (h *DavServer) resolveRetriedLockTarget(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string) (string, bool) {
	if err := h.invalidateRequestResolution(r); err != nil {
		writeServerFailure(w, err, "failed to resolve resource")
		return "", false
	}
	current, err := h.canonicalDAVPath(r.Context(), user, cleanPath)
	if err != nil {
		writeResolutionError(w, err, "failed to resolve path")
		return "", false
	}
	return current, true
}

// requireRequestURIBinding appends to preconditions the requirement that
// cleanPath, the Request-URI, still names the resource at canonicalPath, the
// one the request was decided for, when the store acts on the lock rooted at
// lockRoot (store.URLBinding): a collection segment that names a calendar or
// address book by name or slug still names the same one, and, unless the lock
// is rooted at the member's collection, a member segment with a legacy
// reading still reaches the same member. A lock rooted at the member's
// collection covers the URL by that collection alone, whichever member it
// reaches (lockScopeStillBound); a member the If header list relies on is
// bound by that list's own requirement (heldIfList), whatever the lock's
// scope. The store checks it under the segment's naming locks and the
// member's collection's path lock, which the writes rebinding the URL hold
// exclusively, and fails a rebound URL with store.ErrLockTokenWithdrawn, on
// which the request is decided again. A URL nothing could rebind needs no
// requirement. On false it has answered the request.
func (h *DavServer) requireRequestURIBinding(w http.ResponseWriter, r *http.Request, cleanPath, canonicalPath, lockRoot string, preconditions []store.LockPrecondition) ([]store.LockPrecondition, bool) {
	evaluator := ifHeaderEvaluator{h: h, r: r}
	reliance := reliesOnNoMember
	if !sameLockRoot(lockRoot, path.Dir(canonicalPath)) {
		reliance = reliesOnMember
	}
	binding, _, err := evaluator.bindingOf(parsedDAVTarget(r.Context(), cleanPath), ifResourceState{canonicalPath: canonicalPath}, reliance)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource")
		return nil, false
	}
	if binding == nil {
		return preconditions, true
	}
	return heldIfList{canonicalPath: canonicalPath, binding: binding}.require(preconditions), true
}

// readLockInfo decodes a LOCK body (RFC 4918 §9.10.1) and answers 400 for one
// that is not a write lock of exclusive or shared scope, and 413 for one whose
// DAV:owner is longer than a lock stores.
func readLockInfo(w http.ResponseWriter, body []byte) (info lockInfo, scope string, ok bool) {
	if err := safeUnmarshalXML(body, &info); err != nil {
		http.Error(w, "invalid lock request", http.StatusBadRequest)
		return info, "", false
	}
	if info.LockType.Write == nil || (info.LockScope.Exclusive == nil && info.LockScope.Shared == nil) {
		http.Error(w, "invalid lock request", http.StatusBadRequest)
		return info, "", false
	}
	if xml.EscapeText(&budgetCounter{limit: maxLockOwnerOctets}, []byte(ownerInfoText(info.Owner))) != nil {
		http.Error(w, "lock owner too long", http.StatusRequestEntityTooLarge)
		return info, "", false
	}
	scope = "exclusive"
	if info.LockScope.Shared != nil {
		scope = "shared"
	}
	return info, scope, true
}

// ownerInfoText is what a lock records for DAV:owner: the href when one is
// given, else the text.
func ownerInfoText(owner *lockOwner) string {
	if owner == nil {
		return ""
	}
	if owner.Href != "" {
		return owner.Href
	}
	return owner.Text
}

// refreshLock answers a LOCK without a body: RFC 4918 §9.10.2 makes it a
// refresh of the one lock its If header submits, sent to a resource within
// that lock's scope. When a lock the If header held through is withdrawn
// before the refresh, or the refreshed lock moved to another resource, the
// refresh is decided again from the locks as they then stand, while retries
// remain.
func (h *DavServer) refreshLock(w http.ResponseWriter, r *http.Request, user *store.User, canonicalPath string, timeout time.Duration, retries int) {
	token := h.parseIfHeader(r).firstLockToken()
	if token == "" {
		http.Error(w, "a LOCK without a body refreshes a lock, and its If header names no lock token", http.StatusBadRequest)
		return
	}
	existing, err := h.store.Locks.GetByToken(r.Context(), token)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve lock token")
		return
	}
	if existing == nil {
		// §9.10.6 gives a refresh whose token names no lock the same
		// precondition as one out of scope, at 412.
		writeDAVError(w, http.StatusPreconditionFailed, conditionLockTokenMatchesRequestURI)
		return
	}
	if existing.UserID != user.ID {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if !lockScopeIncludes(existing, canonicalPath) {
		writeDAVError(w, http.StatusPreconditionFailed, conditionLockTokenMatchesRequestURI)
		return
	}
	held, ok := h.requireRequestWritePreconditions(w, r)
	if !ok {
		return
	}
	preconditions, ok := h.requireRequestURIBinding(w, r, path.Clean(r.URL.Path), canonicalPath, existing.ResourcePath, held.require(nil))
	if !ok {
		return
	}
	if !h.writeLockRefresh(w, r, existing, timeout, preconditions) {
		return
	}
	if retries <= 0 {
		http.Error(w, "locks changed while refreshing; retry the request", http.StatusConflict)
		return
	}
	current, ok := h.refreshScopeStillAuthorized(w, r, user, path.Clean(r.URL.Path), canonicalPath, existing.ResourcePath)
	if !ok {
		return
	}
	h.refreshLock(w, r, user, current, timeout, retries-1)
}

// writeLockRefresh refreshes lock, once lockPreconditions hold -- the lock
// tokens of the If header list the refresh's preconditions held through still
// name active locks and the Request-URI still names the resource the refresh
// was decided for -- and answers with it, its lockroot still the lock's own
// root. The store grants timeout from the moment it refreshes the lock, which
// may be well after the request arrived when it waited for the lock's path. A
// lock an UNLOCK or its expiry removed after it was found names no lock by
// the time it is refreshed, which §9.10.6 answers as for a token out of
// scope. It reports, without answering, that a precondition failed, or that
// the lock moved from the root the refresh was authorized against, on which
// the caller decides the request again: the Request-URI may name another
// resource, and the lock's new root may no longer hold it in its scope.
func (h *DavServer) writeLockRefresh(w http.ResponseWriter, r *http.Request, lock *store.Lock, timeout time.Duration, lockPreconditions []store.LockPrecondition) (changed bool) {
	refreshed, err := h.store.RefreshLockAndState(r.Context(), lock.Token, lock.ResourcePath, int(timeout/time.Second), lockPreconditions)
	invalidateDAVRequestState(r.Context())
	switch {
	case errors.Is(err, store.ErrResourceStateChanged):
		return true
	case errors.Is(err, store.ErrNotFound):
		writeDAVError(w, http.StatusPreconditionFailed, conditionLockTokenMatchesRequestURI)
	case err != nil:
		writeServerFailure(w, err, "failed to refresh lock")
	default:
		writeLockResponse(w, refreshed, http.StatusOK)
	}
	return false
}

// lockScopeIncludes reports whether the resource at canonicalPath is within
// lock's scope: the lock's root and, for a depth-infinity lock, every
// resource below it (RFC 4918 §6.1, §7.4).
func lockScopeIncludes(lock *store.Lock, canonicalPath string) bool {
	if sameLockRoot(lock.ResourcePath, canonicalPath) {
		return true
	}
	root := strings.TrimSuffix(cleanDAVPath(lock.ResourcePath), "/")
	return lock.Depth == depthInfinity && strings.HasPrefix(cleanDAVPath(canonicalPath), root+"/")
}

// ownLockRootedAt returns an active lock of user's rooted at canonicalPath
// whose token r's If header submits, or nil. It reads the locks at
// canonicalPath and its ancestors in one query however many tokens the header
// carries.
func (h *DavServer) ownLockRootedAt(r *http.Request, user *store.User, canonicalPath string) (*store.Lock, error) {
	locks, err := h.locksForLookupPaths(r.Context(), lockLookupPaths(canonicalPath))
	if err != nil {
		return nil, err
	}
	ifHeader := h.parseIfHeader(r)
	for i := range locks {
		lock := &locks[i]
		if lock.UserID != user.ID || !sameLockRoot(lock.ResourcePath, canonicalPath) {
			continue
		}
		if ifHeader.submitsLockToken(lock.Token) {
			return lock, nil
		}
	}
	return nil, nil
}

// populateLockExpectation records on lock the collection cleanPath is in and,
// for an object resource, resourceState: the state lockTargetState read when
// deciding the target's existence, so the lock is created only if that state
// still holds. It records too the member name that would take the Request-URI
// from the resource it resolved to once a member had it (resolveMemberName):
// the URL's own name, when it resolved to a legacy member stored under
// another, or its legacy name, when it names an absent member.
func (h *DavServer) populateLockExpectation(ctx context.Context, user *store.User, cleanPath string, resourceState *store.DAVResourceState, lock *store.Lock) error {
	if h.store == nil || lock == nil {
		return nil
	}
	target := parsedDAVTarget(ctx, cleanPath)
	if !target.Valid || target.CollectionSegment == "" {
		return nil
	}
	switch target.Domain {
	case davPathCalendar:
		calendarID, ok, err := h.resolveCalendarID(ctx, user, target.CollectionSegment)
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if err != nil || !ok || calendarID == birthdayCalendarID {
			return err
		}
		if _, err := h.getCalendar(ctx, calendarID); err != nil {
			return err
		}
		lock.ExpectedCollection = store.CollectionKindCalendar
		lock.ExpectedCollectionID = calendarID
		if target.Resource {
			lock.ExpectedResourceState = resourceState
		}
	case davPathAddressBook:
		addressBookID, ok, err := h.resolveAddressBookID(ctx, user, target.CollectionSegment)
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if err != nil || !ok {
			return err
		}
		if _, err := h.getAddressBook(ctx, addressBookID); err != nil {
			return err
		}
		lock.ExpectedCollection = store.CollectionKindAddressBook
		lock.ExpectedCollectionID = addressBookID
		if target.Resource {
			lock.ExpectedResourceState = resourceState
		}
	}
	if lock.ExpectedCollection != "" && target.Resource {
		own := memberNameFromSegment(target.MemberSegment, target.Domain)
		legacy := legacyMemberName(target.MemberSegment)
		switch {
		case own != target.ResourceName:
			lock.ExpectedAbsentMember = own
		case resourceState != nil && !resourceState.Exists && legacy != "" && legacy != own && addressableMemberName(legacy):
			lock.ExpectedAbsentMember = legacy
		}
	}
	return nil
}

type lockResponseProp struct {
	XMLName       xml.Name           `xml:"d:prop"`
	XmlnsD        string             `xml:"xmlns:d,attr"`
	LockDiscovery *lockDiscoveryProp `xml:"d:lockdiscovery,omitempty"`
}

func writeLockResponse(w http.ResponseWriter, lock *store.Lock, status int) {
	resp := lockResponseProp{
		XmlnsD:        "DAV:",
		LockDiscovery: &lockDiscoveryProp{ActiveLocks: []activeLock{activeLockFromStoreLock(lock, true)}},
	}

	startXML(w, status)
	_ = xml.NewEncoder(w).Encode(resp)
}

// unlock answers an UNLOCK (RFC 4918 §9.11).
func (h *DavServer) unlock(w http.ResponseWriter, r *http.Request) {
	h.logger().Trace("Unlock", "UNLOCK %s", r.URL.Path)
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	tokenHeader := r.Header.Get("Lock-Token")
	if tokenHeader == "" {
		http.Error(w, "missing Lock-Token header", http.StatusBadRequest)
		return
	}

	token := strings.TrimPrefix(strings.TrimSuffix(tokenHeader, ">"), "<")
	cleanPath := path.Clean(r.URL.Path)
	canonicalPath, err := h.canonicalDAVPath(r.Context(), user, cleanPath)
	if err != nil {
		writeResolutionError(w, err, "failed to resolve path")
		return
	}
	h.unlockWithRetry(w, r, user, token, cleanPath, canonicalPath, maxResourceStateRetries)
}

// unlockWithRetry removes the lock token names through the Request-URI
// cleanPath, resolved to canonicalPath. When a lock its If header held
// through is withdrawn before the lock is removed, or the lock moved from the
// root the UNLOCK was authorized against, the request is decided again from
// the state as it then stands, while retries remain and the Request-URI still
// names canonicalPath.
func (h *DavServer) unlockWithRetry(w http.ResponseWriter, r *http.Request, user *store.User, token, cleanPath, canonicalPath string, retries int) {
	lock, err := h.store.Locks.GetByToken(r.Context(), token)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve lock token")
		return
	}
	if lock == nil {
		writeDAVError(w, http.StatusConflict, conditionLockTokenMatchesRequestURI)
		return
	}
	// RFC 4918 §9.11: the Request-URI identifies a resource within the scope
	// of the lock, not necessarily its root.
	if !lockScopeIncludes(lock, canonicalPath) {
		writeDAVError(w, http.StatusConflict, conditionLockTokenMatchesRequestURI)
		return
	}

	// Another principal's lock is removed by the DAV:unlock privilege on the
	// resource the lock is on, its root, wherever in its scope the request is
	// sent.
	if lock.UserID != user.ID {
		lockRoot := cleanDAVPath(lock.ResourcePath)
		if h.store == nil || h.store.ACLEntries == nil {
			writeNeedPrivileges(w, lockRoot, "unlock")
			return
		}
		if err := h.requireACLPrivilege(r.Context(), user, requestPathForCanonical(lockRoot), "unlock"); err != nil {
			_ = writePrivilegeRequirementError(w, requirePrivilegeAt(err, lockRoot, "unlock"))
			return
		}
	}

	held, ok := h.requireRequestWritePreconditions(w, r)
	if !ok {
		return
	}
	preconditions, ok := h.requireRequestURIBinding(w, r, cleanPath, canonicalPath, lock.ResourcePath, held.require(nil))
	if !ok {
		return
	}
	err = h.store.DeleteLockAndState(r.Context(), token, lock.ResourcePath, preconditions)
	invalidateDAVRequestState(r.Context())
	switch {
	case errors.Is(err, store.ErrResourceStateChanged) && retries > 0:
		if current, ok := h.lockScopeStillBound(w, r, user, cleanPath, canonicalPath, lock.ResourcePath); ok {
			h.unlockWithRetry(w, r, user, token, cleanPath, current, retries-1)
		}
	case errors.Is(err, store.ErrResourceStateChanged):
		http.Error(w, "locks changed while unlocking; retry the request", http.StatusConflict)
	case errors.Is(err, store.ErrNotFound):
		// A concurrent UNLOCK removed the lock, or it expired, after it was
		// found here; this one removed nothing, and §9.11.1 answers a token
		// naming no lock 409.
		writeDAVError(w, http.StatusConflict, conditionLockTokenMatchesRequestURI)
	case err != nil:
		writeServerFailure(w, err, "failed to unlock")
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}
