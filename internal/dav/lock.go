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
	defaultLockTimeout = 3600      // 1 hour
	maxLockTimeout     = 86400 * 7 // 1 week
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

func parseLockTimeout(header string) int {
	if header == "" {
		return defaultLockTimeout
	}
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, "Second-") {
			if secs, err := strconv.Atoi(strings.TrimPrefix(part, "Second-")); err == nil && secs > 0 {
				if secs > maxLockTimeout {
					return maxLockTimeout
				}
				return secs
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
		return "infinity", nil
	}
	switch depth {
	case "0", "infinity":
		return depth, nil
	default:
		return "", fmt.Errorf("invalid lock depth")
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
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if errors.Is(err, errAmbiguousAddressBook) || errors.Is(err, errAmbiguousCalendar) {
			http.Error(w, "ambiguous path", http.StatusConflict)
			return
		}
		writeServerFailure(w, err, "failed to resolve path")
		return
	}
	depth, err := parseLockDepth(r.Header.Get("Depth"))
	if err != nil {
		http.Error(w, "invalid Depth header", http.StatusBadRequest)
		return
	}
	targetExists, targetState, err := h.lockTargetState(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve lock target")
		return
	}
	aclGuard, err := h.aclGuard(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to authorize lock")
		return
	}
	allowed, err := h.canLockPath(r.Context(), user, cleanPath, targetExists)
	if err != nil {
		writeServerFailure(w, err, "failed to authorize lock")
		return
	}
	if !allowed {
		_ = writePrivilegeRequirementError(w, h.lockRefusal(r.Context(), user, cleanPath, targetExists))
		return
	}
	target := parsedDAVTarget(r.Context(), cleanPath)
	if refusedMemberName(w, target) {
		return
	}
	createsMember := !targetExists && target.Valid && target.Resource
	timeout := parseLockTimeout(r.Header.Get("Timeout"))
	expiresAt := time.Now().Add(time.Duration(timeout) * time.Second)

	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		writeBodyReadError(w, err)
		return
	}
	// RFC 4918 §9.10.2 makes a LOCK without a body a refresh of the lock its If
	// header names, and one with a body a request for a new lock.
	if len(bytes.Trim(body, xmlWhitespace)) == 0 {
		h.refreshLock(w, r, user, canonicalPath, timeout, expiresAt)
		return
	}
	if !h.requireRequestPreconditions(w, r) {
		return
	}

	var info lockInfo
	if err := safeUnmarshalXML(body, &info); err != nil {
		http.Error(w, "invalid lock request", http.StatusBadRequest)
		return
	}
	if info.LockType.Write == nil || (info.LockScope.Exclusive == nil && info.LockScope.Shared == nil) {
		http.Error(w, "invalid lock request", http.StatusBadRequest)
		return
	}

	scope := "exclusive"
	if info.LockScope.Shared != nil {
		scope = "shared"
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
		h.writeLockRefresh(w, r, own.Token, timeout, expiresAt)
		return
	}

	lockType := "write"

	ownerInfo := ""
	if info.Owner != nil {
		if info.Owner.Href != "" {
			ownerInfo = info.Owner.Href
		} else {
			ownerInfo = info.Owner.Text
		}
	}

	token := generateLockToken()
	newLock := store.Lock{
		Token:          token,
		ResourcePath:   canonicalPath,
		UserID:         user.ID,
		LockScope:      scope,
		LockType:       lockType,
		Depth:          depth,
		OwnerInfo:      ownerInfo,
		TimeoutSeconds: timeout,
		ExpiresAt:      expiresAt,
	}
	expectedExists := targetExists
	newLock.ExpectedTargetExists = &expectedExists
	if err := h.populateLockExpectation(r.Context(), user, cleanPath, targetState, &newLock); err != nil {
		writeServerFailure(w, err, "failed to resolve lock target state")
		return
	}
	// RFC 4918 §9.10.4 has a LOCK of an unmapped URL create the resource, which
	// changes its collection's membership and so needs the collection's lock
	// (§7.5), held by this principal (§6.4), as a PUT creating it does. The
	// store re-checks the collection's locks as it creates this one.
	var membershipPreconditions []store.LockPrecondition
	if createsMember {
		if !h.requireLock(w, r, path.Dir(cleanPath), "resource is locked") {
			return
		}
		if membershipPreconditions, ok = h.writeLockPreconditions(w, r, path.Dir(cleanPath)); !ok {
			return
		}
	}

	status := http.StatusOK
	if !targetExists {
		status = http.StatusCreated
	}

	defer invalidateDAVRequestState(r.Context())
	created, err := h.store.CreateLockAndState(r.Context(), newLock, aclGuard, membershipPreconditions)
	if err != nil {
		if errors.Is(err, store.ErrLockConflict) {
			http.Error(w, "resource is already locked", http.StatusLocked)
			return
		}
		if errors.Is(err, store.ErrResourceStateChanged) {
			http.Error(w, "resource state changed", http.StatusPreconditionFailed)
			return
		}
		writeServerFailure(w, err, "failed to create lock")
		return
	}
	if created.ResourcePath != canonicalPath {
		status = http.StatusOK
	}

	w.Header().Set("Lock-Token", "<"+token+">")
	writeLockResponse(w, created, status)
}

// refreshLock answers a LOCK without a body: RFC 4918 §9.10.2 makes it a
// refresh of the one lock its If header submits, sent to a resource within
// that lock's scope.
func (h *DavServer) refreshLock(w http.ResponseWriter, r *http.Request, user *store.User, canonicalPath string, timeout int, expiresAt time.Time) {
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
	if existing == nil || existing.ExpiresAt.Before(time.Now()) {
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
	if !h.requireRequestPreconditions(w, r) {
		return
	}
	h.writeLockRefresh(w, r, token, timeout, expiresAt)
}

// writeLockRefresh refreshes the lock token names and answers with it, its
// lockroot still the lock's own root. A lock an UNLOCK or its expiry removed
// after it was found names no lock by the time it is refreshed, which §9.10.6
// answers as for a token out of scope.
func (h *DavServer) writeLockRefresh(w http.ResponseWriter, r *http.Request, token string, timeout int, expiresAt time.Time) {
	defer invalidateDAVRequestState(r.Context())
	refreshed, err := h.store.Locks.Refresh(r.Context(), token, timeout, expiresAt)
	if errors.Is(err, store.ErrNotFound) {
		writeDAVError(w, http.StatusPreconditionFailed, conditionLockTokenMatchesRequestURI)
		return
	}
	if err != nil {
		writeServerFailure(w, err, "failed to refresh lock")
		return
	}
	writeLockResponse(w, refreshed, http.StatusOK)
}

// lockScopeIncludes reports whether the resource at canonicalPath is within
// lock's scope: the lock's root and, for a depth-infinity lock, every
// resource below it (RFC 4918 §6.1, §7.4).
func lockScopeIncludes(lock *store.Lock, canonicalPath string) bool {
	if sameLockRoot(lock.ResourcePath, canonicalPath) {
		return true
	}
	root := strings.TrimSuffix(cleanDAVPath(lock.ResourcePath), "/")
	return lock.Depth == "infinity" && strings.HasPrefix(cleanDAVPath(canonicalPath), root+"/")
}

// ownLockRootedAt returns an unexpired lock of user's rooted at canonicalPath
// whose token r's If header submits, or nil. It reads the locks at
// canonicalPath and its ancestors in one query however many tokens the header
// carries.
func (h *DavServer) ownLockRootedAt(r *http.Request, user *store.User, canonicalPath string) (*store.Lock, error) {
	locks, err := h.locksForLookupPaths(r.Context(), lockLookupPaths(canonicalPath))
	if err != nil {
		return nil, err
	}
	ifHeader := h.parseIfHeader(r)
	now := time.Now()
	for i := range locks {
		lock := &locks[i]
		if lock.UserID != user.ID || lock.ExpiresAt.Before(now) || !sameLockRoot(lock.ResourcePath, canonicalPath) {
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
// still holds.
func (h *DavServer) populateLockExpectation(ctx context.Context, user *store.User, cleanPath string, resourceState *store.DAVResourceState, lock *store.Lock) error {
	if h == nil || h.store == nil || lock == nil {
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
		lock.ExpectedCollection = "calendar"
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
		lock.ExpectedCollection = "addressbook"
		lock.ExpectedCollectionID = addressBookID
		if target.Resource {
			lock.ExpectedResourceState = resourceState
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

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(status)
	_ = xml.NewEncoder(w).Encode(resp)
}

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
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if errors.Is(err, errAmbiguousAddressBook) || errors.Is(err, errAmbiguousCalendar) {
			http.Error(w, "ambiguous path", http.StatusConflict)
			return
		}
		writeServerFailure(w, err, "failed to resolve path")
		return
	}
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

	if !h.requireRequestPreconditions(w, r) {
		return
	}
	defer invalidateDAVRequestState(r.Context())
	if err := h.store.Locks.Delete(r.Context(), token); err != nil {
		writeServerFailure(w, err, "failed to unlock")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
