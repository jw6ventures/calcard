package dav

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

var errCrossAuthorityDestination = errors.New("destination is on another server")

func (h *DavServer) parseDestinationHeader(r *http.Request) (string, bool, error) {
	dest := r.Header.Get("Destination")
	if dest == "" {
		return "", false, errors.New("missing Destination header")
	}

	u, err := url.ParseRequestURI(dest)
	if err != nil {
		return "", false, errors.New("invalid Destination URL")
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", false, errors.New("invalid Destination URL")
	}
	// The authority is checked whether or not a scheme is present. A
	// protocol-relative "//authority/path" names another server just as an
	// absolute URL does, and RFC 4918 §9.8.5 makes a destination on another
	// server a 502 rather than something to answer locally. url.ParseRequestURI
	// leaves that form entirely in Path, so the authority is split off here
	// instead of being read from Host. An empty authority names no server and
	// is malformed rather than foreign.
	scheme, rawAuthority, rawPath := u.Scheme, u.Host, u.EscapedPath()
	hasAuthority := scheme != ""
	if scheme == "" && strings.HasPrefix(rawPath, "//") {
		var rest string
		rawAuthority, rest, _ = strings.Cut(strings.TrimPrefix(rawPath, "//"), "/")
		rawPath = "/" + rest
		hasAuthority = true
	}
	if hasAuthority {
		lowerScheme := strings.ToLower(scheme)
		if lowerScheme != "" && lowerScheme != "http" && lowerScheme != "https" {
			return "", false, errCrossAuthorityDestination
		}
		if rawAuthority == "" {
			return "", false, errors.New("invalid Destination URL")
		}
		if !h.isLocalOrigin(r, scheme, rawAuthority) {
			return "", false, errCrossAuthorityDestination
		}
	}
	for _, segment := range strings.Split(rawPath, "/") {
		if segment == "." || segment == ".." || strings.Contains(strings.ToLower(segment), "%2f") || strings.Contains(strings.ToLower(segment), "%5c") {
			return "", false, errors.New("invalid Destination URL")
		}
	}

	unescapedPath, err := url.PathUnescape(rawPath)
	if err != nil {
		return "", false, errors.New("invalid Destination URL")
	}
	destPath := path.Clean(unescapedPath)
	if !strings.HasPrefix(destPath, davRootPath+"/") {
		return "", false, errors.New("destination outside DAV namespace")
	}

	overwrite := true
	switch overwriteHeader := strings.ToUpper(strings.TrimSpace(r.Header.Get("Overwrite"))); overwriteHeader {
	case "", "T":
	case "F":
		overwrite = false
	default:
		return "", false, errors.New("invalid Overwrite header")
	}

	return destPath, overwrite, nil
}

// prefetchCopyMoveLocks fetches, in one query, every lock that could apply to
// the source, destination, or their parent collections, and installs the batch
// index so the 4-6 requireLock checks a COPY/MOVE performs read from it
// instead of issuing one lock query each. On prefetch failure it returns the
// request unchanged and the individual checks fall back to direct queries.
func (h *DavServer) prefetchCopyMoveLocks(r *http.Request, srcPath, destPath string) *http.Request {
	if h.store == nil || h.store.Locks == nil {
		return r
	}
	_, union, err := h.resolveLockTargets(r, []string{srcPath, destPath, path.Dir(srcPath), path.Dir(destPath)})
	if err != nil || len(union) == 0 {
		return r
	}
	locks, err := h.store.Locks.ListByResources(r.Context(), union)
	if err != nil {
		return r
	}
	return r.WithContext(withLockBatchIndex(r.Context(), newLockBatchIndex(union, locks, false)))
}

// copyMoveRequest is what a COPY or MOVE names before its source is touched.
type copyMoveRequest struct {
	user      *store.User
	srcPath   string // the cleaned Request-URI path
	destPath  string
	overwrite bool
}

// parseCopyMove does what COPY and MOVE share before touching the source:
// trace, user (401 "missing user"), Destination header (502 for
// errCrossAuthorityDestination, else 400), and the read-only birthday
// destination (403).
func (h *DavServer) parseCopyMove(w http.ResponseWriter, r *http.Request, logTag string) (copyMoveRequest, bool) {
	h.logger().Trace(logTag, "%s %s -> %s", r.Method, r.URL.Path, r.Header.Get("Destination"))
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return copyMoveRequest{}, false
	}
	destPath, overwrite, err := h.parseDestinationHeader(r)
	if err != nil {
		if errors.Is(err, errCrossAuthorityDestination) {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return copyMoveRequest{}, false
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return copyMoveRequest{}, false
	}
	if isBirthdayCalendarPath(r.Context(), destPath) {
		http.Error(w, "birthday calendar is read-only", http.StatusForbidden)
		return copyMoveRequest{}, false
	}
	return copyMoveRequest{user: user, srcPath: path.Clean(r.URL.Path), destPath: destPath, overwrite: overwrite}, true
}

// copyMoveSource transfers the member srcUID of collectionID.
type copyMoveSource func(w http.ResponseWriter, r *http.Request, req copyMoveRequest, collectionID int64, uid string, retries int)

// dispatchCopyMove installs the lock prefetch (prefetchCopyMoveLocks), resolves
// the source and hands it to onCalendar or onContact with
// maxResourceStateRetries; an unresolvable source answers 403
// "unsupported <verb> source".
func (h *DavServer) dispatchCopyMove(w http.ResponseWriter, r *http.Request, req copyMoveRequest, verb string, onCalendar, onContact copyMoveSource) {
	// Prefetch lock state now; source and destination handlers evaluate it only
	// after resolving and authorizing the resources involved.
	r = h.prefetchCopyMoveLocks(r, req.srcPath, req.destPath)

	if srcCalID, srcUID, srcMatched, err := h.parseCalendarResourcePath(r.Context(), req.user, req.srcPath); err != nil {
		writeResolutionError(w, err, "failed to resolve source")
		return
	} else if srcMatched && srcUID != "" {
		onCalendar(w, r, req, srcCalID, srcUID, maxResourceStateRetries)
		return
	}

	if srcBookID, srcUID, srcMatched, err := h.parseAddressBookResourcePath(r.Context(), req.user, req.srcPath); err != nil {
		writeResolutionError(w, err, "failed to resolve source")
		return
	} else if srcMatched && srcUID != "" {
		onContact(w, r, req, srcBookID, srcUID, maxResourceStateRetries)
		return
	}

	http.Error(w, "unsupported "+verb+" source", http.StatusForbidden)
}

// copy answers COPY (RFC 4918 §9.8) of a calendar collection or a member.
func (h *DavServer) copy(w http.ResponseWriter, r *http.Request) {
	req, ok := h.parseCopyMove(w, r, "Copy")
	if !ok {
		return
	}
	if target := parsedDAVTarget(r.Context(), req.srcPath); target.isCalendarCollection() {
		depth, err := calendarCollectionCopyDepth(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		h.transferCalendarCollection(w, r, req, target.CollectionSegment, depth, store.CalendarCollectionCopy, maxResourceStateRetries, nil)
		return
	}
	h.dispatchCopyMove(w, r, req, "copy", h.copyCalendarEvent, h.copyContact)
}

// move answers MOVE (RFC 4918 §9.9) of a calendar collection or a member.
func (h *DavServer) move(w http.ResponseWriter, r *http.Request) {
	req, ok := h.parseCopyMove(w, r, "Move")
	if !ok {
		return
	}
	if target := parsedDAVTarget(r.Context(), req.srcPath); target.isCalendarCollection() {
		if err := calendarCollectionMoveDepth(r); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		h.transferCalendarCollection(w, r, req, target.CollectionSegment, depthInfinity, store.CalendarCollectionMove, maxResourceStateRetries, nil)
		return
	}
	h.dispatchCopyMove(w, r, req, "move", h.moveCalendarEvent, h.moveContact)
}

func (h *DavServer) copyCalendarEvent(w http.ResponseWriter, r *http.Request, req copyMoveRequest, srcCalID int64, srcUID string, retries int) {
	user := req.user
	aclGuard, err := h.aclGuard(r.Context(), user, req.srcPath, req.destPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	if _, err := h.loadCalendarWithPrivilege(r.Context(), user, srcCalID, req.srcPath, "read"); err != nil {
		_ = writePrivilegeRequirementError(w, requirePrivatePrivilegeAt(err, req.srcPath, "read"))
		return
	}

	src, err := h.store.Events.GetByResourceName(r.Context(), srcCalID, srcUID)
	if err != nil {
		writeServerFailure(w, err, "failed to load source event")
		return
	}
	if src == nil {
		http.Error(w, "source event not found", http.StatusNotFound)
		return
	}
	held, ok := h.requireWritePreconditions(w, r, eventValidators(src))
	if !ok {
		return
	}
	dest, ok := h.resolveCalendarDestination(w, r, req, src, copyOverwritePrivileges(req.destPath))
	if !ok {
		return
	}
	if !h.requireLocks(w, r, "destination is locked", req.destPath, path.Dir(req.destPath)) {
		return
	}
	if srcCalID == dest.id && eventResourceName(*src) == dest.name {
		writeSameResourceTransfer(w, req.overwrite, src.ETag)
		return
	}
	existingByUID, err := h.store.Events.GetByUID(r.Context(), dest.id, src.UID)
	if err != nil {
		writeServerFailure(w, err, "failed to load destination event")
		return
	}
	if existingByUID != nil && transferUIDHeldElsewhere(dest.id == srcCalID, eventResourceName(*existingByUID), eventResourceName(*src), dest.name) {
		writeUIDConflict(w, namespaceCalDAV, calendarObjectConflictHref(dest.id, existingByUID))
		return
	}
	if srcCalID == dest.id {
		// A copy inside one collection would give the source's UID to a second
		// resource, which §4.1 forbids; the source is the resource already
		// holding it.
		writeUIDConflict(w, namespaceCalDAV, calendarObjectConflictHref(srcCalID, src))
		return
	}
	if dest.existing != nil && !req.overwrite {
		http.Error(w, "destination exists", http.StatusPreconditionFailed)
		return
	}
	validated, fault := validateTransferredCalendarObject(src.RawICAL, dest.access, nil)
	if fault != nil {
		writeCalendarObjectFault(w, fault)
		return
	}
	etag := newCopyETag(validated.Body, dest.id)
	fromStatePath, toStatePath, err := h.moveStatePaths(r.Context(), user, req.srcPath, req.destPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource state paths")
		return
	}
	lockPreconditions, ok := h.requireLockPreconditions(w, r, held, req.destPath, path.Dir(req.destPath))
	if !ok {
		return
	}
	defer invalidateDAVRequestState(r.Context())
	result, err := h.store.TransferCalendarObject(r.Context(), store.CalendarObjectTransfer{
		Operation:               store.CalendarObjectCopy,
		SourceCalendarID:        srcCalID,
		SourceUID:               src.UID,
		SourceResourceName:      eventResourceName(*src),
		ExpectedSourceETag:      src.ETag,
		DestinationCalendarID:   dest.id,
		DestinationResourceName: dest.name,
		ExpectedDestination:     calendarObjectTransferState(dest.existing),
		Overwrite:               req.overwrite,
		ExpectedACL:             aclGuard,
		RawICAL:                 validated.Body,
		ETag:                    etag,
		Metadata:                &validated.Analysis.Metadata,
		SourceStatePath:         fromStatePath,
		DestinationStatePath:    toStatePath,
		LockPreconditions:       lockPreconditions,
	})
	if err != nil {
		if errors.Is(err, store.ErrResourceStateChanged) && retries > 0 {
			// The source stays the collection first resolved, as retriedMember
			// describes; the destination is resolved and authorized afresh by
			// every attempt.
			retriedUID, ok := h.retriedMember(w, r, user, srcCalID, req.srcPath, h.parseCalendarResourcePath)
			if !ok {
				return
			}
			h.copyCalendarEvent(w, r, req, srcCalID, retriedUID, retries-1)
			return
		}
		if h.writeCalendarTransferError(w, r, err, result, dest.id, dest.name, src.UID) {
			return
		}
		writeServerFailure(w, err, "failed to copy event")
		return
	}
	w.Header().Set("ETag", fmt.Sprintf(`"%s"`, etag))
	writeTransferResult(w, result != nil && !result.Created, req.destPath)
}

func (h *DavServer) copyContact(w http.ResponseWriter, r *http.Request, req copyMoveRequest, srcBookID int64, srcUID string, retries int) {
	user := req.user
	aclGuard, err := h.aclGuard(r.Context(), user, req.srcPath, req.destPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	srcBook, err := h.getAddressBook(r.Context(), srcBookID)
	if err != nil {
		if writeStoreUnavailable(w, err) {
			return
		}
		http.Error(w, "source not found", http.StatusNotFound)
		return
	}
	if err := h.requireAddressBookPrivilege(r.Context(), user, srcBook, req.srcPath, "read"); err != nil {
		_ = writePrivilegeRequirementError(w, requirePrivatePrivilegeAt(err, req.srcPath, "read"))
		return
	}
	src, err := h.store.Contacts.GetByResourceName(r.Context(), srcBookID, srcUID)
	if err != nil {
		writeServerFailure(w, err, "failed to load source contact")
		return
	}
	if src == nil {
		http.Error(w, "source contact not found", http.StatusNotFound)
		return
	}

	held, ok := h.requireWritePreconditions(w, r, contactValidators(src))
	if !ok {
		return
	}
	dest, ok := h.resolveContactDestination(w, r, req, src, copyOverwritePrivileges(req.destPath))
	if !ok {
		return
	}
	if !h.requireLocks(w, r, "destination is locked", req.destPath, path.Dir(req.destPath)) {
		return
	}
	if int64(len(src.RawVCard)) > maxDAVBodyBytes {
		writeCardDAVPrecondition(w, http.StatusRequestEntityTooLarge, conditionMaxResourceSize)
		return
	}
	if srcBookID == dest.id && contactResourceName(*src) == dest.name {
		writeSameResourceTransfer(w, req.overwrite, src.ETag)
		return
	}
	if srcBookID == dest.id {
		writeUIDConflict(w, namespaceCardDAV, addressObjectConflictHref(srcBookID, contactResourceName(*src)))
		return
	}
	if dest.existing != nil && !req.overwrite {
		http.Error(w, "destination exists", http.StatusPreconditionFailed)
		return
	}
	existingByUID, err := h.store.Contacts.GetByUID(r.Context(), dest.id, src.UID)
	if err != nil {
		writeServerFailure(w, err, "failed to load destination contact")
		return
	}
	if existingByUID != nil && transferUIDHeldElsewhere(dest.id == srcBookID, contactResourceName(*existingByUID), contactResourceName(*src), dest.name) {
		writeUIDConflict(w, namespaceCardDAV, addressObjectConflictHref(dest.id, contactResourceName(*existingByUID)))
		return
	}
	etag := newCopyETag(src.RawVCard, dest.id)

	fromStatePath, toStatePath, err := h.moveStatePaths(r.Context(), user, req.srcPath, req.destPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource state paths")
		return
	}
	replacedUID := ""
	if dest.existing != nil {
		replacedUID = dest.existing.UID
	}
	expected := store.ContactTransferExpectation{
		Source:      store.ContactDAVResourceState(src),
		Destination: store.ContactDAVResourceState(dest.existing),
		ACL:         aclGuard,
		Overwrite:   req.overwrite,
	}
	lockPreconditions, ok := h.requireLockPreconditions(w, r, held, req.destPath, path.Dir(req.destPath))
	if !ok {
		return
	}
	defer invalidateDAVRequestState(r.Context())
	_, err = h.store.CopyContactAndState(r.Context(), srcBookID, dest.id, src.UID, dest.name, etag, fromStatePath, toStatePath, replacedUID,
		expected, lockPreconditions)
	if err != nil {
		if errors.Is(err, store.ErrResourceStateChanged) && retries > 0 {
			retriedUID, ok := h.retriedMember(w, r, user, srcBookID, req.srcPath, h.parseAddressBookResourcePath)
			if !ok {
				return
			}
			h.copyContact(w, r, req, srcBookID, retriedUID, retries-1)
			return
		}
		if h.writeContactTransferError(w, r, err, dest.id, dest.name, src.UID) {
			return
		}
		writeServerFailure(w, err, "failed to copy contact")
		return
	}
	w.Header().Set("ETag", fmt.Sprintf(`"%s"`, etag))
	writeTransferResult(w, dest.existing != nil, req.destPath)
}

// calendarCollectionCopyDepth is the Depth of a calendar collection COPY:
// RFC 4918 §9.8.3 allows 0 or infinity, the default.
func calendarCollectionCopyDepth(r *http.Request) (string, error) {
	depth := strings.TrimSpace(r.Header.Get("Depth"))
	if depth == "" {
		return depthInfinity, nil
	}
	if depth != "0" && !strings.EqualFold(depth, depthInfinity) {
		return "", errors.New("calendar collection COPY Depth must be 0 or infinity")
	}
	return strings.ToLower(depth), nil
}

// calendarCollectionMoveDepth checks the Depth of a calendar collection MOVE:
// RFC 4918 §9.9.2 allows only infinity.
func calendarCollectionMoveDepth(r *http.Request) error {
	depth := strings.TrimSpace(r.Header.Get("Depth"))
	if depth != "" && !strings.EqualFold(depth, depthInfinity) {
		return errors.New("calendar collection MOVE Depth must be infinity")
	}
	return nil
}

// moveDisclosesUnreadableSource reports whether a member MOVE would carry a
// source its principal may not read out of the collection sourceID, where the
// destination's ACL could let them read it. readErr is the DAV:read decision
// at the source, or the refusal of every privilege there. Requiring DAV:read
// is deliberately stricter than RFC 3744 Appendix B, which asks a MOVE only for
// DAV:unbind and DAV:bind; a rename within the collection discloses nothing and
// does not need it.
//
// Callers must answer such a MOVE exactly as one of an absent source, before
// loading the source or checking its locks and conditional headers, so the
// refusal does not disclose that it exists. A destination that does not
// resolve is therefore treated as another collection.
func (h *DavServer) moveDisclosesUnreadableSource(ctx context.Context, req copyMoveRequest, sourceID int64, readErr error,
	parseDestination func(context.Context, *store.User, string) (int64, string, bool, error)) (bool, error) {
	if readErr == nil {
		return false, nil
	}
	if !isPrivilegeRefusal(readErr) && !errors.Is(readErr, store.ErrNotFound) {
		return false, readErr
	}
	destinationID, _, matched, err := parseDestination(ctx, req.user, req.destPath)
	if err != nil && !collectionSegmentUnresolved(err) {
		return false, err
	}
	return err != nil || !matched || destinationID != sourceID, nil
}

func (h *DavServer) moveCalendarEvent(w http.ResponseWriter, r *http.Request, req copyMoveRequest, srcCalID int64, srcUID string, retries int) {
	user := req.user
	aclGuard, err := h.aclGuard(r.Context(), user, req.srcPath, req.destPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	sourceParent := path.Dir(req.srcPath)
	srcAccess, err := h.loadCalendarWithAnyPrivilege(r.Context(), user, srcCalID, req.srcPath)
	concealed := false
	if errors.Is(err, errForbidden) {
		var destErr error
		concealed, destErr = h.moveDisclosesUnreadableSource(r.Context(), req, srcCalID, err, h.parseCalendarResourcePath)
		if destErr != nil {
			writeServerFailure(w, destErr, "failed to authorize source event")
			return
		}
		// A source whose own ACL denies everything is answered as an absent
		// name is, by what the collection grants.
		if concealed {
			srcAccess, err = h.loadCalendarWithAnyPrivilege(r.Context(), user, srcCalID, sourceParent)
		}
	}
	if err != nil {
		if errors.Is(err, errForbidden) {
			http.Error(w, "source not found", http.StatusNotFound)
			return
		}
		writeResolutionError(w, err, "failed to resolve source")
		return
	}
	srcCal := &srcAccess.Calendar
	if err := h.requireCalendarPrivilege(r.Context(), user, srcCal, sourceParent, "unbind"); err != nil {
		_ = writePrivilegeRequirementError(w, requirePrivatePrivilegeAt(err, sourceParent, "unbind"))
		return
	}
	if !concealed {
		_, readErr := h.loadCalendarWithPrivilege(r.Context(), user, srcCalID, req.srcPath, "read")
		concealed, err = h.moveDisclosesUnreadableSource(r.Context(), req, srcCalID, readErr, h.parseCalendarResourcePath)
		if err != nil {
			writeServerFailure(w, err, "failed to authorize source event")
			return
		}
	}
	if concealed {
		http.Error(w, "source event not found", http.StatusNotFound)
		return
	}
	src, err := h.store.Events.GetByResourceName(r.Context(), srcCalID, srcUID)
	if err != nil {
		writeServerFailure(w, err, "failed to load source event")
		return
	}
	if src == nil {
		http.Error(w, "source event not found", http.StatusNotFound)
		return
	}
	if !h.requireLocks(w, r, "source is locked", req.srcPath, sourceParent) {
		return
	}
	held, ok := h.requireWritePreconditions(w, r, eventValidators(src))
	if !ok {
		return
	}

	dest, ok := h.resolveCalendarDestination(w, r, req, src, moveOverwritePrivileges(req.destPath))
	if !ok {
		return
	}
	if !h.requireLocks(w, r, "destination is locked", req.destPath, path.Dir(req.destPath)) {
		return
	}
	if srcCalID == dest.id && eventResourceName(*src) == dest.name {
		writeSameResourceTransfer(w, req.overwrite, "")
		return
	}
	existingByUID, err := h.store.Events.GetByUID(r.Context(), dest.id, src.UID)
	if err != nil {
		writeServerFailure(w, err, "failed to load destination event")
		return
	}
	if existingByUID != nil && transferUIDHeldElsewhere(dest.id == srcCalID, eventResourceName(*existingByUID), eventResourceName(*src), dest.name) {
		writeUIDConflict(w, namespaceCalDAV, calendarObjectConflictHref(dest.id, existingByUID))
		return
	}
	if dest.existing != nil && !req.overwrite {
		http.Error(w, "destination exists", http.StatusPreconditionFailed)
		return
	}
	validated, fault := validateTransferredCalendarObject(src.RawICAL, dest.access, nil)
	if fault != nil {
		writeCalendarObjectFault(w, fault)
		return
	}

	fromStatePath, toStatePath, err := h.moveStatePaths(r.Context(), user, req.srcPath, req.destPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource state paths")
		return
	}
	lockPreconditions, ok := h.requireLockPreconditions(w, r, held, req.srcPath, sourceParent, req.destPath, path.Dir(req.destPath))
	if !ok {
		return
	}
	defer invalidateDAVRequestState(r.Context())
	result, err := h.store.TransferCalendarObject(r.Context(), store.CalendarObjectTransfer{
		Operation:               store.CalendarObjectMove,
		SourceCalendarID:        srcCalID,
		SourceUID:               src.UID,
		SourceResourceName:      eventResourceName(*src),
		ExpectedSourceETag:      src.ETag,
		DestinationCalendarID:   dest.id,
		DestinationResourceName: dest.name,
		ExpectedDestination:     calendarObjectTransferState(dest.existing),
		Overwrite:               req.overwrite,
		ExpectedACL:             aclGuard,
		RawICAL:                 validated.Body,
		Metadata:                &validated.Analysis.Metadata,
		SourceStatePath:         fromStatePath,
		DestinationStatePath:    toStatePath,
		LockPreconditions:       lockPreconditions,
	})
	if err != nil {
		if errors.Is(err, store.ErrResourceStateChanged) && retries > 0 {
			retriedUID, ok := h.retriedMember(w, r, user, srcCalID, req.srcPath, h.parseCalendarResourcePath)
			if !ok {
				return
			}
			h.moveCalendarEvent(w, r, req, srcCalID, retriedUID, retries-1)
			return
		}
		if h.writeCalendarTransferError(w, r, err, result, dest.id, dest.name, src.UID) {
			return
		}
		writeServerFailure(w, err, "failed to move event")
		return
	}
	writeTransferResult(w, result != nil && !result.Created, req.destPath)
}

func calendarObjectTransferState(event *store.Event) store.CalendarObjectTransferState {
	if event == nil {
		return store.CalendarObjectTransferState{}
	}
	return store.CalendarObjectTransferState{Exists: true, UID: event.UID, ETag: event.ETag}
}

// writeSameResourceTransfer answers a COPY or MOVE whose source and
// destination are one resource: 412 without Overwrite, else 204. etag, when
// not empty, is sent as ETag (COPY only; MOVE passes "").
func writeSameResourceTransfer(w http.ResponseWriter, overwrite bool, etag string) {
	if !overwrite {
		http.Error(w, "destination exists", http.StatusPreconditionFailed)
		return
	}
	if etag != "" {
		w.Header().Set("ETag", fmt.Sprintf(`"%s"`, etag))
	}
	w.WriteHeader(http.StatusNoContent)
}

// writeTransferResult answers a COPY or MOVE that wrote: 204 when it replaced
// the destination, else 201 with the new member's Location.
func writeTransferResult(w http.ResponseWriter, replaced bool, destPath string) {
	if replaced {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	location, _ := createdMemberLocation(destPath)
	w.Header().Set("Location", location)
	w.WriteHeader(http.StatusCreated)
}

// transferUIDHeldElsewhere reports whether the resource holding the source's
// UID in the destination collection is neither the source itself (same
// collection, same name) nor the destination being written.
func transferUIDHeldElsewhere(sameCollection bool, holderName, srcName, destName string) bool {
	return !(sameCollection && holderName == srcName) && holderName != destName
}

// writeCommonTransferError answers the store errors a member COPY or MOVE
// meets alike for both kinds, and reports whether err was one.
func writeCommonTransferError(w http.ResponseWriter, err error) bool {
	switch {
	case errors.Is(err, store.ErrPreconditionFailed):
		http.Error(w, "destination exists", http.StatusPreconditionFailed)
	case errors.Is(err, store.ErrResourceStateChanged):
		http.Error(w, "resource changed while transferring; retry the request", http.StatusConflict)
	case errors.Is(err, store.ErrLockConflict):
		writeLocked(w)
	case errors.Is(err, store.ErrDeadPropertyQuota):
		// RFC 4918 §11.5: the transfer's dead properties would pass the
		// per-resource quotas, which the server lacks the space to record.
		writeInsufficientStorage(w)
	default:
		return false
	}
	return true
}

func (h *DavServer) writeCalendarTransferError(w http.ResponseWriter, r *http.Request, err error, result *store.CalendarObjectTransferResult, calendarID int64, resourceName, uid string) bool {
	switch {
	case errors.Is(err, store.ErrUIDConflict):
		if result != nil && result.Conflict != nil {
			writeUIDConflict(w, namespaceCalDAV, calendarObjectConflictHref(calendarID, result.Conflict))
			return true
		}
		h.writeCalendarCopyMoveConflict(w, r, calendarID, resourceName, uid)
		return true
	case errors.Is(err, store.ErrConflict):
		h.writeCalendarCopyMoveConflict(w, r, calendarID, resourceName, uid)
		return true
	}
	return writeCommonTransferError(w, err)
}

func (h *DavServer) writeContactTransferError(w http.ResponseWriter, r *http.Request, err error, bookID int64, resourceName, uid string) bool {
	if errors.Is(err, store.ErrConflict) {
		h.writeContactCopyMoveConflict(w, r, bookID, resourceName, uid)
		return true
	}
	return writeCommonTransferError(w, err)
}
func (h *DavServer) writeCalendarCopyMoveConflict(w http.ResponseWriter, r *http.Request, calendarID int64, resourceName, uid string) {
	existing, resourceErr := h.store.Events.GetByResourceName(r.Context(), calendarID, resourceName)
	byUID, uidErr := h.store.Events.GetByUID(r.Context(), calendarID, uid)
	if resourceErr != nil || uidErr != nil {
		writeServerFailure(w, errors.Join(resourceErr, uidErr), "failed to load conflicting event")
		return
	}
	var conflict *store.Event
	if existing != nil && existing.UID != uid {
		conflict = existing
	} else if byUID != nil && eventResourceName(*byUID) != resourceName {
		conflict = byUID
	}
	if conflict == nil {
		writeUIDConflict(w, namespaceCalDAV, calendarObjectConflictHref(calendarID, &store.Event{ResourceName: resourceName}))
		return
	}
	writeUIDConflict(w, namespaceCalDAV, calendarObjectConflictHref(calendarID, conflict))
}

func (h *DavServer) moveContact(w http.ResponseWriter, r *http.Request, req copyMoveRequest, srcBookID int64, srcUID string, retries int) {
	user := req.user
	aclGuard, err := h.aclGuard(r.Context(), user, req.srcPath, req.destPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	srcBook, err := h.getAddressBook(r.Context(), srcBookID)
	if err != nil {
		if writeStoreUnavailable(w, err) {
			return
		}
		http.Error(w, "source not found", http.StatusNotFound)
		return
	}
	sourceParent := path.Dir(req.srcPath)
	err = h.requireAnyAddressBookPrivilege(r.Context(), user, srcBook, req.srcPath)
	concealed := false
	if errors.Is(err, errForbidden) {
		var destErr error
		concealed, destErr = h.moveDisclosesUnreadableSource(r.Context(), req, srcBookID, err, h.parseAddressBookResourcePath)
		if destErr != nil {
			writeServerFailure(w, destErr, "failed to authorize source contact")
			return
		}
		// As in moveCalendarEvent, a source denying everything is answered as
		// an absent name is.
		if concealed {
			err = h.requireAnyAddressBookPrivilege(r.Context(), user, srcBook, sourceParent)
		}
	}
	if err != nil {
		_ = writePrivilegeRequirementError(w, requirePrivatePrivilegeAt(err, sourceParent, "unbind"))
		return
	}
	if err := h.requireAddressBookPrivilege(r.Context(), user, srcBook, sourceParent, "unbind"); err != nil {
		_ = writePrivilegeRequirementError(w, requirePrivilegeAt(err, sourceParent, "unbind"))
		return
	}
	if !concealed {
		readErr := h.requireAddressBookPrivilege(r.Context(), user, srcBook, req.srcPath, "read")
		concealed, err = h.moveDisclosesUnreadableSource(r.Context(), req, srcBookID, readErr, h.parseAddressBookResourcePath)
		if err != nil {
			writeServerFailure(w, err, "failed to authorize source contact")
			return
		}
	}
	if concealed {
		http.Error(w, "source contact not found", http.StatusNotFound)
		return
	}
	src, err := h.store.Contacts.GetByResourceName(r.Context(), srcBookID, srcUID)
	if err != nil {
		writeServerFailure(w, err, "failed to load source contact")
		return
	}
	if src == nil {
		http.Error(w, "source contact not found", http.StatusNotFound)
		return
	}
	if !h.requireLocks(w, r, "source is locked", req.srcPath, sourceParent) {
		return
	}

	held, ok := h.requireWritePreconditions(w, r, contactValidators(src))
	if !ok {
		return
	}
	dest, ok := h.resolveContactDestination(w, r, req, src, moveOverwritePrivileges(req.destPath))
	if !ok {
		return
	}
	if !h.requireLocks(w, r, "destination is locked", req.destPath, path.Dir(req.destPath)) {
		return
	}
	if int64(len(src.RawVCard)) > maxDAVBodyBytes {
		writeCardDAVPrecondition(w, http.StatusRequestEntityTooLarge, conditionMaxResourceSize)
		return
	}
	if srcBookID == dest.id && contactResourceName(*src) == dest.name {
		writeSameResourceTransfer(w, req.overwrite, "")
		return
	}
	if dest.existing != nil && !req.overwrite {
		http.Error(w, "destination exists", http.StatusPreconditionFailed)
		return
	}
	existingByUID, err := h.store.Contacts.GetByUID(r.Context(), dest.id, src.UID)
	if err != nil {
		writeServerFailure(w, err, "failed to load destination contact")
		return
	}
	if existingByUID != nil && transferUIDHeldElsewhere(dest.id == srcBookID, contactResourceName(*existingByUID), contactResourceName(*src), dest.name) {
		writeUIDConflict(w, namespaceCardDAV, addressObjectConflictHref(dest.id, contactResourceName(*existingByUID)))
		return
	}

	fromStatePath, toStatePath, err := h.moveStatePaths(r.Context(), user, req.srcPath, req.destPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource state paths")
		return
	}
	replacedUID := ""
	if dest.existing != nil {
		replacedUID = dest.existing.UID
	}
	expected := store.ContactTransferExpectation{
		Source:      store.ContactDAVResourceState(src),
		Destination: store.ContactDAVResourceState(dest.existing),
		ACL:         aclGuard,
		Overwrite:   req.overwrite,
	}
	lockPreconditions, ok := h.requireLockPreconditions(w, r, held, req.srcPath, sourceParent, req.destPath, path.Dir(req.destPath))
	if !ok {
		return
	}
	defer invalidateDAVRequestState(r.Context())
	if err := h.store.MoveContactAndState(r.Context(), srcBookID, dest.id, src.UID, dest.name, fromStatePath, toStatePath, replacedUID,
		expected, lockPreconditions); err != nil {
		if errors.Is(err, store.ErrResourceStateChanged) && retries > 0 {
			retriedUID, ok := h.retriedMember(w, r, user, srcBookID, req.srcPath, h.parseAddressBookResourcePath)
			if !ok {
				return
			}
			h.moveContact(w, r, req, srcBookID, retriedUID, retries-1)
			return
		}
		if h.writeContactTransferError(w, r, err, dest.id, dest.name, src.UID) {
			return
		}
		writeServerFailure(w, err, "failed to move contact")
		return
	}
	writeTransferResult(w, dest.existing != nil, req.destPath)
}

func (h *DavServer) writeContactCopyMoveConflict(w http.ResponseWriter, r *http.Request, addressBookID int64, resourceName, uid string) {
	existing, resourceErr := h.store.Contacts.GetByResourceName(r.Context(), addressBookID, resourceName)
	byUID, uidErr := h.store.Contacts.GetByUID(r.Context(), addressBookID, uid)
	if resourceErr != nil || uidErr != nil {
		writeServerFailure(w, errors.Join(resourceErr, uidErr), "failed to load conflicting contact")
		return
	}
	var conflict *store.Contact
	if existing != nil && existing.UID != uid {
		conflict = existing
	} else if byUID != nil && contactResourceName(*byUID) != resourceName {
		conflict = byUID
	}
	if conflict == nil {
		writeUIDConflict(w, namespaceCardDAV, addressObjectConflictHref(addressBookID, resourceName))
		return
	}
	writeUIDConflict(w, namespaceCardDAV, addressObjectConflictHref(addressBookID, contactResourceName(*conflict)))
}

// privilegeAt names a privilege and the path it is needed on.
type privilegeAt struct {
	privilege, path string
}

// privilegeCheck decides one privilege at one path for a fixed principal and
// collection.
type privilegeCheck func(path, privilege string) error

func (h *DavServer) calendarCheck(ctx context.Context, user *store.User, cal *store.CalendarAccess) privilegeCheck {
	return func(privilegePath, privilege string) error {
		return h.requireCalendarPrivilege(ctx, user, &cal.Calendar, privilegePath, privilege)
	}
}

func (h *DavServer) addressBookCheck(ctx context.Context, user *store.User, book *store.AddressBook) privilegeCheck {
	return func(privilegePath, privilege string) error {
		return h.requireAddressBookPrivilege(ctx, user, book, privilegePath, privilege)
	}
}

// firstPrivilegeRefusal is the refusal of the first of needed that require
// denies, or nil.
func firstPrivilegeRefusal(needed []privilegeAt, require privilegeCheck) error {
	for _, need := range needed {
		if err := require(need.path, need.privilege); err != nil {
			return requirePrivilegeAt(err, need.path, need.privilege)
		}
	}
	return nil
}

// memberBindRefusal is the refusal a write creating the member at cleanPath
// meets: DAV:bind on its collection, or nil.
func memberBindRefusal(cleanPath string, require privilegeCheck) error {
	return firstPrivilegeRefusal([]privilegeAt{{"bind", path.Dir(cleanPath)}}, require)
}

// destinationWriteRefusal is memberBindRefusal plus DAV:unbind on the
// collection when the destination exists.
func destinationWriteRefusal(destPath string, replaces bool, require privilegeCheck) error {
	parentPath := path.Dir(destPath)
	needed := []privilegeAt{{"bind", parentPath}}
	if replaces {
		needed = append(needed, privilegeAt{"unbind", parentPath})
	}
	return firstPrivilegeRefusal(needed, require)
}

// copyOverwritePrivileges is what a COPY onto an existing destination needs
// first (RFC 3744 Appendix B): it replaces the destination's body and
// properties, and needs DAV:read on it too.
func copyOverwritePrivileges(destPath string) []privilegeAt {
	return []privilegeAt{{"write-content", destPath}, {"write-properties", destPath}, {"read", destPath}}
}

// moveOverwritePrivileges is what a MOVE onto an existing destination needs
// first: DAV:unbind on its collection.
func moveOverwritePrivileges(destPath string) []privilegeAt {
	return []privilegeAt{{"unbind", path.Dir(destPath)}}
}

// writeDestinationRefusal answers a refused COPY/MOVE destination; for an
// existing one a principal that cannot read it is answered as for an absent
// one, as a PUT to it would be.
func (h *DavServer) writeDestinationRefusal(w http.ResponseWriter, r *http.Request, user *store.User, destPath string, replaces bool, refusal error, bindRefusal func() error) {
	if replaces {
		refusal = h.existingObjectWriteRefusal(r.Context(), user, destPath, refusal, bindRefusal)
	}
	_ = writePrivilegeRequirementError(w, refusal)
}

type calendarDestination struct {
	id       int64
	name     string
	access   *store.CalendarAccess
	existing *store.Event
}

// resolveCalendarDestination resolves and authorizes the calendar destination
// of a COPY or MOVE of src, answering the request itself when it refuses. RFC
// 3744 Appendix B has an absent destination need DAV:bind on its collection,
// and an existing one first overwrite, then DAV:bind and DAV:unbind on the
// collection.
func (h *DavServer) resolveCalendarDestination(w http.ResponseWriter, r *http.Request, req copyMoveRequest, src *store.Event, overwrite []privilegeAt) (calendarDestination, bool) {
	ctx, user := r.Context(), req.user
	id, name, matched, err := h.parseCalendarResourcePath(ctx, user, req.destPath)
	if err != nil || !matched {
		if writeStoreUnavailable(w, err) {
			return calendarDestination{}, false
		}
		http.Error(w, "invalid destination", http.StatusForbidden)
		return calendarDestination{}, false
	}
	if destinationNameRefused(name, eventResourceName(*src)) {
		writeCalDAVError(w, http.StatusForbidden, conditionValidCalendarObjectResource)
		return calendarDestination{}, false
	}
	existing, err := h.store.Events.GetByResourceName(ctx, id, name)
	if err != nil {
		writeServerFailure(w, err, "failed to load destination event")
		return calendarDestination{}, false
	}
	replaces := existing != nil
	bindRefusal := func() error { return h.calendarMemberBindRefusal(ctx, user, id, req.destPath) }
	needed := []privilegeAt{{"bind", path.Dir(req.destPath)}}
	if replaces {
		needed = overwrite
	}
	access, err := h.loadCalendarWithPrivilege(ctx, user, id, needed[0].path, needed[0].privilege)
	if err != nil {
		h.writeDestinationRefusal(w, r, user, req.destPath, replaces, requirePrivilegeAt(err, needed[0].path, needed[0].privilege), bindRefusal)
		return calendarDestination{}, false
	}
	check := h.calendarCheck(ctx, user, access)
	refusal := firstPrivilegeRefusal(needed[1:], check)
	if refusal == nil {
		refusal = destinationWriteRefusal(req.destPath, replaces, check)
	}
	if refusal != nil {
		h.writeDestinationRefusal(w, r, user, req.destPath, replaces, refusal, bindRefusal)
		return calendarDestination{}, false
	}
	return calendarDestination{id: id, name: name, access: access, existing: existing}, true
}

type contactDestination struct {
	id       int64
	name     string
	book     *store.AddressBook
	existing *store.Contact
}

// resolveContactDestination is resolveCalendarDestination for an address
// book destination, checked as calendars check theirs.
func (h *DavServer) resolveContactDestination(w http.ResponseWriter, r *http.Request, req copyMoveRequest, src *store.Contact, overwrite []privilegeAt) (contactDestination, bool) {
	ctx, user := r.Context(), req.user
	id, name, matched, err := h.parseAddressBookResourcePath(ctx, user, req.destPath)
	if err != nil || !matched {
		if writeStoreUnavailable(w, err) {
			return contactDestination{}, false
		}
		http.Error(w, "invalid destination", http.StatusForbidden)
		return contactDestination{}, false
	}
	if destinationNameRefused(name, contactResourceName(*src)) {
		writeCardDAVPrecondition(w, http.StatusBadRequest, conditionValidAddressData)
		return contactDestination{}, false
	}
	book, err := h.getAddressBook(ctx, id)
	if err != nil {
		if writeStoreUnavailable(w, err) {
			return contactDestination{}, false
		}
		http.Error(w, "destination not found", http.StatusNotFound)
		return contactDestination{}, false
	}
	existing, err := h.store.Contacts.GetByResourceName(ctx, id, name)
	if err != nil {
		writeServerFailure(w, err, "failed to load destination contact")
		return contactDestination{}, false
	}
	replaces := existing != nil
	needed := []privilegeAt{{"bind", path.Dir(req.destPath)}}
	if replaces {
		needed = overwrite
	}
	check := h.addressBookCheck(ctx, user, book)
	refusal := firstPrivilegeRefusal(needed, check)
	if refusal == nil {
		refusal = destinationWriteRefusal(req.destPath, replaces, check)
	}
	if refusal != nil {
		h.writeDestinationRefusal(w, r, user, req.destPath, replaces, refusal, func() error {
			return h.addressBookMemberBindRefusal(ctx, user, book, req.destPath)
		})
		return contactDestination{}, false
	}
	return contactDestination{id: id, name: name, book: book, existing: existing}, true
}

func newCopyETag(raw string, destinationID int64) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(raw+strconv.FormatInt(destinationID, 10)+rand.Text())))
}
