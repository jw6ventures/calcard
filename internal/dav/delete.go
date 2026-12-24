package dav

import (
	"context"
	"errors"
	"net/http"
	"path"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// delete answers DELETE (RFC 4918 §9.6) of a calendar collection or a member.
func (h *DavServer) delete(w http.ResponseWriter, r *http.Request) {
	h.deleteWithRetry(w, r, maxResourceStateRetries, nil)
}

// memberRemoval decides a DELETE of the member at memberPath in the collection
// at parentPath with acl.DecideRemoval, which needs DAV:unbind on the
// collection (RFC 3744 Appendix B) and, so as not to disclose the member to a
// principal that may know nothing of it, some privilege on the member. It
// answers it: a refusal to answer with, answerAsAbsent=true for the request
// to go on as for a missing member, to 404, or neither for the delete to go
// ahead.
//
// holding reports what the principal holds at the path it is given: the
// member's own ACL and its collection's at the member's path, the
// collection's alone at the collection's. Whether the member exists is looked
// up only for a principal its ACL refuses, the one case the decision reads
// it, so nothing about a member is read for a principal who may know nothing
// of it.
func memberRemoval(memberPath, parentPath string, exists func() (bool, error), holding func(decisionPath string) (acl.Holding, error), unbind func() (bool, error)) (refusal error, answerAsAbsent bool, err error) {
	onMember, err := holding(memberPath)
	if err != nil {
		return nil, false, err
	}
	onCollection, err := holding(parentPath)
	if err != nil {
		return nil, false, err
	}
	canUnbind, err := unbind()
	if err != nil {
		return nil, false, err
	}
	isThere := false
	if onMember == acl.HoldsDenied {
		if isThere, err = exists(); err != nil {
			return nil, false, err
		}
	}
	switch acl.DecideRemoval(onMember, onCollection, canUnbind, isThere) {
	case acl.RemovalAllowed:
		return nil, false, nil
	case acl.RemovalRefused:
		return requirePrivilegeAt(errPrivilegeNotGranted, parentPath, "unbind"), false, nil
	case acl.RemovalDenied:
		return requirePrivilegeAt(errForbidden, parentPath, "unbind"), false, nil
	default:
		return nil, true, nil
	}
}

// removalHolding turns the answer to whether a principal holds any privilege
// at a path into what acl.DecideRemoval reads: some held, every one refused,
// or nothing decided.
func removalHolding(err error) (acl.Holding, error) {
	switch {
	case err == nil:
		return acl.HoldsSome, nil
	case errors.Is(err, errForbidden):
		return acl.HoldsDenied, nil
	case errors.Is(err, store.ErrNotFound):
		return acl.HoldsNothing, nil
	default:
		return acl.HoldsNothing, err
	}
}

// privilegeHeld turns a privilege check's error into whether the privilege is
// held: a refusal or a missing object is not held, and any other error is
// returned.
func privilegeHeld(err error) (bool, error) {
	switch {
	case err == nil:
		return true, nil
	case isPrivilegeRefusal(err), errors.Is(err, store.ErrNotFound):
		return false, nil
	default:
		return false, err
	}
}

// calendarMemberRemoval is memberRemoval for a member of calendarID.
func (h *DavServer) calendarMemberRemoval(ctx context.Context, user *store.User, calendarID int64, memberPath string, exists func() (bool, error)) (refusal error, answerAsAbsent bool, err error) {
	parentPath := path.Dir(memberPath)
	var cal *store.Calendar
	holding := func(decisionPath string) (acl.Holding, error) {
		held, loaded, err := h.calendarRemovalHolding(ctx, user, calendarID, decisionPath)
		if cal == nil {
			cal = loaded
		}
		return held, err
	}
	unbind := func() (bool, error) {
		if cal == nil {
			loaded, err := h.getCalendar(ctx, calendarID)
			if errors.Is(err, store.ErrNotFound) {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			cal = loaded
		}
		return privilegeHeld(h.requireCalendarPrivilege(ctx, user, cal, parentPath, "unbind"))
	}
	return memberRemoval(memberPath, parentPath, exists, holding, unbind)
}

// addressBookMemberRemoval is memberRemoval for a member of book.
func (h *DavServer) addressBookMemberRemoval(ctx context.Context, user *store.User, book *store.AddressBook, memberPath string, exists func() (bool, error)) (refusal error, answerAsAbsent bool, err error) {
	parentPath := path.Dir(memberPath)
	return memberRemoval(memberPath, parentPath, exists,
		func(decisionPath string) (acl.Holding, error) {
			return removalHolding(h.requireAnyAddressBookPrivilege(ctx, user, book, decisionPath))
		},
		func() (bool, error) {
			return privilegeHeld(h.requireAddressBookPrivilege(ctx, user, book, parentPath, "unbind"))
		})
}

// deleteWithRetry answers a DELETE. A retry passes bound, the collection its
// first attempt resolved, which the Request-URI must still name: see
// retriedMember.
func (h *DavServer) deleteWithRetry(w http.ResponseWriter, r *http.Request, retries int, bound *int64) {
	h.logger().Trace("Delete", "DELETE %s", r.URL.Path)
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	cleanPath := path.Clean(r.URL.Path)
	if target := parsedDAVTarget(r.Context(), cleanPath); target.isCalendarCollection() {
		h.deleteCalendarCollection(w, r, user, target.CollectionSegment, cleanPath, retries, bound)
		return
	}
	if calendarID, uid, matched, err := h.parseCalendarResourcePath(r.Context(), user, cleanPath); err != nil {
		writeResolutionError(w, err, "failed to load calendar")
		return
	} else if matched {
		if collectionRebound(w, bound, calendarID) {
			return
		}
		h.deleteCalendarObject(w, r, user, calendarID, uid, cleanPath, retries)
		return
	}
	if addressBookID, resourceName, matched, err := h.parseAddressBookResourcePath(r.Context(), user, cleanPath); err != nil {
		writeResolutionError(w, err, "failed to load address book")
		return
	} else if matched {
		if collectionRebound(w, bound, addressBookID) {
			return
		}
		h.deleteContact(w, r, user, addressBookID, resourceName, cleanPath, retries)
		return
	}
	http.Error(w, "unsupported path", http.StatusBadRequest)
}

// collectionRebound answers 409 and reports true when a retry's Request-URI
// now resolves to collectionID rather than bound, the collection its first
// attempt resolved.
func collectionRebound(w http.ResponseWriter, bound *int64, collectionID int64) bool {
	if bound == nil || *bound == collectionID {
		return false
	}
	http.Error(w, "collection changed while writing; retry the request", http.StatusConflict)
	return true
}

// deleteCalendarObject answers a DELETE of the calendar object stored as uid
// in calendarID. The event is read without its body: the delete is decided on
// its identity and validators, which store.EventDAVResourceState pins.
func (h *DavServer) deleteCalendarObject(w http.ResponseWriter, r *http.Request, user *store.User, calendarID int64, uid, cleanPath string, retries int) {
	aclGuard, err := h.calendarMemberWriteGuard(r.Context(), user, calendarID, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	readEvent := func() (*store.Event, error) {
		return memberReadWithoutBody(h.store.Events.ListMetadataByResourceNames(r.Context(), calendarID, []string{uid}))
	}
	var existing *store.Event
	loaded := false
	refusal, answerAsAbsent, err := h.calendarMemberRemoval(r.Context(), user, calendarID, cleanPath, func() (bool, error) {
		event, err := readEvent()
		if err != nil {
			return false, err
		}
		existing, loaded = event, true
		return event != nil, nil
	})
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	if refusal != nil {
		_ = writePrivilegeRequirementError(w, refusal)
		return
	}
	if answerAsAbsent {
		existing = nil
	} else if !loaded {
		existing, err = readEvent()
		if err != nil {
			writeServerFailure(w, err, "failed to load event")
			return
		}
	}
	// RFC 9110 §13.2.1: preconditions are not evaluated when the request
	// would otherwise fail, so a missing member answers 404 under If-Match.
	if existing == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	lockPreconditions, canonicalPath, ok := h.requireMemberDelete(w, r, user, cleanPath, eventValidators(existing))
	if !ok {
		return
	}
	defer invalidateDAVRequestState(r.Context())
	expected := store.EventDAVResourceState(existing)
	expected.ACL = aclGuard
	err = h.store.DeleteEventAndState(r.Context(), calendarID, expected, canonicalPath, lockPreconditions)
	h.writeMemberDeleteResult(w, r, err, retries, "event", "calendar", existing.UID, calendarID)
}

// deleteContact answers a DELETE of the contact stored as resourceName in
// addressBookID. The contact is read without its body, as deleteCalendarObject
// reads an event.
func (h *DavServer) deleteContact(w http.ResponseWriter, r *http.Request, user *store.User, addressBookID int64, resourceName, cleanPath string, retries int) {
	aclGuard, err := h.aclGuard(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	book, err := h.getAddressBook(r.Context(), addressBookID)
	if err != nil {
		writeCollectionLoadError(w, err)
		return
	}
	existing, err := memberReadWithoutBody(h.store.Contacts.ListMetadataByResourceNames(r.Context(), addressBookID, []string{resourceName}))
	if err != nil {
		writeServerFailure(w, err, "failed to load contact")
		return
	}
	refusal, answerAsAbsent, err := h.addressBookMemberRemoval(r.Context(), user, book, cleanPath, func() (bool, error) { return existing != nil, nil })
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	if refusal != nil {
		_ = writePrivilegeRequirementError(w, refusal)
		return
	}
	if answerAsAbsent {
		existing = nil
	}
	if existing == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	lockPreconditions, canonicalPath, ok := h.requireMemberDelete(w, r, user, cleanPath, contactValidators(existing))
	if !ok {
		return
	}
	defer invalidateDAVRequestState(r.Context())
	expected := store.ContactDAVResourceState(existing)
	expected.ACL = aclGuard
	err = h.store.DeleteContactAndState(r.Context(), addressBookID, expected, canonicalPath, lockPreconditions)
	h.writeMemberDeleteResult(w, r, err, retries, "contact", "address book", existing.UID, addressBookID)
}

// requireMemberDelete makes the checks every member DELETE makes once
// authorized, in this order: locks on the member and its collection, the
// request's preconditions against validators, the canonical path, and the
// lock preconditions for the store to re-check.
func (h *DavServer) requireMemberDelete(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, validators resourceValidators) (lockPreconditions []store.LockPrecondition, canonicalPath string, ok bool) {
	lockPaths := []string{cleanPath, path.Dir(cleanPath)}
	if !h.requireLocks(w, r, resourceLockedMessage, lockPaths...) {
		return nil, "", false
	}
	held, ok := h.requireWritePreconditions(w, r, validators)
	if !ok {
		return nil, "", false
	}
	canonicalPath, err := h.canonicalDAVPath(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource state")
		return nil, "", false
	}
	lockPreconditions, ok = h.requireLockPreconditions(w, r, held, lockPaths...)
	return lockPreconditions, canonicalPath, ok
}

// writeMemberDeleteResult answers the store's outcome for a member DELETE:
// 204, 423, 409 once retries are spent (otherwise it re-runs the request
// after invalidateRequestResolution), else a server failure with a log entry.
func (h *DavServer) writeMemberDeleteResult(w http.ResponseWriter, r *http.Request, err error, retries int, memberKind, collectionKind, uid string, collectionID int64) {
	switch {
	case err == nil:
		h.logger().Info("Delete", "deleted %s %q from %s %d", memberKind, uid, collectionKind, collectionID)
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, store.ErrLockConflict):
		writeLocked(w)
	case errors.Is(err, store.ErrResourceStateChanged):
		if retries <= 0 {
			http.Error(w, "resource changed while deleting; retry the request", http.StatusConflict)
			return
		}
		if err := h.invalidateRequestResolution(r); err != nil {
			writeServerFailure(w, err, "failed to resolve resource")
			return
		}
		h.deleteWithRetry(w, r, retries-1, &collectionID)
	default:
		h.logger().Error("Delete", "failed to delete %s %q from %s %d: %v", memberKind, uid, collectionKind, collectionID, err)
		writeServerFailure(w, err, "failed to delete")
	}
}

func (h *DavServer) deleteCalendarCollection(w http.ResponseWriter, r *http.Request, user *store.User, sourceSegment, cleanPath string, retries int, bound *int64) {
	sourceID, resolved, err := h.resolveCalendarID(r.Context(), user, sourceSegment)
	if err == nil && !resolved {
		err = store.ErrNotFound
	}
	if err != nil {
		writeResolutionError(w, err, "failed to resolve calendar")
		return
	}
	if collectionRebound(w, bound, sourceID) {
		return
	}
	sourceCalendar, err := h.getCalendar(r.Context(), sourceID)
	if err != nil {
		writeCollectionLoadError(w, err)
		return
	}
	if sourceCalendar.UserID != user.ID {
		http.Error(w, "calendar not found", http.StatusNotFound)
		return
	}
	if err := h.requireACLPrivilege(r.Context(), user, calendarPrefix, "unbind"); err != nil {
		_ = writePrivilegeRequirementError(w, requirePrivilegeAt(err, calendarPrefix, "unbind"))
		return
	}
	source := &store.CalendarAccess{Calendar: *sourceCalendar}
	lockPaths := []string{cleanPath, path.Dir(cleanPath)}
	if !h.requireLocks(w, r, resourceLockedMessage, lockPaths...) {
		return
	}
	held, ok := h.requireWritePreconditions(w, r, collectionValidators(buildSyncToken(syncKindCalendar, source.ID, source.UpdatedAt)))
	if !ok {
		return
	}
	events, err := h.store.ListCalendarMemberMetadata(r.Context(), source.ID)
	if err != nil {
		writeServerFailure(w, err, "failed to load calendar members")
		return
	}
	members := make([]store.CalendarCollectionMember, 0, len(events))
	for i := range events {
		event := &events[i]
		members = append(members, store.CalendarCollectionMember{
			ID: event.ID, UID: event.UID, ResourceName: eventResourceName(*event), ETag: event.ETag,
		})
	}
	for i := range members {
		lockPaths = append(lockPaths, calendarMemberLockPath(cleanPath, members[i].ResourceName))
	}
	lockedBelow, err := h.lockedPathsBelow(r.Context(), calendarCollectionResourcePath(source.ID))
	if err != nil {
		writeResolutionError(w, err, "failed to verify lock state")
		return
	}
	lockPaths = append(lockPaths, lockedBelow...)
	if !h.requireLocks(w, r, resourceLockedMessage, lockPaths...) {
		return
	}
	lockPreconditions, ok := h.requireLockPreconditions(w, r, held, lockPaths...)
	if !ok {
		return
	}
	defer invalidateDAVRequestState(r.Context())
	_, err = h.store.TransferCalendarCollection(r.Context(), store.CalendarCollectionTransfer{
		Operation:          store.CalendarCollectionDelete,
		SourceID:           source.ID,
		ExpectedSourceCTag: source.CTag,
		SourceStatePath:    calendarCollectionResourcePath(source.ID),
		Members:            members,
		LockPreconditions:  lockPreconditions,
		RevalidateMembers:  store.RemovedCalendarCollectionMembers,
	})
	if err != nil {
		switch {
		case errors.Is(err, store.ErrLockTokenWithdrawn) && retries > 0:
			// A lock the If header held through is gone; the request is
			// evaluated again against the collection and locks as they stand.
			if err := h.invalidateRequestResolution(r); err != nil {
				writeServerFailure(w, err, "failed to resolve resource")
				return
			}
			h.deleteWithRetry(w, r, retries-1, &sourceID)
		case errors.Is(err, store.ErrResourceStateChanged):
			http.Error(w, "calendar changed while deleting", http.StatusConflict)
		case errors.Is(err, store.ErrLockConflict):
			writeLocked(w)
		case errors.Is(err, store.ErrNotFound):
			http.Error(w, "calendar not found", http.StatusNotFound)
		default:
			writeServerFailure(w, err, "failed to delete calendar collection")
		}
		return
	}
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusNoContent)
}
