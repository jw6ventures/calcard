package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// transferCalendarCollection answers a COPY or MOVE of the calendar collection
// named by sourceSegment, retrying while the store reports changed state. A
// retry passes bound, its first attempt's transfer: the URLs must still name
// the source and any destination that attempt resolved.
func (h *DavServer) transferCalendarCollection(w http.ResponseWriter, r *http.Request, req copyMoveRequest, sourceSegment, depth string, operation store.CalendarCollectionTransferOperation, retries int, bound *store.CalendarCollectionTransfer) {
	user, sourcePath, destinationPath, overwrite := req.user, req.srcPath, req.destPath, req.overwrite
	if cleanDAVPath(sourcePath) == cleanDAVPath(destinationPath) {
		writeDAVError(w, http.StatusForbidden, "cannot-copy-move-onto-itself")
		return
	}
	aclGuard, err := h.aclGuard(r.Context(), user, sourcePath, destinationPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	destinationSlug, status, err := h.calendarCollectionTransferDestination(r, user, destinationPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve destination")
		return
	}
	if status != 0 {
		writeCalDAVError(w, status, conditionCalendarLocationOK)
		return
	}

	sourceID, resolved, err := h.resolveCalendarID(r.Context(), user, sourceSegment)
	if err == nil && !resolved {
		err = store.ErrNotFound
	}
	if err != nil {
		writeResolutionError(w, err, "failed to resolve source calendar")
		return
	}
	if bound != nil && collectionRebound(w, &bound.SourceID, sourceID) {
		return
	}
	var source *store.CalendarAccess
	if operation == store.CalendarCollectionCopy {
		source, err = h.loadCalendarWithPrivilege(r.Context(), user, sourceID, sourcePath, "read")
		if err != nil {
			_ = writePrivilegeRequirementError(w, requirePrivatePrivilegeAt(err, sourcePath, "read"))
			return
		}
	} else {
		calendar, loadErr := h.getCalendar(r.Context(), sourceID)
		if loadErr != nil {
			writeResolutionError(w, loadErr, "failed to resolve source")
			return
		}
		source = &store.CalendarAccess{Calendar: *calendar}
	}
	if operation == store.CalendarCollectionMove {
		if source.UserID != user.ID {
			http.Error(w, "source calendar not found", http.StatusNotFound)
			return
		}
		if err := h.requireACLPrivilege(r.Context(), user, calendarPrefix, "unbind"); err != nil {
			_ = writePrivilegeRequirementError(w, requirePrivilegeAt(err, calendarPrefix, "unbind"))
			return
		}
	}

	destination, err := h.ownedCalendarAtDestination(r, user, destinationSlug)
	if err != nil {
		if errors.Is(err, errAmbiguousCalendar) {
			http.Error(w, "ambiguous destination calendar", http.StatusConflict)
			return
		}
		writeServerFailure(w, err, "failed to resolve destination calendar")
		return
	}
	if bound != nil && bound.ExpectedDestination.Exists && (destination == nil || destination.ID != bound.ExpectedDestination.ID) {
		http.Error(w, "collection changed while writing; retry the request", http.StatusConflict)
		return
	}
	if destination != nil && destination.ID == source.ID {
		writeDAVError(w, http.StatusForbidden, "cannot-copy-move-onto-itself")
		return
	}
	if destination != nil && !overwrite {
		http.Error(w, "destination exists", http.StatusPreconditionFailed)
		return
	}
	if err := h.requireACLPrivilege(r.Context(), user, calendarPrefix, "bind"); err != nil {
		_ = writePrivilegeRequirementError(w, requirePrivilegeAt(err, calendarPrefix, "bind"))
		return
	}
	if destination != nil {
		if err := h.requireACLPrivilege(r.Context(), user, calendarPrefix, "unbind"); err != nil {
			_ = writePrivilegeRequirementError(w, requirePrivilegeAt(err, calendarPrefix, "unbind"))
			return
		}
	}
	lockPaths := []string{destinationPath, path.Dir(destinationPath)}
	if operation == store.CalendarCollectionMove {
		lockPaths = append(lockPaths, sourcePath, path.Dir(sourcePath))
	}
	if !h.requireLocks(w, r, resourceLockedMessage, lockPaths...) {
		return
	}
	held, ok := h.requireWritePreconditions(w, r, collectionValidators(buildSyncToken(syncKindCalendar, source.ID, source.UpdatedAt)))
	if !ok {
		return
	}
	var sourceMembers []store.Event
	if operation == store.CalendarCollectionMove || depth != "0" {
		sourceMembers, err = h.store.ListCalendarMemberMetadata(r.Context(), source.ID)
		if err != nil {
			writeServerFailure(w, err, "failed to load source calendar members")
			return
		}
	}
	var removed []removedCalendarMembers
	if destination != nil {
		destinationMembers, err := h.store.ListCalendarMemberMetadata(r.Context(), destination.ID)
		if err != nil {
			writeServerFailure(w, err, "failed to load destination calendar members")
			return
		}
		removed = append(removed, removedCalendarMembers{calendarID: destination.ID, requestPath: destinationPath, members: destinationMembers})
	}
	if operation == store.CalendarCollectionMove {
		removed = append(removed, removedCalendarMembers{calendarID: source.ID, requestPath: sourcePath, members: sourceMembers})
	}
	if len(removed) != 0 {
		memberPaths, err := h.removedMemberLockPaths(r.Context(), removed)
		if err != nil {
			writeResolutionError(w, err, "failed to verify lock state")
			return
		}
		lockPaths = append(lockPaths, memberPaths...)
		if !h.requireLocks(w, r, resourceLockedMessage, lockPaths...) {
			return
		}
	}
	members, failures, preflight, err := h.preflightCalendarCollectionMembers(r.Context(), user, source, sourceMembers, operation)
	if err != nil {
		writeServerFailure(w, err, "failed to load source calendar members")
		return
	}
	if len(failures) != 0 {
		writeCalendarCollectionMemberFailures(w, failures)
		return
	}
	lockPreconditions, ok := h.requireLockPreconditions(w, r, held, lockPaths...)
	if !ok {
		return
	}
	destinationState := store.CalendarCollectionState{}
	destinationStatePath := ""
	destinationLockPath := ""
	if destination != nil {
		destinationState = store.CalendarCollectionState{Exists: true, ID: destination.ID, CTag: destination.CTag}
		destinationStatePath = calendarCollectionResourcePath(destination.ID)
		destinationLockPath = destinationStatePath
	} else {
		destinationLockPath, err = h.canonicalDAVPath(r.Context(), user, destinationPath)
		if err != nil {
			writeServerFailure(w, err, "failed to resolve destination lock path")
			return
		}
	}
	transfer := store.CalendarCollectionTransfer{
		Operation:            operation,
		Depth:                depth,
		Overwrite:            overwrite,
		SourceID:             source.ID,
		ExpectedSourceCTag:   source.CTag,
		SourceStatePath:      calendarCollectionResourcePath(source.ID),
		DestinationOwnerID:   user.ID,
		DestinationSlug:      destinationSlug,
		ExpectedDestination:  destinationState,
		DestinationStatePath: destinationStatePath,
		DestinationLockPath:  destinationLockPath,
		Members:              members,
		LockPreconditions:    lockPreconditions,
		ExpectedACL:          aclGuard,
		AuthorizeMembers:     preflight.authorize,
		RevalidateMembers:    preflight.revalidate,
	}
	defer invalidateDAVRequestState(r.Context())
	result, err := h.store.TransferCalendarCollection(r.Context(), transfer)
	var memberFailures calendarCollectionMemberFailures
	if errors.As(err, &memberFailures) {
		writeCalendarCollectionMemberFailures(w, memberFailures)
		return
	}
	var quotaFailure *store.DeadPropertyCopyQuotaError
	if errors.As(err, &quotaFailure) {
		writeCalendarCollectionCopyQuotaFailure(w, transfer.SourceStatePath, requestCollectionHref(sourcePath), quotaFailure)
		return
	}
	if errors.Is(err, store.ErrResourceStateChanged) && retries > 0 {
		// The collection, its members or the ACL the request was authorized
		// against changed; the next attempt re-reads all of them, and the
		// members the If header's URLs name.
		if err := h.invalidateRequestResolution(r); err != nil {
			writeServerFailure(w, err, "failed to resolve resource")
			return
		}
		if bound == nil {
			bound = &transfer
		}
		h.transferCalendarCollection(w, r, req, sourceSegment, depth, operation, retries-1, bound)
		return
	}
	if err != nil {
		switch {
		case errors.Is(err, store.ErrPreconditionFailed):
			http.Error(w, "collection changed while transferring", http.StatusPreconditionFailed)
		case errors.Is(err, store.ErrResourceStateChanged):
			http.Error(w, "collection changed while transferring; retry the request", http.StatusConflict)
		case errors.Is(err, store.ErrLockConflict):
			writeLocked(w)
		case errors.Is(err, store.ErrConflict):
			http.Error(w, "destination conflict", http.StatusConflict)
		case errors.Is(err, store.ErrDeadPropertyQuota):
			writeInsufficientStorage(w)
		case errors.Is(err, store.ErrNotFound):
			http.Error(w, "source calendar not found", http.StatusNotFound)
		default:
			h.logger().Error("CalendarCollectionTransfer", "%s calendar %d failed: %v", operation, source.ID, err)
			writeServerFailure(w, err, "failed to transfer calendar collection")
		}
		return
	}
	w.Header().Set("Cache-Control", "no-cache")
	if result != nil && result.Calendar != nil {
		w.Header().Set("Location", calendarCollectionResourcePath(result.Calendar.ID)+"/")
	}
	if result != nil && !result.Created {
		w.WriteHeader(http.StatusNoContent)
	} else {
		w.WriteHeader(http.StatusCreated)
	}
}

// writeCalendarCollectionCopyQuotaFailure answers a collection COPY the store
// refused because a copied resource's dead properties would pass the
// per-resource quotas: RFC 4918 §11.5's 507 (Insufficient Storage). When the
// collection itself is one, that is the answer to the request. Otherwise
// RFC 4918 §9.8.5 makes it a 207 naming each refused member at the source,
// as writeCalendarCollectionMemberFailures names members the preflight
// refused; nothing was written either way. stateRoot is the collection's
// state path, which the store names the refused resources by; sourceHref is
// the collection as the request named it, which their hrefs are rooted at, so
// a client matches each to the member it copied.
func writeCalendarCollectionCopyQuotaFailure(w http.ResponseWriter, stateRoot, sourceHref string, quota *store.DeadPropertyCopyQuotaError) {
	var failures []calendarCollectionMemberFailure
	for _, sourcePath := range quota.SourcePaths {
		resourceName, member := strings.CutPrefix(sourcePath, strings.TrimSuffix(stateRoot, "/")+"/")
		if !member || resourceName == "" {
			writeInsufficientStorage(w)
			return
		}
		failures = append(failures, calendarCollectionMemberFailure{
			href:  calendarObjectHref(sourceHref, resourceName),
			fault: &calendarObjectFault{status: http.StatusInsufficientStorage},
		})
	}
	writeCalendarCollectionMemberFailures(w, failures)
}

func (h *DavServer) calendarCollectionTransferDestination(r *http.Request, user *store.User, destinationPath string) (string, int, error) {
	target := parsedDAVTarget(r.Context(), destinationPath)
	if !target.Valid || target.Domain != davPathCalendar || target.Resource || target.CollectionSegment == "" {
		return "", http.StatusForbidden, nil
	}
	if isNumericName(target.CollectionSegment) || !isValidCalendarSlug(strings.ToLower(target.CollectionSegment)) {
		return "", http.StatusForbidden, nil
	}
	name, status, err := h.mkcalendarLocation(r.Context(), user, destinationPath)
	if err != nil || status != 0 {
		return "", status, err
	}
	return strings.ToLower(name), 0, nil
}

func (h *DavServer) ownedCalendarAtDestination(r *http.Request, user *store.User, slug string) (*store.Calendar, error) {
	calendars, err := h.store.Calendars.ListByUser(r.Context(), user.ID)
	if err != nil {
		return nil, err
	}
	var match *store.Calendar
	for i := range calendars {
		calendar := &calendars[i]
		if (calendar.Slug != nil && strings.EqualFold(*calendar.Slug, slug)) || (calendar.Slug == nil && strings.EqualFold(calendar.Name, slug)) {
			if match != nil {
				return nil, errAmbiguousCalendar
			}
			matched := *calendar
			match = &matched
		}
	}
	return match, nil
}

type calendarCollectionMemberFailure struct {
	href  string
	fault *calendarObjectFault
}

// calendarCollectionMemberFailures is the error a revalidation that finds
// members the destination cannot store fails the transfer with.
type calendarCollectionMemberFailures []calendarCollectionMemberFailure

func (f calendarCollectionMemberFailures) Error() string {
	return fmt.Sprintf("%d calendar collection members cannot be transferred", len(f))
}

// removedCalendarMembers is a collection whose members a transfer removes from
// requestPath, the path the request named it by.
type removedCalendarMembers struct {
	calendarID  int64
	requestPath string
	members     []store.Event
}

// removedMemberLockPaths lists the paths below the removed collections whose
// locks the transfer needs the tokens of: each member's, and each lock's own,
// a lock-null resource having no member to be found by.
func (h *DavServer) removedMemberLockPaths(ctx context.Context, removed []removedCalendarMembers) ([]string, error) {
	var lockPaths []string
	for _, collection := range removed {
		for i := range collection.members {
			lockPaths = append(lockPaths, calendarMemberLockPath(collection.requestPath, eventResourceName(collection.members[i])))
		}
		lockedBelow, err := h.lockedPathsBelow(ctx, calendarCollectionResourcePath(collection.calendarID))
		if err != nil {
			return nil, err
		}
		lockPaths = append(lockPaths, lockedBelow...)
	}
	return lockPaths, nil
}

// calendarCollectionPreflight checks source's members for a transfer of them
// as preflightCalendarCollectionMembers checked the ones it read.
type calendarCollectionPreflight struct {
	user      *store.User
	source    *store.CalendarAccess
	operation store.CalendarCollectionTransferOperation
	// collectionACL is the source's own ACL as the preflight read it, which
	// the transfer's ACL guard holds in place.
	collectionACL []store.ACLEntry
	// bodyBatchBytes bounds the stored bodies one read holds.
	bodyBatchBytes int
	// textBytes is how much summary, description and location text the checked
	// members carry, at most maxTransferTextBytes.
	textBytes int
}

// maxTransferTextBytes bounds the member text a transfer holds from its
// preflight to its write. Members past it leave their text for the store to
// read back from their bodies.
const maxTransferTextBytes = 4 << 20

// preflightCalendarCollectionMembers checks events, source's members read
// without their bodies, as members of the transfer.
func (h *DavServer) preflightCalendarCollectionMembers(ctx context.Context, user *store.User, source *store.CalendarAccess, events []store.Event, operation store.CalendarCollectionTransferOperation) ([]store.CalendarCollectionMember, []calendarCollectionMemberFailure, *calendarCollectionPreflight, error) {
	preflight := &calendarCollectionPreflight{user: user, source: source, operation: operation, bodyBatchBytes: h.reportBodyBatchBytes()}
	var entries map[string][]store.ACLEntry
	if operation == store.CalendarCollectionCopy {
		var err error
		if entries, err = h.prefetchMemberACLEntries(ctx, user, calendarCollectionResourcePath(source.ID), memberNames(events, eventResourceName)); err != nil {
			return nil, nil, nil, err
		}
		preflight.collectionACL = entries[calendarCollectionResourcePath(source.ID)]
	}
	readable, unreadable := preflight.readableMembers(events, entries)
	members, failures, err := preflight.checkBodies(ctx, readable, func(ctx context.Context, ids []int64, maxBytes int) (store.MemberBodies[store.Event], error) {
		return h.store.Events.ReadBodies(ctx, source.ID, ids, maxBytes)
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return members, append(unreadable, failures...), preflight, nil
}

// authorize is the transfer's AuthorizeMembers: it decides a COPY's read
// privilege on every stored member again, under the transfer's locks, from the
// ACL entries the transaction read at their paths.
func (p *calendarCollectionPreflight) authorize(stored []store.Event, memberACL []store.ACLEntry) error {
	entries := groupACLEntriesByPath(memberACL, len(stored)+1)
	entries[calendarCollectionResourcePath(p.source.ID)] = p.collectionACL
	if _, failures := p.readableMembers(stored, entries); len(failures) != 0 {
		return calendarCollectionMemberFailures(failures)
	}
	return nil
}

// revalidate is the transfer's RevalidateMembers: it checks the bodies of the
// members that changed after the preflight read them, under the transfer's
// locks. authorize has decided that they may be read.
func (p *calendarCollectionPreflight) revalidate(ctx context.Context, changed []store.Event, readBodies store.CalendarBodyReader) ([]store.CalendarCollectionMember, error) {
	members, failures, err := p.checkBodies(ctx, changed, readBodies)
	if err != nil {
		return nil, err
	}
	if len(failures) != 0 {
		return nil, calendarCollectionMemberFailures(failures)
	}
	return members, nil
}

// checkBodies validates the bodies of readable, the members the transfer may
// read, as members of the transfer, each under its stored name unchanged.
// Bodies are read a bounded batch at a time, and only their hashes kept. A
// member deleted or renamed since readable was read is left out: the store
// hands whatever is stored in its place to authorize and revalidate.
func (p *calendarCollectionPreflight) checkBodies(ctx context.Context, readable []store.Event, readBodies store.CalendarBodyReader) ([]store.CalendarCollectionMember, []calendarCollectionMemberFailure, error) {
	// One pool serves every member this check reads, so the recurrence and
	// observance work of the whole collection is bounded, not each member's
	// alone.
	pool := ical.NewRequestWork(ctx, transferWorkBudget(len(readable)))
	var failures []calendarCollectionMemberFailure
	members := make([]store.CalendarCollectionMember, 0, len(readable))
	for len(readable) > 0 {
		ids := make([]int64, min(len(readable), multistatusPageSize))
		for i := range ids {
			ids[i] = readable[i].ID
		}
		bodies, err := readBodies(ctx, ids, p.bodyBatchBytes)
		if err != nil {
			return nil, nil, err
		}
		if bodies.Read < 1 || bodies.Read > len(ids) {
			return nil, nil, fmt.Errorf("member body read settled %d of %d members", bodies.Read, len(ids))
		}
		for i := range bodies.Members {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			event := &bodies.Members[i].Row
			if eventResourceName(*event) != eventResourceName(readable[bodies.Members[i].Ref]) {
				continue
			}
			member, fault := p.checkBody(event, pool)
			if fault != nil {
				failures = append(failures, calendarCollectionMemberFailure{href: calendarObjectConflictHref(p.source.ID, event), fault: fault})
				continue
			}
			members = append(members, member)
		}
		readable = readable[bodies.Read:]
	}
	return members, failures, nil
}

// readableMembers splits events into those the transfer may read and a failure
// for each a COPY may not, deciding each from entries, the ACL stored at the
// source and at each event's path. A member with no URL of its own goes with
// the collection on the collection's terms (calendarCollectionTransferDecision).
// A MOVE needs no read privilege on its members.
func (p *calendarCollectionPreflight) readableMembers(events []store.Event, entries map[string][]store.ACLEntry) ([]store.Event, []calendarCollectionMemberFailure) {
	if p.operation != store.CalendarCollectionCopy {
		return events, nil
	}
	policy := calendarMemberPolicy(p.source)
	decider := newBatchedObjectACLDecider(p.user, p.source.UserID, calendarCollectionResourcePath(p.source.ID), entries)
	readable := make([]store.Event, 0, len(events))
	var failures []calendarCollectionMemberFailure
	for i := range events {
		if calendarCollectionTransferDecision(policy, eventResourceName(events[i]), "read", decider) != memberAccessGranted {
			failures = append(failures, calendarCollectionMemberFailure{
				href: calendarObjectConflictHref(p.source.ID, &events[i]), fault: &calendarObjectFault{status: http.StatusNotFound},
			})
			continue
		}
		readable = append(readable, events[i])
	}
	return readable, failures
}

// checkBody validates event's body and returns it as a member that retains
// none of the body.
func (p *calendarCollectionPreflight) checkBody(event *store.Event, pool *ical.RequestWork) (store.CalendarCollectionMember, *calendarObjectFault) {
	validated, fault := validateTransferredCalendarObject(event.RawICAL, p.source, pool)
	if fault != nil {
		if pool.Exhausted() {
			// A member refused once the transfer's work ran out was not
			// shown invalid; it is one this transfer cannot afford to
			// validate, which max-instances names.
			fault = forbiddenFault(conditionMaxInstances)
		}
		return store.CalendarCollectionMember{}, fault
	}
	member := store.CalendarCollectionMember{
		ID: event.ID, UID: event.UID, ResourceName: eventResourceName(*event),
		BodyHash: store.HashCalendarBody(event.RawICAL), ETag: event.ETag,
	}
	member.Metadata, member.TextOmitted = p.retainedMetadata(validated.Analysis.Metadata)
	// A COPY is a new resource with an ETag of its own; a MOVE keeps the
	// member's.
	if p.operation == store.CalendarCollectionCopy {
		member.NewETag = newCopyETag(event.RawICAL, p.source.ID)
	}
	return member, nil
}

// retainedMetadata returns metadata without references into the body it was
// read from, and without its text, reporting so, when that would pass
// maxTransferTextBytes.
func (p *calendarCollectionPreflight) retainedMetadata(metadata store.EventWriteMetadata) (retained *store.EventWriteMetadata, textOmitted bool) {
	text := []**string{&metadata.Summary, &metadata.Description, &metadata.Location}
	size := 0
	for _, value := range text {
		if *value != nil {
			size += len(**value)
		}
	}
	textOmitted = p.textBytes+size > maxTransferTextBytes
	if !textOmitted {
		p.textBytes += size
	}
	for _, value := range text {
		switch {
		case textOmitted:
			*value = nil
		case *value != nil:
			// The text may be a substring of the body, which it would keep in
			// memory.
			*value = stringPtr(strings.Clone(**value))
		}
	}
	return &metadata, textOmitted
}

// writeCalendarCollectionMemberFailures reports a preflight that found members
// the destination cannot store. RFC 4918 §9.8.5 makes a partial COPY or MOVE a
// 207 naming each failing member, and §1.3 of RFC 4791 puts the precondition
// element under a DAV:error -- here inside each member's own DAV:response,
// because the precondition is a fact about that member rather than the request.
// Nothing has been written when this is reached, so the listed failures are the
// whole outcome rather than a partial result to undo.
func writeCalendarCollectionMemberFailures(w http.ResponseWriter, failures []calendarCollectionMemberFailure) {
	startXML(w, http.StatusMultiStatus)
	_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">`)
	for _, failure := range failures {
		var href strings.Builder
		_ = xml.EscapeText(&href, []byte(failure.href))
		_, _ = fmt.Fprintf(w, `<D:response><D:href>%s</D:href><D:status>HTTP/1.1 %d %s</D:status>`, href.String(), failure.fault.status, http.StatusText(failure.fault.status))
		// RFC 4918 §14.5: DAV:error carries at least one condition, so a
		// failure that names none, as a 507 does, has none.
		if len(failure.fault.conditions) != 0 {
			_, _ = fmt.Fprint(w, `<D:error>`)
			for _, condition := range failure.fault.conditions {
				_, _ = fmt.Fprintf(w, `<C:%s/>`, condition)
			}
			_, _ = fmt.Fprint(w, `</D:error>`)
		}
		_, _ = fmt.Fprint(w, `</D:response>`)
	}
	_, _ = fmt.Fprint(w, `</D:multistatus>`)
}

// writeCollectionLoadError answers a failure to load a collection: 404 for a
// missing one, 403 for a refused one, else a server failure status.
func writeCollectionLoadError(w http.ResponseWriter, err error) {
	status := serverFailureStatus(err)
	if errors.Is(err, store.ErrNotFound) {
		status = http.StatusNotFound
	} else if errors.Is(err, errForbidden) {
		status = http.StatusForbidden
	}
	writeStatusText(w, status)
}

// calendarMemberLockPath is the lock path of the member stored as resourceName
// in the calendar collection at collectionPath.
func calendarMemberLockPath(collectionPath, resourceName string) string {
	return strings.TrimSuffix(collectionPath, "/") + "/" + resourceName + ".ics"
}
