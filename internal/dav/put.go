package dav

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/httpcond"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/vcard"
)

// maxResourceStateRetries bounds how often a write re-reads the state it was
// authorized against and tries again after store.ErrResourceStateChanged.
//
// Nothing about such a request was wrong: it lost a race for the resource's
// create-or-update shape, and RFC 4918 §9.7 owes it the 201 or 204 the write
// itself earns, or the 412 its own conditional header earns. A bare 409 tells
// the client nothing it can act on, so the loser retries instead.
//
// Every loss means some other writer committed, so the bound is on how many
// writers contend for one resource rather than on elapsed time. Past it the
// write still answers 409, which keeps an adversarial client from holding a
// request open indefinitely.
const maxResourceStateRetries = 16

// checkConditional validates the request's If-Match and If-None-Match headers
// against the resource's entity tag.
func checkConditional(r *http.Request, etag string, exists bool) bool {
	return httpcond.Check(httpcond.ListField(r.Header, "If-Match"), httpcond.ListField(r.Header, "If-None-Match"), etag, exists)
}

// calendarAcceptsComponents reports whether every top-level component type in
// the submitted object appears in the target collection's
// CALDAV:supported-calendar-component-set. A collection carrying no set of its
// own falls back to the server default, which RFC 4791 §5.2.3 makes the meaning
// of an absent property.
func calendarAcceptsComponents(cal *store.CalendarAccess, components []calendarTopLevelComponent) bool {
	var stored []string
	if cal != nil {
		stored = cal.SupportedComponents
	}
	allowed := store.SupportedComponentsOrDefault(stored)
	for _, component := range components {
		if !slices.Contains(allowed, component.Type) {
			return false
		}
	}
	return true
}

func (h *DavServer) put(w http.ResponseWriter, r *http.Request) {
	h.logger().Trace("Put", "PUT %s", r.URL.Path)
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	// Each write is authorized before the locks are consulted or the body is
	// read, so a principal refused the write gets the same answer whatever
	// locks are held and whatever it sent.
	cleanPath := path.Clean(r.URL.Path)
	target := parsedDAVTarget(r.Context(), cleanPath)
	// RFC 4918 §9.7.2: a PUT to a collection is refused with 405, which RFC
	// 9110 §15.5.6 has carry the Allow header OPTIONS answers.
	if target.Valid && !target.Resource && target.Domain != davPathUnknown {
		w.Header().Set("Allow", h.resourceAllowHeader(r.Context(), cleanPath))
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if calendarID, resourceUID, matched, err := h.parseCalendarResourcePath(r.Context(), user, cleanPath); err != nil {
		writeResolutionError(w, err, "failed to load calendar")
		return
	} else if matched {
		h.putCalendarObject(w, r, user, calendarID, resourceUID, cleanPath)
		return
	}

	if addressBookID, resourceName, matched, err := h.parseAddressBookResourcePath(r.Context(), user, cleanPath); err != nil {
		writeResolutionError(w, err, "failed to load address book")
		return
	} else if matched {
		h.putContact(w, r, user, addressBookID, resourceName, cleanPath)
		return
	}

	if _, ok := readPutBody(w, r, davPathUnknown); ok {
		http.Error(w, "unsupported path", http.StatusBadRequest)
	}
}

// refusedPutContentHeaders refuses, and reports whether it refused, a PUT
// whose content is not the whole representation as it is to be stored. RFC
// 9110 §14.5 has a server that does not support partial PUT answer one
// carrying Content-Range with 400, rather than store the part as the whole;
// §8.4 answers a content coding the server does not decode with 415, and RFC
// 7694 §3 names in Accept-Encoding the one it does.
func refusedPutContentHeaders(w http.ResponseWriter, r *http.Request) bool {
	if r.Header.Get("Content-Range") != "" {
		http.Error(w, "partial PUT is not supported", http.StatusBadRequest)
		return true
	}
	for _, field := range r.Header.Values("Content-Encoding") {
		for coding := range strings.SplitSeq(field, ",") {
			if coding = strings.TrimSpace(coding); coding != "" && !strings.EqualFold(coding, "identity") {
				w.Header().Set("Accept-Encoding", "identity")
				http.Error(w, "unsupported content coding", http.StatusUnsupportedMediaType)
				return true
			}
		}
	}
	return false
}

// readPutBody reads a PUT body up to the resource size limit, answering the
// request itself when it cannot. domain picks how an oversized body is refused.
// The body is admitted and read into memory here, at this first read, after
// the checks the caller made before it (admittingBody), and taken without a
// copy.
//
// The locks the request read before the upload are dropped once it ends: one
// may have expired, or been taken, while the body was sent, and the lock
// decisions made after it, such as on the collection a new member joins, are
// the lock repository's as it judges expiry now.
func readPutBody(w http.ResponseWriter, r *http.Request, domain davPathDomain) ([]byte, bool) {
	writeTooLarge := func() {
		switch domain {
		case davPathCalendar:
			// §1.3: a body over the limit fails however often it is resubmitted.
			writeCalDAVError(w, http.StatusForbidden, conditionMaxResourceSize)
		case davPathAddressBook:
			writeCardDAVPrecondition(w, http.StatusRequestEntityTooLarge, conditionMaxResourceSize)
		default:
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		}
	}
	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		if errors.Is(err, errRequestTooLarge) {
			writeTooLarge()
		} else {
			writeBodyReadError(w, err)
		}
		return nil, false
	}
	invalidateRequestLocks(r.Context())
	return body, true
}

func (h *DavServer) putCalendarObject(w http.ResponseWriter, r *http.Request, user *store.User, calendarID int64, resourceUID, cleanPath string) {
	aclGuard, err := h.calendarMemberWriteGuard(r.Context(), user, calendarID, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	cal, existingByResource, ok := h.authorizeCalendarObjectTarget(w, r, user, calendarID, resourceUID, cleanPath)
	if !ok {
		return
	}
	if !h.requireLock(w, r, cleanPath) {
		return
	}
	if refusedPutContentHeaders(w, r) {
		return
	}
	held, ok := h.requireWritePreconditions(w, r, eventValidators(existingByResource))
	if !ok {
		return
	}
	body, ok := readPutBody(w, r, davPathCalendar)
	if !ok {
		return
	}
	req, ok := prepareCalendarPut(w, r, cal, calendarID, resourceUID, cleanPath, body)
	if !ok {
		return
	}
	if existingByResource == nil && !h.requireLock(w, r, path.Dir(cleanPath)) {
		return
	}
	// A validator may change the bytes it is handed in place; when traffic
	// capture records these same bytes, after the request, the PUT goes on
	// with a copy, so what is stored is as without capture and what capture
	// records is what the client sent.
	if bodySharedWithCapture(r) && h.davRegistry().hasPutValidator(cleanPath) {
		req.body = bytes.Clone(req.body)
	}

	if err := h.davRegistry().validatePut(PutValidation{
		Context:      r.Context(),
		User:         user,
		Request:      r,
		Path:         cleanPath,
		ResourceType: ResourceTypeCalendarObject,
		CollectionID: calendarID,
		ResourceName: req.resourceName,
		ContentType:  req.contentType,
		Body:         req.body,
		ETag:         req.etag,
	}); h.writeResponseError(w, err) {
		return
	}
	h.putCalendarWithRetry(w, r, user, req, aclGuard, existingByResource, held, maxResourceStateRetries)
}

// calendarPutRequest is a calendar object PUT's target and the body it stores,
// read and validated once however often the write is retried.
type calendarPutRequest struct {
	calendarID   int64
	resourceName string
	cleanPath    string
	contentType  string
	validated    *validatedCalendarObject
	body         []byte // the octets stored: validated.Body
	submitted    string // the octets as sent, for deciding whether the strong ETag may be returned
	etag         string
}

// prepareCalendarPut checks the body of a calendar PUT in the order the
// handler always has (content type and charset 403 supported-calendar-data,
// validation, missing Content-Type 403 supported-calendar-data, storable name
// 403 valid-calendar-object-resource) and answers the request itself when it
// refuses. cal is the collection loaded for the write.
func prepareCalendarPut(w http.ResponseWriter, r *http.Request, cal *store.CalendarAccess, calendarID int64, resourceName, cleanPath string, body []byte) (calendarPutRequest, bool) {
	contentType := strings.TrimSpace(r.Header.Get("Content-Type"))
	// RFC 5545 §3.1.4 makes UTF-8 the charset of iCalendar, and §6 has an
	// application accept US-ASCII, its subset.
	if contentType != "" && !(mediaTypeAdvertised(contentType, "text/calendar", calendarDataVersions) && declaresCharset(contentType, "utf-8", "us-ascii")) {
		writeCalDAVError(w, http.StatusForbidden, conditionSupportedCalendarData)
		return calendarPutRequest{}, false
	}
	submitted := string(body)
	validated, fault := validateCalendarObjectForStorage(submitted, cal)
	if fault != nil {
		writeCalendarObjectFault(w, fault)
		return calendarPutRequest{}, false
	}
	if contentType == "" {
		writeCalDAVError(w, http.StatusForbidden, conditionSupportedCalendarData)
		return calendarPutRequest{}, false
	}
	if !storableMemberName(resourceName) {
		writeCalDAVError(w, http.StatusForbidden, conditionValidCalendarObjectResource)
		return calendarPutRequest{}, false
	}
	if validated.Body != submitted {
		body = []byte(validated.Body)
	}
	return calendarPutRequest{
		calendarID:   calendarID,
		resourceName: resourceName,
		cleanPath:    cleanPath,
		contentType:  contentType,
		validated:    validated,
		body:         body,
		submitted:    submitted,
		etag:         fmt.Sprintf("%x", sha256.Sum256(body)),
	}, true
}

// putCalendarWithRetry writes req over existing, the state it was authorized
// against, under held, the If header list its preconditions held through, and
// retries against the state it re-reads while the store reports that state
// changed, or one of held's lock tokens withdrawn, and retries remain.
func (h *DavServer) putCalendarWithRetry(w http.ResponseWriter, r *http.Request, user *store.User, req calendarPutRequest, aclGuard *store.ACLGuard, existing *store.Event, held heldIfList, retries int) {
	lockPreconditions, ok := h.requireLockPreconditions(w, r, held, putLockPaths(req.cleanPath, existing == nil)...)
	if !ok {
		return
	}
	result, err := h.store.PutCalendarObject(r.Context(), store.CalendarObjectWrite{
		CalendarID:        req.calendarID,
		UID:               req.validated.UID,
		ResourceName:      req.resourceName,
		RawICAL:           req.validated.Body,
		ETag:              req.etag,
		Metadata:          &req.validated.Analysis.Metadata,
		Precondition:      calendarObjectPrecondition(r),
		ExpectedState:     store.CalendarObjectStateOf(existing),
		ExpectedACL:       aclGuard,
		LockPreconditions: lockPreconditions,
	})
	if errors.Is(err, store.ErrResourceStateChanged) && retries > 0 {
		h.retryCalendarPut(w, r, user, req, retries)
		return
	}
	h.writeCalendarPutResult(w, req, result, err)
}

// retryCalendarPut writes req again against the state it re-reads. The
// per-request caches still hold the state the lost attempt was authorized
// against, so retriedMember drops them first: re-reading through them would
// resend the same stale snapshot and lose again for the same reason. The
// member the Request-URI names is resolved again with them, since the change
// may have removed the one it resolved to. The conditional headers are
// re-evaluated against the state read here, and the write applies only over
// that state, so a writer whose own precondition is what failed still answers
// 412 rather than being retried into a wrong result, and one whose
// precondition held is not applied over a change it never saw.
func (h *DavServer) retryCalendarPut(w http.ResponseWriter, r *http.Request, user *store.User, req calendarPutRequest, retries int) {
	resourceName, ok := h.retriedMember(w, r, user, req.calendarID, req.cleanPath, h.parseCalendarResourcePath)
	if !ok {
		return
	}
	req.resourceName = resourceName
	currentACL, err := h.calendarMemberWriteGuard(r.Context(), user, req.calendarID, req.cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	currentCal, current, authorized := h.authorizeCalendarObjectTarget(w, r, user, req.calendarID, req.resourceName, req.cleanPath)
	if !authorized {
		return
	}
	held, ok := h.requireWritePreconditions(w, r, eventValidators(current))
	if !ok {
		return
	}
	if !calendarAcceptsComponents(currentCal, req.validated.Analysis.Components) {
		writeCalDAVError(w, http.StatusForbidden, conditionSupportedCalendarComponent)
		return
	}
	if current == nil && !h.requireLock(w, r, path.Dir(req.cleanPath)) {
		return
	}
	h.putCalendarWithRetry(w, r, user, req, currentACL, current, held, retries-1)
}

// writeCalendarPutResult answers the store's outcome for a calendar object PUT.
func (h *DavServer) writeCalendarPutResult(w http.ResponseWriter, req calendarPutRequest, result *store.CalendarObjectWriteResult, err error) {
	uid, calendarID := req.validated.UID, req.calendarID
	switch {
	case errors.Is(err, store.ErrUIDConflict):
		var conflict *store.Event
		if result != nil {
			conflict = result.Conflict
		}
		if conflict == nil {
			h.logger().Error("Put", "calendar object UID conflict did not identify a resource for %q in calendar %d", uid, calendarID)
			writeServerFailure(w, err, "failed to save event")
			return
		}
		writeUIDConflict(w, namespaceCalDAV, calendarObjectConflictHref(calendarID, conflict))
		return
	case errors.Is(err, store.ErrPreconditionFailed):
		http.Error(w, "precondition failed", http.StatusPreconditionFailed)
		return
	case errors.Is(err, store.ErrLockConflict):
		writeLocked(w)
		return
	case errors.Is(err, store.ErrConflict):
		h.logger().Error("Put", "calendar object store conflict did not identify a resource for %q in calendar %d", uid, calendarID)
		writeServerFailure(w, err, "failed to save event")
		return
	case errors.Is(err, store.ErrResourceStateChanged):
		http.Error(w, "resource changed while writing; retry the request", http.StatusConflict)
		return
	case err != nil:
		h.logger().Error("Put", "failed to save event %q in calendar %d: %v", uid, calendarID, err)
		writeServerFailure(w, err, "failed to save event")
		return
	case result == nil:
		h.logger().Error("Put", "calendar object write returned no result for %q in calendar %d", uid, calendarID)
		writeServerFailure(w, err, "failed to save event")
		return
	}

	// §5.3.4: the strong ETag says the stored octets are the submitted ones, so
	// it is only returned once the store confirms it kept them unchanged.
	if result.Event != nil && result.Event.RawICAL == req.submitted {
		w.Header().Set("ETag", fmt.Sprintf("\"%s\"", result.Event.ETag))
	}
	if result.Created {
		h.logger().Info("Put", "created event %q in calendar %d", uid, calendarID)
		if location, differs := createdMemberLocation(req.cleanPath); differs {
			w.Header().Set("Location", location)
		}
		w.WriteHeader(http.StatusCreated)
	} else {
		h.logger().Info("Put", "updated event %q in calendar %d", uid, calendarID)
		w.WriteHeader(http.StatusNoContent)
	}
}

// calendarObjectPrecondition translates the request's conditional headers into
// the form the store re-evaluates inside its write transaction. RFC 9110
// §13.1.1 gives If-Match strong comparison, so a weak candidate never
// matches; §13.1.2 gives If-None-Match weak comparison, so one may. A
// malformed header fails the write (httpcond.Evaluate) before it reaches the
// store; were it to get there, it is never read up to its garbage. A
// malformed If-Match is stated as a condition no row satisfies, since the
// well-formed tags ahead of the garbage are only part of what the client
// required, and a malformed If-None-Match as "*", so it still refuses to
// overwrite any row it finds.
func calendarObjectPrecondition(r *http.Request) store.CalendarObjectPrecondition {
	precondition := store.CalendarObjectPrecondition{}
	if ifMatch := httpcond.ListField(r.Header, "If-Match"); ifMatch != "" {
		var condition store.ETagCondition
		if !httpcond.Malformed(ifMatch) {
			condition = store.ETagCondition{Any: httpcond.MatchesAny(ifMatch), ETags: httpcond.EntityTags(ifMatch, false)}
		}
		precondition.IfMatch = &condition
	}
	if ifNoneMatch := httpcond.ListField(r.Header, "If-None-Match"); ifNoneMatch != "" {
		precondition.IfNoneMatch = &store.ETagCondition{Any: httpcond.MatchesAny(ifNoneMatch) || httpcond.Malformed(ifNoneMatch), ETags: httpcond.EntityTags(ifNoneMatch, true)}
	}
	return precondition
}

// authorizeCalendarObjectTarget decides whether user may write the calendar
// object at cleanPath, answering the request itself when it may not. It
// returns the calendar loaded for the write and the event the write would
// replace, read without its body: the write is decided on the event's
// identity and validators (store.CalendarObjectStateOf) and replaces the body.
func (h *DavServer) authorizeCalendarObjectTarget(w http.ResponseWriter, r *http.Request, user *store.User, calendarID int64, resourceName, cleanPath string) (*store.CalendarAccess, *store.Event, bool) {
	existing, err := memberReadWithoutBody(h.store.Events.ListMetadataByResourceNames(r.Context(), calendarID, []string{resourceName}))
	if err != nil {
		writeServerFailure(w, err, "failed to load event")
		return nil, nil, false
	}
	var cal *store.CalendarAccess
	require := func(privilegePath, privilege string) error {
		var err error
		cal, err = h.loadCalendarWithPrivilege(r.Context(), user, calendarID, privilegePath, privilege)
		return err
	}
	refusal := h.objectWriteRefusal(r.Context(), user, cleanPath, existing != nil, require, func() error {
		return h.calendarMemberBindRefusal(r.Context(), user, calendarID, cleanPath)
	})
	if refusal != nil {
		_ = writePrivilegeRequirementError(w, refusal)
		return nil, nil, false
	}
	return cal, existing, true
}

// calendarMemberBindRefusal is the refusal a write creating the member at
// cleanPath meets: DAV:bind on its calendar, or nil when user holds it.
func (h *DavServer) calendarMemberBindRefusal(ctx context.Context, user *store.User, calendarID int64, cleanPath string) error {
	return memberBindRefusal(cleanPath, func(privilegePath, privilege string) error {
		_, err := h.loadCalendarWithPrivilege(ctx, user, calendarID, privilegePath, privilege)
		return err
	})
}

// addressBookMemberBindRefusal is the refusal a write creating the member at
// cleanPath meets: DAV:bind on its address book, or nil when user holds it.
func (h *DavServer) addressBookMemberBindRefusal(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath string) error {
	return memberBindRefusal(cleanPath, h.addressBookCheck(ctx, user, book))
}

// putLockPaths names the resources whose locks a PUT to cleanPath must hold
// the tokens for: the target, and its collection when the PUT creates a
// member. RFC 4918 §7.5 has a depth 0 lock on a collection cover its
// membership, not the content of its members.
func putLockPaths(cleanPath string, createsMember bool) []string {
	if createsMember {
		return []string{cleanPath, path.Dir(cleanPath)}
	}
	return []string{cleanPath}
}

// contactPutRequest is a contact PUT's target and the body it stores, read and
// checked once however often the write is retried. storedAsSent reports
// whether that body is the submitted octets.
type contactPutRequest struct {
	addressBookID int64
	resourceName  string
	cleanPath     string
	contentType   string
	body          []byte
	bodyText      string
	etag          string
	uid           string
	storedAsSent  bool
}

func (h *DavServer) putContact(w http.ResponseWriter, r *http.Request, user *store.User, addressBookID int64, resourceName, cleanPath string) {
	aclGuard, existingByName, ok := h.authorizeContactObjectTarget(w, r, user, addressBookID, resourceName, cleanPath)
	if !ok {
		return
	}
	if !h.requireLock(w, r, cleanPath) {
		return
	}
	if refusedPutContentHeaders(w, r) {
		return
	}
	held, ok := h.requireWritePreconditions(w, r, contactValidators(existingByName))
	if !ok {
		return
	}
	body, ok := readPutBody(w, r, davPathAddressBook)
	if !ok {
		return
	}
	contentType := strings.TrimSpace(r.Header.Get("Content-Type"))
	// RFC 6350 §10.1: a charset other than UTF-8 MUST NOT be used.
	if contentType != "" && (!mediaTypeAdvertised(contentType, "text/vcard", addressDataVersions) ||
		!declaresCharset(contentType, "utf-8")) {
		writeCardDAVPrecondition(w, http.StatusUnsupportedMediaType, conditionSupportedAddressData)
		return
	}
	submitted := string(body)
	if !storableContentLines(ical.UnfoldLines(submitted)) {
		writeCardDAVPrecondition(w, http.StatusBadRequest, conditionValidAddressData)
		return
	}
	// The card is stored without a leading byte order mark, as calendar data
	// is, and with a fold that splits a character moved to the boundary
	// before it; every other octet is kept as sent.
	stored := refoldedAtCharacters(ical.TrimByteOrderMark(submitted))
	req := contactPutRequest{
		addressBookID: addressBookID,
		resourceName:  resourceName,
		cleanPath:     cleanPath,
		contentType:   contentType,
		body:          []byte(stored),
		bodyText:      stored,
		etag:          fmt.Sprintf("%x", sha256.Sum256([]byte(stored))),
		storedAsSent:  stored == submitted,
	}

	if !h.requireValidCard(w, r, user, req, existingByName) {
		return
	}
	if !cardMatchesDeclaredVersion(contentType, req.bodyText) {
		writeCardDAVPrecondition(w, http.StatusBadRequest, conditionValidAddressData)
		return
	}

	uid, err := extractUIDFromVCard(req.bodyText)
	if err != nil {
		writeCardDAVPrecondition(w, http.StatusBadRequest, conditionValidAddressData)
		return
	}
	req.uid = uid

	if !storableMemberName(resourceName) {
		writeCardDAVPrecondition(w, http.StatusBadRequest, conditionValidAddressData)
		return
	}
	h.putContactWithRetry(w, r, user, req, aclGuard, existingByName, held, maxResourceStateRetries)
}

// requireValidCard reports whether req's card may be stored in place of
// existing, or as a new contact when existing is nil, answering the request
// itself when it may not.
func (h *DavServer) requireValidCard(w http.ResponseWriter, r *http.Request, user *store.User, req contactPutRequest, existing *store.Contact) bool {
	invalid := vcard.ValidateSubmitted(req.bodyText, true)
	if existing != nil && errors.Is(invalid, vcard.ErrNonContentLine) {
		stored, err := h.readableStoredLines(r.Context(), user, req)
		if err != nil {
			writeServerFailure(w, err, "failed to load contact")
			return false
		}
		invalid = vcard.ValidateReplacement(req.bodyText, stored, true)
	}
	if invalid != nil {
		h.logger().Warn("Put", "refused contact %q in address book %d: %v", req.resourceName, req.addressBookID, invalid)
		writeCardDAVPrecondition(w, http.StatusBadRequest, conditionValidAddressData)
		return false
	}
	return true
}

// readableStoredLines are the lines of the card stored at req's target, paired
// with their form in the version req's card declares. There are none when no
// card is stored or user may not read it: accepting a line because the stored
// card holds it would tell a principal that may only write what the card
// contains.
func (h *DavServer) readableStoredLines(ctx context.Context, user *store.User, req contactPutRequest) ([]vcard.StoredLine, error) {
	readable, err := h.canReadObjectAt(ctx, user, req.cleanPath)
	if err != nil || !readable {
		return nil, err
	}
	contact, err := h.store.Contacts.GetByResourceName(ctx, req.addressBookID, req.resourceName)
	if err != nil || contact == nil {
		return nil, err
	}
	version, err := storedVCardVersion(req.bodyText)
	if err != nil {
		return nil, err
	}
	return storedLinesServedAs(ctx, contact.RawVCard, version)
}

// authorizeContactObjectTarget decides whether user may write the contact at
// cleanPath, answering the request itself when it may not. It returns the ACL
// state the decision read, for the write to re-check, and the contact the
// write would replace, read without its body, which
// store.ContactDAVResourceState pins by the contact's identity and validators.
func (h *DavServer) authorizeContactObjectTarget(w http.ResponseWriter, r *http.Request, user *store.User, addressBookID int64, resourceName, cleanPath string) (*store.ACLGuard, *store.Contact, bool) {
	aclGuard, err := h.aclGuard(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return nil, nil, false
	}
	book, err := h.getAddressBook(r.Context(), addressBookID)
	if err != nil {
		writeResolutionError(w, err, "failed to load address book")
		return nil, nil, false
	}
	existing, err := memberReadWithoutBody(h.store.Contacts.ListMetadataByResourceNames(r.Context(), addressBookID, []string{resourceName}))
	if err != nil {
		writeServerFailure(w, err, "failed to load contact")
		return nil, nil, false
	}
	refusal := h.objectWriteRefusal(r.Context(), user, cleanPath, existing != nil, h.addressBookCheck(r.Context(), user, book), func() error {
		return h.addressBookMemberBindRefusal(r.Context(), user, book, cleanPath)
	})
	if refusal != nil {
		_ = writePrivilegeRequirementError(w, refusal)
		return nil, nil, false
	}
	return aclGuard, existing, true
}

// memberReadWithoutBody is the member a metadata read by one resource name, or
// by one UID, returned, or nil for none: a name or a UID addresses at most one
// member of a collection.
func memberReadWithoutBody[T any](members []T, err error) (*T, error) {
	if err != nil || len(members) == 0 {
		return nil, err
	}
	return &members[0], nil
}

// objectWriteRefusal is the refusal a write of the object at cleanPath meets,
// or nil when require grants the privilege objectWritePrivilege names. A
// principal that cannot read an existing object is answered as for an absent
// one, with bindRefusal.
func (h *DavServer) objectWriteRefusal(ctx context.Context, user *store.User, cleanPath string, exists bool, require privilegeCheck, bindRefusal func() error) error {
	privilegePath, privilege := objectWritePrivilege(cleanPath, exists)
	err := require(privilegePath, privilege)
	if err == nil {
		return nil
	}
	refusal := requirePrivilegeAt(err, privilegePath, privilege)
	if exists {
		refusal = h.existingObjectWriteRefusal(ctx, user, cleanPath, refusal, bindRefusal)
	}
	return refusal
}

func (h *DavServer) putContactWithRetry(w http.ResponseWriter, r *http.Request, user *store.User, req contactPutRequest, aclGuard *store.ACLGuard, existingByName *store.Contact, held heldIfList, retries int) {
	if existingByName == nil && !h.requireLock(w, r, path.Dir(req.cleanPath)) {
		return
	}
	// RFC 6352 §5.1 and §6.3.2.1: a UID names one resource per address book.
	if existingByName != nil && existingByName.UID != req.uid {
		conflictHref := addressObjectConflictHref(req.addressBookID, contactResourceName(*existingByName))
		writeUIDConflict(w, namespaceCardDAV, conflictHref)
		return
	}

	existingByUID, err := memberReadWithoutBody(h.store.Contacts.ListMetadataByUIDs(r.Context(), req.addressBookID, []string{req.uid}))
	if err != nil {
		writeServerFailure(w, err, "failed to load contact")
		return
	}
	if existingByUID != nil && contactResourceName(*existingByUID) != req.resourceName {
		conflictHref := addressObjectConflictHref(req.addressBookID, contactResourceName(*existingByUID))
		writeUIDConflict(w, namespaceCardDAV, conflictHref)
		return
	}

	if err := h.davRegistry().validatePut(PutValidation{
		Context:      r.Context(),
		User:         user,
		Request:      r,
		Path:         req.cleanPath,
		ResourceType: ResourceTypeAddressObject,
		CollectionID: req.addressBookID,
		ResourceName: req.resourceName,
		ContentType:  req.contentType,
		Body:         req.body,
		ETag:         req.etag,
	}); h.writeResponseError(w, err) {
		return
	}

	canonicalPath, err := h.canonicalDAVPath(r.Context(), user, req.cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource state")
		return
	}
	// The write applies only over the contact the conditional headers were
	// evaluated against, If-Unmodified-Since's modification date included, so a
	// change landing since is retried and its conditions decided again.
	expectedState := store.ContactDAVResourceState(existingByName)
	if existingByName != nil {
		expectedState.LastModified = existingByName.LastModified
	}
	expectedState.ACL = aclGuard
	lockPreconditions, ok := h.requireLockPreconditions(w, r, held, putLockPaths(req.cleanPath, existingByName == nil)...)
	if !ok {
		return
	}
	result, err := h.store.PutContactObject(r.Context(), store.ContactObjectWrite{
		AddressBookID:     req.addressBookID,
		UID:               req.uid,
		ResourceName:      req.resourceName,
		RawVCard:          req.bodyText,
		ETag:              req.etag,
		Precondition:      calendarObjectPrecondition(r),
		ExpectedState:     expectedState,
		StatePath:         canonicalPath,
		LockPreconditions: lockPreconditions,
	})
	switch {
	case errors.Is(err, store.ErrUIDConflict):
		if result == nil || result.Conflict == nil {
			writeServerFailure(w, err, "failed to save contact")
			return
		}
		writeUIDConflict(w, namespaceCardDAV, addressObjectConflictHref(req.addressBookID, contactResourceName(*result.Conflict)))
		return
	case errors.Is(err, store.ErrConflict):
		holder, lookupErr := h.contactHoldingUID(r.Context(), req, result)
		switch {
		case lookupErr != nil:
			writeServerFailure(w, lookupErr, "failed to load contact")
		case holder != nil:
			writeUIDConflict(w, namespaceCardDAV, addressObjectConflictHref(req.addressBookID, contactResourceName(*holder)))
		default:
			// Nothing holds the UID any more, so the write lost a race whose
			// winner is gone, which is the state change it retries on.
			h.retryContactPut(w, r, user, req, retries)
		}
		return
	case errors.Is(err, store.ErrResourceStateChanged):
		h.retryContactPut(w, r, user, req, retries)
		return
	case errors.Is(err, store.ErrPreconditionFailed):
		http.Error(w, "precondition failed", http.StatusPreconditionFailed)
		return
	case errors.Is(err, store.ErrLockConflict):
		writeLocked(w)
		return
	case err != nil:
		h.logger().Error("Put", "failed to save contact %q in address book %d: %v", req.uid, req.addressBookID, err)
		writeServerFailure(w, err, "failed to save contact")
		return
	}
	// RFC 6352 §6.3.2.3: a strong ETag MUST NOT be returned for a card stored
	// otherwise than as sent.
	if req.storedAsSent {
		w.Header().Set("ETag", fmt.Sprintf("\"%s\"", req.etag))
	}
	if result != nil && result.Created {
		h.logger().Info("Put", "created contact %q in address book %d", req.uid, req.addressBookID)
		if location, differs := createdMemberLocation(req.cleanPath); differs {
			w.Header().Set("Location", location)
		}
		w.WriteHeader(http.StatusCreated)
	} else {
		h.logger().Info("Put", "updated contact %q in address book %d", req.uid, req.addressBookID)
		w.WriteHeader(http.StatusNoContent)
	}
}

// retryContactPut writes req again, against the state it re-reads, after the
// store found the state it was authorized against changed, unless retries are
// spent.
func (h *DavServer) retryContactPut(w http.ResponseWriter, r *http.Request, user *store.User, req contactPutRequest, retries int) {
	if retries <= 0 {
		http.Error(w, "resource changed while writing; retry the request", http.StatusConflict)
		return
	}
	resourceName, ok := h.retriedMember(w, r, user, req.addressBookID, req.cleanPath, h.parseAddressBookResourcePath)
	if !ok {
		return
	}
	req.resourceName = resourceName
	currentACL, current, authorized := h.authorizeContactObjectTarget(w, r, user, req.addressBookID, req.resourceName, req.cleanPath)
	if !authorized {
		return
	}
	held, ok := h.requireWritePreconditions(w, r, contactValidators(current))
	if !ok {
		return
	}
	// The lines the card was accepted for may have left the stored card.
	if !h.requireValidCard(w, r, user, req, current) {
		return
	}
	h.putContactWithRetry(w, r, user, req, currentACL, current, held, retries-1)
}

// contactHoldingUID is the contact at another name in req's address book that
// holds req's UID after the store refused the write with store.ErrConflict:
// the one result names, else the one a lookup finds now, read without its
// body, else nil.
func (h *DavServer) contactHoldingUID(ctx context.Context, req contactPutRequest, result *store.ContactObjectWriteResult) (*store.Contact, error) {
	if result != nil && result.Conflict != nil {
		return result.Conflict, nil
	}
	holder, err := memberReadWithoutBody(h.store.Contacts.ListMetadataByUIDs(ctx, req.addressBookID, []string{req.uid}))
	if err != nil || holder == nil || contactResourceName(*holder) == req.resourceName {
		return nil, err
	}
	return holder, nil
}
