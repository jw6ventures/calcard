package dav

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"mime"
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

var allowedCalendarComponents = map[string]struct{}{
	"VCALENDAR": {},
	"VEVENT":    {},
	"VTODO":     {},
	"VJOURNAL":  {},
	"VFREEBUSY": {},
	"VTIMEZONE": {},
	"STANDARD":  {},
	"DAYLIGHT":  {},
	"VALARM":    {},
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
		w.Header().Set("Allow", h.allowHeaderForPath(cleanPath))
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if calendarID, resourceUID, matched, err := h.parseCalendarResourcePath(r.Context(), user, cleanPath); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "calendar not found", http.StatusNotFound)
			return
		}
		if errors.Is(err, errAmbiguousCalendar) {
			http.Error(w, "ambiguous calendar path", http.StatusConflict)
			return
		}
		writeServerFailure(w, err, "failed to load calendar")
		return
	} else if matched {
		h.putCalendarObject(w, r, user, calendarID, resourceUID, cleanPath)
		return
	}

	if addressBookID, resourceName, matched, err := h.parseAddressBookResourcePath(r.Context(), user, cleanPath); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "address book not found", http.StatusNotFound)
			return
		}
		if errors.Is(err, errAmbiguousAddressBook) {
			http.Error(w, "ambiguous address book path", http.StatusConflict)
			return
		}
		writeServerFailure(w, err, "failed to load address book")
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
func readPutBody(w http.ResponseWriter, r *http.Request, domain davPathDomain) ([]byte, bool) {
	writeTooLarge := func() {
		switch domain {
		case davPathCalendar:
			// §1.3: a body over the limit fails however often it is resubmitted.
			writeCalDAVError(w, http.StatusForbidden, "max-resource-size")
		case davPathAddressBook:
			writeCardDAVPrecondition(w, http.StatusRequestEntityTooLarge, "max-resource-size")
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
	return body, true
}

func (h *DavServer) putCalendarObject(w http.ResponseWriter, r *http.Request, user *store.User, calendarID int64, resourceUID, cleanPath string) {
	aclGuard, err := h.aclGuard(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	cal, existingByResource, ok := h.authorizeCalendarObjectTarget(w, r, user, calendarID, resourceUID, cleanPath)
	if !ok {
		return
	}
	if !h.requireLock(w, r, cleanPath, "resource is locked") {
		return
	}
	if refusedPutContentHeaders(w, r) {
		return
	}
	if !h.requirePreconditions(w, r, eventValidators(existingByResource)) {
		return
	}
	body, ok := readPutBody(w, r, davPathCalendar)
	if !ok {
		return
	}
	etag := fmt.Sprintf("%x", sha256.Sum256(body))
	bodyText := string(body)

	contentType := strings.TrimSpace(r.Header.Get("Content-Type"))
	missingContentType := contentType == ""
	// RFC 5545 §3.1.4 makes UTF-8 the charset of iCalendar, and §6 has an
	// application accept US-ASCII, its subset.
	if !missingContentType && (!mediaTypeAdvertised(contentType, "text/calendar", calendarDataVersions) ||
		!declaresCharset(contentType, "utf-8", "us-ascii")) {
		writeCalDAVError(w, http.StatusForbidden, "supported-calendar-data")
		return
	}

	validated, fault := validateCalendarObjectForStorage(bodyText, cal)
	if fault != nil {
		writeCalendarObjectFault(w, fault)
		return
	}

	if missingContentType {
		writeCalDAVError(w, http.StatusForbidden, "supported-calendar-data")
		return
	}

	// The store keeps the body the validator returns: the submitted octets
	// less a leading byte order mark, completed as completeCalendarObject
	// describes. A DATE DTEND on its DTSTART's date is written as the next
	// day, and a TZID parameter on a date property is trimmed of white space.
	// While the object stays within the resource size limit, a TZID naming
	// UTC is rewritten as the UTC value, VERSION, PRODID and DTSTAMP are added
	// where missing, and the host's definition of each zone the object names
	// without defining is added, replacing any definition of that zone the
	// server wrote before. A fold that splits a character is moved to the
	// boundary before it. The ETag names the stored octets, and the
	// response withholds it when they differ from the submitted ones.
	storedText := validated.Body
	if storedText != bodyText {
		body = []byte(storedText)
		etag = fmt.Sprintf("%x", sha256.Sum256(body))
	}
	uid := validated.UID
	resourceName := resourceUID
	if !storableMemberName(resourceName) {
		writeCalDAVError(w, http.StatusForbidden, "valid-calendar-object-resource")
		return
	}
	if existingByResource == nil && !h.requireLock(w, r, path.Dir(cleanPath), "resource is locked") {
		return
	}
	// A validator may change the bytes it is handed in place; when traffic
	// capture records these same bytes, after the request, the PUT goes on
	// with a copy, so what is stored is as without capture and what capture
	// records is what the client sent.
	if bodySharedWithCapture(r) && h.davRegistry().hasPutValidator(cleanPath) {
		body = bytes.Clone(body)
	}

	if err := h.davRegistry().validatePut(PutValidation{
		Context:      r.Context(),
		User:         user,
		Request:      r,
		Path:         cleanPath,
		ResourceType: ResourceTypeCalendarObject,
		CollectionID: calendarID,
		ResourceName: resourceName,
		ContentType:  contentType,
		Body:         body,
		ETag:         etag,
	}); h.writeResponseError(w, err) {
		return
	}

	lockPreconditions, ok := h.writeLockPreconditions(w, r, putLockPaths(cleanPath, existingByResource == nil)...)
	if !ok {
		return
	}
	write := store.CalendarObjectWrite{
		CalendarID:        calendarID,
		UID:               uid,
		ResourceName:      resourceName,
		RawICAL:           storedText,
		ETag:              etag,
		Metadata:          &validated.Analysis.Metadata,
		Precondition:      calendarObjectPrecondition(r),
		ExpectedState:     store.CalendarObjectStateOf(existingByResource),
		ExpectedACL:       aclGuard,
		LockPreconditions: lockPreconditions,
	}
	result, err := h.store.PutCalendarObject(r.Context(), write)
	for attempt := 0; attempt < maxResourceStateRetries && errors.Is(err, store.ErrResourceStateChanged); attempt++ {
		// The per-request caches still hold the state the lost attempt was
		// authorized against, so they have to be dropped first: re-reading through
		// them would resend the same stale snapshot and lose again for the same
		// reason. The member the Request-URI names is resolved again with them,
		// since the change may have removed the one it resolved to.
		if resourceUID, ok = h.retriedMember(w, r, user, calendarID, cleanPath, h.parseCalendarResourcePath); !ok {
			return
		}
		write.ResourceName = resourceUID
		currentACL, aclErr := h.aclGuard(r.Context(), user, cleanPath)
		if aclErr != nil {
			writeServerFailure(w, aclErr, "failed to evaluate ACL")
			return
		}
		currentCal, current, authorized := h.authorizeCalendarObjectTarget(w, r, user, calendarID, resourceUID, cleanPath)
		if !authorized {
			return
		}
		if !h.requirePreconditions(w, r, eventValidators(current)) {
			return
		}
		if !calendarAcceptsComponents(currentCal, validated.Analysis.Components) {
			writeCalDAVError(w, http.StatusForbidden, "supported-calendar-component")
			return
		}
		if current == nil && !h.requireLock(w, r, path.Dir(cleanPath), "resource is locked") {
			return
		}
		// The conditional headers were re-evaluated against the state read here,
		// and the write applies only over that state, so a writer whose own
		// precondition is what failed still answers 412 rather than being retried
		// into a wrong result, and one whose precondition held is not applied
		// over a change it never saw.
		write.ExpectedState = store.CalendarObjectStateOf(current)
		write.ExpectedACL = currentACL
		if write.LockPreconditions, ok = h.writeLockPreconditions(w, r, putLockPaths(cleanPath, current == nil)...); !ok {
			return
		}
		result, err = h.store.PutCalendarObject(r.Context(), write)
	}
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
		writeCalDAVUIDConflict(w, calendarObjectConflictHref(calendarID, conflict))
		return
	case errors.Is(err, store.ErrPreconditionFailed):
		http.Error(w, "precondition failed", http.StatusPreconditionFailed)
		return
	case errors.Is(err, store.ErrLockConflict):
		http.Error(w, "resource is locked", http.StatusLocked)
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
	if result.Event != nil && result.Event.RawICAL == bodyText {
		w.Header().Set("ETag", fmt.Sprintf("\"%s\"", result.Event.ETag))
	}
	if result.Created {
		h.logger().Info("Put", "created event %q in calendar %d", uid, calendarID)
		if location, differs := createdMemberLocation(cleanPath); differs {
			w.Header().Set("Location", location)
		}
		w.WriteHeader(http.StatusCreated)
	} else {
		h.logger().Info("Put", "updated event %q in calendar %d", uid, calendarID)
		w.WriteHeader(http.StatusNoContent)
	}
}

// declaresCharset reports whether contentType, a media type
// mediaTypeAdvertised accepted, declares no charset or one of charsets,
// compared without regard to case.
func declaresCharset(contentType string, charsets ...string) bool {
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	charset, declared := params["charset"]
	if !declared {
		return true
	}
	return slices.ContainsFunc(charsets, func(allowed string) bool { return strings.EqualFold(strings.TrimSpace(charset), allowed) })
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

// calendarObjectConflictHref is the URL of the calendar object resource already
// holding a UID, as the CALDAV:no-uid-conflict error body reports it. RFC 4791
// §5.3.2.1 asks for that URL and the element's DTD requires it, so it is named
// even to a requester that may not read the resource. That is deliberate: the
// requester already knows the UID and may add or rewrite a member of the
// collection, so it learns one href in a collection it can write to.
func calendarObjectConflictHref(calendarID int64, event *store.Event) string {
	if event == nil {
		return ""
	}
	return calendarObjectHref(fmt.Sprintf("/dav/calendars/%d", calendarID), eventResourceName(*event))
}

// addressObjectConflictHref is its CardDAV:no-uid-conflict counterpart, which
// RFC 6352 §6.3.2.1 asks for in the same way.
func addressObjectConflictHref(addressBookID int64, resourceName string) string {
	return addressObjectHref(fmt.Sprintf("/dav/addressbooks/%d", addressBookID), resourceName)
}

func (h *DavServer) authorizeCalendarObjectTarget(w http.ResponseWriter, r *http.Request, user *store.User, calendarID int64, resourceName, cleanPath string) (*store.CalendarAccess, *store.Event, bool) {
	existing, err := h.store.Events.GetByResourceName(r.Context(), calendarID, resourceName)
	if err != nil {
		writeServerFailure(w, err, "failed to load event")
		return nil, nil, false
	}
	requiredPrivilege := "bind"
	privilegePath := path.Dir(cleanPath)
	if existing != nil {
		requiredPrivilege = "write-content"
		privilegePath = cleanPath
	}
	cal, err := h.loadCalendarWithPrivilege(r.Context(), user, calendarID, privilegePath, requiredPrivilege)
	if err != nil {
		refusal := requirePrivilegeAt(err, privilegePath, requiredPrivilege)
		if existing != nil {
			refusal = h.existingObjectWriteRefusal(r.Context(), user, cleanPath, refusal, func() error {
				return h.calendarMemberBindRefusal(r.Context(), user, calendarID, cleanPath)
			})
		}
		_ = writePrivilegeRequirementError(w, refusal)
		return nil, nil, false
	}
	return cal, existing, true
}

// calendarMemberBindRefusal is the refusal a write creating the member at
// cleanPath meets: DAV:bind on its calendar, or nil when user holds it.
func (h *DavServer) calendarMemberBindRefusal(ctx context.Context, user *store.User, calendarID int64, cleanPath string) error {
	parentPath := path.Dir(cleanPath)
	if _, err := h.loadCalendarWithPrivilege(ctx, user, calendarID, parentPath, "bind"); err != nil {
		return requirePrivilegeAt(err, parentPath, "bind")
	}
	return nil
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
	if !h.requireLock(w, r, cleanPath, "resource is locked") {
		return
	}
	if refusedPutContentHeaders(w, r) {
		return
	}
	if !h.requirePreconditions(w, r, contactValidators(existingByName)) {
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
		writeCardDAVPrecondition(w, http.StatusUnsupportedMediaType, "supported-address-data")
		return
	}
	submitted := string(body)
	if !storableContentLines(ical.UnfoldLines(submitted)) {
		writeCardDAVPrecondition(w, http.StatusBadRequest, "valid-address-data")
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

	if err := h.validateVCard(req.bodyText); err != nil || !cardMatchesDeclaredVersion(contentType, req.bodyText) {
		writeCardDAVPrecondition(w, http.StatusBadRequest, "valid-address-data")
		return
	}

	uid, err := extractUIDFromVCard(req.bodyText)
	if err != nil {
		writeCardDAVPrecondition(w, http.StatusBadRequest, "valid-address-data")
		return
	}
	req.uid = uid

	if !storableMemberName(resourceName) {
		writeCardDAVPrecondition(w, http.StatusBadRequest, "valid-address-data")
		return
	}
	h.putContactWithRetry(w, r, user, req, aclGuard, existingByName, maxResourceStateRetries)
}

// authorizeContactObjectTarget decides whether user may write the contact at
// cleanPath, answering the request itself when it may not. It returns the ACL
// state the decision read, for the write to re-check, and the contact the
// write would replace.
func (h *DavServer) authorizeContactObjectTarget(w http.ResponseWriter, r *http.Request, user *store.User, addressBookID int64, resourceName, cleanPath string) (*store.ACLGuard, *store.Contact, bool) {
	aclGuard, err := h.aclGuard(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return nil, nil, false
	}
	book, err := h.getAddressBook(r.Context(), addressBookID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "address book not found", http.StatusNotFound)
			return nil, nil, false
		}
		writeServerFailure(w, err, "failed to load address book")
		return nil, nil, false
	}
	existing, err := h.store.Contacts.GetByResourceName(r.Context(), addressBookID, resourceName)
	if err != nil {
		writeServerFailure(w, err, "failed to load contact")
		return nil, nil, false
	}
	requiredPrivilege := "bind"
	privilegePath := path.Dir(cleanPath)
	if existing != nil {
		requiredPrivilege = "write-content"
		privilegePath = cleanPath
	}
	if err := h.requireAddressBookPrivilege(r.Context(), user, book, privilegePath, requiredPrivilege); err != nil {
		refusal := requirePrivilegeAt(err, privilegePath, requiredPrivilege)
		if existing != nil {
			refusal = h.existingObjectWriteRefusal(r.Context(), user, cleanPath, refusal, func() error {
				parentPath := path.Dir(cleanPath)
				if err := h.requireAddressBookPrivilege(r.Context(), user, book, parentPath, "bind"); err != nil {
					return requirePrivilegeAt(err, parentPath, "bind")
				}
				return nil
			})
		}
		_ = writePrivilegeRequirementError(w, refusal)
		return nil, nil, false
	}
	return aclGuard, existing, true
}

func (h *DavServer) putContactWithRetry(w http.ResponseWriter, r *http.Request, user *store.User, req contactPutRequest, aclGuard *store.ACLGuard, existingByName *store.Contact, retries int) {
	if existingByName == nil && !h.requireLock(w, r, path.Dir(req.cleanPath), "resource is locked") {
		return
	}
	// RFC 6352 §5.1 and §6.3.2.1: a UID names one resource per address book.
	if existingByName != nil && existingByName.UID != req.uid {
		conflictHref := addressObjectConflictHref(req.addressBookID, contactResourceName(*existingByName))
		writeCardDAVUIDConflict(w, conflictHref)
		return
	}

	existingByUID, err := h.store.Contacts.GetByUID(r.Context(), req.addressBookID, req.uid)
	if err != nil {
		writeServerFailure(w, err, "failed to load contact")
		return
	}
	if existingByUID != nil && contactResourceName(*existingByUID) != req.resourceName {
		conflictHref := addressObjectConflictHref(req.addressBookID, contactResourceName(*existingByUID))
		writeCardDAVUIDConflict(w, conflictHref)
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
	lockPreconditions, ok := h.writeLockPreconditions(w, r, putLockPaths(req.cleanPath, existingByName == nil)...)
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
		writeCardDAVUIDConflict(w, addressObjectConflictHref(req.addressBookID, contactResourceName(*result.Conflict)))
		return
	case errors.Is(err, store.ErrConflict):
		holder, lookupErr := h.contactHoldingUID(r.Context(), req, result)
		switch {
		case lookupErr != nil:
			writeServerFailure(w, lookupErr, "failed to load contact")
		case holder != nil:
			writeCardDAVUIDConflict(w, addressObjectConflictHref(req.addressBookID, contactResourceName(*holder)))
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
		http.Error(w, "resource is locked", http.StatusLocked)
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
	if !h.requirePreconditions(w, r, contactValidators(current)) {
		return
	}
	h.putContactWithRetry(w, r, user, req, currentACL, current, retries-1)
}

// retriedMember resolves cleanPath, a retried write's Request-URI, again
// through parse after the store refused the write with
// store.ErrResourceStateChanged, and returns the member name it now names in
// collectionID. On failure it has answered the request.
//
// The retry re-reads every decision the write was authorized on, but for the
// collection it first resolved: had the URL's collection segment since been
// bound to another collection, by a rename or a new collection taking the
// name, the write would go to the first collection under a member name, ACL
// and locks read from the second. A retry rebinding to the second instead
// would be a different request from the one the client sent, so it is refused
// as the conflicting state change it lost to: 409, as a retry that runs out of
// attempts or finds the segment ambiguous is answered, and not 412, which RFC
// 9110 §13.1 keeps for the client's own conditions.
func (h *DavServer) retriedMember(w http.ResponseWriter, r *http.Request, user *store.User, collectionID int64, cleanPath string,
	parse func(context.Context, *store.User, string) (int64, string, bool, error)) (string, bool) {
	if err := h.invalidateRequestResolution(r); err != nil {
		writeServerFailure(w, err, "failed to resolve resource")
		return "", false
	}
	currentID, name, _, err := parse(r.Context(), user, cleanPath)
	if err != nil {
		writeRetryResolutionFailure(w, err)
		return "", false
	}
	if currentID != collectionID {
		http.Error(w, "collection changed while writing; retry the request", http.StatusConflict)
		return "", false
	}
	return name, true
}

// contactHoldingUID is the contact at another name in req's address book that
// holds req's UID after the store refused the write with store.ErrConflict:
// the one result names, else the one a lookup finds now, else nil.
func (h *DavServer) contactHoldingUID(ctx context.Context, req contactPutRequest, result *store.ContactObjectWriteResult) (*store.Contact, error) {
	if result != nil && result.Conflict != nil {
		return result.Conflict, nil
	}
	holder, err := h.store.Contacts.GetByUID(ctx, req.addressBookID, req.uid)
	if err != nil || holder == nil || contactResourceName(*holder) == req.resourceName {
		return nil, err
	}
	return holder, nil
}

// cardMatchesDeclaredVersion reports whether card, which validateVCard
// accepted, carries the VERSION a version parameter on contentType names, as
// RFC 6350 §10.1 requires of every card in a text/vcard body, or contentType
// names none.
func cardMatchesDeclaredVersion(contentType, card string) bool {
	if contentType == "" {
		return true
	}
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	version, declared := params["version"]
	if !declared {
		return true
	}
	versions := vcard.ReadStructure(card).Versions
	return len(versions) == 1 && versions[0] == strings.TrimSpace(version)
}

// storableMemberName reports whether a write may store an object as name:
// one store.ValidMemberName accepts, which as a unique index key PostgreSQL
// bounds in size.
func storableMemberName(name string) bool {
	return store.ValidMemberName(name) && len(name) <= store.MaxIdentifierOctets
}

// refusedMemberName refuses a request that would write the state of a member
// target names by a name store.ValidMemberName refuses, as a PUT of that name
// is refused, and reports whether it did. Such a member's state path names its
// collection, or that collection's parent, once cleaned, so a lock, ACL entry
// or dead property kept there would be read as theirs or not at all. A member
// stored under such a name before can still be read, copied or moved to a
// name the server accepts, or deleted.
func refusedMemberName(w http.ResponseWriter, target davTarget) bool {
	if !target.Resource || store.ValidMemberName(target.ResourceName) {
		return false
	}
	if target.Domain == davPathAddressBook {
		writeCardDAVPrecondition(w, http.StatusBadRequest, "valid-address-data")
	} else {
		writeCalDAVError(w, http.StatusForbidden, "valid-calendar-object-resource")
	}
	return true
}
