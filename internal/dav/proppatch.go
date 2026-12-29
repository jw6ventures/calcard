package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/httpcond"
	"github.com/jw6ventures/calcard/internal/store"
)

var settableLiveProperties = map[xml.Name]string{
	{Space: namespaceDAV, Local: "displayname"}:                   "displayname",
	{Space: namespaceCalDAV, Local: "calendar-description"}:       "calendar-description",
	{Space: namespaceCalDAV, Local: "calendar-timezone"}:          "calendar-timezone",
	{Space: "http://apple.com/ns/ical/", Local: "calendar-color"}: "calendar-color",
	{Space: namespaceCardDAV, Local: "addressbook-description"}:   "addressbook-description",
}

var protectedLiveProperties = func() map[xml.Name]struct{} {
	properties := map[xml.Name]struct{}{
		{Space: "DAV:", Local: "creationdate"}:       {},
		{Space: "DAV:", Local: "getcontentlanguage"}: {},
		{Space: "DAV:", Local: "getcontentlength"}:   {},
		{Space: "DAV:", Local: "getlastmodified"}:    {},
	}
	for i := range propfindPropertyTable {
		properties[propfindPropertyTable[i].qname()] = struct{}{}
	}
	return properties
}()

func (h *DavServer) proppatch(w http.ResponseWriter, r *http.Request) {
	h.logger().Trace("Proppatch", "PROPPATCH %s", r.URL.Path)
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	cleanPath := path.Clean(r.URL.Path)
	target := parsedDAVTarget(r.Context(), cleanPath)
	if !target.Valid || target.CollectionSegment == "" || (target.Domain != davPathCalendar && target.Domain != davPathAddressBook) {
		http.Error(w, "unsupported path for PROPPATCH", http.StatusBadRequest)
		return
	}
	if refusedMemberName(w, target) {
		return
	}
	// The privilege and the locks a PROPPATCH needs do not depend on its
	// body, so they are checked before the body is read: a client that may
	// not write is refused before it is invited (100 Continue) to send it,
	// and before it holds any of the buffered-body budget. The update
	// checks both again as it writes.
	collectionID, err := h.authorizeProppatch(r.Context(), user, cleanPath, target)
	if err != nil {
		h.writeProppatchError(w, cleanPath, err)
		return
	}
	if !h.requireLock(w, r, cleanPath) {
		return
	}
	// RFC 9110 §13.2.1 evaluates the preconditions before the request
	// content, so a request they fail is refused before its body is
	// uploaded. Each attempt evaluates them again, against the state it
	// writes over.
	if preconditionsPresent(r) {
		if err := h.checkProppatchPreconditions(r, user, cleanPath, target, collectionID); err != nil {
			h.writeProppatchError(w, cleanPath, err)
			return
		}
	}
	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		writeBodyReadError(w, err)
		return
	}
	if h.refusePropertyUpdatePastLimit(w, r, body) {
		return
	}
	var request proppatchRequest
	if err := safeUnmarshalXMLContext(r.Context(), body, &request); err != nil {
		h.writePropertyBodyError(w, r, err, "invalid PROPPATCH body")
		return
	}
	if len(request.Instructions) == 0 {
		http.Error(w, "invalid PROPPATCH body", http.StatusBadRequest)
		return
	}
	h.proppatchWithRetry(w, r, user, cleanPath, collectionID, &request, maxResourceStateRetries)
}

// proppatchWithRetry applies request once and, when the store reports the
// state it read changed, re-reads and applies it again until retries are
// spent.
//
// The checks before the upload read the collection and member before the
// body arrived; another client may have changed them meanwhile, as it may
// between an attempt's reading and the store's commit. Each attempt therefore
// resolves the Request-URI afresh -- the member it names may now be another
// one -- and from that one resolution authorizes the update, admits it past
// the locks, evaluates the preconditions and builds the store's guard, so
// the update is never authorized for one member and written over another.
// The collection stays the one collectionID first resolved, as retriedMember
// keeps it.
func (h *DavServer) proppatchWithRetry(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, collectionID int64, request *proppatchRequest, retries int) {
	if err := h.invalidateRequestResolution(r); err != nil {
		writeServerFailure(w, err, "failed to resolve resource")
		return
	}
	target := parsedDAVTarget(r.Context(), cleanPath)
	var responses []response
	var err error
	switch target.Domain {
	case davPathCalendar:
		responses, err = h.proppatchCalendar(r, user, cleanPath, target, collectionID, request)
	case davPathAddressBook:
		responses, err = h.proppatchAddressBook(r, user, cleanPath, target, collectionID, request)
	}
	if errors.Is(err, store.ErrResourceStateChanged) && retries > 0 {
		h.proppatchWithRetry(w, r, user, cleanPath, collectionID, request, retries-1)
		return
	}
	if err != nil {
		h.writeProppatchError(w, cleanPath, err)
		return
	}
	// RFC 4918 §9.2.1: the response names the resource the Request-URI names,
	// percent-encoded as the PROPFIND of it would name it.
	for i := range responses {
		responses[i].Href = requestResourceHref(r.Context(), cleanPath)
	}
	setCollectionContentLocation(w, r)
	writeMultiStatus(w, newMultistatus(responses, ""))
}

// admitProppatch decides, before an attempt's preconditions are evaluated,
// whether the locks on href let the update through, and returns the lock
// preconditions the store checks again as it writes.
func (h *DavServer) admitProppatch(r *http.Request, href string) ([]store.LockPrecondition, error) {
	allowed, err := h.checkLocks(r, href)
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, store.ErrLockConflict
	}
	return h.lockPreconditions(r, href)
}

// errProppatchCollectionRebound reports that the Request-URI's collection
// segment names another collection than the one the request was first
// authorized against; see retriedMember.
var errProppatchCollectionRebound = errors.New("collection changed while writing; retry the request")

// proppatchPaths is the canonical path of the resource href names and the
// request path its privileges are decided at.
func (h *DavServer) proppatchPaths(ctx context.Context, user *store.User, href string) (canonicalPath, requestPath string, err error) {
	canonicalPath, err = h.canonicalDAVPath(ctx, user, href)
	if err != nil {
		return "", "", err
	}
	return canonicalPath, requestPathForCanonical(canonicalPath), nil
}

// writablePropertiesCalendar loads calendarID under DAV:write-properties; a
// refusal is errForbidden.
func (h *DavServer) writablePropertiesCalendar(ctx context.Context, user *store.User, calendarID int64, requestPath string) (*store.CalendarAccess, error) {
	cal, err := h.loadCalendarWithPrivilege(ctx, user, calendarID, requestPath, "write-properties")
	if err != nil {
		if isPrivilegeRefusal(err) {
			return nil, errForbidden
		}
		return nil, err
	}
	return cal, nil
}

// writablePropertiesAddressBook is the address-book form:
// getAddressBook then requireAddressBookPrivilege(write-properties).
func (h *DavServer) writablePropertiesAddressBook(ctx context.Context, user *store.User, bookID int64, requestPath string) (*store.AddressBook, error) {
	book, err := h.getAddressBook(ctx, bookID)
	if err != nil {
		return nil, err
	}
	if err := h.requireAddressBookPrivilege(ctx, user, book, requestPath, "write-properties"); err != nil {
		// errPrivilegeNotGranted wraps store.ErrNotFound, which is how a
		// refusal arrives from the privilege decision.
		if errors.Is(err, errForbidden) || errors.Is(err, store.ErrNotFound) {
			return nil, errForbidden
		}
		return nil, err
	}
	return book, nil
}

// authorizeProppatch checks, before a PROPPATCH body is read, that user holds
// DAV:write-properties on the resource href names, as proppatchCalendar and
// proppatchAddressBook check it again when they write, and returns the
// collection href resolves to. The birthday calendar is let through: its
// refusal names the properties the body sets.
func (h *DavServer) authorizeProppatch(ctx context.Context, user *store.User, href string, target davTarget) (int64, error) {
	switch target.Domain {
	case davPathCalendar:
		calendarID, ok, err := h.resolveCalendarID(ctx, user, target.CollectionSegment)
		if err != nil {
			return 0, err
		}
		if calendarID == birthdayCalendarID {
			return calendarID, nil
		}
		if !ok {
			return 0, store.ErrNotFound
		}
		_, requestPath, err := h.proppatchPaths(ctx, user, href)
		if err != nil {
			return 0, err
		}
		if _, err := h.writablePropertiesCalendar(ctx, user, calendarID, requestPath); err != nil {
			return 0, err
		}
		return calendarID, nil
	case davPathAddressBook:
		bookID, ok, err := h.resolveAddressBookID(ctx, user, target.CollectionSegment)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, store.ErrNotFound
		}
		_, requestPath, err := h.proppatchPaths(ctx, user, href)
		if err != nil {
			return 0, err
		}
		if _, err := h.writablePropertiesAddressBook(ctx, user, bookID, requestPath); err != nil {
			return 0, err
		}
		return bookID, nil
	}
	return 0, nil
}

// errProppatchPreconditionFailed reports that a PROPPATCH's preconditions do
// not hold against the state an attempt read.
var errProppatchPreconditionFailed = errors.New("precondition failed")

// checkProppatchPreconditions evaluates r's preconditions before its body is
// read, against the resource as an attempt to write it reads it. The
// birthday calendar, whose properties no PROPPATCH changes, is read as for a
// read of it.
func (h *DavServer) checkProppatchPreconditions(r *http.Request, user *store.User, href string, target davTarget, collectionID int64) error {
	ctx := r.Context()
	if target.Domain == davPathAddressBook {
		patch, err := h.loadAddressBookPatch(ctx, user, href, target, collectionID)
		if err != nil {
			return err
		}
		_, err = h.requireProppatchPreconditions(r, user, href, target, patch.bookID, patch.requestURI())
		return err
	}
	patch, err := h.loadCalendarPatch(ctx, user, href, target, collectionID)
	if err != nil {
		return err
	}
	if patch.calendarID != birthdayCalendarID {
		_, err = h.requireProppatchPreconditions(r, user, href, target, patch.calendarID, patch.requestURI())
		return err
	}
	requestURI, err := h.readableValidators(ctx, user, href)
	if err != nil {
		return err
	}
	if !requestURI.Exists {
		return store.ErrNotFound
	}
	_, err = h.proppatchPreconditionsHold(r, requestURI)
	return err
}

// requireProppatchPreconditions evaluates r's preconditions against
// requestURI, the state of the resource href names as one attempt read it:
// the state the update is written from and the store's guard is built from.
// Evaluated against any earlier reading, such as the one made before the
// body was uploaded or by an attempt that lost a race, they could carry the
// update over a change they never named.
//
// RFC 3744 grants DAV:write-properties apart from DAV:read, and a requester
// who may change the properties without reading the resource evaluates them
// against its concealed state (RFC 4918 §20.7): it exists, as an
// unconditional PROPPATCH of it would tell them, but no entity tag or sync
// token they name matches, nor the token of another principal's lock.
//
// It returns the If header list that held, whose lock tokens the attempt's
// write has the store require.
func (h *DavServer) requireProppatchPreconditions(r *http.Request, user *store.User, href string, target davTarget, collectionID int64, requestURI resourceValidators) (heldIfList, error) {
	readable, err := h.canReadProppatchTarget(r.Context(), user, href, target, collectionID)
	if err != nil {
		return heldIfList{}, err
	}
	if !readable {
		requestURI = requestURI.concealed()
	}
	return h.proppatchPreconditionsHold(r, requestURI)
}

func (h *DavServer) proppatchPreconditionsHold(r *http.Request, requestURI resourceValidators) (heldIfList, error) {
	result, held, err := h.evaluatePreconditions(r, requestURI, true)
	if err != nil {
		return heldIfList{}, err
	}
	if result != httpcond.Proceed {
		return heldIfList{}, errProppatchPreconditionFailed
	}
	return held, nil
}

// canReadProppatchTarget reports whether user may read the resource href
// names in the collection collectionID, decided as readableValidators
// decides it.
func (h *DavServer) canReadProppatchTarget(ctx context.Context, user *store.User, href string, target davTarget, collectionID int64) (bool, error) {
	if target.Resource {
		return h.canReadObjectAt(ctx, user, href)
	}
	var err error
	if target.Domain == davPathCalendar {
		_, err = h.loadCalendarWithPrivilege(ctx, user, collectionID, href, "read")
	} else {
		_, err = h.loadAddressBookWithPrivilege(ctx, user, collectionID, href, "read")
	}
	if isPrivilegeRefusal(err) {
		return false, nil
	}
	return err == nil, err
}

// writeProppatchError answers a PROPPATCH that failed with err.
func (h *DavServer) writeProppatchError(w http.ResponseWriter, cleanPath string, err error) {
	if errors.Is(err, store.ErrLockConflict) {
		writeLocked(w)
		return
	}
	if errors.Is(err, errProppatchPreconditionFailed) {
		http.Error(w, "precondition failed", http.StatusPreconditionFailed)
		return
	}
	if errors.Is(err, store.ErrResourceStateChanged) || errors.Is(err, errProppatchCollectionRebound) {
		http.Error(w, "resource changed while writing; retry the request", http.StatusConflict)
		return
	}
	if isPrivilegeRefusal(err) {
		writeNeedPrivileges(w, cleanPath, "write-properties")
		return
	}
	status := serverFailureStatus(err)
	switch {
	case errors.Is(err, errInvalidPath):
		status = http.StatusBadRequest
	case errors.Is(err, store.ErrNotFound):
		status = http.StatusNotFound
	case isAmbiguousCollection(err):
		status = http.StatusConflict
	}
	if status >= http.StatusInternalServerError {
		h.logger().Error("Proppatch", "failed to patch %s (status %d): %v", cleanPath, status, err)
		writeStatusText(w, status)
		return
	}
	http.Error(w, err.Error(), status)
}

type calendarPatchState struct {
	name            string
	nameLang        *string
	description     *string
	descriptionLang *string
	timezone        *string
	color           *string
}

func (s calendarPatchState) properties() store.CalendarProperties {
	return store.CalendarProperties{
		Name:            s.name,
		NameLang:        s.nameLang,
		Description:     s.description,
		DescriptionLang: s.descriptionLang,
		Timezone:        s.timezone,
		Color:           s.color,
	}
}

type proppatchPreflight struct {
	dead     []store.DeadPropertyMutation
	failures map[int][]xml.Name
	all      []xml.Name
	// protected is the subset of the 403 failures that failed because the
	// property is protected, which is the only one RFC 4918 §9.2.1 gives a
	// precondition to. The other 403s share the status and name no condition,
	// so they cannot share a propstat with these.
	protected map[xml.Name]struct{}
}

func (p *proppatchPreflight) record(property proppatchProperty, status int) {
	p.all = append(p.all, property.Name)
	if status != 0 {
		if p.failures == nil {
			p.failures = make(map[int][]xml.Name)
		}
		p.failures[status] = append(p.failures[status], property.Name)
	}
}

func (p *proppatchPreflight) recordProtected(property proppatchProperty) {
	p.record(property, http.StatusForbidden)
	if p.protected == nil {
		p.protected = make(map[xml.Name]struct{})
	}
	p.protected[property.Name] = struct{}{}
}

// queueDead queues property's dead-property mutation and returns the status it
// fails with before anything is written, or 0.
func (p *proppatchPreflight) queueDead(property proppatchProperty, remove bool) int {
	p.dead = append(p.dead, deadPropertyMutation(property, remove))
	return deadPropertyStatus(property, remove)
}

// recordUnsettable records a property that is not a settable live one:
// protected ones through recordProtected, the rest as dead properties.
func (p *proppatchPreflight) recordUnsettable(property proppatchProperty, remove bool) {
	if _, protected := protectedLiveProperties[property.Name]; protected {
		p.recordProtected(property)
		return
	}
	p.record(property, p.queueDead(property, remove))
}

// failedWith is preflight with every instruction's status replaced: names fail
// with status and the rest 424.
func (p proppatchPreflight) failedWith(status int, names []xml.Name) proppatchPreflight {
	return proppatchPreflight{all: p.all, failures: map[int][]xml.Name{status: names}}
}

// finishProppatch turns the store's answer to a patch into the PROPPATCH
// response, invalidating the request state on success.
func finishProppatch(ctx context.Context, href string, preflight proppatchPreflight, err error) ([]response, error) {
	switch {
	case err == nil:
		invalidateDAVRequestState(ctx)
		return successfulProppatchResponse(href, preflight.all), nil
	case errors.Is(err, store.ErrConflict):
		return failedProppatchResponse(href, preflight.failedWith(http.StatusConflict, preflight.all)), nil
	case errors.Is(err, store.ErrDeadPropertyQuota):
		return quotaFailedProppatchResponse(href, preflight, err), nil
	default:
		return nil, err
	}
}

// calendarPatch is what one PROPPATCH attempt on a calendar or its member
// reads before it writes: the calendar, under DAV:write-properties, and the
// member the Request-URI names. The update is written from it, the store's
// guard is built from it, and the preconditions are evaluated against it.
type calendarPatch struct {
	calendarID    int64
	canonicalPath string
	aclGuard      *store.ACLGuard
	cal           *store.CalendarAccess
	event         *store.Event
}

// loadCalendarPatch reads the calendar patch of the resource href names; of
// the birthday calendar, whose properties no PROPPATCH changes, only its ID.
// href's collection must still be collectionID.
func (h *DavServer) loadCalendarPatch(ctx context.Context, user *store.User, href string, target davTarget, collectionID int64) (calendarPatch, error) {
	calendarID, ok, err := h.resolveCalendarID(ctx, user, target.CollectionSegment)
	if err != nil {
		return calendarPatch{}, err
	}
	if !ok && calendarID != birthdayCalendarID {
		return calendarPatch{}, store.ErrNotFound
	}
	if calendarID != collectionID {
		return calendarPatch{}, errProppatchCollectionRebound
	}
	if calendarID == birthdayCalendarID {
		return calendarPatch{calendarID: calendarID}, nil
	}
	canonicalPath, requestPath, err := h.proppatchPaths(ctx, user, href)
	if err != nil {
		return calendarPatch{}, err
	}
	aclGuard, err := h.aclGuard(ctx, user, requestPath)
	if err != nil {
		return calendarPatch{}, err
	}
	cal, err := h.writablePropertiesCalendar(ctx, user, calendarID, requestPath)
	if err != nil {
		return calendarPatch{}, err
	}
	patch := calendarPatch{calendarID: calendarID, canonicalPath: canonicalPath, aclGuard: aclGuard, cal: cal}
	if target.Resource {
		patch.event, err = h.store.Events.GetByResourceName(ctx, calendarID, target.ResourceName)
		if err != nil {
			return calendarPatch{}, err
		}
		if patch.event == nil {
			return calendarPatch{}, store.ErrNotFound
		}
	}
	return patch, nil
}

// requestURI is the state of the resource the Request-URI names as p read it.
func (p calendarPatch) requestURI() resourceValidators {
	if p.event != nil {
		return eventValidators(p.event)
	}
	return collectionValidators(buildSyncToken(syncKindCalendar, p.cal.ID, p.cal.UpdatedAt))
}

func (h *DavServer) proppatchCalendar(r *http.Request, user *store.User, href string, target davTarget, collectionID int64, request *proppatchRequest) ([]response, error) {
	ctx := r.Context()
	patch, err := h.loadCalendarPatch(ctx, user, href, target, collectionID)
	if err != nil {
		return nil, err
	}
	lockPreconditions, err := h.admitProppatch(r, href)
	if err != nil {
		return nil, err
	}
	if patch.calendarID == birthdayCalendarID {
		return forbiddenProppatchResponse(href, requestedProppatchPropertyNames(request)), nil
	}
	if preconditionsPresent(r) {
		held, err := h.requireProppatchPreconditions(r, user, href, target, patch.calendarID, patch.requestURI())
		if err != nil {
			return nil, err
		}
		lockPreconditions = held.require(lockPreconditions)
	}

	cal := patch.cal
	state := calendarPatchState{name: cal.Name, nameLang: cal.NameLang, description: cal.Description, descriptionLang: cal.DescriptionLang, timezone: cal.Timezone, color: cal.Color}
	preflight := preflightCalendarPatch(request, target.Resource, &state)
	if len(preflight.failures) != 0 {
		return failedProppatchResponse(href, preflight), nil
	}
	if target.Resource {
		// The store re-checks the modification date If-Unmodified-Since was
		// evaluated against, which content and entity tag alone do not pin.
		expected := store.EventDAVResourceState(patch.event)
		expected.LastModified = patch.event.LastModified
		expected.ACL = patch.aclGuard
		err = h.store.PatchObjectDeadProperties(ctx, store.CollectionKindCalendar, patch.calendarID, expected, patch.canonicalPath, preflight.dead, lockPreconditions)
	} else {
		base := store.CalendarPatchBase{Properties: cal.Properties(), UpdatedAt: collectionStatePin(r, cal.UpdatedAt)}
		err = h.store.PatchCalendarProperties(ctx, patch.calendarID, base, state.properties(), patch.canonicalPath, preflight.dead, lockPreconditions, patch.aclGuard)
	}
	return finishProppatch(ctx, href, preflight, err)
}

func preflightCalendarPatch(request *proppatchRequest, object bool, state *calendarPatchState) proppatchPreflight {
	var result proppatchPreflight
	for _, instruction := range request.Instructions {
		for _, property := range instruction.Properties {
			kind, settable := settableLiveProperties[property.Name]
			switch {
			case !settable:
				result.recordUnsettable(property, instruction.Remove)
			case object:
				result.record(property, http.StatusForbidden)
			default:
				result.record(property, applyCalendarLivePatch(state, kind, property, instruction.Remove))
			}
		}
	}
	return result
}

func applyCalendarLivePatch(state *calendarPatchState, kind string, property proppatchProperty, remove bool) int {
	if property.HasElement {
		return http.StatusConflict
	}
	switch kind {
	case "displayname":
		if remove || property.Text == "" || !validLanguageTag(property.Lang) {
			return http.StatusConflict
		}
		state.name = property.Text
		state.nameLang = patchedLang(property, remove)
	case "calendar-description":
		if !remove && !validLanguageTag(property.Lang) {
			return http.StatusConflict
		}
		state.description = optionalPatchedText(property.Text, remove)
		state.descriptionLang = patchedLang(property, remove)
	case "calendar-timezone":
		if !remove && !validCalendarTimezone(property.Text) {
			return http.StatusConflict
		}
		state.timezone = optionalPatchedText(property.Text, remove)
	case "calendar-color":
		if remove {
			state.color = nil
			return 0
		}
		color, err := store.NormalizeCalendarColor(property.Text)
		if err != nil {
			return http.StatusConflict
		}
		state.color = color
	default:
		return http.StatusForbidden
	}
	return 0
}

// addressBookPatch is calendarPatch for an address book or its member.
type addressBookPatch struct {
	bookID        int64
	canonicalPath string
	aclGuard      *store.ACLGuard
	book          *store.AddressBook
	contact       *store.Contact
}

func (h *DavServer) loadAddressBookPatch(ctx context.Context, user *store.User, href string, target davTarget, collectionID int64) (addressBookPatch, error) {
	bookID, ok, err := h.resolveAddressBookID(ctx, user, target.CollectionSegment)
	if err != nil {
		return addressBookPatch{}, err
	}
	if !ok {
		return addressBookPatch{}, store.ErrNotFound
	}
	if bookID != collectionID {
		return addressBookPatch{}, errProppatchCollectionRebound
	}
	canonicalPath, requestPath, err := h.proppatchPaths(ctx, user, href)
	if err != nil {
		return addressBookPatch{}, err
	}
	aclGuard, err := h.aclGuard(ctx, user, requestPath)
	if err != nil {
		return addressBookPatch{}, err
	}
	book, err := h.writablePropertiesAddressBook(ctx, user, bookID, requestPath)
	if err != nil {
		return addressBookPatch{}, err
	}
	patch := addressBookPatch{bookID: bookID, canonicalPath: canonicalPath, aclGuard: aclGuard, book: book}
	if target.Resource {
		patch.contact, err = h.store.Contacts.GetByResourceName(ctx, bookID, target.ResourceName)
		if err != nil {
			return addressBookPatch{}, err
		}
		if patch.contact == nil {
			return addressBookPatch{}, store.ErrNotFound
		}
	}
	return patch, nil
}

func (p addressBookPatch) requestURI() resourceValidators {
	if p.contact != nil {
		return contactValidators(p.contact)
	}
	return collectionValidators(buildSyncToken(syncKindAddressBook, p.book.ID, p.book.UpdatedAt))
}

func (h *DavServer) proppatchAddressBook(r *http.Request, user *store.User, href string, target davTarget, collectionID int64, request *proppatchRequest) ([]response, error) {
	ctx := r.Context()
	patch, err := h.loadAddressBookPatch(ctx, user, href, target, collectionID)
	if err != nil {
		return nil, err
	}
	lockPreconditions, err := h.admitProppatch(r, href)
	if err != nil {
		return nil, err
	}
	if preconditionsPresent(r) {
		held, err := h.requireProppatchPreconditions(r, user, href, target, patch.bookID, patch.requestURI())
		if err != nil {
			return nil, err
		}
		lockPreconditions = held.require(lockPreconditions)
	}

	state := patch.book.Properties()
	preflight := preflightAddressBookPatch(request, target.Resource, &state)
	if len(preflight.failures) != 0 {
		return failedProppatchResponse(href, preflight), nil
	}
	if target.Resource {
		expected := store.ContactDAVResourceState(patch.contact)
		expected.LastModified = patch.contact.LastModified
		expected.ACL = patch.aclGuard
		err = h.store.PatchObjectDeadProperties(ctx, store.CollectionKindAddressBook, patch.bookID, expected, patch.canonicalPath, preflight.dead, lockPreconditions)
	} else {
		base := store.AddressBookPatchBase{Properties: patch.book.Properties(), UpdatedAt: collectionStatePin(r, patch.book.UpdatedAt)}
		err = h.store.PatchAddressBookProperties(ctx, patch.bookID, base, state, patch.canonicalPath, preflight.dead, lockPreconditions, patch.aclGuard)
	}
	return finishProppatch(ctx, href, preflight, err)
}

// collectionStatePin is the updated_at a collection PROPPATCH holds the
// collection to: the one its sync token and modification date were read
// from when r's preconditions were evaluated against them, and none
// otherwise, so that member writes -- which move updated_at but no property
// the patch writes back -- do not fail a PROPPATCH that relies on neither.
func collectionStatePin(r *http.Request, updatedAt time.Time) *time.Time {
	if !preconditionsPresent(r) {
		return nil
	}
	return &updatedAt
}

func preflightAddressBookPatch(request *proppatchRequest, object bool, state *store.AddressBookProperties) proppatchPreflight {
	var result proppatchPreflight
	for _, instruction := range request.Instructions {
		for _, property := range instruction.Properties {
			kind, settable := settableLiveProperties[property.Name]
			switch {
			case !settable:
				result.recordUnsettable(property, instruction.Remove)
			case object:
				result.record(property, http.StatusForbidden)
			default:
				result.record(property, applyAddressBookLivePatch(state, kind, property, instruction.Remove))
			}
		}
	}
	return result
}

// applyAddressBookLivePatch applies a settable live property to an address
// book's patch state and returns the status it fails with, or 0. A calendar
// live property addressed to an address book is 403.
func applyAddressBookLivePatch(state *store.AddressBookProperties, kind string, property proppatchProperty, remove bool) int {
	switch kind {
	case "displayname":
		// Removing the display name shows the book by its name, the URL
		// segment it answers at, which it keeps.
		switch {
		case remove:
			state.DisplayName = nil
		case property.HasElement || strings.TrimSpace(property.Text) == "" || !validLanguageTag(property.Lang):
			return http.StatusConflict
		default:
			state.DisplayName = stringPtr(property.Text)
		}
		state.DisplayNameLang = patchedLang(property, remove)
	case "addressbook-description":
		if property.HasElement || !remove && !validLanguageTag(property.Lang) {
			return http.StatusConflict
		}
		state.Description = optionalPatchedText(property.Text, remove)
		state.DescriptionLang = patchedLang(property, remove)
	default:
		return http.StatusForbidden
	}
	return 0
}

func optionalPatchedText(value string, remove bool) *string {
	if remove {
		return nil
	}
	return stringPtr(value)
}

// patchedLang is the language stored with the value property sets, nil for
// none. RFC 4918 §4.3: the xml:lang in force for a submitted value travels with
// it, so PROPFIND returns the property in the language it was set.
func patchedLang(property proppatchProperty, remove bool) *string {
	if remove || property.Lang == "" {
		return nil
	}
	return stringPtr(property.Lang)
}

func deadPropertyMutation(property proppatchProperty, remove bool) store.DeadPropertyMutation {
	mutation := store.DeadPropertyMutation{
		NamespaceURI: property.Name.Space,
		LocalName:    property.Name.Local,
		InnerXML:     property.InnerXML,
		Remove:       remove,
	}
	if !remove {
		mutation.Lang = property.Lang
	}
	return mutation
}

// deadPropertyStatus is the status setting property as a dead property fails
// with before anything is written, or 0: RFC 4918 §9.2.1's 507 (Insufficient
// Storage) for a name longer than store.MaxDeadPropertyNameBytes, which the
// server does not have the space to record, and 409 (Conflict) for a value in
// a malformed language. Removing a property never fails.
func deadPropertyStatus(property proppatchProperty, remove bool) int {
	switch {
	case remove:
		return 0
	case len(property.Name.Space)+len(property.Name.Local) > store.MaxDeadPropertyNameBytes:
		return http.StatusInsufficientStorage
	case !validLanguageTag(property.Lang):
		return http.StatusConflict
	}
	return 0
}

// quotaFailedProppatchResponse answers a property update the store refused
// with store.ErrDeadPropertyQuota: it would have taken the resource's dead
// properties past their count or stored-octet quota, or set one named past
// the name bound. RFC 4918 §9.2.1 gives a property the server lacks the space
// to record 507 (Insufficient Storage) and, the update being atomic, every
// other instruction 424 (Failed Dependency). The store names the properties
// responsible (store.DeadPropertyQuotaError): the ones the update adds or
// grows past the quota it would break. Setting a property to what it
// already holds does not take more space, so it fails with 424 alone. A
// refusal that names none is charged to every dead property the update set.
func quotaFailedProppatchResponse(href string, preflight proppatchPreflight, err error) []response {
	var set []xml.Name
	var quota *store.DeadPropertyQuotaError
	if errors.As(err, &quota) && len(quota.Names) != 0 {
		for _, name := range quota.Names {
			set = append(set, xml.Name{Space: name.NamespaceURI, Local: name.LocalName})
		}
	} else {
		for _, mutation := range preflight.dead {
			if !mutation.Remove {
				set = append(set, xml.Name{Space: mutation.NamespaceURI, Local: mutation.LocalName})
			}
		}
	}
	return failedProppatchResponse(href, preflight.failedWith(http.StatusInsufficientStorage, set))
}

func requestedProppatchPropertyNames(request *proppatchRequest) []xml.Name {
	if request == nil {
		return nil
	}
	var names []xml.Name
	for _, instruction := range request.Instructions {
		for _, property := range instruction.Properties {
			names = append(names, property.Name)
		}
	}
	return names
}

func forbiddenProppatchResponse(href string, names []xml.Name) []response {
	return []response{{Href: href, Propstat: []propstat{{PropNames: writableXMLNames(names), Status: httpStatusForbidden}}}}
}

func failedProppatchResponse(href string, preflight proppatchPreflight) []response {
	failed := make(map[xml.Name]struct{})
	var propstats []propstat
	for _, status := range []int{http.StatusForbidden, http.StatusConflict, http.StatusInsufficientStorage} {
		names := preflight.failures[status]
		if len(names) == 0 {
			continue
		}
		for _, name := range names {
			failed[name] = struct{}{}
		}
		statusText := fmt.Sprintf("HTTP/1.1 %d %s", status, http.StatusText(status))
		// RFC 4918 §9.2.1 names only the protected-property refusal, so the two
		// kinds of 403 answer in separate propstats: one carrying the condition
		// and one carrying none. §16 puts the element inside the propstat whose
		// properties it applies to.
		protected, unconditioned := partitionProtectedNames(uniqueXMLNames(names), preflight.protected)
		if len(protected) != 0 {
			propstats = append(propstats, propstat{
				PropNames: writableXMLNames(protected),
				Status:    statusText,
				Error:     &propstatError{CannotModifyProtectedProperty: &struct{}{}},
			})
		}
		if len(unconditioned) != 0 {
			propstats = append(propstats, propstat{PropNames: writableXMLNames(unconditioned), Status: statusText})
		}
	}
	var dependencies []xml.Name
	for _, name := range preflight.all {
		if _, ok := failed[name]; !ok {
			dependencies = append(dependencies, name)
		}
	}
	if len(dependencies) != 0 {
		propstats = append(propstats, propstat{PropNames: writableXMLNames(uniqueXMLNames(dependencies)), Status: httpStatusFailedDependency})
	}
	return []response{{Href: href, Propstat: propstats}}
}

func successfulProppatchResponse(href string, names []xml.Name) []response {
	return []response{{Href: href, Propstat: []propstat{{PropNames: writableXMLNames(uniqueXMLNames(names)), Status: httpStatusOK}}}}
}

// writableXMLNames returns the names an answer can repeat. A PROPPATCH may
// remove a property stored under a name that would make the answer malformed.
func writableXMLNames(names []xml.Name) []xml.Name {
	writable := make([]xml.Name, 0, len(names))
	for _, name := range names {
		if writableXMLName(name) {
			writable = append(writable, name)
		}
	}
	return writable
}

// partitionProtectedNames splits names into those that failed for being
// protected and the rest, preserving the order of both.
func partitionProtectedNames(names []xml.Name, protected map[xml.Name]struct{}) (matched, rest []xml.Name) {
	for _, name := range names {
		if _, ok := protected[name]; ok {
			matched = append(matched, name)
			continue
		}
		rest = append(rest, name)
	}
	return matched, rest
}

func uniqueXMLNames(names []xml.Name) []xml.Name {
	seen := make(map[xml.Name]struct{}, len(names))
	result := make([]xml.Name, 0, len(names))
	for _, name := range names {
		// a name with no local part names nothing the table or dead properties can answer
		if name.Local == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		result = append(result, name)
	}
	return result
}
