package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

var settableLiveProperties = map[xml.Name]string{
	{Space: "DAV:", Local: "displayname"}:                                       "displayname",
	{Space: "urn:ietf:params:xml:ns:caldav", Local: "calendar-description"}:     "calendar-description",
	{Space: "urn:ietf:params:xml:ns:caldav", Local: "calendar-timezone"}:        "calendar-timezone",
	{Space: "http://apple.com/ns/ical/", Local: "calendar-color"}:               "calendar-color",
	{Space: "urn:ietf:params:xml:ns:carddav", Local: "addressbook-description"}: "addressbook-description",
}

var protectedLiveProperties = func() map[xml.Name]struct{} {
	properties := map[xml.Name]struct{}{
		{Space: "DAV:", Local: "creationdate"}:       {},
		{Space: "DAV:", Local: "getcontentlanguage"}: {},
		{Space: "DAV:", Local: "getcontentlength"}:   {},
		{Space: "DAV:", Local: "getlastmodified"}:    {},
	}
	for _, spec := range propfindPropertyTable {
		name := expandedPropertyName(spec.emptyName.Local)
		if name.Local != "" {
			properties[name] = struct{}{}
		}
	}
	return properties
}()

func expandedPropertyName(prefixed string) xml.Name {
	prefix, local, ok := strings.Cut(prefixed, ":")
	if !ok {
		return xml.Name{Local: prefixed}
	}
	spaces := map[string]string{
		"d":    "DAV:",
		"cal":  "urn:ietf:params:xml:ns:caldav",
		"card": "urn:ietf:params:xml:ns:carddav",
		"cs":   "http://calendarserver.org/ns/",
		"ical": "http://apple.com/ns/ical/",
	}
	return xml.Name{Space: spaces[prefix], Local: local}
}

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
	if !h.requireRequestPreconditions(w, r) {
		return
	}
	// The privilege and the locks a PROPPATCH needs do not depend on its
	// body, so they are checked before the body is read: a client that may
	// not write is refused before it is invited (100 Continue) to send it,
	// and before it holds any of the buffered-body budget. The update
	// checks both again as it writes.
	if err := h.authorizeProppatch(r.Context(), user, cleanPath, target); err != nil {
		h.writeProppatchError(w, cleanPath, err)
		return
	}
	if !h.requireLock(w, r, cleanPath) {
		return
	}
	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		writeBodyReadError(w, err)
		return
	}
	var request proppatchRequest
	if err := safeUnmarshalXML(body, &request); err != nil || len(request.Instructions) == 0 {
		http.Error(w, "invalid PROPPATCH body", http.StatusBadRequest)
		return
	}
	// The checks above read the collection before the body was uploaded;
	// another client may have changed it meanwhile -- renamed it, or bound
	// its name to another collection. Each attempt re-reads it, rather than
	// the request's cached copy, and builds the lock preconditions the
	// transaction checks from that same reading, so the update neither
	// writes back the properties held before nor checks the locks of a
	// collection other than the one it writes.
	invalidateDAVRequestState(r.Context())
	h.proppatchWithRetry(w, r, user, cleanPath, target, &request, maxResourceStateRetries)
}

// proppatchWithRetry applies request once and, when the store reports the
// state it read changed, re-reads and applies it again until retries are
// spent.
func (h *DavServer) proppatchWithRetry(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, target davTarget, request *proppatchRequest, retries int) {
	lockPreconditions, ok := h.requireLockPreconditions(w, r, cleanPath)
	if !ok {
		return
	}
	var responses []response
	var err error
	switch target.Domain {
	case davPathCalendar:
		responses, err = h.proppatchCalendar(r.Context(), user, cleanPath, target, request, lockPreconditions)
	case davPathAddressBook:
		responses, err = h.proppatchAddressBook(r.Context(), user, cleanPath, target, request, lockPreconditions)
	}
	if errors.Is(err, store.ErrResourceStateChanged) && retries > 0 {
		// The member or its ACL changed after this attempt read them; the next
		// one re-reads both instead of the request's cached copies.
		invalidateDAVRequestState(r.Context())
		h.proppatchWithRetry(w, r, user, cleanPath, target, request, retries-1)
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
// proppatchAddressBook check it again when they write. The birthday
// calendar is let through: its refusal names the properties the body sets.
func (h *DavServer) authorizeProppatch(ctx context.Context, user *store.User, href string, target davTarget) error {
	switch target.Domain {
	case davPathCalendar:
		calendarID, ok, err := h.resolveCalendarID(ctx, user, target.CollectionSegment)
		if err != nil {
			return err
		}
		if calendarID == birthdayCalendarID {
			return nil
		}
		if !ok {
			return store.ErrNotFound
		}
		_, requestPath, err := h.proppatchPaths(ctx, user, href)
		if err != nil {
			return err
		}
		if _, err := h.writablePropertiesCalendar(ctx, user, calendarID, requestPath); err != nil {
			return err
		}
	case davPathAddressBook:
		bookID, ok, err := h.resolveAddressBookID(ctx, user, target.CollectionSegment)
		if err != nil {
			return err
		}
		if !ok {
			return store.ErrNotFound
		}
		_, requestPath, err := h.proppatchPaths(ctx, user, href)
		if err != nil {
			return err
		}
		if _, err := h.writablePropertiesAddressBook(ctx, user, bookID, requestPath); err != nil {
			return err
		}
	}
	return nil
}

// writeProppatchError answers a PROPPATCH that failed with err.
func (h *DavServer) writeProppatchError(w http.ResponseWriter, cleanPath string, err error) {
	if errors.Is(err, store.ErrLockConflict) {
		writeLocked(w)
		return
	}
	if errors.Is(err, store.ErrResourceStateChanged) {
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
	description     *string
	descriptionLang *string
	timezone        *string
	color           *string
}

func (s calendarPatchState) properties() store.CalendarProperties {
	return store.CalendarProperties{
		Name:            s.name,
		Description:     s.description,
		DescriptionLang: s.descriptionLang,
		Timezone:        s.timezone,
		Color:           s.color,
	}
}

type addressBookPatchState struct {
	name        string
	description *string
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
	return deadPropertyNameStatus(property, remove)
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

func (h *DavServer) proppatchCalendar(ctx context.Context, user *store.User, href string, target davTarget, request *proppatchRequest, lockPreconditions []store.LockPrecondition) ([]response, error) {
	calendarID, ok, err := h.resolveCalendarID(ctx, user, target.CollectionSegment)
	if err != nil {
		return nil, err
	}
	if !ok || calendarID == birthdayCalendarID {
		if calendarID == birthdayCalendarID {
			return forbiddenProppatchResponse(href, requestedProppatchPropertyNames(request)), nil
		}
		return nil, store.ErrNotFound
	}
	canonicalPath, requestPath, err := h.proppatchPaths(ctx, user, href)
	if err != nil {
		return nil, err
	}
	aclGuard, err := h.aclGuard(ctx, user, requestPath)
	if err != nil {
		return nil, err
	}
	cal, err := h.writablePropertiesCalendar(ctx, user, calendarID, requestPath)
	if err != nil {
		return nil, err
	}
	var event *store.Event
	if target.Resource {
		event, err = h.store.Events.GetByResourceName(ctx, calendarID, target.ResourceName)
		if err != nil {
			return nil, err
		}
		if event == nil {
			return nil, store.ErrNotFound
		}
	}

	state := calendarPatchState{name: cal.Name, description: cal.Description, descriptionLang: cal.DescriptionLang, timezone: cal.Timezone, color: cal.Color}
	preflight := preflightCalendarPatch(request, target.Resource, &state)
	if len(preflight.failures) != 0 {
		return failedProppatchResponse(href, preflight), nil
	}
	if target.Resource {
		expected := store.EventDAVResourceState(event)
		expected.ACL = aclGuard
		err = h.store.PatchObjectDeadProperties(ctx, store.CollectionKindCalendar, calendarID, expected, canonicalPath, preflight.dead, lockPreconditions)
	} else {
		err = h.store.PatchCalendarProperties(ctx, calendarID, state.properties(), canonicalPath, preflight.dead, lockPreconditions, aclGuard)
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
		if remove || property.Text == "" {
			return http.StatusConflict
		}
		state.name = property.Text
	case "calendar-description":
		state.description = optionalPatchedText(property.Text, remove)
		// RFC 4918 §4.3: the xml:lang in force for the submitted value travels
		// with it, so PROPFIND returns the property in the language it was set.
		state.descriptionLang = nil
		if !remove && property.Lang != "" {
			state.descriptionLang = stringPtr(property.Lang)
		}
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

func (h *DavServer) proppatchAddressBook(ctx context.Context, user *store.User, href string, target davTarget, request *proppatchRequest, lockPreconditions []store.LockPrecondition) ([]response, error) {
	bookID, ok, err := h.resolveAddressBookID(ctx, user, target.CollectionSegment)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, store.ErrNotFound
	}
	canonicalPath, requestPath, err := h.proppatchPaths(ctx, user, href)
	if err != nil {
		return nil, err
	}
	aclGuard, err := h.aclGuard(ctx, user, requestPath)
	if err != nil {
		return nil, err
	}
	book, err := h.writablePropertiesAddressBook(ctx, user, bookID, requestPath)
	if err != nil {
		return nil, err
	}
	var contact *store.Contact
	if target.Resource {
		contact, err = h.store.Contacts.GetByResourceName(ctx, bookID, target.ResourceName)
		if err != nil {
			return nil, err
		}
		if contact == nil {
			return nil, store.ErrNotFound
		}
	}

	state := addressBookPatchState{name: book.Name, description: book.Description}
	preflight := preflightAddressBookPatch(request, target.Resource, &state)
	if len(preflight.failures) != 0 {
		return failedProppatchResponse(href, preflight), nil
	}
	if target.Resource {
		expected := store.ContactDAVResourceState(contact)
		expected.ACL = aclGuard
		err = h.store.PatchObjectDeadProperties(ctx, store.CollectionKindAddressBook, bookID, expected, canonicalPath, preflight.dead, lockPreconditions)
	} else {
		err = h.store.PatchAddressBookProperties(ctx, bookID, state.name, state.description, canonicalPath, preflight.dead, lockPreconditions, aclGuard)
	}
	return finishProppatch(ctx, href, preflight, err)
}

func preflightAddressBookPatch(request *proppatchRequest, object bool, state *addressBookPatchState) proppatchPreflight {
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
func applyAddressBookLivePatch(state *addressBookPatchState, kind string, property proppatchProperty, remove bool) int {
	switch kind {
	case "displayname":
		if remove || property.HasElement || property.Text == "" {
			return http.StatusConflict
		}
		state.name = property.Text
	case "addressbook-description":
		if property.HasElement {
			return http.StatusConflict
		}
		state.description = optionalPatchedText(property.Text, remove)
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

func deadPropertyMutation(property proppatchProperty, remove bool) store.DeadPropertyMutation {
	return store.DeadPropertyMutation{
		NamespaceURI: property.Name.Space,
		LocalName:    property.Name.Local,
		InnerXML:     property.InnerXML,
		Remove:       remove,
	}
}

// deadPropertyNameStatus is the status setting property as a dead property
// fails with before anything is written, or 0: RFC 4918 §9.2.1's 507
// (Insufficient Storage) for a name longer than store.MaxDeadPropertyNameBytes,
// which the server does not have the space to record. Removing such a
// property never fails.
func deadPropertyNameStatus(property proppatchProperty, remove bool) int {
	if !remove && len(property.Name.Space)+len(property.Name.Local) > store.MaxDeadPropertyNameBytes {
		return http.StatusInsufficientStorage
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
	return []response{{Href: href, Propstat: []propstat{{PropNames: names, Status: httpStatusForbidden}}}}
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
				PropNames: protected,
				Status:    statusText,
				Error:     &propstatError{CannotModifyProtectedProperty: &struct{}{}},
			})
		}
		if len(unconditioned) != 0 {
			propstats = append(propstats, propstat{PropNames: unconditioned, Status: statusText})
		}
	}
	var dependencies []xml.Name
	for _, name := range preflight.all {
		if _, ok := failed[name]; !ok {
			dependencies = append(dependencies, name)
		}
	}
	if len(dependencies) != 0 {
		propstats = append(propstats, propstat{PropNames: uniqueXMLNames(dependencies), Status: httpStatusFailedDependency})
	}
	return []response{{Href: href, Propstat: propstats}}
}

func successfulProppatchResponse(href string, names []xml.Name) []response {
	return []response{{Href: href, Propstat: []propstat{{PropNames: uniqueXMLNames(names), Status: httpStatusOK}}}}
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
