package dav

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"net/http"
	"path"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) mkcol(w http.ResponseWriter, r *http.Request) {
	h.logger().Trace("Mkcol", "MKCOL %s", r.URL.Path)
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	cleanPath := path.Clean(r.URL.Path)
	if !strings.HasPrefix(cleanPath, addressBookPrefix+"/") {
		http.Error(w, "unsupported path", http.StatusBadRequest)
		return
	}
	parts := strings.Split(strings.TrimPrefix(cleanPath, addressBookPrefix), "/")
	if len(parts) > 2 || (len(parts) == 2 && parts[0] != "" && parts[1] != "") {
		http.Error(w, "nested address book collections not allowed", http.StatusForbidden)
		return
	}
	name := strings.TrimSpace(parts[len(parts)-1])
	if name == "" {
		http.Error(w, "collection name required", http.StatusBadRequest)
		return
	}
	// A segment that trims to "." or ".." would clean away into its parent's
	// path, so it can name no address book.
	if isDotSegment(name) {
		http.Error(w, "invalid collection name", http.StatusBadRequest)
		return
	}
	if isNumericName(name) {
		// A numeric segment names the address book with that ID. One the user
		// can see is mapped, refused 405 once the request is authorized; any
		// other answers as a missing one, so no other user's book is disclosed:
		// a name no address book may take.
		mapped, err := h.addressBookPathMapped(r.Context(), user, cleanPath)
		if err != nil {
			writeServerFailure(w, err, "failed to resolve collection path")
			return
		}
		if !mapped {
			http.Error(w, "collection name must be non-numeric", http.StatusBadRequest)
			return
		}
	}
	attempt, ok := h.authorizeMkcol(w, r, user, cleanPath)
	if !ok {
		return
	}
	displayName, description, ok := h.readMkcolRequest(w, r)
	if !ok {
		return
	}
	h.createAddressBook(w, r, user, cleanPath, store.AddressBook{UserID: user.ID, Name: name, DisplayName: displayName, Description: description}, attempt, maxResourceStateRetries)
}

// collectionCreation is what a MKCOL or MKCALENDAR reads before it creates
// the collection: the pending path the locks on its Request-URI are stored
// at, and the If header list its preconditions held through.
type collectionCreation struct {
	pendingLockPath string
	held            heldIfList
}

// authorizeMkcol checks DAV:bind on the address book home, the locks and the
// request's preconditions in that order, answering the request itself when
// one of them refuses it.
func (h *DavServer) authorizeMkcol(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string) (collectionCreation, bool) {
	// Only once the Request-URI is known to name an address book location does
	// the address book home become the collection this MKCOL binds into, and so
	// the resource whose DAV:bind privilege RFC 3744 Appendix B requires.
	if err := h.requireACLPrivilege(r.Context(), user, addressBookPrefix, "bind"); err != nil {
		_ = writePrivilegeRequirementError(w, requirePrivilegeAt(err, addressBookPrefix, "bind"))
		return collectionCreation{}, false
	}
	return h.authorizeCollectionCreation(w, r, user, cleanPath, func(w http.ResponseWriter) { h.writeMkcolTargetMapped(w, cleanPath) })
}

// writeMkcolTargetMapped answers a MKCOL whose Request-URI, cleanPath,
// already names an address book: RFC 4918 §9.3.1 makes that 405, which RFC
// 9110 §15.5.6 has carry the Allow header OPTIONS answers there.
func (h *DavServer) writeMkcolTargetMapped(w http.ResponseWriter, cleanPath string) {
	w.Header().Set("Allow", strings.Join(h.mappedAddressBookAllowedMethods(cleanPath), ", "))
	http.Error(w, "address book already exists", http.StatusMethodNotAllowed)
}

// writeMkcalendarTargetMapped answers a MKCALENDAR whose Request-URI is
// already mapped as RFC 4791 §5.3.1.1 does: the user can remove what is there
// and resubmit, so §1.3 gives 409.
func writeMkcalendarTargetMapped(w http.ResponseWriter) {
	writeDAVError(w, http.StatusConflict, conditionResourceMustBeNull)
}

// authorizeCollectionCreation resolves the pending lock path of cleanPath,
// answering a Request-URI already mapped to a collection, or whose name one
// already takes, with mapped, and then checks the locks on cleanPath and its parent and the request's
// preconditions. That the method cannot be applied to a mapped URL is decided
// first: RFC 9110 §13.2.1 evaluates conditional header fields only once the
// request would otherwise succeed.
func (h *DavServer) authorizeCollectionCreation(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, mapped func(http.ResponseWriter)) (collectionCreation, bool) {
	pendingLockPath, err := h.canonicalDAVPath(r.Context(), user, cleanPath)
	if errors.Is(err, errTrimmedNameTaken) {
		mapped(w)
		return collectionCreation{}, false
	}
	if err != nil {
		// A segment two collections bind equally strongly is a conflict the
		// user can resolve, answered 409 as every other method answers it.
		writeResolutionError(w, err, "failed to resolve collection path")
		return collectionCreation{}, false
	}
	// A Request-URI that now names a collection, as one a concurrent request
	// created since this one was first authorized, has no pending locks to
	// rebind: its locks are that collection's, which this request must never
	// move onto the one it creates.
	if _, pending := publicPendingCollectionPath(pendingLockPath); !pending {
		mapped(w)
		return collectionCreation{}, false
	}
	if !h.requireLocks(w, r, resourceLockedMessage, cleanPath, path.Dir(cleanPath)) {
		return collectionCreation{}, false
	}
	held, ok := h.requireRequestWritePreconditions(w, r)
	if !ok {
		return collectionCreation{}, false
	}
	return collectionCreation{pendingLockPath: pendingLockPath, held: held}, true
}

// isNumericName reports whether name parses as a collection ID, the by-ID
// namespace no named collection may take.
func isNumericName(name string) bool {
	_, err := strconv.ParseInt(name, 10, 64)
	return err == nil
}

// isDotSegment reports whether name is "." or "..", which a path cleans into
// its parent's.
func isDotSegment(name string) bool {
	return name == "." || name == ".."
}

// readMkcolRequest reads the optional MKCOL body (RFC 5689 / RFC 6352 §5.2)
// and returns the display name and the description it sets. The book is
// created at the Request-URI whatever its display name (RFC 4918 §9.3): the
// name it answers at is the segment, and the display name is stored apart.
// A display name that is empty or white space names nothing a client could
// show, as a PROPPATCH of one is refused, so the request is refused as RFC
// 5689 §3 refuses a property it cannot set, and nothing is created.
func (h *DavServer) readMkcolRequest(w http.ResponseWriter, r *http.Request) (*string, *string, bool) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil, true
	}
	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		writeBodyReadError(w, err)
		return nil, nil, false
	}
	if len(body) == 0 {
		return nil, nil, true
	}
	var mkReq mkcolRequest
	if err := safeUnmarshalXML(body, &mkReq); err != nil {
		http.Error(w, "invalid MKCOL body", http.StatusBadRequest)
		return nil, nil, false
	}
	if mkReq.Set == nil {
		return nil, nil, true
	}
	displayName := mkReq.Set.Prop.DisplayName
	if displayName != nil && strings.TrimSpace(*displayName) == "" {
		h.writeMkcolDisplayNameRefused(w, body)
		return nil, nil, false
	}
	return displayName, mkReq.Set.Prop.AddressBookDesc, true
}

// mkcolPropertyNames are the names of the properties an extended MKCOL body
// sets, in document order.
type mkcolPropertyNames struct {
	Sets []struct {
		Props []struct {
			Properties []struct{ XMLName xml.Name } `xml:",any"`
		} `xml:"DAV: prop"`
	} `xml:"DAV: set"`
}

// mkcolResponse is the DAV:mkcol-response body (RFC 5689 §5.2) of an
// extended MKCOL refused for a property it sets.
type mkcolResponse struct {
	XMLName   xml.Name   `xml:"d:mkcol-response"`
	XmlnsD    string     `xml:"xmlns:d,attr"`
	XmlnsCal  string     `xml:"xmlns:cal,attr"`
	XmlnsCard string     `xml:"xmlns:card,attr"`
	XmlnsCS   string     `xml:"xmlns:cs,attr"`
	XmlnsICAL string     `xml:"xmlns:ical,attr"`
	Propstat  []propstat `xml:"d:propstat"`
}

// writeMkcolDisplayNameRefused refuses the extended MKCOL body for its
// DAV:displayname: RFC 5689 §3 answers 403 with a DAV:mkcol-response giving
// the display name 403 and every other property it sets 424. Each property
// element carries its own namespace declaration, so the answer can encode to
// far more than the body submitted; it is held to the multistatus byte
// ceiling, answered 507 past it as writeBoundedMultiStatus does, before any
// status is committed.
func (h *DavServer) writeMkcolDisplayNameRefused(w http.ResponseWriter, body []byte) {
	displayName := xml.Name{Space: "DAV:", Local: "displayname"}
	var request mkcolPropertyNames
	// The body already decoded as a DAV:mkcol, so this decoding of it does too.
	_ = safeUnmarshalXML(body, &request)
	var dependencies []xml.Name
	for _, set := range request.Sets {
		for _, prop := range set.Props {
			for _, property := range prop.Properties {
				if property.XMLName != displayName {
					dependencies = append(dependencies, property.XMLName)
				}
			}
		}
	}
	payload := mkcolResponse{
		XmlnsD:    "DAV:",
		XmlnsCal:  "urn:ietf:params:xml:ns:caldav",
		XmlnsCard: "urn:ietf:params:xml:ns:carddav",
		XmlnsCS:   "http://calendarserver.org/ns/",
		XmlnsICAL: "http://apple.com/ns/ical/",
		Propstat:  []propstat{{PropNames: []xml.Name{displayName}, Status: "HTTP/1.1 403 Forbidden"}},
	}
	if dependencies = uniqueXMLNames(dependencies); len(dependencies) != 0 {
		payload.Propstat = append(payload.Propstat, propstat{PropNames: dependencies, Status: httpStatusFailedDependency})
	}
	h.writeBoundedXML(w, http.StatusForbidden, payload)
}

// createAddressBook creates book at cleanPath, whose trimmed last segment is
// its name, rebinding the locks on its pending lock path to it, once the
// store finds the request's lock preconditions hold and the name still names
// no address book. When a lock the If header held through is withdrawn
// first, the request is authorized and its preconditions evaluated again
// against the state as it then stands, while retries remain.
func (h *DavServer) createAddressBook(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, book store.AddressBook, attempt collectionCreation, retries int) {
	lockPreconditions, ok := h.requireLockPreconditions(w, r, attempt.held, cleanPath, path.Dir(cleanPath))
	if !ok {
		return
	}
	created, err := h.store.CreateAddressBookAndState(r.Context(), book, lockPreconditions)
	switch {
	case errors.Is(err, store.ErrLockTokenWithdrawn) && retries > 0:
		// The If header is evaluated again against the resources its URLs
		// name now, which may be other members than they first resolved to.
		if err := h.invalidateRequestResolution(r); err != nil {
			writeServerFailure(w, err, "failed to resolve resource")
			return
		}
		next, ok := h.authorizeMkcol(w, r, user, cleanPath)
		if !ok {
			return
		}
		h.createAddressBook(w, r, user, cleanPath, book, next, retries-1)
		return
	case errors.Is(err, store.ErrLockTokenWithdrawn):
		http.Error(w, "locks changed while creating; retry the request", http.StatusConflict)
		return
	case errors.Is(err, store.ErrRequestURIMapped):
		h.writeMkcolTargetMapped(w, cleanPath)
		return
	case errors.Is(err, store.ErrConflict):
		http.Error(w, "address book already exists", http.StatusConflict)
		return
	case errors.Is(err, store.ErrLockConflict):
		writeLocked(w)
		return
	case err != nil:
		writeServerFailure(w, err, "failed to create")
		return
	}
	if created != nil {
		w.Header().Set("Location", collectionResourcePath(addressBookPrefix, created.ID)+"/")
	}
	w.WriteHeader(http.StatusCreated)
}

// MKCALENDAR precondition elements from RFC 4791 §5.3.1.1. Each is reported as
// a child of a top-level DAV:error, and §1.3 fixes the status that carries it:
// 403 where the request can never succeed as written, 409 where the user can
// resolve the conflict and resubmit.
const (
	conditionResourceMustBeNull = "resource-must-be-null"
	conditionCalendarLocationOK = "calendar-collection-location-ok"
	conditionValidCalendarData  = "valid-calendar-data"
)

func (h *DavServer) mkcalendar(w http.ResponseWriter, r *http.Request) {
	h.logger().Trace("Mkcalendar", "MKCALENDAR %s", r.URL.Path)
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	cleanPath := path.Clean(r.URL.Path)
	attempt, ok := h.authorizeMkcalendar(w, r, user, cleanPath)
	if !ok {
		return
	}

	request, ok := h.readMkcalendarRequest(w, r)
	if !ok {
		return
	}

	state := mkcalendarState{name: attempt.pathName}
	preflight, condition := preflightMkcalendar(request, &state)
	if condition != "" {
		// The same request will always fail, which §1.3 makes a 403.
		writeCalDAVError(w, http.StatusForbidden, condition)
		return
	}
	if len(preflight.failures) != 0 {
		// RFC 4791 §5.3.1 (via RFC 2518 §12.13.2): report each instruction's own
		// status and 424 for the rest. Nothing has been written yet, so the
		// all-or-none rule holds without a rollback.
		writeMultiStatus(w, newMultistatus(failedProppatchResponse(cleanPath, preflight), ""))
		return
	}
	h.createCalendar(w, r, user, cleanPath, state, preflight, attempt, maxResourceStateRetries)
}

// mkcalendarAttempt is collectionCreation for a MKCALENDAR, with the calendar
// name the Request-URI's last segment carries.
type mkcalendarAttempt struct {
	collectionCreation
	pathName string
}

// authorizeMkcalendar checks the calendar location, DAV:bind on the calendar
// home, the locks and the request's preconditions in that order, answering
// the request itself when one of them refuses it.
func (h *DavServer) authorizeMkcalendar(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string) (mkcalendarAttempt, bool) {
	// The location precondition is checked before the Request-URI is resolved
	// for lock rebinding, because a URI that can never hold a calendar
	// collection has no canonical form to resolve.
	pathName, locationStatus, err := h.mkcalendarLocation(r.Context(), user, cleanPath)
	if err != nil {
		h.logger().Error("Mkcalendar", "failed to check the calendar location %s: %v", cleanPath, err)
		writeServerFailure(w, err, "failed to check calendar location")
		return mkcalendarAttempt{}, false
	}
	if locationStatus != 0 {
		writeCalDAVError(w, locationStatus, conditionCalendarLocationOK)
		return mkcalendarAttempt{}, false
	}
	// Only a Request-URI that named a calendar location makes the calendar home
	// the collection this MKCALENDAR binds into, and so the resource whose
	// DAV:bind privilege RFC 4791 §5.3.1.1 requires.
	if err := h.requireACLPrivilege(r.Context(), user, calendarPrefix, "bind"); err != nil {
		_ = writePrivilegeRequirementError(w, requirePrivilegeAt(err, calendarPrefix, "bind"))
		return mkcalendarAttempt{}, false
	}
	creation, ok := h.authorizeCollectionCreation(w, r, user, cleanPath, writeMkcalendarTargetMapped)
	return mkcalendarAttempt{collectionCreation: creation, pathName: pathName}, ok
}

// createCalendar creates the calendar collection state describes at
// cleanPath, with the dead properties preflight queued, once the store finds
// the request's lock preconditions hold. When a lock the If header held
// through is withdrawn first, the request is authorized and its preconditions
// evaluated again against the state as it then stands, while retries remain.
func (h *DavServer) createCalendar(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, state mkcalendarState, preflight proppatchPreflight, attempt mkcalendarAttempt, retries int) {
	slug := strings.ToLower(attempt.pathName)
	exists, err := h.calendarCollectionExists(r.Context(), user, attempt.pathName, slug)
	if err != nil {
		writeServerFailure(w, err, "failed to check calendars")
		return
	}
	if exists {
		// The user can remove what is there and resubmit, so §1.3 gives 409.
		writeDAVError(w, http.StatusConflict, conditionResourceMustBeNull)
		return
	}

	// The collection, the dead properties its body set, and the lock rebinding
	// are written as one unit, so a failure in any of them leaves no partial
	// collection behind (RFC 4791 §5.3.1).
	lockPreconditions, ok := h.requireLockPreconditions(w, r, attempt.held, cleanPath, path.Dir(cleanPath))
	if !ok {
		return
	}
	created, err := h.store.CreateCalendarAndState(r.Context(), store.Calendar{
		UserID:              user.ID,
		Name:                state.name,
		Slug:                &slug,
		Description:         state.description,
		DescriptionLang:     state.descriptionLang,
		Timezone:            state.timezone,
		Color:               state.color,
		SupportedComponents: state.components,
	}, preflight.dead, lockPreconditions, attempt.pendingLockPath, calendarCollectionResourcePath)
	if err != nil {
		if errors.Is(err, store.ErrLockTokenWithdrawn) && retries > 0 {
			if err := h.invalidateRequestResolution(r); err != nil {
				writeServerFailure(w, err, "failed to resolve resource")
				return
			}
			next, ok := h.authorizeMkcalendar(w, r, user, cleanPath)
			if !ok {
				return
			}
			h.createCalendar(w, r, user, cleanPath, state, preflight, next, retries-1)
			return
		}
		if errors.Is(err, store.ErrLockTokenWithdrawn) {
			http.Error(w, "locks changed while creating; retry the request", http.StatusConflict)
			return
		}
		if errors.Is(err, store.ErrLockConflict) {
			writeLocked(w)
			return
		}
		if errors.Is(err, store.ErrDeadPropertyQuota) {
			// RFC 4918 §9.2.1's 507 for the dead properties the body set
			// past the per-resource quotas, 424 for the rest, as a
			// preflight failure answers; the collection was not created.
			writeMultiStatus(w, newMultistatus(quotaFailedProppatchResponse(cleanPath, preflight, err), ""))
			return
		}
		if errors.Is(err, store.ErrConflict) {
			writeDAVError(w, http.StatusConflict, conditionResourceMustBeNull)
			return
		}
		h.logger().Error("Mkcalendar", "failed to create calendar collection at %s: %v", cleanPath, err)
		writeServerFailure(w, err, "failed to create")
		return
	}
	location := calendarCollectionResourcePath(created.ID) + "/"
	w.Header().Set("Location", location)
	// RFC 4791 §5.3.1: a successful MKCALENDAR response must not be cached.
	w.Header().Set("Cache-Control", "no-cache")
	writeMkcalendarResponse(w, preflight.all)
}

// mkcalendarLocation checks the Request-URI against the RFC 4791 §5.3.1.1
// CALDAV:calendar-collection-location-ok precondition. It returns the calendar
// name the last path segment carries, or the status to answer with when no
// calendar collection can be created there. A non-nil error means the location
// could not be judged at all, which is the server's failure rather than the
// client's.
func (h *DavServer) mkcalendarLocation(ctx context.Context, user *store.User, cleanPath string) (string, int, error) {
	if !strings.HasPrefix(cleanPath, calendarPrefix+"/") {
		// CalCard hosts calendar collections only under /dav/calendars/, and
		// that namespace is fixed, so no user action makes such a URI work.
		return "", http.StatusForbidden, nil
	}
	segments := strings.Split(strings.Trim(strings.TrimPrefix(cleanPath, calendarPrefix), "/"), "/")
	if len(segments) > 1 {
		// A deeper URI is either nested inside an existing calendar collection,
		// which RFC 4791 §4.2 forbids outright, or hangs off a parent that does
		// not exist -- resolvable, so §1.3 makes it a 409. An unresolvable parent
		// name is the same kind of resolvable conflict; anything else means the
		// repository could not answer, and must not be reported as either.
		parentSegment := segments[0]
		if parentID, parseErr := strconv.ParseInt(parentSegment, 10, 64); parseErr == nil {
			if parentID == birthdayCalendarID {
				return "", http.StatusForbidden, nil
			}
			if h.store == nil || h.store.Calendars == nil {
				return "", 0, store.ErrNotFound
			}
			parent, err := h.store.Calendars.GetAccessible(ctx, parentID, user.ID)
			if err != nil {
				return "", 0, err
			}
			if parent != nil {
				return "", http.StatusForbidden, nil
			}
			return "", http.StatusConflict, nil
		}
		_, ok, err := h.resolveCalendarID(ctx, user, parentSegment)
		if err != nil && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, errAmbiguousCalendar) {
			return "", 0, err
		}
		if ok {
			return "", http.StatusForbidden, nil
		}
		return "", http.StatusConflict, nil
	}
	pathName := strings.TrimSpace(segments[0])
	if pathName == "" {
		// The Request-URI is the calendar home collection itself.
		return "", http.StatusForbidden, nil
	}
	if isNumericName(pathName) {
		// A numeric last segment belongs to the by-ID namespace this handler
		// cannot bind a new collection into.
		return "", http.StatusForbidden, nil
	}
	if !isValidCalendarSlug(strings.ToLower(pathName)) {
		return "", http.StatusForbidden, nil
	}
	return pathName, 0, nil
}

func (h *DavServer) calendarCollectionExists(ctx context.Context, user *store.User, pathName, slug string) (bool, error) {
	cals, err := h.store.Calendars.ListAccessible(ctx, user.ID)
	if err != nil {
		return false, err
	}
	for _, cal := range cals {
		if cal.Slug != nil && *cal.Slug == slug {
			return true, nil
		}
		if strings.EqualFold(cal.Name, pathName) {
			return true, nil
		}
	}
	return false, nil
}

// readMkcalendarRequest reads and decodes the request body. RFC 4791 §5.3.1
// admits only a CALDAV:mkcalendar element, which mkcalendarRequest enforces.
func (h *DavServer) readMkcalendarRequest(w http.ResponseWriter, r *http.Request) (*mkcalendarRequest, bool) {
	request := &mkcalendarRequest{}
	if r.Body == http.NoBody {
		return request, true
	}
	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		writeBodyReadError(w, err)
		return nil, false
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return request, true
	}
	if err := safeUnmarshalXMLContext(r.Context(), body, request); err != nil {
		h.writePropertyBodyError(w, r, err, "invalid MKCALENDAR body")
		return nil, false
	}
	return request, true
}

// mkcalendarState is the collection a MKCALENDAR body describes, assembled
// before anything is written.
type mkcalendarState struct {
	name            string
	description     *string
	descriptionLang *string
	timezone        *string
	color           *string
	components      []string
}

// preflightMkcalendar applies the body's property instructions to state in
// document order (RFC 4791 §5.3.1), recording a per-property status for each
// instruction that cannot be honoured. It writes nothing, so a failure needs no
// rollback. A non-empty condition names a §5.3.1.1 precondition the body broke,
// which is reported as a DAV:error rather than a per-property status.
func preflightMkcalendar(request *mkcalendarRequest, state *mkcalendarState) (proppatchPreflight, string) {
	var result proppatchPreflight
	if request == nil {
		return result, ""
	}
	for _, instruction := range request.Instructions {
		for _, property := range instruction.Properties {
			status, condition := applyMkcalendarProperty(state, property, &result)
			if condition != "" {
				return proppatchPreflight{}, condition
			}
			result.record(property, status)
		}
	}
	return result, ""
}

func applyMkcalendarProperty(state *mkcalendarState, property proppatchProperty, result *proppatchPreflight) (int, string) {
	switch property.Name {
	case xml.Name{Space: "DAV:", Local: "displayname"}:
		if property.HasElement || property.Text == "" {
			return http.StatusConflict, ""
		}
		state.name = property.Text
	case xml.Name{Space: "urn:ietf:params:xml:ns:caldav", Local: "calendar-description"}:
		if property.HasElement {
			return http.StatusConflict, ""
		}
		state.description = stringPtr(property.Text)
		state.descriptionLang = nil
		if property.Lang != "" {
			state.descriptionLang = stringPtr(property.Lang)
		}
	case xml.Name{Space: "urn:ietf:params:xml:ns:caldav", Local: "calendar-timezone"}:
		if property.HasElement {
			return http.StatusConflict, ""
		}
		// §5.3.1.1 (CALDAV:valid-calendar-data): an unusable timezone is a
		// precondition failure, not a per-property status.
		if !validCalendarTimezone(property.Text) {
			return 0, conditionValidCalendarData
		}
		state.timezone = stringPtr(property.Text)
	case xml.Name{Space: "urn:ietf:params:xml:ns:caldav", Local: "supported-calendar-component-set"}:
		components, ok := parseSupportedComponentSet(property.InnerXML)
		if !ok {
			return http.StatusConflict, ""
		}
		state.components = components
	case xml.Name{Space: "http://apple.com/ns/ical/", Local: "calendar-color"}:
		if property.HasElement {
			return http.StatusConflict, ""
		}
		color, err := store.NormalizeCalendarColor(property.Text)
		if err != nil {
			return http.StatusConflict, ""
		}
		state.color = color
	default:
		if _, protected := protectedLiveProperties[property.Name]; protected {
			return http.StatusForbidden, ""
		}
		return result.queueDead(property, false), ""
	}
	return 0, ""
}

// writeMkcalendarResponse answers a successful MKCALENDAR. RFC 4791 §5.3.1
// requires a response body, when one is sent, to be a CALDAV:mkcalendar-response
// element; the properties applied are reported inside it so a client can see
// which instructions took effect.
func writeMkcalendarResponse(w http.ResponseWriter, applied []xml.Name) {
	payload := mkcalendarResponse{
		XmlnsD:    "DAV:",
		XmlnsCal:  "urn:ietf:params:xml:ns:caldav",
		XmlnsCard: "urn:ietf:params:xml:ns:carddav",
		XmlnsCS:   "http://calendarserver.org/ns/",
		XmlnsICAL: "http://apple.com/ns/ical/",
	}
	if names := uniqueXMLNames(applied); len(names) != 0 {
		payload.Propstat = []propstat{{PropNames: names, Status: httpStatusOK}}
	}
	startXML(w, http.StatusCreated)
	_ = xml.NewEncoder(w).Encode(payload)
}
