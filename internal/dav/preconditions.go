package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/httpcond"
	"github.com/jw6ventures/calcard/internal/store"
)

// resourceValidators is the stored state of one resource that a request's
// preconditions are evaluated against: the RFC 9110 validators, and the
// collection sync token RFC 6578 §5 lets an If header name as a state token.
type resourceValidators struct {
	httpcond.Validators
	syncToken string
	// unreadable reports that the requester may not read the resource, so its
	// state, lock tokens included, is concealed from them as if it were not
	// there.
	unreadable bool
}

func eventValidators(event *store.Event) resourceValidators {
	if event == nil {
		return resourceValidators{}
	}
	return resourceValidators{Validators: httpcond.Validators{Exists: true, ETag: event.ETag, LastModified: event.LastModified}}
}

func contactValidators(contact *store.Contact) resourceValidators {
	if contact == nil {
		return resourceValidators{}
	}
	return resourceValidators{Validators: httpcond.Validators{Exists: true, ETag: contact.ETag, LastModified: contact.LastModified}}
}

// collectionValidators is an existing collection's state: it carries no
// entity tag or modification date of its own, only its sync token.
func collectionValidators(syncToken string) resourceValidators {
	return resourceValidators{Validators: httpcond.Validators{Exists: true}, syncToken: syncToken}
}

// preconditionsPresent reports whether r carries an If header or an RFC 9110
// conditional field, so a request with none reads no state for them.
func preconditionsPresent(r *http.Request) bool {
	return strings.TrimSpace(r.Header.Get("If")) != "" || httpcond.Present(r.Header)
}

// requirePreconditions evaluates r's If header (RFC 4918 §10.4) and then its
// RFC 9110 §13.2.2 conditional fields against requestURI, the stored state of
// the resource the Request-URI names as the handler read it, and answers the
// request itself unless they hold: 400 for an If header the grammar does not
// admit, 304 for a GET or HEAD whose If-None-Match or If-Modified-Since fails,
// and 412 otherwise.
//
// A handler calls it once it has authorized the request and checked the
// Request-URI's own locks, and before it reads the request body: RFC 4918
// §10.6 puts authorization first, and RFC 9110 §13.2.1 has preconditions
// evaluated only for a request that would otherwise succeed, prior to its
// content.
func (h *DavServer) requirePreconditions(w http.ResponseWriter, r *http.Request, requestURI resourceValidators) bool {
	if !preconditionsPresent(r) {
		return true
	}
	result, err := h.evaluatePreconditions(r, requestURI)
	switch {
	case errors.Is(err, errMalformedIfHeader):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case err != nil:
		writeServerFailure(w, err, "failed to evaluate preconditions")
	case result == httpcond.NotModified:
		if requestURI.ETag != "" {
			w.Header().Set("ETag", fmt.Sprintf("\"%s\"", requestURI.ETag))
		}
		w.WriteHeader(http.StatusNotModified)
	case result == httpcond.PreconditionFailed:
		http.Error(w, "precondition failed", http.StatusPreconditionFailed)
	default:
		return true
	}
	return false
}

// requireRequestPreconditions is requirePreconditions for a handler that has
// not read the Request-URI's state: it is read here as an If header's tagged
// resources are, as nothing for a resource the requester may not read.
func (h *DavServer) requireRequestPreconditions(w http.ResponseWriter, r *http.Request) bool {
	if !preconditionsPresent(r) {
		return true
	}
	user, _ := auth.UserFromContext(r.Context())
	requestURI, err := h.readableValidators(r.Context(), user, path.Clean(r.URL.Path))
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate preconditions")
		return false
	}
	return h.requirePreconditions(w, r, requestURI)
}

// requireReadPreconditions is requireRequestPreconditions for a PROPFIND or
// REPORT, called once the read has its answer and before it writes it.
//
// RFC 4918 §10.4 gives the If header its meaning on every method, reads
// included, and RFC 9110 §13.2.2 evaluates If-Match, If-None-Match and
// If-Unmodified-Since for them as for any method other than GET and HEAD. But
// RFC 9110 §13.2.1 has a server ignore preconditions on a request that would
// otherwise fail, and a read only learns whether the requester may read what
// it names, and whether that is there, by building its answer. Evaluated
// there, a read of a resource the requester may not read, or of one that is
// not there, answers exactly as it does without conditions, so the conditions
// disclose nothing (§20.7); one that would succeed answers 412 unless they
// hold against the state the requester may read.
func (h *DavServer) requireReadPreconditions(w http.ResponseWriter, r *http.Request) bool {
	return h.requireRequestPreconditions(w, r)
}

func (h *DavServer) evaluatePreconditions(r *http.Request, requestURI resourceValidators) (httpcond.Result, error) {
	ifHeader := h.parseIfHeader(r)
	if ifHeader.malformed {
		return httpcond.PreconditionFailed, errMalformedIfHeader
	}
	if len(ifHeader.groups) > 0 {
		holds, err := h.ifHeaderHolds(r, ifHeader, requestURI)
		if err != nil || !holds {
			return httpcond.PreconditionFailed, err
		}
	}
	return httpcond.Evaluate(r.Header, r.Method, requestURI.Validators), nil
}

// ifResourceState is what an If header's conditions about one resource are
// matched against: its entity tag, and the state tokens it holds, those of
// the active locks whose scope includes it (RFC 4918 §10.4.4) and, for a
// collection, its sync token.
type ifResourceState struct {
	entityTag   string
	stateTokens map[string]struct{}
}

// satisfies reports whether every condition of list holds (§10.4.3).
func (s ifResourceState) satisfies(list []ifCondition) bool {
	for _, condition := range list {
		if s.matches(condition) == condition.negated {
			return false
		}
	}
	return true
}

// matches compares entity tags with the weak function, which §10.4.4 allows:
// a stored entity tag is a digest of the stored octets, so a client that only
// has it weakened, as compressing intermediaries do, still names exactly that
// state.
func (s ifResourceState) matches(condition ifCondition) bool {
	if condition.stateToken != "" {
		_, ok := s.stateTokens[condition.stateToken]
		return ok
	}
	return s.entityTag != "" && condition.entityTag == s.entityTag
}

// ifHeaderHolds evaluates an If header that parsed: it holds when one of its
// lists does, each list evaluated against the resource its tag names or, for
// a No-tag-list, the Request-URI (§10.4.2, §10.4.3).
func (h *DavServer) ifHeaderHolds(r *http.Request, ifHeader *ifHeaderState, requestURI resourceValidators) (bool, error) {
	evaluator := ifHeaderEvaluator{h: h, r: r, requestURI: requestURI, states: make(map[string]ifResourceState)}
	for _, group := range ifHeader.groups {
		state, err := evaluator.stateOf(group.tag)
		if err != nil {
			return false, err
		}
		for _, list := range group.lists {
			if state.satisfies(list) {
				return true, nil
			}
		}
	}
	return false, nil
}

// ifHeaderEvaluator reads the state of each resource an If header names once.
type ifHeaderEvaluator struct {
	h          *DavServer
	r          *http.Request
	requestURI resourceValidators
	// requestPath is the Request-URI's canonical path, read on first use.
	requestPath *string
	states      map[string]ifResourceState
}

// stateOf reads the state of the resource tag names. A tag naming no resource
// of this server's, such as one of another server's or one that cannot be
// resolved, names a resource with no state (§10.4.4).
func (e *ifHeaderEvaluator) stateOf(tag string) (ifResourceState, error) {
	resourcePath := path.Clean(e.r.URL.Path)
	if tag != "" {
		resolved, ok := e.h.resolveDAVHrefReference(tag, "", e.r)
		if !ok {
			return ifResourceState{}, nil
		}
		target, ok := e.taggedTarget(resolved)
		if !ok {
			return ifResourceState{}, nil
		}
		resourcePath = target.CleanPath
	}
	canonicalPath, ok, err := e.canonicalPath(resourcePath)
	if err != nil || !ok {
		return ifResourceState{}, err
	}
	if state, ok := e.states[canonicalPath]; ok {
		return state, nil
	}
	validators, err := e.validatorsAt(resourcePath, canonicalPath)
	if err != nil {
		return ifResourceState{}, err
	}
	state := ifResourceState{entityTag: validators.ETag, stateTokens: make(map[string]struct{})}
	if validators.syncToken != "" {
		state.stateTokens[validators.syncToken] = struct{}{}
	}
	if err := e.addLockTokens(state.stateTokens, canonicalPath, validators.unreadable); err != nil {
		return ifResourceState{}, err
	}
	e.states[canonicalPath] = state
	return state, nil
}

// taggedTarget parses a resolved tag the way the dispatcher parses a
// Request-URI: split only at the slashes it carries literally and refused in
// every shape the dispatcher would answer 404 or 403 for whatever the method
// (unservableTargetStatus, checked as for a read so a member named with an
// encoded slash is not refused for its shape alone). A refused tag, such as an
// object resource's name followed by "/", is another URI than any resource's
// here and names nothing (RFC 3986 §6, RFC 4918 §10.4.4); cleaning it would
// borrow the state of the resource it is not.
//
// Handlers resolve resources by decoded path, which cannot keep a member
// segment's encoded slash apart from a segment boundary. Such a member is
// therefore resolved only when it is the Request-URI's own parsed target,
// which the request state carries by identity; any other tag naming one has
// no state that could be read without confusing it with a deeper path.
func (e *ifHeaderEvaluator) taggedTarget(resolved *url.URL) (davTarget, bool) {
	probe := &http.Request{Method: http.MethodGet, URL: resolved}
	if unservableTargetStatus(probe) != 0 {
		return davTarget{}, false
	}
	target := parseRequestDAVTarget(probe)
	if target.Domain == davPathUnknown {
		return davTarget{CleanPath: path.Clean(resolved.Path)}, true
	}
	if !target.Valid {
		return davTarget{}, false
	}
	if target.Resource && strings.Contains(target.MemberSegment, "/") {
		primary, ok := davRequestStateFromContext(e.r.Context()).primaryDAVTarget(target.CleanPath)
		if !ok || primary.CollectionSegment != target.CollectionSegment || primary.MemberSegment != target.MemberSegment {
			return davTarget{}, false
		}
	}
	return target, true
}

// canonicalPath resolves resourcePath to the path its locks are stored at,
// reporting false for a path whose collection does not resolve, which names
// no resource here.
func (e *ifHeaderEvaluator) canonicalPath(resourcePath string) (string, bool, error) {
	target, err := e.h.resolveLockTarget(e.r, resourcePath)
	switch {
	case err == nil:
		return target.canonicalPath, true, nil
	case errors.Is(err, store.ErrNotFound), errors.Is(err, errAmbiguousCalendar), errors.Is(err, errAmbiguousAddressBook):
		return "", false, nil
	default:
		return "", false, err
	}
}

// validatorsAt is the Request-URI's state as the handler read it when
// canonicalPath is the Request-URI's, and otherwise resourcePath's as the
// requester may read it. The Request-URI's is never marked unreadable: the
// handler has already authorized the request against it, so all of its lock
// tokens match.
func (e *ifHeaderEvaluator) validatorsAt(resourcePath, canonicalPath string) (resourceValidators, error) {
	if e.requestPath == nil {
		requestPath, ok, err := e.canonicalPath(path.Clean(e.r.URL.Path))
		if err != nil {
			return resourceValidators{}, err
		}
		if !ok {
			requestPath = ""
		}
		e.requestPath = &requestPath
	}
	if canonicalPath == *e.requestPath {
		validators := e.requestURI
		validators.unreadable = false
		return validators, nil
	}
	user, _ := auth.UserFromContext(e.r.Context())
	return e.h.readableValidators(e.r.Context(), user, resourcePath)
}

// addLockTokens adds the token of every active lock whose scope includes the
// resource at canonicalPath. Whose lock it is does not matter here: §10.4.4
// matches the token to the resource, and the lock checks decide whether the
// requester may use it. On a resource the requester may not read, only their
// own locks' tokens are added: matching a foreign token there would tell them
// whether that lock is still active, state RFC 3744 §3.1 keeps from them.
func (e *ifHeaderEvaluator) addLockTokens(tokens map[string]struct{}, canonicalPath string, unreadable bool) error {
	if e.h.store == nil || e.h.store.Locks == nil {
		return nil
	}
	var userID int64
	if unreadable {
		user, _ := auth.UserFromContext(e.r.Context())
		if user == nil {
			return nil
		}
		userID = user.ID
	}
	locks, err := e.h.locksForLookupPaths(e.r.Context(), lockLookupPaths(canonicalPath))
	if err != nil {
		return err
	}
	now := time.Now()
	for i := range locks {
		if unreadable && locks[i].UserID != userID {
			continue
		}
		if !locks[i].ExpiresAt.Before(now) && lockScopeIncludes(&locks[i], canonicalPath) {
			tokens[locks[i].Token] = struct{}{}
		}
	}
	return nil
}

// readableValidators reads the state of the resource cleanPath names, as
// nothing when it is missing or user may not read it, so a precondition
// cannot tell a resource the requester may not see from one that is not
// there.
func (h *DavServer) readableValidators(ctx context.Context, user *store.User, cleanPath string) (resourceValidators, error) {
	if h == nil || h.store == nil {
		return resourceValidators{}, nil
	}
	target := parsedDAVTarget(ctx, cleanPath)
	switch {
	case target.Domain == davPathUnknown || (target.Valid && target.CollectionSegment == ""):
		return resourceValidators{Validators: httpcond.Validators{Exists: strings.HasPrefix(target.CleanPath, "/dav")}}, nil
	case !target.Valid:
		return resourceValidators{unreadable: true}, nil
	case target.Domain == davPathCalendar && target.Resource:
		return h.readableEventValidators(ctx, user, cleanPath)
	case target.Domain == davPathCalendar:
		return h.readableCalendarValidators(ctx, user, target.CollectionSegment, cleanPath)
	case target.Resource:
		return h.readableContactValidators(ctx, user, cleanPath)
	default:
		return h.readableAddressBookValidators(ctx, user, target.CollectionSegment, cleanPath)
	}
}

func (h *DavServer) readableEventValidators(ctx context.Context, user *store.User, cleanPath string) (resourceValidators, error) {
	calendarID, resourceName, _, err := h.parseCalendarResourcePath(ctx, user, cleanPath)
	if err != nil || h.store.Events == nil {
		return refusedValidators(err)
	}
	if calendarID == birthdayCalendarID {
		event, err := h.birthdayEvent(ctx, user, resourceName)
		return eventValidators(event), err
	}
	if _, err := h.loadCalendarForObjectRead(ctx, user, calendarID, resourceName); err != nil {
		return refusedValidators(err)
	}
	event, err := h.store.Events.GetByResourceName(ctx, calendarID, resourceName)
	return eventValidators(event), err
}

func (h *DavServer) readableContactValidators(ctx context.Context, user *store.User, cleanPath string) (resourceValidators, error) {
	addressBookID, resourceName, _, err := h.parseAddressBookResourcePath(ctx, user, cleanPath)
	if err != nil || h.store.Contacts == nil {
		return refusedValidators(err)
	}
	if _, err := h.loadAddressBookForObjectRead(ctx, user, addressBookID, resourceName); err != nil {
		return refusedValidators(err)
	}
	contact, err := h.store.Contacts.GetByResourceName(ctx, addressBookID, resourceName)
	return contactValidators(contact), err
}

func (h *DavServer) readableCalendarValidators(ctx context.Context, user *store.User, segment, cleanPath string) (resourceValidators, error) {
	calendarID, ok, err := h.resolveCalendarID(ctx, user, segment)
	if err != nil || !ok {
		return refusedValidators(err)
	}
	if calendarID == birthdayCalendarID {
		if user == nil {
			return resourceValidators{unreadable: true}, nil
		}
		state, err := h.birthdayCollectionState(ctx, user.ID)
		return collectionValidators(state.syncToken()), err
	}
	cal, err := h.loadCalendarWithPrivilege(ctx, user, calendarID, cleanPath, "read")
	if err != nil {
		return refusedValidators(err)
	}
	return collectionValidators(buildSyncToken("cal", cal.ID, cal.UpdatedAt)), nil
}

func (h *DavServer) readableAddressBookValidators(ctx context.Context, user *store.User, segment, cleanPath string) (resourceValidators, error) {
	addressBookID, ok, err := h.resolveAddressBookID(ctx, user, segment)
	if err != nil || !ok {
		return refusedValidators(err)
	}
	book, err := h.loadAddressBookWithPrivilege(ctx, user, addressBookID, cleanPath, "read")
	if err != nil {
		return refusedValidators(err)
	}
	return collectionValidators(buildSyncToken("card", book.ID, book.UpdatedAt)), nil
}

// refusedValidators is the state of a resource whose lookup or read check
// failed with err: no state, marked unreadable, and err kept only when it is a
// failure to read the store.
func refusedValidators(err error) (resourceValidators, error) {
	return resourceValidators{unreadable: true}, absentOnLookupFailure(err)
}

// absentOnLookupFailure keeps err when it is a failure to read the store, and
// drops it when it says the resource is missing, ambiguous or not readable.
func absentOnLookupFailure(err error) error {
	switch {
	case err == nil, errors.Is(err, store.ErrNotFound), errors.Is(err, errForbidden),
		errors.Is(err, errAmbiguousCalendar), errors.Is(err, errAmbiguousAddressBook), isPrivilegeRefusal(err):
		return nil
	default:
		return err
	}
}
