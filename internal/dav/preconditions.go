package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/acl"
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
	// state, the tokens of other principals' locks on it included, is
	// concealed from them.
	unreadable bool
	// lockTokensShown reports that every lock token of the resource matches
	// even where unreadable conceals the rest of its state.
	lockTokensShown bool
	// readHere reports that the Request-URI's state was read with the If
	// header's, readable as readableValidators decides, rather than by a
	// handler that guards its own privilege decisions: its visibility is
	// pinned as a tagged resource's is (visibilityOf).
	readHere bool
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

// concealed is v as a requester who may not read the resource sees it: there
// when it exists, which a request they are authorized for already tells them,
// but with no entity tag, modification date or sync token, and only their own
// lock tokens matching it (RFC 4918 §20.7, RFC 3744 §3.1).
func (v resourceValidators) concealed() resourceValidators {
	return resourceValidators{Validators: httpcond.Validators{Exists: v.Exists}, unreadable: true}
}

// preconditionsPresent reports whether r carries an If header or an RFC 9110
// conditional field, so a request with none reads no state for them.
func preconditionsPresent(r *http.Request) bool {
	return strings.TrimSpace(r.Header.Get("If")) != "" || httpcond.Present(r.Header)
}

// requirePreconditions evaluates r's If header (RFC 4918 §10.4) and then its
// RFC 9110 §13.2.2 conditional fields against requestURI, the stored state of
// the resource the Request-URI names as the handler read it, marked
// unreadable when only the requester's own lock tokens may match it, and
// answers the request itself unless they hold: 400 for an If header the
// grammar does not admit, 304 for a GET or HEAD whose If-None-Match or
// If-Modified-Since fails, and 412 otherwise.
//
// A handler calls it once it has authorized the request and checked the
// Request-URI's own locks, and before it reads the request body: RFC 4918
// §10.6 puts authorization first, and RFC 9110 §13.2.1 has preconditions
// evaluated only for a request that would otherwise succeed, prior to its
// content.
func (h *DavServer) requirePreconditions(w http.ResponseWriter, r *http.Request, requestURI resourceValidators) bool {
	_, ok := h.checkPreconditions(w, r, requestURI, false)
	return ok
}

// requireWritePreconditions is requirePreconditions for a write, which also
// returns the If header list that held: the write hands its lock tokens to the
// store (heldIfList.require), so it does not commit once one is withdrawn.
func (h *DavServer) requireWritePreconditions(w http.ResponseWriter, r *http.Request, requestURI resourceValidators) (heldIfList, bool) {
	return h.checkPreconditions(w, r, requestURI, true)
}

// checkPreconditions is requirePreconditions, returning for a write the If
// header list that held.
func (h *DavServer) checkPreconditions(w http.ResponseWriter, r *http.Request, requestURI resourceValidators, write bool) (heldIfList, bool) {
	if !preconditionsPresent(r) {
		return heldIfList{}, true
	}
	result, held, err := h.evaluatePreconditions(r, requestURI, write)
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
		return held, true
	}
	return heldIfList{}, false
}

// requireRequestPreconditions is requirePreconditions for a handler that has
// not read the Request-URI's state: it is read here as an If header's tagged
// resources are, as nothing for a resource the requester may not read.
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
func (h *DavServer) requireRequestPreconditions(w http.ResponseWriter, r *http.Request) bool {
	_, ok := h.checkRequestPreconditions(w, r, false)
	return ok
}

// requireRequestWritePreconditions is requireRequestPreconditions for a write,
// returning the If header list that held as requireWritePreconditions does.
func (h *DavServer) requireRequestWritePreconditions(w http.ResponseWriter, r *http.Request) (heldIfList, bool) {
	return h.checkRequestPreconditions(w, r, true)
}

func (h *DavServer) checkRequestPreconditions(w http.ResponseWriter, r *http.Request, write bool) (heldIfList, bool) {
	if !preconditionsPresent(r) {
		return heldIfList{}, true
	}
	user, _ := auth.UserFromContext(r.Context())
	requestURI, err := h.readableValidators(r.Context(), user, path.Clean(r.URL.Path))
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate preconditions")
		return heldIfList{}, false
	}
	// The handler authorizes the request against the Request-URI, so all of
	// its lock tokens match even where its other state is concealed.
	requestURI.lockTokensShown = true
	requestURI.readHere = true
	return h.checkPreconditions(w, r, requestURI, write)
}

// evaluatePreconditions evaluates r's If header and then its RFC 9110
// conditional fields against requestURI. With the result it returns, for a
// write, the If header list that held (ifHeaderHolds); a read relies on
// nothing past its own answer, so none is built for it.
func (h *DavServer) evaluatePreconditions(r *http.Request, requestURI resourceValidators, write bool) (httpcond.Result, heldIfList, error) {
	ifHeader := h.parseIfHeader(r)
	if ifHeader.malformed {
		return httpcond.PreconditionFailed, heldIfList{}, errMalformedIfHeader
	}
	var held heldIfList
	if len(ifHeader.groups) > 0 {
		holds, list, err := h.ifHeaderHolds(r, ifHeader, requestURI, write)
		if err != nil || !holds {
			return httpcond.PreconditionFailed, heldIfList{}, err
		}
		held = list
	}
	return httpcond.Evaluate(r.Header, r.Method, requestURI.Validators), held, nil
}

// heldIfList is what the If header list that held relied on, about the
// resource at canonicalPath, the one its tag names or the Request-URI: the
// tokens of the locks it names without Not, those it rules out with Not,
// statePin, the state its entity tags and sync tokens matched or ruled out
// (heldStatePin), and binding, how its URL named the resource (bindingOf).
// The list holds only while all of them do: a lock moved onto the resource
// can take a token ruled out, writing octets the resource held before
// restores their entity tag, and a collection renamed or a member created
// under the URL's own name, or removed from it, leaves the URL naming another
// resource.
type heldIfList struct {
	canonicalPath   string
	lockTokens      []string
	forbiddenTokens []string
	// forbiddenOwner, when nonzero, is the user whose locks alone could
	// match a token the list rules out.
	forbiddenOwner int64
	statePin       *store.ResourceStatePin
	binding        *store.URLBinding
	visibility     *store.VisibilityPin
}

// require appends to a write's lock preconditions the requirement that the
// list's lock tokens still name active locks covering its resource, that the
// resource is still in the state the list pinned, that its URL still names
// it, and that the requester may still read it, or still may not, when the
// write commits (store.LockPrecondition). The store holds that resource's
// path shared against UNLOCK and its writers and refuses nothing for its
// locks; a token withdrawn, a state changed, a URL rebound or the resource's
// visibility changed fails the write with store.ErrLockTokenWithdrawn, on
// which the handler evaluates the If header again.
func (l heldIfList) require(preconditions []store.LockPrecondition) []store.LockPrecondition {
	if len(l.lockTokens) == 0 && len(l.forbiddenTokens) == 0 && l.statePin == nil && l.binding == nil && l.visibility == nil {
		return preconditions
	}
	requirement := store.LockPrecondition{ResourcePath: path.Clean(l.canonicalPath), ReadOnly: true}
	if len(l.lockTokens) != 0 || len(l.forbiddenTokens) != 0 {
		requirement = store.NewLockTokenRequirement(l.canonicalPath, l.lockTokens)
		requirement.ForbiddenTokens = l.forbiddenTokens
		requirement.ForbiddenOwner = l.forbiddenOwner
	}
	requirement.StatePin = l.statePin
	requirement.Binding = l.binding
	requirement.Visibility = l.visibility
	return append(slices.Clip(preconditions), requirement)
}

// ifResourceState is what an If header's conditions about one resource are
// matched against: its entity tag, and the state tokens it holds, those of
// the active locks whose scope includes it (RFC 4918 §10.4.4) and, for a
// collection, its sync token.
type ifResourceState struct {
	// canonicalPath is the path the resource's locks are stored at, empty
	// for a tag naming no resource here.
	canonicalPath string
	entityTag     string
	syncToken     string
	lockTokens    map[string]struct{}
	// memberLockTokens are those of lockTokens whose locks do not cover the
	// resource's collection, so match no other member its URL could reach.
	memberLockTokens map[string]struct{}
	// concealed reports that the requester may not read the resource, so no
	// change of its state is theirs to observe, and ownLockTokensOnly that
	// only their own locks' tokens match it.
	concealed         bool
	ownLockTokensOnly bool
	// generatedFrom is, for the birthday calendar and its members, the state
	// of the address books their entity tags and sync token are generated
	// from, read before them.
	generatedFrom *store.AddressBooksState
	// visibility pins whether the requester may read the resource, nil where
	// no ACL decides it.
	visibility *store.VisibilityPin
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

// heldLockTokens lists the tokens of the resource's locks that list names
// without Not.
func (s ifResourceState) heldLockTokens(list []ifCondition) []string {
	var tokens orderedSet
	for _, condition := range list {
		if condition.negated || condition.stateToken == "" {
			continue
		}
		if _, ok := s.lockTokens[condition.stateToken]; ok {
			tokens.add(condition.stateToken)
		}
	}
	return tokens.items
}

// ruledOutLockTokens lists the state tokens other than sync tokens that list
// names with Not, none of which a satisfied list found on the resource, with
// the owner whose locks alone could make one of them match. Where only the
// requester's own lock tokens match, another principal's lock moved onto the
// resource must not change what the request observes, so only the
// requester's own count, and with no requester none do.
func (s ifResourceState) ruledOutLockTokens(list []ifCondition, requester *store.User) ([]string, int64) {
	var owner int64
	if s.ownLockTokensOnly {
		if requester == nil {
			return nil, 0
		}
		owner = requester.ID
	}
	var tokens orderedSet
	for _, condition := range list {
		if !condition.negated || condition.stateToken == "" {
			continue
		}
		if _, err := parseSyncToken(condition.stateToken); err != nil {
			tokens.add(condition.stateToken)
		}
	}
	return tokens.items, owner
}

// heldStatePin is the state of the resource, besides its locks, that list
// relied on: the entity tag it matched or the ones it ruled out with Not, or
// as a collection the sync token it matched, pinned as the updated_at the
// token is spelled from. A collection's updated_at only moves forward, so a
// sync token ruled out never returns. The birthday calendar's state is
// generated rather than stored, and its sync token can return once a book is
// removed, so a list naming any of it pins the address books it is generated
// from instead. A concealed state pins nothing: the requester observes no
// change of it.
func (s ifResourceState) heldStatePin(list []ifCondition) *store.ResourceStatePin {
	if s.concealed || s.canonicalPath == "" {
		return nil
	}
	var pin store.ResourceStatePin
	pinned := false
	for _, condition := range list {
		switch {
		case condition.stateToken == "" && condition.negated:
			pin.NotETags = append(pin.NotETags, condition.entityTag)
		case condition.stateToken == "":
			pin.ETag = s.entityTag
		case s.generatedFrom != nil:
			if _, err := parseSyncToken(condition.stateToken); err != nil {
				continue
			}
		case !condition.negated && condition.stateToken == s.syncToken:
			info, err := parseSyncToken(s.syncToken)
			if err != nil || info.State != "" {
				continue
			}
			pin.UpdatedAt = info.Timestamp
		default:
			continue
		}
		pinned = true
	}
	switch {
	case !pinned:
		return nil
	case s.generatedFrom != nil:
		return &store.ResourceStatePin{AddressBooks: s.generatedFrom}
	case isBirthdayCanonicalPath(s.canonicalPath):
		return nil
	}
	return &pin
}

// isBirthdayCanonicalPath reports whether canonicalPath is the birthday
// calendar's or one of its members'.
func isBirthdayCanonicalPath(canonicalPath string) bool {
	birthday := collectionResourcePath(calendarPrefix, birthdayCalendarID)
	return canonicalPath == birthday || strings.HasPrefix(canonicalPath, birthday+"/")
}

// matches compares entity tags with the weak function, which §10.4.4 allows:
// a stored entity tag is a digest of the stored octets, so a client that only
// has it weakened, as compressing intermediaries do, still names exactly that
// state.
func (s ifResourceState) matches(condition ifCondition) bool {
	if condition.stateToken != "" {
		if condition.stateToken == s.syncToken {
			return true
		}
		_, ok := s.lockTokens[condition.stateToken]
		return ok
	}
	return s.entityTag != "" && condition.entityTag == s.entityTag
}

// memberReliance is how an If header list relies on which member its URL
// reaches, where the URL can reach more than one (store.URLBinding).
type memberReliance int

const (
	// reliesOnNoMember is a list naming only tokens of locks that cover the
	// member's collection, which match whichever member the URL reaches.
	reliesOnNoMember memberReliance = iota
	// reliesOnMemberState is a list naming entity tags as well, which no
	// member concealed from the requester matches, whichever it is.
	reliesOnMemberState
	// reliesOnMember is a list naming tokens of the member's own locks, or
	// ruling tokens out, which one member can match and another not,
	// whether or not the requester may read them.
	reliesOnMember
)

// memberReliance is how list, which s satisfies, relies on the member s is.
// A sync token is never a member's, so naming one relies on none.
func (s ifResourceState) memberReliance(list []ifCondition) memberReliance {
	reliance := reliesOnNoMember
	for _, condition := range list {
		switch {
		case condition.stateToken == "":
			reliance = reliesOnMemberState
		case condition.negated:
			if _, err := parseSyncToken(condition.stateToken); err != nil {
				return reliesOnMember
			}
		default:
			if _, ok := s.memberLockTokens[condition.stateToken]; ok {
				return reliesOnMember
			}
		}
	}
	return reliance
}

// ifHeaderHolds evaluates an If header that parsed: it holds when one of its
// lists does, each list evaluated against the resource its tag names or, for
// a No-tag-list, the Request-URI (§10.4.2, §10.4.3). For a write it also
// returns the first list that holds, which is the one the write relies on;
// a read relies on none, so it neither reads how the list's URLs are bound
// nor pins the requester's view of what they name.
//
// A No-tag-list is bound as a list tagged with the Request-URI is, collection
// segment included: the handler resolved that segment before the conditions
// were evaluated, and a rename moving it to another collection before the
// write commits leaves the URL, and with it the conditions, naming a resource
// the write does not act on.
func (h *DavServer) ifHeaderHolds(r *http.Request, ifHeader *ifHeaderState, requestURI resourceValidators, write bool) (bool, heldIfList, error) {
	evaluator := ifHeaderEvaluator{h: h, r: r, requestURI: requestURI, write: write, states: make(map[string]ifResourceState)}
	user, _ := auth.UserFromContext(r.Context())
	for _, group := range ifHeader.groups {
		state, target, err := evaluator.stateOf(group.tag)
		if err != nil {
			return false, heldIfList{}, err
		}
		for _, list := range group.lists {
			if !state.satisfies(list) {
				continue
			}
			if !write {
				return true, heldIfList{}, nil
			}
			binding, boundPath, err := evaluator.bindingOf(target, state, state.memberReliance(list))
			if err != nil {
				return false, heldIfList{}, err
			}
			if state.canonicalPath == "" {
				// A URL whose collection segment names no collection, or
				// more than one, held against no state: only what it names
				// can change that.
				return true, heldIfList{canonicalPath: boundPath, binding: binding}, nil
			}
			forbiddenTokens, forbiddenOwner := state.ruledOutLockTokens(list, user)
			return true, heldIfList{
				canonicalPath:   state.canonicalPath,
				lockTokens:      state.heldLockTokens(list),
				forbiddenTokens: forbiddenTokens,
				forbiddenOwner:  forbiddenOwner,
				statePin:        state.heldStatePin(list),
				binding:         binding,
				visibility:      state.visibility,
			}, nil
		}
	}
	return false, heldIfList{}, nil
}

// ifHeaderEvaluator reads the state of each resource an If header names once,
// and the state the birthday calendar is generated from once for them all.
type ifHeaderEvaluator struct {
	h          *DavServer
	r          *http.Request
	requestURI resourceValidators
	// write reports that the request is a write, whose list that held pins
	// the visibility of the resources it names (visibilityOf).
	write bool
	// requestPath is the Request-URI's canonical path, read on first use.
	requestPath *string
	states      map[string]ifResourceState
	// birthday is the birthday calendar's source and the events generated
	// from it, each read on first use, the source first.
	birthday       *store.AddressBooksState
	birthdayRead   bool
	birthdayEvents []store.Event
	eventsRead     bool
}

// stateOf reads the state of the resource tag names, or for no tag the
// Request-URI, and returns it with the parsed target it was read for. A tag
// naming no resource of this server's, such as one of another server's or one
// that cannot be resolved, names a resource with no state (§10.4.4).
func (e *ifHeaderEvaluator) stateOf(tag string) (ifResourceState, davTarget, error) {
	resourcePath := path.Clean(e.r.URL.Path)
	target := parsedDAVTarget(e.r.Context(), resourcePath)
	if tag != "" {
		resolved, ok := e.h.resolveDAVHrefReference(tag, "", e.r)
		if !ok {
			return ifResourceState{}, davTarget{}, nil
		}
		if target, ok = e.taggedTarget(resolved); !ok {
			return ifResourceState{}, davTarget{}, nil
		}
		resourcePath = target.CleanPath
	}
	canonicalPath, ok, err := e.canonicalPath(resourcePath)
	if err != nil {
		return ifResourceState{}, davTarget{}, err
	}
	if !ok {
		return ifResourceState{}, target, nil
	}
	if state, ok := e.states[canonicalPath]; ok {
		return state, target, nil
	}
	var generatedFrom *store.AddressBooksState
	if isBirthdayCanonicalPath(canonicalPath) {
		if generatedFrom, err = e.birthdaySource(); err != nil {
			return ifResourceState{}, davTarget{}, err
		}
	}
	validators, err := e.validatorsAt(resourcePath, canonicalPath)
	if err != nil {
		return ifResourceState{}, davTarget{}, err
	}
	visibility, err := e.visibilityOf(canonicalPath, !validators.unreadable)
	if err != nil {
		return ifResourceState{}, davTarget{}, err
	}
	state := ifResourceState{
		canonicalPath:     canonicalPath,
		entityTag:         validators.ETag,
		syncToken:         validators.syncToken,
		lockTokens:        make(map[string]struct{}),
		memberLockTokens:  make(map[string]struct{}),
		concealed:         validators.unreadable,
		ownLockTokensOnly: validators.unreadable && !validators.lockTokensShown,
		generatedFrom:     generatedFrom,
		visibility:        visibility,
	}
	if err := e.addLockTokens(state.lockTokens, state.memberLockTokens, canonicalPath, state.ownLockTokensOnly); err != nil {
		return ifResourceState{}, davTarget{}, err
	}
	e.states[canonicalPath] = state
	return state, target, nil
}

// visibilityOf pins readable, whether the requester may read the resource at
// canonicalPath as its state was just read, decided as readableValidators
// decides it: by the owner, and otherwise by DAV:read through the ACL of the
// resource and of its collection. Either can change before the write the If
// header admits commits, and with it what the header's conditions match. It
// is nil for a read, which admits no write; for a Request-URI whose state its
// handler read, along with the privileges it guards; for a resource that is
// no calendar or address book or member of one, or lies in the requester's
// own; and for the birthday calendar, which only its owner reads.
func (e *ifHeaderEvaluator) visibilityOf(canonicalPath string, readable bool) (*store.VisibilityPin, error) {
	ctx := e.r.Context()
	user, _ := auth.UserFromContext(ctx)
	if !e.write || user == nil || !e.h.hasACLStore() || isBirthdayCanonicalPath(canonicalPath) {
		return nil, nil
	}
	if requestPath, err := e.requestCanonicalPath(); err != nil || (requestPath == canonicalPath && !e.requestURI.readHere) {
		return nil, err
	}
	var domain *privilegeDomain
	var prefix string
	switch {
	case strings.HasPrefix(canonicalPath, calendarPrefix+"/"):
		domain, prefix = &calendarDomain, calendarPrefix
	case strings.HasPrefix(canonicalPath, addressBookPrefix+"/"):
		domain, prefix = &addressBookDomain, addressBookPrefix
	default:
		return nil, nil
	}
	collectionPath := collectionPathForPrefix(canonicalPath, prefix)
	id, err := strconv.ParseInt(path.Base(collectionPath), 10, 64)
	if err != nil || collectionPath == prefix {
		return nil, nil
	}
	var ownerID int64
	if domain == &calendarDomain {
		cal, err := e.h.getCalendar(ctx, id)
		if err != nil {
			return nil, absentOnLookupFailure(err)
		}
		ownerID = cal.UserID
	} else {
		book, err := e.h.getAddressBook(ctx, id)
		if err != nil {
			return nil, absentOnLookupFailure(err)
		}
		ownerID = book.UserID
	}
	if ownerID == user.ID {
		return nil, nil
	}
	pc, err := e.h.privilegeContextAt(ctx, domain, user, ownerID, canonicalPath)
	if err != nil {
		return nil, err
	}
	paths := []string{canonicalPath}
	if collectionPath != canonicalPath {
		paths = append(paths, collectionPath)
	}
	entries := slices.Concat(pc.resourceEntries, pc.collectionEntries)
	// A calendar collection's read also falls back to the share its stored
	// access resolves, but that grants read only where its collection's ACL
	// grants it to the requester, which decides read for them already.
	return store.NewVisibilityPin(paths, entries, readable, func(entries []store.ACLEntry) bool {
		decided := *pc
		decided.resourceEntries, decided.collectionEntries = nil, nil
		for _, entry := range entries {
			if entry.ResourcePath == canonicalPath {
				decided.resourceEntries = append(decided.resourceEntries, entry)
			} else {
				decided.collectionEntries = append(decided.collectionEntries, entry)
			}
		}
		acl.SortEntries(decided.resourceEntries)
		acl.SortEntries(decided.collectionEntries)
		decided.hasApplicable = domain.applicableDenies && acl.HasApplicablePrincipal(decided.resourceEntries, decided.principals)
		decided.collectionApplicable = domain.applicableDenies && acl.HasApplicablePrincipal(decided.collectionEntries, decided.principals)
		return decided.decide("read") == memberAccessGranted
	}), nil
}

// bindingOf is how target, the parsed target of a tag or the Request-URI,
// named state's resource, with the path its requirement is held at: state's
// own, or for a tag naming none, as one whose collection segment names no
// collection or more than one does, the collection's path or the segment's
// pending path. A member segment with a legacy reading is bound to the member
// it reached where reliance has the list rely on which one that is. A member
// concealed from the requester, matched on entity tags alone, is bound with
// the visibility of every other member its URL can reach (concealedMembers):
// the URL taken by another concealed member changes nothing the requester may
// observe, and must not fail the write, but one they may read can decide the
// list otherwise. It is nil where nothing could name another resource later:
// a collection segment that is an ID, with a member segment that has no
// legacy reading or a list relying on no member.
func (e *ifHeaderEvaluator) bindingOf(target davTarget, state ifResourceState, reliance memberReliance) (*store.URLBinding, string, error) {
	if !target.Valid || target.CollectionSegment == "" {
		return nil, "", nil
	}
	binding := store.URLBinding{Kind: store.CollectionKindCalendar}
	resolve, prefix := e.h.resolveCalendarID, calendarPrefix
	switch target.Domain {
	case davPathCalendar:
	case davPathAddressBook:
		binding.Kind, resolve, prefix = store.CollectionKindAddressBook, e.h.resolveAddressBookID, addressBookPrefix
	default:
		return nil, "", nil
	}
	ctx := e.r.Context()
	user, _ := auth.UserFromContext(ctx)
	// canonicalCollectionPath resolves the segment trimmed.
	segment := strings.TrimSpace(target.CollectionSegment)
	collectionID, found, err := resolve(ctx, user, segment)
	switch {
	case collectionSegmentUnresolved(err):
		collectionID, found = 0, false
	case err != nil:
		return nil, "", err
	}
	if !found {
		collectionID = 0
	}
	if isDotSegment(segment) {
		// No collection is ever named by a dot segment (canonicalCollectionPath).
		return nil, "", nil
	}
	if _, err := strconv.ParseInt(segment, 10, 64); err != nil {
		if user == nil {
			return nil, "", nil
		}
		binding.UserID, binding.Segment = user.ID, segment
	}
	binding.CollectionID = collectionID
	boundPath := state.canonicalPath
	switch {
	case boundPath != "":
		if target.Resource && collectionID != 0 && collectionID != birthdayCalendarID && reliance != reliesOnNoMember {
			if err := e.bindMember(&binding, target); err != nil {
				return nil, "", err
			}
			if state.concealed && reliance == reliesOnMemberState && len(binding.MemberNames) != 0 {
				if binding.Concealed, err = e.concealedMembers(binding, prefix); err != nil {
					return nil, "", err
				}
			}
		}
	case collectionID != 0:
		boundPath = collectionResourcePath(prefix, collectionID)
	case binding.Segment != "":
		boundPath = pendingCollectionPath(prefix, user.ID, segment)
	}
	if binding.Segment == "" && len(binding.MemberNames) == 0 {
		return nil, "", nil
	}
	return &binding, boundPath, nil
}

// bindMember records in binding the names target's member segment reaches in
// binding's collection, as resolveMemberName tries them, and the one it named.
func (e *ifHeaderEvaluator) bindMember(binding *store.URLBinding, target davTarget) error {
	name := memberNameFromSegment(target.MemberSegment, target.Domain)
	legacy := legacyMemberName(target.MemberSegment)
	if legacy == name || legacy == "" {
		return nil
	}
	var candidates []string
	for _, candidate := range []string{name, legacy} {
		if addressableMemberName(candidate) {
			candidates = append(candidates, candidate)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	named, err := e.h.resolveMemberName(e.r.Context(), target.Domain, binding.CollectionID, target.MemberSegment)
	if err != nil {
		return err
	}
	binding.MemberNames, binding.MemberFallback, binding.Member = candidates, name, named
	return nil
}

// concealedMembers pins, for each name binding's member segment can reach
// other than the one it named, that the requester may not read what is stored
// under it, decided as visibilityOf decides it for the member it named
// (store.URLBinding.Concealed). A name whose read no ACL decides gets no pin.
func (e *ifHeaderEvaluator) concealedMembers(binding store.URLBinding, prefix string) (map[string]*store.VisibilityPin, error) {
	collectionPath := collectionResourcePath(prefix, binding.CollectionID)
	names := binding.MemberNames
	if !slices.Contains(names, binding.MemberFallback) {
		names = append(slices.Clip(names), binding.MemberFallback)
	}
	concealed := make(map[string]*store.VisibilityPin, len(names))
	for _, name := range names {
		if name == binding.Member {
			continue
		}
		pin, err := e.visibilityOf(objectStatePath(collectionPath, name), false)
		if err != nil {
			return nil, err
		}
		if pin != nil {
			concealed[name] = pin
		}
	}
	return concealed, nil
}

// birthdaySource reads the state of the requester's address books, and the
// year, which the birthday calendar's entity tags and sync token are generated
// from, once and ahead of those: they stay as read while it does. It is nil
// for a requester with no birthday calendar. The Request-URI's own state is
// the handler's, read earlier, but no write to the birthday calendar commits.
func (e *ifHeaderEvaluator) birthdaySource() (*store.AddressBooksState, error) {
	if e.birthdayRead {
		return e.birthday, nil
	}
	user, _ := auth.UserFromContext(e.r.Context())
	if user == nil {
		return nil, nil
	}
	source, err := e.h.readBirthdaySource(e.r.Context(), user.ID)
	if err != nil {
		return nil, err
	}
	e.birthday, e.birthdayRead = source, true
	return source, nil
}

// birthdayValidators is the state of the birthday calendar, or of its member
// at resourcePath, generated from the source birthdaySource read: the
// collection's version is that source's, and its members are generated once
// for all the members the header names.
func (e *ifHeaderEvaluator) birthdayValidators(resourcePath, canonicalPath string) (resourceValidators, error) {
	ctx := e.r.Context()
	user, _ := auth.UserFromContext(ctx)
	if user == nil {
		return resourceValidators{unreadable: true}, nil
	}
	if canonicalPath == collectionResourcePath(calendarPrefix, birthdayCalendarID) {
		return collectionValidators(birthdayCollectionStateOf(e.birthday).syncToken()), nil
	}
	_, resourceName, _, err := e.h.parseCalendarResourcePath(ctx, user, resourcePath)
	if err != nil {
		return refusedValidators(err)
	}
	if !e.eventsRead {
		if e.birthdayEvents, err = e.h.generateBirthdayEvents(ctx, user.ID); err != nil {
			return resourceValidators{}, err
		}
		e.eventsRead = true
	}
	for i := range e.birthdayEvents {
		if e.birthdayEvents[i].UID == resourceName {
			return eventValidators(&e.birthdayEvents[i]), nil
		}
	}
	return resourceValidators{}, nil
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
	case collectionSegmentUnresolved(err):
		return "", false, nil
	default:
		return "", false, err
	}
}

// validatorsAt is the Request-URI's state as the handler read it when
// canonicalPath is the Request-URI's, and otherwise resourcePath's as the
// requester may read it.
func (e *ifHeaderEvaluator) validatorsAt(resourcePath, canonicalPath string) (resourceValidators, error) {
	requestPath, err := e.requestCanonicalPath()
	if err != nil {
		return resourceValidators{}, err
	}
	if canonicalPath == requestPath {
		return e.requestURI, nil
	}
	if isBirthdayCanonicalPath(canonicalPath) {
		return e.birthdayValidators(resourcePath, canonicalPath)
	}
	user, _ := auth.UserFromContext(e.r.Context())
	return e.h.readableValidators(e.r.Context(), user, resourcePath)
}

// requestCanonicalPath is the Request-URI's canonical path, empty when its
// collection does not resolve.
func (e *ifHeaderEvaluator) requestCanonicalPath() (string, error) {
	if e.requestPath == nil {
		requestPath, _, err := e.canonicalPath(path.Clean(e.r.URL.Path))
		if err != nil {
			return "", err
		}
		e.requestPath = &requestPath
	}
	return *e.requestPath, nil
}

// addLockTokens adds the token of every active lock whose scope includes the
// resource at canonicalPath, and to memberTokens those of them whose locks do
// not cover its collection. Whose lock it is does not matter here: §10.4.4
// matches the token to the resource, and the lock checks decide whether the
// requester may use it. On a resource the requester may not read, only their
// own locks' tokens are added: matching a foreign token there would tell them
// whether that lock is still active, state RFC 3744 §3.1 keeps from them.
func (e *ifHeaderEvaluator) addLockTokens(tokens, memberTokens map[string]struct{}, canonicalPath string, unreadable bool) error {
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
	for i := range locks {
		if unreadable && locks[i].UserID != userID {
			continue
		}
		if lockScopeIncludes(&locks[i], canonicalPath) {
			tokens[locks[i].Token] = struct{}{}
			if !lockScopeIncludes(&locks[i], path.Dir(canonicalPath)) {
				memberTokens[locks[i].Token] = struct{}{}
			}
		}
	}
	return nil
}

// readableValidators reads the state of the resource cleanPath names, as
// nothing when it is missing or user may not read it, so a precondition
// cannot tell a resource the requester may not see from one that is not
// there.
func (h *DavServer) readableValidators(ctx context.Context, user *store.User, cleanPath string) (resourceValidators, error) {
	if h.store == nil {
		return resourceValidators{}, nil
	}
	target := parsedDAVTarget(ctx, cleanPath)
	switch {
	case target.Domain == davPathUnknown || (target.Valid && target.CollectionSegment == ""):
		return resourceValidators{Validators: httpcond.Validators{Exists: strings.HasPrefix(target.CleanPath, davRootPath)}}, nil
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
		state, err := h.readBirthdayCollectionState(ctx, user.ID)
		return collectionValidators(state.syncToken()), err
	}
	cal, err := h.loadCalendarWithPrivilege(ctx, user, calendarID, cleanPath, "read")
	if err != nil {
		return refusedValidators(err)
	}
	return collectionValidators(buildSyncToken(syncKindCalendar, cal.ID, cal.UpdatedAt)), nil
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
	return collectionValidators(buildSyncToken(syncKindAddressBook, book.ID, book.UpdatedAt)), nil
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
		isAmbiguousCollection(err), isPrivilegeRefusal(err):
		return nil
	default:
		return err
	}
}
