package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) acl(w http.ResponseWriter, r *http.Request) {
	h.logger().Trace("Acl", "ACL %s", r.URL.Path)
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	cleanPath := path.Clean(r.URL.Path)
	if refusedMemberName(w, parsedDAVTarget(r.Context(), cleanPath)) {
		return
	}
	attempt, ok := h.authorizeACL(w, r, user, cleanPath, nil)
	if !ok {
		return
	}

	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		writeBodyReadError(w, err)
		return
	}

	var req aclRequest
	if err := safeUnmarshalXML(body, &req); err != nil || modelledUnknown(req.Unknown) || checkXMLPrefixes(body) != nil {
		http.Error(w, "invalid ACL request", http.StatusBadRequest)
		return
	}
	h.setACLWithRetry(w, r, user, cleanPath, req, attempt, maxResourceStateRetries)
}

// aclAttempt is what an ACL request reads, before it writes, of the resource
// the Request-URI names: its canonical path, the state the write is
// authorized against, and the If header list its preconditions held through.
type aclAttempt struct {
	canonicalPath string
	expected      store.ACLResourceExpectation
	held          heldIfList
}

// authorizeACL reads the ACL request's attempt, checking DAV:write-acl, the
// Request-URI's locks and the request's preconditions in that order, and
// answers the request itself when one of them refuses it. A retry passes the
// attempt it retries, whose collection the Request-URI must still name: see
// retriedMember.
func (h *DavServer) authorizeACL(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, previous *aclAttempt) (aclAttempt, bool) {
	canonicalPath, err := h.canonicalDAVPath(r.Context(), user, cleanPath)
	if err != nil {
		writeResolutionError(w, err, "failed to resolve path")
		return aclAttempt{}, false
	}
	if isProtectedVirtualDAVRoot(canonicalPath) {
		writeDAVError(w, http.StatusForbidden, conditionNoProtectedACEConflict)
		return aclAttempt{}, false
	}
	var previousExpected *store.ACLResourceExpectation
	if previous != nil {
		previousExpected = &previous.expected
	}
	expected, err := h.aclResourceExpectation(r.Context(), user, cleanPath, previousExpected)
	if errors.Is(err, errACLCollectionChanged) {
		http.Error(w, "collection changed while writing; retry the request", http.StatusConflict)
		return aclAttempt{}, false
	}
	if err != nil {
		writeResourceLookupFailure(w, err)
		return aclAttempt{}, false
	}

	refusal, err := h.aclWriteRefusal(r.Context(), user, cleanPath, canonicalPath, expected)
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return aclAttempt{}, false
	}
	if refusal != nil {
		_ = writePrivilegeRequirementError(w, refusal)
		return aclAttempt{}, false
	}
	if !h.requireLock(w, r, cleanPath) {
		return aclAttempt{}, false
	}
	held, ok := h.requireRequestWritePreconditions(w, r)
	return aclAttempt{canonicalPath: canonicalPath, expected: expected, held: held}, ok
}

// setACLWithRetry writes req's ACL over attempt. When a lock the If header
// held through is withdrawn before the write commits, or the store refuses
// the write as the state it was authorized against changing (a rename it
// kept restarting for, or a lock wait broken as a deadlock), the request is
// authorized and its preconditions evaluated again against the state as it
// then stands, and written under the list that holds then, while retries
// remain.
func (h *DavServer) setACLWithRetry(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string, req aclRequest, attempt aclAttempt, retries int) {
	ownerPrincipal, err := h.ownerPrincipalForPath(r.Context(), user, attempt.canonicalPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource owner")
		return
	}
	entries, fault, err := h.aclRequestEntries(r, req, attempt.canonicalPath, ownerPrincipal)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve principal")
		return
	}
	if fault != nil {
		fault.write(w)
		return
	}

	lockPreconditions, ok := h.requireLockPreconditions(w, r, attempt.held, cleanPath)
	if !ok {
		return
	}
	err = h.store.SetACLAndState(r.Context(), attempt.canonicalPath, entries, attempt.expected, lockPreconditions)
	retryable := errors.Is(err, store.ErrLockTokenWithdrawn) || errors.Is(err, store.ErrResourceStateChanged)
	if retryable && retries > 0 {
		if err := h.invalidateRequestResolution(r); err != nil {
			writeServerFailure(w, err, "failed to resolve resource")
			return
		}
		next, ok := h.authorizeACL(w, r, user, cleanPath, &attempt)
		if !ok {
			return
		}
		h.setACLWithRetry(w, r, user, cleanPath, req, next, retries-1)
		return
	}
	if retryable {
		http.Error(w, "the resource changed while setting the ACL; retry the request", http.StatusConflict)
		return
	}
	if err != nil {
		writeACLStoreError(w, err)
		return
	}
	invalidateDAVRequestState(r.Context())

	w.WriteHeader(http.StatusOK)
}

// aclWriteRefusal is nil when user holds DAV:write-acl on canonicalPath, and
// otherwise the refusal to answer with: need-privileges for a target the
// requester may read, and requirePrivilegeAt(store.ErrNotFound, …), which
// answers 404 "not found", for one it may not.
func (h *DavServer) aclWriteRefusal(ctx context.Context, user *store.User, cleanPath, canonicalPath string, expected store.ACLResourceExpectation) (refusal error, err error) {
	allowed, err := h.checkACLPrivilege(ctx, user, requestPathForCanonical(canonicalPath), "write-acl")
	if err != nil || allowed {
		return nil, err
	}
	refusal = requirePrivilegeAt(errPrivilegeNotGranted, canonicalPath, "write-acl")
	if expected.ResourceState != nil {
		return h.existingObjectWriteRefusal(ctx, user, cleanPath, refusal, func() error {
			return requirePrivilegeAt(store.ErrNotFound, cleanPath, "write-acl")
		}), nil
	}
	readable, err := h.canReadACLTarget(ctx, user, cleanPath, expected)
	if err != nil {
		return nil, err
	}
	if !readable {
		return requirePrivilegeAt(store.ErrNotFound, cleanPath, "write-acl"), nil
	}
	return refusal, nil
}

// writeACLStoreError answers the store's refusal to replace an ACL.
func writeACLStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrLockConflict):
		writeLocked(w)
	case errors.Is(err, store.ErrNotFound):
		http.Error(w, "resource state changed", http.StatusPreconditionFailed)
	default:
		writeServerFailure(w, err, "failed to set ACL")
	}
}

// aclFault is an ACL request refused for its body: a 403 naming the RFC 3744
// section 8.1.1 precondition it fails, or a 400 when condition is empty.
type aclFault struct {
	condition string
	message   string
}

func (f *aclFault) write(w http.ResponseWriter) {
	if f.condition != "" {
		writeDAVError(w, http.StatusForbidden, f.condition)
		return
	}
	http.Error(w, f.message, http.StatusBadRequest)
}

func aclCondition(condition string) *aclFault { return &aclFault{condition: condition} }

var errInvalidACLRequest = &aclFault{message: "invalid ACL request"}

// The principal faults are shared and read-only.
var (
	errAllowedPrincipal    = aclCondition(conditionAllowedPrincipal)
	errRecognizedPrincipal = aclCondition(conditionRecognizedPrincipal)
)

// aclEntryIdentity is what an ACL entry decides, its position apart.
type aclEntryIdentity struct {
	principalHref string
	isGrant       bool
	privilege     string
}

// aclRequestEntries turns the ACEs of an ACL request on canonicalPath into the
// entries that replace its ACL, in ACE order, or the fault that refuses the
// whole request: an ACL either applies entirely or not at all. An entry equal
// to an earlier one but for its position is left out: the first entry that
// matches decides, so a repeat never does.
func (h *DavServer) aclRequestEntries(r *http.Request, req aclRequest, canonicalPath, ownerPrincipal string) ([]store.ACLEntry, *aclFault, error) {
	principals, err := h.newACLPrincipalResolver(r, req)
	if err != nil {
		return nil, nil, err
	}
	var entries []store.ACLEntry
	seen := make(map[aclEntryIdentity]struct{})
	for acePosition, a := range req.ACE {
		if err := validateACE(a); err != nil {
			return nil, errInvalidACLRequest, nil
		}
		if len(a.Protected) != 0 {
			if !principals.isUnchangedProtectedOwnerACE(a, ownerPrincipal) {
				return nil, aclCondition(conditionNoProtectedACEConflict), nil
			}
			// A read-modify-write client sends the protected ACE back as it
			// read it, which modifies nothing (RFC 3744 section 8.1.1).
			continue
		}
		if len(a.Inherited) != 0 {
			return nil, aclCondition("no-inherited-ace-conflict"), nil
		}
		if len(a.Invert) != 0 {
			return nil, aclCondition("no-invert"), nil
		}
		principalHref, fault, err := principals.resolve(a.Principal[0])
		if err != nil {
			return nil, nil, err
		}
		if fault != nil {
			return nil, fault, nil
		}
		if len(a.Deny) != 0 && aclPrincipalMatchesProtectedOwner(principalHref, ownerPrincipal, canonicalPath) {
			return nil, aclCondition(conditionNoProtectedACEConflict), nil
		}
		isGrant := len(a.Grant) != 0
		privileges := aceDenyPrivileges(a)
		if isGrant {
			privileges = a.Grant[0].Privileges
		}
		names, fault := aceRequestPrivilegeNames(privileges)
		if fault != nil {
			return nil, fault, nil
		}
		if isGrant && grantsACLReadToEveryone(principalHref, names) {
			return nil, errAllowedPrincipal, nil
		}
		for _, name := range names {
			identity := aclEntryIdentity{principalHref: principalHref, isGrant: isGrant, privilege: name}
			if _, repeated := seen[identity]; repeated {
				continue
			}
			if len(entries) == maxACLEntries {
				return nil, aclCondition(conditionLimitedNumberOfACEs), nil
			}
			seen[identity] = struct{}{}
			entries = append(entries, store.ACLEntry{
				ResourcePath:  canonicalPath,
				PrincipalHref: principalHref,
				IsGrant:       isGrant,
				Privilege:     name,
				Position:      acePosition,
			})
		}
	}
	return entries, nil, nil
}

func aceDenyPrivileges(a ace) []acePrivilege {
	if len(a.Deny) == 0 {
		return nil
	}
	return a.Deny[0].Privileges
}

// aceRequestPrivilegeNames lists the privileges an ACE's grant or deny names.
func aceRequestPrivilegeNames(privileges []acePrivilege) ([]string, *aclFault) {
	var names []string
	for _, priv := range privileges {
		if err := validateACEPrivilege(priv); err != nil {
			if errors.Is(err, errUnsupportedACEPrivilege) {
				return nil, aclCondition("not-supported-privilege")
			}
			return nil, &aclFault{message: "invalid privilege in ACE"}
		}
		names = append(names, extractACEPrivilegeNames(priv)...)
	}
	return names, nil
}

// grantsACLReadToEveryone reports whether a grant to principal of names would
// let anyone, unauthenticated principals included, read the ACL. RFC 3744
// section 12.2 advises against it: the ACL discloses who the resource is
// shared with.
func grantsACLReadToEveryone(principal string, names []string) bool {
	if principal != acl.PrincipalAll {
		return false
	}
	for _, name := range names {
		if acl.PrivilegeMatches(name, "read-acl") {
			return true
		}
	}
	return false
}

// isUnchangedProtectedOwnerACE reports whether a, an ACE marked protected, is
// the protected owner ACE as DAV:acl reports it: the owner's href granted
// DAV:all, neither inverted nor inherited.
func (p *aclPrincipalResolver) isUnchangedProtectedOwnerACE(a ace, ownerPrincipal string) bool {
	if ownerPrincipal == "" || len(a.Principal) != 1 || len(a.Principal[0].Href) != 1 || len(a.Grant) != 1 || len(a.Inherited) != 0 {
		return false
	}
	names, fault := aceRequestPrivilegeNames(a.Grant[0].Privileges)
	if fault != nil || !slices.Equal(names, []string{"all"}) {
		return false
	}
	principalHref, fault := p.resolveHref(a.Principal[0].Href[0])
	return fault == nil && acl.NormalizePrincipalHref(principalHref) == acl.NormalizePrincipalHref(ownerPrincipal)
}

// errACLCollectionChanged reports that a retried ACL request's collection
// segment now names a collection other than the one its first attempt
// authorized.
var errACLCollectionChanged = errors.New("ACL collection changed")

// aclResourceExpectation reads the state an ACL write of cleanPath is
// authorized against. A retry passes the expectation it retries: once the
// collection segment names another collection it fails with
// errACLCollectionChanged before reading that collection's member, so the
// answer cannot reveal whether a member the user may not read exists.
func (h *DavServer) aclResourceExpectation(ctx context.Context, user *store.User, cleanPath string, previous *store.ACLResourceExpectation) (store.ACLResourceExpectation, error) {
	if strings.HasPrefix(cleanPath, principalPrefix+"/") {
		return h.principalACLExpectation(ctx, user, cleanPath)
	}
	target := parsedDAVTarget(ctx, cleanPath)
	if !target.Valid || target.CollectionSegment == "" {
		return store.ACLResourceExpectation{}, nil
	}
	switch target.Domain {
	case davPathCalendar:
		return h.calendarACLExpectation(ctx, user, cleanPath, target, previous)
	case davPathAddressBook:
		return h.addressBookACLExpectation(ctx, user, cleanPath, target, previous)
	default:
		return store.ACLResourceExpectation{}, nil
	}
}

// principalACLExpectation pins the ACL of the principal at cleanPath, which
// lies in no collection. A path that spells no principal's own URL names no
// resource: entries stored there would be read by nothing.
func (h *DavServer) principalACLExpectation(ctx context.Context, user *store.User, cleanPath string) (store.ACLResourceExpectation, error) {
	if _, ok := parsePrincipalPath(cleanPath); !ok {
		return store.ACLResourceExpectation{}, store.ErrNotFound
	}
	guard, err := h.aclGuard(ctx, user, cleanPath)
	return store.ACLResourceExpectation{ACL: guard}, err
}

func collectionChanged(previous *store.ACLResourceExpectation, kind string, id int64) bool {
	return previous != nil && (previous.CollectionKind != kind || previous.CollectionID != id)
}

func (h *DavServer) calendarACLExpectation(ctx context.Context, user *store.User, cleanPath string, target davTarget, previous *store.ACLResourceExpectation) (store.ACLResourceExpectation, error) {
	calendarID, ok, err := h.resolveCalendarID(ctx, user, target.CollectionSegment)
	if err != nil {
		return store.ACLResourceExpectation{}, err
	}
	if !ok || calendarID == birthdayCalendarID {
		return store.ACLResourceExpectation{}, store.ErrNotFound
	}
	if collectionChanged(previous, store.CollectionKindCalendar, calendarID) {
		return store.ACLResourceExpectation{}, errACLCollectionChanged
	}
	_, err = h.getCalendar(ctx, calendarID)
	if errors.Is(err, store.ErrNotFound) && h.store != nil && h.store.Calendars != nil && user != nil {
		if access, accessErr := h.store.Calendars.GetAccessible(ctx, calendarID, user.ID); accessErr != nil {
			return store.ACLResourceExpectation{}, accessErr
		} else if access != nil {
			err = nil
		}
	}
	if err != nil {
		return store.ACLResourceExpectation{}, err
	}
	guard, err := h.aclGuard(ctx, user, cleanPath)
	if err != nil {
		return store.ACLResourceExpectation{}, err
	}
	expected := store.ACLResourceExpectation{CollectionKind: store.CollectionKindCalendar, CollectionID: calendarID, ACL: guard}
	if target.Resource {
		event, err := h.store.Events.GetByResourceName(ctx, calendarID, target.ResourceName)
		if err != nil {
			return store.ACLResourceExpectation{}, err
		}
		if event == nil {
			return store.ACLResourceExpectation{}, store.ErrNotFound
		}
		state := store.EventDAVResourceState(event)
		expected.ResourceState = &state
	}
	return expected, nil
}

func (h *DavServer) addressBookACLExpectation(ctx context.Context, user *store.User, cleanPath string, target davTarget, previous *store.ACLResourceExpectation) (store.ACLResourceExpectation, error) {
	addressBookID, ok, err := h.resolveAddressBookID(ctx, user, target.CollectionSegment)
	if err != nil {
		return store.ACLResourceExpectation{}, err
	}
	if !ok {
		return store.ACLResourceExpectation{}, store.ErrNotFound
	}
	if collectionChanged(previous, store.CollectionKindAddressBook, addressBookID) {
		return store.ACLResourceExpectation{}, errACLCollectionChanged
	}
	if _, err := h.getAddressBook(ctx, addressBookID); err != nil {
		return store.ACLResourceExpectation{}, err
	}
	guard, err := h.aclGuard(ctx, user, cleanPath)
	if err != nil {
		return store.ACLResourceExpectation{}, err
	}
	expected := store.ACLResourceExpectation{CollectionKind: store.CollectionKindAddressBook, CollectionID: addressBookID, ACL: guard}
	if target.Resource {
		contact, err := h.store.Contacts.GetByResourceName(ctx, addressBookID, target.ResourceName)
		if err != nil {
			return store.ACLResourceExpectation{}, err
		}
		if contact == nil {
			return store.ACLResourceExpectation{}, store.ErrNotFound
		}
		state := store.ContactDAVResourceState(contact)
		expected.ResourceState = &state
	}
	return expected, nil
}

// canReadACLTarget reports whether user may read the calendar or address-book
// collection, or the member of one, that expected describes at cleanPath. A
// request in the ACL family refused to a principal that may not read its
// target is answered as for a target that is not there, so the refusal does
// not disclose that the target exists (RFC 3744 section 3). Other targets have
// no existence to hide and count as readable.
func (h *DavServer) canReadACLTarget(ctx context.Context, user *store.User, cleanPath string, expected store.ACLResourceExpectation) (bool, error) {
	var err error
	switch {
	case expected.ResourceState != nil:
		return h.canReadObjectAt(ctx, user, cleanPath)
	case expected.CollectionKind == store.CollectionKindCalendar:
		_, err = h.loadCalendarWithPrivilege(ctx, user, expected.CollectionID, cleanPath, "read")
	case expected.CollectionKind == store.CollectionKindAddressBook:
		_, err = h.loadAddressBookWithPrivilege(ctx, user, expected.CollectionID, cleanPath, "read")
	default:
		return true, nil
	}
	return privilegeHeld(err)
}

// validateACE checks an ACE against the RFC 3744 section 5.5 content model.
// Elements of other namespaces were set aside when the ACE was decoded and are
// ignored here, as RFC 3744 section 10 and RFC 4918 section 17 have a
// recipient ignore elements it does not know; the report grammars treat them
// the same way. An undefined element in a namespace the model covers is
// malformed.
func validateACE(a ace) error {
	if modelledUnknown(a.Unknown) || len(a.Principal)+len(a.Invert) != 1 {
		return errors.New("expected exactly one principal")
	}
	if len(a.Principal) == 1 {
		if err := validateACEPrincipal(a.Principal[0]); err != nil {
			return err
		}
	}
	if len(a.Invert) == 1 {
		invert := a.Invert[0]
		if len(invert.Principal) != 1 || modelledUnknown(invert.Unknown) {
			return errors.New("invert must contain exactly one principal")
		}
		if err := validateACEPrincipal(invert.Principal[0]); err != nil {
			return err
		}
	}
	if (len(a.Grant) == 1) == (len(a.Deny) == 1) || len(a.Grant) > 1 || len(a.Deny) > 1 {
		return errors.New("expected exactly one of grant or deny")
	}
	if len(a.Grant) == 1 && (len(a.Grant[0].Privileges) == 0 || modelledUnknown(a.Grant[0].Unknown)) {
		return errors.New("grant must contain at least one privilege")
	}
	if len(a.Deny) == 1 && (len(a.Deny[0].Privileges) == 0 || modelledUnknown(a.Deny[0].Unknown)) {
		return errors.New("deny must contain at least one privilege")
	}
	if len(a.Protected) > 1 || len(a.Inherited) > 1 {
		return errors.New("duplicate ACE metadata")
	}
	if len(a.Inherited) == 1 && (len(a.Inherited[0].Href) != 1 || modelledUnknown(a.Inherited[0].Unknown)) {
		return errors.New("inherited must contain exactly one href")
	}
	sequence := slices.DeleteFunc(slices.Clone(a.Sequence), func(name xml.Name) bool { return !modelledNamespace(name.Space) })
	if len(sequence) < 2 || (sequence[0] != davQName("principal") && sequence[0] != davQName("invert")) ||
		(sequence[1] != davQName("grant") && sequence[1] != davQName("deny")) {
		return errors.New("invalid ACE child order")
	}
	next := 2
	if next < len(sequence) && sequence[next] == davQName("protected") {
		next++
	}
	if next < len(sequence) && sequence[next] == davQName("inherited") {
		next++
	}
	if next != len(sequence) {
		return errors.New("invalid ACE child order")
	}
	return nil
}

// modelledUnknown reports whether any of the undefined elements decoded
// beside an ACL element's defined children is in a namespace the ACL model
// covers, which makes the element malformed rather than extended.
func modelledUnknown(unknown []unsupportedPrivilege) bool {
	return slices.ContainsFunc(unknown, func(element unsupportedPrivilege) bool { return modelledNamespace(element.XMLName.Space) })
}

func validateACEPrincipal(principal acePrincipal) error {
	if modelledUnknown(principal.Unknown) {
		return errors.New("unsupported principal element")
	}
	count := len(principal.Href) + len(principal.All) + len(principal.Authenticated) + len(principal.Unauthenticated) + len(principal.Property) + len(principal.Self)
	if count != 1 {
		return errors.New("expected exactly one principal form")
	}
	if len(principal.Property) == 1 {
		property := principal.Property[0]
		if len(property.Owner)+len(property.Group)+len(property.Unknown) != 1 {
			return errors.New("a property principal names exactly one property")
		}
	}
	return nil
}

var errUnsupportedACEPrivilege = errors.New("unsupported ACE privilege")

// acePrivilegeFields names each privilege element an ACE can carry, in the
// order extractACEPrivilegeNames lists them.
var acePrivilegeFields = []struct {
	name    string
	present func(*acePrivilege) bool
}{
	{"read", func(p *acePrivilege) bool { return p.Read != nil }},
	{"write", func(p *acePrivilege) bool { return p.Write != nil }},
	{"write-content", func(p *acePrivilege) bool { return p.WriteContent != nil }},
	{"write-properties", func(p *acePrivilege) bool { return p.WriteProperties != nil }},
	{"read-acl", func(p *acePrivilege) bool { return p.ReadACL != nil }},
	{"read-current-user-privilege-set", func(p *acePrivilege) bool { return p.ReadCurrentUserPrivilegeSet != nil }},
	{"write-acl", func(p *acePrivilege) bool { return p.WriteACL != nil }},
	{"unlock", func(p *acePrivilege) bool { return p.Unlock != nil }},
	{"bind", func(p *acePrivilege) bool { return p.Bind != nil }},
	{"unbind", func(p *acePrivilege) bool { return p.Unbind != nil }},
	{"read-free-busy", func(p *acePrivilege) bool { return p.ReadFreeBusy != nil }},
	{"all", func(p *acePrivilege) bool { return p.All != nil }},
}

func validateACEPrivilege(priv acePrivilege) error {
	count := 0
	for _, f := range acePrivilegeFields {
		if f.present(&priv) {
			count++
		}
	}
	if len(priv.Unknown) > 0 {
		return fmt.Errorf("%w %q", errUnsupportedACEPrivilege, xmlNameString(priv.Unknown[0].XMLName))
	}
	if priv.Elements > 0 {
		count = priv.Elements
	}
	if count != 1 {
		return errors.New("expected exactly one privilege element")
	}
	return nil
}

// aclPrincipalResolver resolves the principals one ACL request names, having
// looked up every user among them in one query however many ACEs there are.
type aclPrincipalResolver struct {
	h *DavServer
	r *http.Request
	// users holds the IDs of the users named that exist. It is nil for a
	// server without a user repository, which recognizes every principal URL.
	users map[int64]struct{}
}

func (h *DavServer) newACLPrincipalResolver(r *http.Request, req aclRequest) (*aclPrincipalResolver, error) {
	p := &aclPrincipalResolver{h: h, r: r}
	if h.store == nil || h.store.Users == nil {
		return p, nil
	}
	named := make(map[int64]struct{})
	for _, a := range req.ACE {
		for _, principal := range a.Principal {
			for _, href := range principal.Href {
				if id, ok := p.principalID(href); ok {
					named[id] = struct{}{}
				}
			}
		}
	}
	users, err := h.usersByID(r.Context(), slices.Collect(maps.Keys(named)))
	if err != nil {
		return nil, err
	}
	p.users = make(map[int64]struct{}, len(users))
	for id := range users {
		p.users[id] = struct{}{}
	}
	return p, nil
}

// usersByID reads the users with ids in one query, keyed by ID; an ID no user
// has is left out.
func (h *DavServer) usersByID(ctx context.Context, ids []int64) (map[int64]store.User, error) {
	if len(ids) == 0 || h.store == nil || h.store.Users == nil {
		return nil, nil
	}
	users, err := h.store.Users.ListByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]store.User, len(users))
	for _, user := range users {
		byID[user.ID] = user
	}
	return byID, nil
}

func (p *aclPrincipalResolver) resolve(principal acePrincipal) (string, *aclFault, error) {
	switch {
	case len(principal.Href) != 0:
		href, fault := p.resolveHref(principal.Href[0])
		return href, fault, nil
	case len(principal.All) != 0:
		return acl.PrincipalAll, nil, nil
	case len(principal.Authenticated) != 0:
		return acl.PrincipalAuthenticated, nil, nil
	case len(principal.Unauthenticated) != 0:
		// Every DAV request is authenticated, so an ACE naming the
		// unauthenticated principal could never apply (RFC 3744 section 8.1.1
		// gives this as its allowed-principal example).
		return "", errAllowedPrincipal, nil
	case len(principal.Property) != 0 && len(principal.Property[0].Unknown) != 0:
		// Only DAV:owner and DAV:group are properties CalCard resolves to a
		// principal.
		return "", errAllowedPrincipal, nil
	case len(principal.Property) != 0 && len(principal.Property[0].Owner) != 0:
		return acl.PrincipalPropertyOwner, nil, nil
	case len(principal.Property) != 0 && len(principal.Property[0].Group) != 0:
		return acl.PrincipalPropertyGroup, nil, nil
	case len(principal.Self) != 0:
		return acl.PrincipalSelf, nil, nil
	default:
		return "", nil, errors.New("unsupported principal")
	}
}

func (p *aclPrincipalResolver) resolveHref(raw string) (string, *aclFault) {
	principalID, ok := p.principalID(raw)
	if !ok {
		return "", errRecognizedPrincipal
	}
	if p.users != nil {
		if _, exists := p.users[principalID]; !exists {
			return "", errRecognizedPrincipal
		}
	}
	return acl.PrincipalHref(principalID), nil
}

// principalID is the ID of the principal URL raw, a DAV:href of the request
// body, names on this server.
func (p *aclPrincipalResolver) principalID(raw string) (int64, bool) {
	u, ok := p.h.resolveLocalReference(raw, davHrefReferenceBase(p.r.Context(), p.r.URL.Path), p.r)
	if !ok || u.RawQuery != "" || u.ForceQuery {
		return 0, false
	}
	return parsePrincipalPath(path.Clean(u.Path))
}

// parsePrincipalPath returns the ID of the principal at cleanPath, which must
// be /dav/principals/<positive id> with exactly one segment below the prefix,
// the ID spelled as PrincipalHref spells it: 07 and +7 are not principal 7.
func parsePrincipalPath(cleanPath string) (int64, bool) {
	rest, ok := strings.CutPrefix(cleanPath, principalPrefix+"/")
	if !ok || rest == "" || strings.Contains(rest, "/") {
		return 0, false
	}
	id, err := strconv.ParseInt(rest, 10, 64)
	return id, err == nil && id > 0 && strconv.FormatInt(id, 10) == rest
}

func aclPrincipalMatchesProtectedOwner(principal, ownerHref, resourcePath string) bool {
	principal = acl.NormalizePrincipalHref(principal)
	ownerHref = acl.NormalizePrincipalHref(ownerHref)
	switch principal {
	case acl.PrincipalAll, acl.PrincipalAuthenticated, acl.PrincipalPropertyOwner:
		return ownerHref != ""
	case acl.PrincipalSelf:
		return ownerHref != "" && acl.NormalizePrincipalHref(resourcePath) == ownerHref
	default:
		return ownerHref != "" && principal == ownerHref
	}
}

func extractACEPrivilegeNames(priv acePrivilege) []string {
	var names []string
	for _, f := range acePrivilegeFields {
		if f.present(&priv) {
			names = append(names, f.name)
		}
	}
	return names
}

// hasACLStore reports whether the server stores ACL entries.
func (h *DavServer) hasACLStore() bool {
	return h.store != nil && h.store.ACLEntries != nil
}

// checkACLPrivilege reports whether user holds privilege on resourcePath. The
// owner holds every privilege; otherwise the resource's own ACL decides each
// privilege ahead of its collection's, an aggregate part by part.
func (h *DavServer) checkACLPrivilege(ctx context.Context, user *store.User, resourcePath, privilege string) (bool, error) {
	if !h.hasACLStore() {
		return true, nil
	}
	canonicalPath, err := h.canonicalDAVPath(ctx, user, resourcePath)
	if err != nil {
		return false, err
	}
	if canonicalPath != "" {
		resourcePath = canonicalPath
	}

	// The birthday collection is generated per user rather than stored, so an
	// owner lookup against the calendars table finds nothing and would deny
	// even reading it. Whoever is authenticated owns their own birthdays, and
	// the collection is read-only.
	if user != nil && isBirthdayCalendarPath(ctx, resourcePath) {
		return slices.Contains(birthdayCalendarPrivilegeNames, privilege), nil
	}

	// Owners hold every privilege whatever the ACL says.
	if owner, err := h.isResourceOwner(ctx, user, resourcePath); err != nil || owner {
		return owner, err
	}

	return h.aclDecisionThroughLayers(ctx, user, resourcePath, privilege)
}

func (h *DavServer) requireACLPrivilege(ctx context.Context, user *store.User, resourcePath, privilege string) error {
	allowed, err := h.checkACLPrivilege(ctx, user, resourcePath, privilege)
	if err != nil {
		return err
	}
	if !allowed {
		return errForbidden
	}
	return nil
}

// aclDecisionThroughLayers decides privilege from the ACLs of resourcePath and,
// for a member, its collection, the member's own first (acl.DecisionThroughLayers).
func (h *DavServer) aclDecisionThroughLayers(ctx context.Context, user *store.User, resourcePath, privilege string) (bool, error) {
	paths := aclDecisionPaths(resourcePath)
	layers := make([][]store.ACLEntry, 0, len(paths))
	empty := true
	for _, decisionPath := range paths {
		entries, err := h.aclEntriesForResource(ctx, decisionPath)
		if err != nil {
			return false, err
		}
		layers = append(layers, entries)
		empty = empty && len(entries) == 0
	}
	if empty {
		return false, nil
	}
	applicablePrincipals, err := h.applicablePrincipalsForPath(ctx, user, resourcePath, layers...)
	if err != nil {
		return false, err
	}
	granted, _ := acl.DecisionThroughLayers(applicablePrincipals, privilege, layers...)
	return granted, nil
}

// applicablePrincipalsForPath resolves the principal set an ACL decision over
// resourcePath evaluates against. The resource's owner is only looked up when
// some entry names a principal form that needs it, so the common ACL naming
// only hrefs and DAV:all keeps costing no extra query.
func (h *DavServer) applicablePrincipalsForPath(ctx context.Context, user *store.User, resourcePath string, layers ...[]store.ACLEntry) (map[string]struct{}, error) {
	if !slices.ContainsFunc(layers, acl.NeedsResourcePrincipals) {
		return acl.ApplicablePrincipals(user), nil
	}
	owner, err := h.ownerPrincipalForPath(ctx, user, resourcePath)
	if err != nil {
		return nil, err
	}
	return acl.ApplicablePrincipalsFor(user, acl.ResourcePrincipals{
		OwnerHref: owner,
		SelfHref:  principalResourceHref(resourcePath),
	}), nil
}

// principalResourceHref returns the principal a principal resource identifies,
// which is what DAV:self resolves to there, and an empty string for every other
// resource.
func principalResourceHref(resourcePath string) string {
	if id, ok := parsePrincipalPath(cleanDAVPath(resourcePath)); ok {
		return acl.PrincipalHref(id)
	}
	return ""
}

// aclEntriesForResource returns the ACL of the resource at the canonical
// resourcePath, in ACE order.
func (h *DavServer) aclEntriesForResource(ctx context.Context, resourcePath string) ([]store.ACLEntry, error) {
	resourcePath = cleanDAVPath(resourcePath)
	if isProtectedVirtualDAVRoot(resourcePath) || resourcePath == "" {
		return nil, nil
	}

	// Within a read request the same resource path is resolved once per
	// privilege; reuse the cached entries to avoid repeating the query.
	cache := aclEntryCacheFromContext(ctx)
	if cache != nil {
		if entries, ok := cache.get(resourcePath); ok {
			return entries, nil
		}
		if planned := cache.plannedFrom(resourcePath); len(planned) != 0 {
			if err := h.readPlannedACLEntries(ctx, cache, planned); err != nil {
				return nil, err
			}
			entries, _ := cache.get(resourcePath)
			return entries, nil
		}
	}

	result, err := h.store.ACLEntries.ListByResources(ctx, []string{resourcePath})
	if err != nil {
		return nil, err
	}
	acl.SortEntries(result)

	if cache != nil {
		cache.put(resourcePath, result)
	}
	return result, nil
}

// aclDecisionPaths lists the resources whose ACLs checkACLPrivilege consults
// for resourcePath: the resource itself and, for a member, its collection.
func aclDecisionPaths(resourcePath string) []string {
	var collectionPath string
	switch {
	case strings.HasPrefix(resourcePath, calendarPrefix+"/"):
		collectionPath = calendarCollectionPath(resourcePath)
	case strings.HasPrefix(resourcePath, addressBookPrefix+"/"):
		collectionPath = addressBookCollectionPath(resourcePath)
	}
	if collectionPath == "" || collectionPath == resourcePath {
		return []string{resourcePath}
	}
	return []string{resourcePath, collectionPath}
}

// aclGuard pins the ACL entries that decide user's privileges on resourcePaths,
// for the store to re-check under the write's locks: an ACL change landing
// between the privilege check and the write then fails the write, and the
// retry is authorized against the new ACL. It reads through the request's ACL
// cache, so it pins the very entries the privilege checks use; call it before
// those checks all the same, so that it cannot pin entries newer than theirs
// when no cache is present. It is nil when user owns every path, since an
// owner's privileges do not come from the ACL.
func (h *DavServer) aclGuard(ctx context.Context, user *store.User, resourcePaths ...string) (*store.ACLGuard, error) {
	if !h.hasACLStore() {
		return nil, nil
	}
	canonicalPaths := make([]string, 0, len(resourcePaths))
	ownsAll := true
	for _, resourcePath := range resourcePaths {
		canonicalPath, err := h.canonicalDAVPath(ctx, user, resourcePath)
		if collectionSegmentUnresolved(err) {
			// The request fails resolving this path on its own; there is no ACL
			// decision on it to pin.
			continue
		}
		if err != nil {
			return nil, err
		}
		if canonicalPath == "" {
			canonicalPath = resourcePath
		}
		canonicalPaths = append(canonicalPaths, canonicalPath)
		owner, err := h.isResourceOwner(ctx, user, canonicalPath)
		if err != nil {
			return nil, err
		}
		if !owner {
			ownsAll = false
		}
	}
	if ownsAll {
		return nil, nil
	}

	var guardedPaths []string
	var entries []store.ACLEntry
	seen := make(map[string]struct{})
	for _, canonicalPath := range canonicalPaths {
		for _, decisionPath := range aclDecisionPaths(canonicalPath) {
			decisionPath = cleanDAVPath(decisionPath)
			if _, ok := seen[decisionPath]; ok {
				continue
			}
			seen[decisionPath] = struct{}{}
			decisionEntries, err := h.aclEntriesForResource(ctx, decisionPath)
			if err != nil {
				return nil, err
			}
			if !isProtectedVirtualDAVRoot(decisionPath) {
				guardedPaths = append(guardedPaths, decisionPath)
			}
			entries = append(entries, decisionEntries...)
		}
	}
	return store.NewACLGuard(guardedPaths, entries), nil
}

// calendarMemberWriteGuard is aclGuard for a write of cleanPath, a member of
// calendar calendarID. The guard reads the calendar's row to find its owner,
// and the write's privilege decision then reads user's stored access to the
// calendar (storedCalendarAccess). For the owner that access is what
// GetAccessible derives from the row alone, so it is taken from the row the
// guard read (memoizeOwnerCalendarAccess) instead of read again. Anyone
// else's access depends on the ACL, and is still read after the guard has
// pinned the entries the decision is checked against.
func (h *DavServer) calendarMemberWriteGuard(ctx context.Context, user *store.User, calendarID int64, cleanPath string) (*store.ACLGuard, error) {
	guard, err := h.aclGuard(ctx, user, cleanPath)
	if err != nil {
		return nil, err
	}
	memoizeOwnerCalendarAccess(ctx, user, calendarID)
	return guard, nil
}

// memoizeOwnerCalendarAccess records user's stored access to calendarID as
// Calendars.GetAccessible answers it for the calendar's owner: the row,
// unshared, the owner's email beside it, and every privilege. It records
// nothing until the request has read the row, nor for a user the row does not
// name as owner.
func memoizeOwnerCalendarAccess(ctx context.Context, user *store.User, calendarID int64) {
	state := davRequestStateFromContext(ctx)
	calendar, read := state.calendar(calendarID)
	if !read || user == nil || calendar.UserID != user.ID {
		return
	}
	key := calendarAccessKey{calendarID: calendarID, userID: user.ID}
	if _, memoized := state.memoizedCalendarAccess(key); memoized {
		return
	}
	state.memoizeCalendarAccess(key, &store.CalendarAccess{
		Calendar:           *calendar,
		OwnerEmail:         user.PrimaryEmail,
		Editor:             true,
		Privileges:         store.FullCalendarPrivileges(),
		PrivilegesResolved: true,
	})
}

func isProtectedVirtualDAVRoot(resourcePath string) bool {
	return isDAVRootPath(cleanDAVPath(resourcePath))
}

// isResourceOwner reports whether user owns the resource at resourcePath. A
// collection that is missing or ambiguous has no owner to match; any other
// failure to read it is returned, since an outage must not read as a refusal.
func (h *DavServer) isResourceOwner(ctx context.Context, user *store.User, resourcePath string) (bool, error) {
	if h.store == nil || user == nil {
		return false, nil
	}
	cleanPath := path.Clean(resourcePath)
	if isDAVRootPath(cleanPath) {
		return true, nil
	}

	if strings.HasPrefix(cleanPath, calendarPrefix+"/") {
		segment := collectionSegmentOf(cleanPath, calendarPrefix)
		if segment == "" {
			return false, nil
		}
		ownerID, found, err := h.calendarOwner(ctx, user, segment)
		if err != nil || !found {
			return false, collectionLookupFailure(err)
		}
		return ownerID == user.ID, nil
	}

	if strings.HasPrefix(cleanPath, addressBookPrefix+"/") {
		segment := collectionSegmentOf(cleanPath, addressBookPrefix)
		if segment == "" {
			return false, nil
		}
		ownerID, found, err := h.addressBookOwner(ctx, user, segment)
		if err != nil || !found {
			return false, collectionLookupFailure(err)
		}
		return ownerID == user.ID, nil
	}

	principalID, isPrincipal := parsePrincipalPath(cleanPath)
	return isPrincipal && principalID == user.ID, nil
}

// collectionLookupFailure is what a lookup that resolved a collection only to
// inspect it returns for err: nothing for a collection that is missing or
// ambiguous, which the request answers on its own, and err for any other
// failure, so a store outage is not mistaken for an absent collection.
func collectionLookupFailure(err error) error {
	if collectionSegmentUnresolved(err) {
		return nil
	}
	return err
}

// collectionSegmentOf is the first path segment below prefix in cleanPath, and
// "" for prefix itself.
func collectionSegmentOf(cleanPath, prefix string) string {
	trimmed := strings.Trim(strings.TrimPrefix(cleanPath, prefix), "/")
	segment, _, _ := strings.Cut(trimmed, "/")
	return segment
}

// calendarOwner returns the owner of the calendar segment names for user.
// found is false for a segment that names no calendar; errors are returned
// raw for the caller to classify.
func (h *DavServer) calendarOwner(ctx context.Context, user *store.User, segment string) (ownerID int64, found bool, err error) {
	if h.store == nil || h.store.Calendars == nil {
		return 0, false, nil
	}
	calendarID, ok, err := h.resolveCalendarID(ctx, user, segment)
	if err != nil || !ok {
		return 0, false, err
	}
	cal, err := h.getCalendar(ctx, calendarID)
	if err != nil {
		return 0, false, err
	}
	return cal.UserID, true, nil
}

// addressBookOwner is calendarOwner for address books.
func (h *DavServer) addressBookOwner(ctx context.Context, user *store.User, segment string) (ownerID int64, found bool, err error) {
	if h.store == nil || h.store.AddressBooks == nil {
		return 0, false, nil
	}
	bookID, ok, err := h.resolveAddressBookID(ctx, user, segment)
	if err != nil || !ok {
		return 0, false, err
	}
	book, err := h.getAddressBook(ctx, bookID)
	if err != nil {
		return 0, false, err
	}
	return book.UserID, true, nil
}
