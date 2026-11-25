package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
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
	canonicalPath, err := h.canonicalDAVPath(r.Context(), user, cleanPath)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if errors.Is(err, errAmbiguousAddressBook) || errors.Is(err, errAmbiguousCalendar) {
			http.Error(w, "ambiguous path", http.StatusConflict)
			return
		}
		writeServerFailure(w, err, "failed to resolve path")
		return
	}
	if isProtectedVirtualDAVRoot(canonicalPath) {
		writeDAVError(w, http.StatusForbidden, "no-protected-ace-conflict")
		return
	}
	expected, err := h.aclResourceExpectation(r.Context(), user, cleanPath)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
		} else {
			writeServerFailure(w, err, "failed to resolve resource")
		}
		return
	}

	allowed, err := h.checkACLPrivilege(r.Context(), user, requestPathForCanonical(canonicalPath), "write-acl")
	if err != nil {
		writeServerFailure(w, err, "failed to evaluate ACL")
		return
	}
	if !allowed {
		refusal := requirePrivilegeAt(errPrivilegeNotGranted, canonicalPath, "write-acl")
		if expected.ResourceState != nil {
			refusal = h.existingObjectWriteRefusal(r.Context(), user, cleanPath, refusal, func() error {
				return requirePrivilegeAt(store.ErrNotFound, cleanPath, "write-acl")
			})
		} else if readable, err := h.canReadACLTarget(r.Context(), user, cleanPath, expected); err != nil {
			writeServerFailure(w, err, "failed to evaluate ACL")
			return
		} else if !readable {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		_ = writePrivilegeRequirementError(w, refusal)
		return
	}
	if !h.requireLock(w, r, cleanPath, "resource is locked") {
		return
	}
	if !h.requireRequestPreconditions(w, r) {
		return
	}

	body, err := readDAVBody(w, r, maxDAVBodyBytes)
	if err != nil {
		if errors.Is(err, errRequestTooLarge) {
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "failed to read body", http.StatusBadRequest)
		}
		return
	}

	var req aclRequest
	if err := safeUnmarshalXML(body, &req); err != nil || modelledUnknown(req.Unknown) {
		http.Error(w, "invalid ACL request", http.StatusBadRequest)
		return
	}

	ownerPrincipal, err := h.ownerPrincipalForPath(r.Context(), user, canonicalPath)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve resource owner")
		return
	}
	entries, fault, err := h.aclRequestEntries(r, req, canonicalPath, ownerPrincipal)
	if err != nil {
		writeServerFailure(w, err, "failed to resolve principal")
		return
	}
	if fault != nil {
		fault.write(w)
		return
	}

	lockPreconditions, ok := h.writeLockPreconditions(w, r, cleanPath)
	if !ok {
		return
	}
	if err := h.store.SetACLAndState(r.Context(), canonicalPath, entries, expected, lockPreconditions); err != nil {
		if errors.Is(err, store.ErrLockConflict) {
			http.Error(w, "resource is locked", http.StatusLocked)
			return
		}
		if errors.Is(err, store.ErrResourceStateChanged) || errors.Is(err, store.ErrNotFound) {
			http.Error(w, "resource state changed", http.StatusPreconditionFailed)
			return
		}
		writeServerFailure(w, err, "failed to set ACL")
		return
	}
	invalidateDAVRequestState(r.Context())

	w.WriteHeader(http.StatusOK)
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

// aclRequestEntries turns the ACEs of an ACL request on canonicalPath into the
// entries that replace its ACL, in ACE order, or the fault that refuses the
// whole request: an ACL either applies entirely or not at all.
func (h *DavServer) aclRequestEntries(r *http.Request, req aclRequest, canonicalPath, ownerPrincipal string) ([]store.ACLEntry, *aclFault, error) {
	var entries []store.ACLEntry
	for acePosition, a := range req.ACE {
		if err := validateACE(a); err != nil {
			return nil, errInvalidACLRequest, nil
		}
		if len(a.Protected) != 0 {
			unchanged, err := h.isUnchangedProtectedOwnerACE(r, a, ownerPrincipal)
			if err != nil || !unchanged {
				return nil, aclCondition("no-protected-ace-conflict"), err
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
		principalHref, condition, err := h.resolveACLPrincipal(r, a.Principal[0])
		if err != nil || condition != "" {
			return nil, aclCondition(condition), err
		}
		if len(a.Deny) != 0 && aclPrincipalMatchesProtectedOwner(principalHref, ownerPrincipal, canonicalPath) {
			return nil, aclCondition("no-protected-ace-conflict"), nil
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
			return nil, aclCondition("allowed-principal"), nil
		}
		for _, name := range names {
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
func (h *DavServer) isUnchangedProtectedOwnerACE(r *http.Request, a ace, ownerPrincipal string) (bool, error) {
	if ownerPrincipal == "" || len(a.Principal) != 1 || len(a.Principal[0].Href) != 1 || len(a.Grant) != 1 || len(a.Inherited) != 0 {
		return false, nil
	}
	names, fault := aceRequestPrivilegeNames(a.Grant[0].Privileges)
	if fault != nil || !slices.Equal(names, []string{"all"}) {
		return false, nil
	}
	principalHref, condition, err := h.resolveACLPrincipalHref(r, a.Principal[0].Href[0])
	if err != nil || condition != "" {
		return false, err
	}
	return acl.NormalizePrincipalHref(principalHref) == acl.NormalizePrincipalHref(ownerPrincipal), nil
}

func (h *DavServer) aclResourceExpectation(ctx context.Context, user *store.User, cleanPath string) (store.ACLResourceExpectation, error) {
	target := parsedDAVTarget(ctx, cleanPath)
	if !target.Valid || target.CollectionSegment == "" {
		return store.ACLResourceExpectation{}, nil
	}
	switch target.Domain {
	case davPathCalendar:
		calendarID, ok, err := h.resolveCalendarID(ctx, user, target.CollectionSegment)
		if err != nil {
			return store.ACLResourceExpectation{}, err
		}
		if !ok || calendarID == birthdayCalendarID {
			return store.ACLResourceExpectation{}, store.ErrNotFound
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
		expected := store.ACLResourceExpectation{CollectionKind: "calendar", CollectionID: calendarID, ACL: guard}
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
	case davPathAddressBook:
		addressBookID, ok, err := h.resolveAddressBookID(ctx, user, target.CollectionSegment)
		if err != nil {
			return store.ACLResourceExpectation{}, err
		}
		if !ok {
			return store.ACLResourceExpectation{}, store.ErrNotFound
		}
		if _, err := h.getAddressBook(ctx, addressBookID); err != nil {
			return store.ACLResourceExpectation{}, err
		}
		guard, err := h.aclGuard(ctx, user, cleanPath)
		if err != nil {
			return store.ACLResourceExpectation{}, err
		}
		expected := store.ACLResourceExpectation{CollectionKind: "addressbook", CollectionID: addressBookID, ACL: guard}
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
	default:
		return store.ACLResourceExpectation{}, nil
	}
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
	case expected.CollectionKind == "calendar":
		_, err = h.loadCalendarWithPrivilege(ctx, user, expected.CollectionID, cleanPath, "read")
	case expected.CollectionKind == "addressbook":
		_, err = h.loadAddressBookWithPrivilege(ctx, user, expected.CollectionID, cleanPath, "read")
	}
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, store.ErrNotFound), errors.Is(err, errForbidden):
		return false, nil
	default:
		return false, err
	}
}

// validateACE checks an ACE against the RFC 3744 section 5.5 content model.
// Elements of other namespaces were set aside when the ACE was decoded and are
// ignored here, as RFC 3744 section 10 and RFC 4918 section 17 have a
// recipient ignore elements it does not know; the report grammars treat them
// the same way. An undefined element in a namespace the model covers is
// malformed.
func validateACE(a ace) error {
	if modelledUnknown(a.Unknown) || len(a.Principal)+len(a.Invert) != 1 {
		return fmt.Errorf("expected exactly one principal")
	}
	if len(a.Principal) == 1 {
		if err := validateACEPrincipal(a.Principal[0]); err != nil {
			return err
		}
	}
	if len(a.Invert) == 1 {
		invert := a.Invert[0]
		if len(invert.Principal) != 1 || modelledUnknown(invert.Unknown) {
			return fmt.Errorf("invert must contain exactly one principal")
		}
		if err := validateACEPrincipal(invert.Principal[0]); err != nil {
			return err
		}
	}
	if (len(a.Grant) == 1) == (len(a.Deny) == 1) || len(a.Grant) > 1 || len(a.Deny) > 1 {
		return fmt.Errorf("expected exactly one of grant or deny")
	}
	if len(a.Grant) == 1 && (len(a.Grant[0].Privileges) == 0 || modelledUnknown(a.Grant[0].Unknown)) {
		return fmt.Errorf("grant must contain at least one privilege")
	}
	if len(a.Deny) == 1 && (len(a.Deny[0].Privileges) == 0 || modelledUnknown(a.Deny[0].Unknown)) {
		return fmt.Errorf("deny must contain at least one privilege")
	}
	if len(a.Protected) > 1 || len(a.Inherited) > 1 {
		return fmt.Errorf("duplicate ACE metadata")
	}
	if len(a.Inherited) == 1 && (len(a.Inherited[0].Href) != 1 || modelledUnknown(a.Inherited[0].Unknown)) {
		return fmt.Errorf("inherited must contain exactly one href")
	}
	sequence := slices.DeleteFunc(slices.Clone(a.Sequence), func(name xml.Name) bool { return !modelledNamespace(name.Space) })
	if len(sequence) < 2 || (sequence[0] != davQName("principal") && sequence[0] != davQName("invert")) ||
		(sequence[1] != davQName("grant") && sequence[1] != davQName("deny")) {
		return fmt.Errorf("invalid ACE child order")
	}
	next := 2
	if next < len(sequence) && sequence[next] == davQName("protected") {
		next++
	}
	if next < len(sequence) && sequence[next] == davQName("inherited") {
		next++
	}
	if next != len(sequence) {
		return fmt.Errorf("invalid ACE child order")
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
		return fmt.Errorf("unsupported principal element")
	}
	count := len(principal.Href) + len(principal.All) + len(principal.Authenticated) + len(principal.Unauthenticated) + len(principal.Property) + len(principal.Self)
	if count != 1 {
		return fmt.Errorf("expected exactly one principal form")
	}
	if len(principal.Property) == 1 {
		property := principal.Property[0]
		if len(property.Owner)+len(property.Group)+len(property.Unknown) != 1 {
			return fmt.Errorf("a property principal names exactly one property")
		}
	}
	return nil
}

var errUnsupportedACEPrivilege = errors.New("unsupported ACE privilege")

func validateACEPrivilege(priv acePrivilege) error {
	count := 0
	for _, present := range []bool{
		priv.Read != nil,
		priv.Write != nil,
		priv.WriteContent != nil,
		priv.WriteProperties != nil,
		priv.ReadACL != nil,
		priv.ReadCurrentUserPrivilegeSet != nil,
		priv.WriteACL != nil,
		priv.Unlock != nil,
		priv.Bind != nil,
		priv.Unbind != nil,
		priv.ReadFreeBusy != nil,
		priv.All != nil,
	} {
		if present {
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
		return fmt.Errorf("expected exactly one privilege element")
	}
	return nil
}

func (h *DavServer) resolveACLPrincipal(r *http.Request, principal acePrincipal) (string, string, error) {
	switch {
	case len(principal.Href) != 0:
		return h.resolveACLPrincipalHref(r, principal.Href[0])
	case len(principal.All) != 0:
		return acl.PrincipalAll, "", nil
	case len(principal.Authenticated) != 0:
		return acl.PrincipalAuthenticated, "", nil
	case len(principal.Unauthenticated) != 0:
		// Every DAV request is authenticated, so an ACE naming the
		// unauthenticated principal could never apply (RFC 3744 section 8.1.1
		// gives this as its allowed-principal example).
		return "", "allowed-principal", nil
	case len(principal.Property) != 0 && len(principal.Property[0].Unknown) != 0:
		// Only DAV:owner and DAV:group are properties CalCard resolves to a
		// principal.
		return "", "allowed-principal", nil
	case len(principal.Property) != 0 && len(principal.Property[0].Owner) != 0:
		return acl.PrincipalPropertyOwner, "", nil
	case len(principal.Property) != 0 && len(principal.Property[0].Group) != 0:
		return acl.PrincipalPropertyGroup, "", nil
	case len(principal.Self) != 0:
		return acl.PrincipalSelf, "", nil
	default:
		return "", "", fmt.Errorf("unsupported principal")
	}
}

func (h *DavServer) resolveACLPrincipalHref(r *http.Request, raw string) (string, string, error) {
	u, ok := h.resolveLocalReference(raw, davHrefReferenceBase(r.URL.Path), r)
	if !ok || u.RawQuery != "" || u.ForceQuery {
		return "", "recognized-principal", nil
	}
	cleanPath := path.Clean(u.Path)
	if cleanPath == "." || !strings.HasPrefix(cleanPath, "/dav/principals/") {
		return "", "recognized-principal", nil
	}
	principalIDText := strings.TrimSuffix(strings.TrimPrefix(cleanPath, "/dav/principals/"), "/")
	if principalIDText == "" || strings.Contains(principalIDText, "/") {
		return "", "recognized-principal", nil
	}
	principalID, err := strconv.ParseInt(principalIDText, 10, 64)
	if err != nil || principalID <= 0 {
		return "", "recognized-principal", nil
	}
	if h != nil && h.store != nil && h.store.Users != nil {
		principal, err := h.store.Users.GetByID(r.Context(), principalID)
		if err != nil {
			return "", "", err
		}
		if principal == nil {
			return "", "recognized-principal", nil
		}
	}
	return acl.PrincipalHref(principalID), "", nil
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
	if priv.Read != nil {
		names = append(names, "read")
	}
	if priv.Write != nil {
		names = append(names, "write")
	}
	if priv.WriteContent != nil {
		names = append(names, "write-content")
	}
	if priv.WriteProperties != nil {
		names = append(names, "write-properties")
	}
	if priv.ReadACL != nil {
		names = append(names, "read-acl")
	}
	if priv.ReadCurrentUserPrivilegeSet != nil {
		names = append(names, "read-current-user-privilege-set")
	}
	if priv.WriteACL != nil {
		names = append(names, "write-acl")
	}
	if priv.Unlock != nil {
		names = append(names, "unlock")
	}
	if priv.Bind != nil {
		names = append(names, "bind")
	}
	if priv.Unbind != nil {
		names = append(names, "unbind")
	}
	if priv.ReadFreeBusy != nil {
		names = append(names, "read-free-busy")
	}
	if priv.All != nil {
		names = append(names, "all")
	}
	return names
}

// checkACLPrivilege reports whether user holds privilege on resourcePath. The
// owner holds every privilege; otherwise the resource's own ACL decides each
// privilege ahead of its collection's, an aggregate part by part.
func (h *DavServer) checkACLPrivilege(ctx context.Context, user *store.User, resourcePath, privilege string) (bool, error) {
	if h == nil || h.store == nil || h.store.ACLEntries == nil {
		return true, nil
	}
	if canonicalPath, err := h.canonicalDAVPath(ctx, user, resourcePath); err == nil && canonicalPath != "" {
		resourcePath = canonicalPath
	} else if err != nil {
		return false, err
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
	var all []store.ACLEntry
	for _, decisionPath := range paths {
		entries, err := h.aclEntriesForResource(ctx, decisionPath)
		if err != nil {
			return false, err
		}
		layers = append(layers, entries)
		all = append(all, entries...)
	}
	if len(all) == 0 {
		return false, nil
	}
	applicablePrincipals, err := h.applicablePrincipalsForPath(ctx, user, resourcePath, all)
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
func (h *DavServer) applicablePrincipalsForPath(ctx context.Context, user *store.User, resourcePath string, entries []store.ACLEntry) (map[string]struct{}, error) {
	if !acl.NeedsResourcePrincipals(entries) {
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
	cleanPath := cleanDAVPath(resourcePath)
	if !strings.HasPrefix(cleanPath, "/dav/principals/") {
		return ""
	}
	segments := strings.Split(strings.Trim(strings.TrimPrefix(cleanPath, "/dav/principals"), "/"), "/")
	if len(segments) != 1 {
		return ""
	}
	id, err := strconv.ParseInt(segments[0], 10, 64)
	if err != nil || id <= 0 {
		return ""
	}
	return acl.PrincipalHref(id)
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
	case strings.HasPrefix(resourcePath, "/dav/calendars/"):
		collectionPath = calendarCollectionPath(resourcePath)
	case strings.HasPrefix(resourcePath, "/dav/addressbooks/"):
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
	if h == nil || h.store == nil || h.store.ACLEntries == nil {
		return nil, nil
	}
	canonicalPaths := make([]string, 0, len(resourcePaths))
	ownsAll := true
	for _, resourcePath := range resourcePaths {
		canonicalPath, err := h.canonicalDAVPath(ctx, user, resourcePath)
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errAmbiguousCalendar) || errors.Is(err, errAmbiguousAddressBook) {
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

func isProtectedVirtualDAVRoot(resourcePath string) bool {
	switch cleanDAVPath(resourcePath) {
	case "/dav", "/dav/calendars", "/dav/addressbooks", "/dav/principals":
		return true
	default:
		return false
	}
}

// isResourceOwner reports whether user owns the resource at resourcePath. A
// collection that is missing or ambiguous has no owner to match; any other
// failure to read it is returned, since an outage must not read as a refusal.
func (h *DavServer) isResourceOwner(ctx context.Context, user *store.User, resourcePath string) (bool, error) {
	if h == nil || h.store == nil || user == nil {
		return false, nil
	}
	cleanPath := path.Clean(resourcePath)
	if cleanPath == "/dav" || cleanPath == "/dav/calendars" || cleanPath == "/dav/addressbooks" || cleanPath == "/dav/principals" {
		return true, nil
	}

	if strings.HasPrefix(cleanPath, "/dav/calendars/") {
		trimmed := strings.Trim(strings.TrimPrefix(cleanPath, "/dav/calendars/"), "/")
		if trimmed == "" {
			return false, nil
		}
		segment := strings.Split(trimmed, "/")[0]
		calID, ok, err := h.resolveCalendarID(ctx, user, segment)
		if err != nil || !ok {
			return false, collectionLookupFailure(err)
		}
		cal, err := h.getCalendar(ctx, calID)
		if err != nil {
			return false, collectionLookupFailure(err)
		}
		return cal.UserID == user.ID, nil
	}

	if strings.HasPrefix(cleanPath, "/dav/addressbooks/") {
		trimmed := strings.Trim(strings.TrimPrefix(cleanPath, "/dav/addressbooks/"), "/")
		if trimmed == "" {
			return false, nil
		}
		segment := strings.Split(trimmed, "/")[0]
		bookID, ok, err := h.resolveAddressBookID(ctx, user, segment)
		if err != nil || !ok {
			return false, collectionLookupFailure(err)
		}
		book, err := h.getAddressBook(ctx, bookID)
		if err != nil {
			return false, collectionLookupFailure(err)
		}
		return book.UserID == user.ID, nil
	}

	if strings.HasPrefix(cleanPath, "/dav/principals/") {
		trimmed := strings.Trim(strings.TrimPrefix(cleanPath, "/dav/principals/"), "/")
		if trimmed == "" {
			return false, nil
		}
		segment := strings.Split(trimmed, "/")[0]
		principalID, err := strconv.ParseInt(segment, 10, 64)
		if err != nil {
			return false, nil
		}
		return principalID == user.ID, nil
	}

	return false, nil
}

// collectionLookupFailure is what a lookup that resolved a collection only to
// inspect it returns for err: nothing for a collection that is missing or
// ambiguous, which the request answers on its own, and err for any other
// failure, so a store outage is not mistaken for an absent collection.
func collectionLookupFailure(err error) error {
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, errAmbiguousCalendar) || errors.Is(err, errAmbiguousAddressBook) {
		return nil
	}
	return err
}

// PROPFIND ACL property helpers

func defaultSupportedPrivilegeSet() *supportedPrivilegeSetProp {
	return &supportedPrivilegeSetProp{
		SupportedPrivileges: []supportedPrivilege{
			{
				Privilege:   supportedPrivilegeType{All: &struct{}{}},
				Description: aclPrivilegeDescription("All privileges"),
				SubPrivs: []supportedPrivilege{
					{
						Privilege:   supportedPrivilegeType{Read: &struct{}{}},
						Description: aclPrivilegeDescription("Read access"),
						SubPrivs: []supportedPrivilege{
							{Privilege: supportedPrivilegeType{ReadFreeBusy: &struct{}{}}, Description: aclPrivilegeDescription("Read free-busy data")},
							{Privilege: supportedPrivilegeType{ReadCurrentUserPrivilegeSet: &struct{}{}}, Description: aclPrivilegeDescription("Read current user privilege set")},
						},
					},
					{
						Privilege:   supportedPrivilegeType{Write: &struct{}{}},
						Description: aclPrivilegeDescription("Write access"),
						SubPrivs: []supportedPrivilege{
							{Privilege: supportedPrivilegeType{WriteContent: &struct{}{}}, Description: aclPrivilegeDescription("Write resource content")},
							{Privilege: supportedPrivilegeType{WriteProperties: &struct{}{}}, Description: aclPrivilegeDescription("Write properties")},
							{Privilege: supportedPrivilegeType{Bind: &struct{}{}}, Description: aclPrivilegeDescription("Create child resources")},
							{Privilege: supportedPrivilegeType{Unbind: &struct{}{}}, Description: aclPrivilegeDescription("Delete child resources")},
						},
					},
					{Privilege: supportedPrivilegeType{ReadACL: &struct{}{}}, Description: aclPrivilegeDescription("Read ACL")},
					{
						Privilege:   supportedPrivilegeType{WriteACL: &struct{}{}},
						Description: aclPrivilegeDescription("Write ACL"),
					},
					{Privilege: supportedPrivilegeType{Unlock: &struct{}{}}, Description: aclPrivilegeDescription("Remove write locks")},
				},
			},
		},
	}
}

func aclPrivilegeDescription(value string) langString {
	return langString{Value: value, Lang: "en"}
}

func buildACLPropFromEntries(entries []store.ACLEntry) *aclProp {
	if len(entries) == 0 {
		return &aclProp{}
	}

	var aces []aceResp
	currentPosition := -1
	var currentPrincipal string
	var currentGrant bool
	for _, entry := range entries {
		privilege := privilegeNameToResp(entry.Privilege)
		normalizedPrincipal := acl.NormalizePrincipalHref(entry.PrincipalHref)
		if len(aces) == 0 || entry.Position != currentPosition || normalizedPrincipal != currentPrincipal || entry.IsGrant != currentGrant {
			ace := aceResp{Principal: principalRespFromStored(entry.PrincipalHref)}
			if entry.IsGrant {
				ace.Grant = &aceGrantResp{}
			} else {
				ace.Deny = &aceDenyResp{}
			}
			aces = append(aces, ace)
			currentPrincipal = normalizedPrincipal
			currentGrant = entry.IsGrant
			currentPosition = entry.Position
		}
		last := &aces[len(aces)-1]
		if entry.IsGrant {
			last.Grant.Privileges = append(last.Grant.Privileges, privilege)
		} else {
			last.Deny.Privileges = append(last.Deny.Privileges, privilege)
		}
	}

	return &aclProp{ACE: aces}
}

// protectedOwnerACEForPath reports the ACE an owner holds on a resource. That
// is DAV:all everywhere except the generated birthday collection, which is
// read-only for everyone including its owner, so DAV:acl and
// DAV:current-user-privilege-set agree about it.
func protectedOwnerACEForPath(ctx context.Context, resourcePath, ownerHref string) aceResp {
	names := []string{"all"}
	if isBirthdayCalendarPath(ctx, resourcePath) {
		names = birthdayCalendarPrivilegeNames
	}
	privileges := make([]acePrivilegeResp, 0, len(names))
	for _, name := range names {
		privileges = append(privileges, privilegeNameToResp(name))
	}
	return aceResp{
		Principal: acePrincipalResp{Href: ownerHref},
		Grant:     &aceGrantResp{Privileges: privileges},
		Protected: &struct{}{},
	}
}

func principalRespFromStored(principal string) acePrincipalResp {
	switch acl.NormalizePrincipalHref(principal) {
	case acl.PrincipalAll:
		return acePrincipalResp{All: &struct{}{}}
	case acl.PrincipalAuthenticated:
		return acePrincipalResp{Authenticated: &struct{}{}}
	case acl.PrincipalUnauthenticated:
		return acePrincipalResp{Unauthenticated: &struct{}{}}
	case acl.PrincipalPropertyOwner:
		return acePrincipalResp{Property: &acePrincipalPropertyResp{Owner: &struct{}{}}}
	case acl.PrincipalPropertyGroup:
		return acePrincipalResp{Property: &acePrincipalPropertyResp{Group: &struct{}{}}}
	case acl.PrincipalSelf:
		return acePrincipalResp{Self: &struct{}{}}
	default:
		return acePrincipalResp{Href: principal}
	}
}

func privilegeNameToResp(name string) acePrivilegeResp {
	var p acePrivilegeResp
	switch name {
	case "read":
		p.Read = &struct{}{}
	case "write":
		p.Write = &struct{}{}
	case "write-content":
		p.WriteContent = &struct{}{}
	case "write-properties":
		p.WriteProperties = &struct{}{}
	case "read-acl":
		p.ReadACL = &struct{}{}
	case "read-current-user-privilege-set":
		p.ReadCurrentUserPrivilegeSet = &struct{}{}
	case "write-acl":
		p.WriteACL = &struct{}{}
	case "unlock":
		p.Unlock = &struct{}{}
	case "bind":
		p.Bind = &struct{}{}
	case "unbind":
		p.Unbind = &struct{}{}
	case "read-free-busy":
		p.ReadFreeBusy = &struct{}{}
	case "all":
		p.All = &struct{}{}
	}
	return p
}
