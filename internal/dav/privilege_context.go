package dav

import (
	"context"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// privilegeDomain is what differs between calendar and address-book privilege
// decisions.
type privilegeDomain struct {
	collectionPath   func(decisionPath string) string // calendarCollectionPath | addressBookCollectionPath
	names            []string                         // privileges an any-privilege probe tries
	applicableDenies bool                             // an entry naming the requester that decides nothing denies
}

var calendarDomain = privilegeDomain{collectionPath: calendarCollectionPath, names: acl.CalendarPrivilegeNames, applicableDenies: true}

// addressBookDomain has no applicable-principal fallback: a non-owner with no
// applicable decision is simply not allowed.
var addressBookDomain = privilegeDomain{collectionPath: addressBookCollectionPath, names: addressBookPrivilegeNames}

// privilegeContext carries what a privilege decision depends on once the
// canonical path is resolved — ownership, the applicable principals, and the
// ACL entries for the resource and its collection — so callers evaluating
// several privileges (privilege sets, any-privilege probes) resolve the path
// and read the entries once instead of once per privilege.
type privilegeContext struct {
	domain               *privilegeDomain
	owner                bool
	principals           map[string]struct{}
	resourceEntries      []store.ACLEntry
	collectionEntries    []store.ACLEntry
	hasApplicable        bool // computed only when domain.applicableDenies
	collectionApplicable bool // likewise
}

func (h *DavServer) privilegeContextFor(ctx context.Context, domain *privilegeDomain, user *store.User, ownerID int64, cleanPath string) (*privilegeContext, error) {
	decisionPath, err := h.privilegeDecisionPath(ctx, user, cleanPath)
	if err != nil {
		return nil, err
	}
	return h.privilegeContextAt(ctx, domain, user, ownerID, decisionPath)
}

// privilegeContextAt is the privilege context of the resource at the
// canonical decisionPath, a collection owned by ownerID or one of its members.
func (h *DavServer) privilegeContextAt(ctx context.Context, domain *privilegeDomain, user *store.User, ownerID int64, decisionPath string) (*privilegeContext, error) {
	// A collection is never a principal resource, so DAV:self cannot resolve
	// here; its owner is the row's user, which costs nothing to name.
	pc := &privilegeContext{domain: domain, principals: acl.ApplicablePrincipalsFor(user, acl.ResourcePrincipals{
		OwnerHref: acl.PrincipalHref(ownerID),
	})}
	if user != nil && ownerID == user.ID {
		pc.owner = true
		return pc, nil
	}
	if h == nil || !h.hasACLStore() {
		return pc, nil
	}
	entries, err := h.aclEntriesForResource(ctx, decisionPath)
	if err != nil {
		return nil, err
	}
	pc.resourceEntries = entries
	if domain.applicableDenies {
		pc.hasApplicable = acl.HasApplicablePrincipal(entries, pc.principals)
	}
	if collectionPath := domain.collectionPath(decisionPath); collectionPath != decisionPath {
		entries, err := h.aclEntriesForResource(ctx, collectionPath)
		if err != nil {
			return nil, err
		}
		pc.collectionEntries = entries
		if domain.applicableDenies {
			pc.collectionApplicable = acl.HasApplicablePrincipal(entries, pc.principals)
		}
	}
	return pc, nil
}

func (h *DavServer) calendarPrivilegeContextFor(ctx context.Context, user *store.User, cal *store.Calendar, cleanPath string) (*privilegeContext, error) {
	if cal == nil {
		return nil, nil
	}
	return h.privilegeContextFor(ctx, &calendarDomain, user, cal.UserID, cleanPath)
}

// calendarPrivilegeContextAt is the privilege context of cal's resource at
// the canonical decisionPath: the calendar's own path or one of its members'.
func (h *DavServer) calendarPrivilegeContextAt(ctx context.Context, user *store.User, cal *store.Calendar, decisionPath string) (*privilegeContext, error) {
	if cal == nil {
		return nil, nil
	}
	return h.privilegeContextAt(ctx, &calendarDomain, user, cal.UserID, decisionPath)
}

func (h *DavServer) addressBookPrivilegeContextFor(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath string) (*privilegeContext, error) {
	if book == nil {
		return nil, nil
	}
	return h.privilegeContextFor(ctx, &addressBookDomain, user, book.UserID, cleanPath)
}

// addressBookPrivilegeContextAt is the privilege context of book's resource
// at the canonical decisionPath: the address book's own path or one of its
// members'.
func (h *DavServer) addressBookPrivilegeContextAt(ctx context.Context, user *store.User, book *store.AddressBook, decisionPath string) (*privilegeContext, error) {
	if book == nil {
		return nil, nil
	}
	return h.privilegeContextAt(ctx, &addressBookDomain, user, book.UserID, decisionPath)
}

// decision is what the entries decide of privilege: whether it is granted,
// and whether they decide it at all, object entries ahead of collection
// entries. The owner holds every privilege.
func (pc *privilegeContext) decision(privilege string) (granted, decided bool) {
	if pc.owner {
		return true, true
	}
	return acl.DecisionThroughLayers(pc.principals, privilege, pc.resourceEntries, pc.collectionEntries)
}

// decide evaluates one privilege against the resolved context: object entries
// win over collection entries, and where none decides it a calendar denies
// when some entry named an applicable principal without granting.
func (pc *privilegeContext) decide(privilege string) memberAccess {
	if pc == nil {
		return memberAccessUndecided
	}
	if access := accessFromDecision(pc.decision(privilege)); access != memberAccessUndecided {
		return access
	}
	if pc.domain.applicableDenies && (pc.hasApplicable || pc.collectionApplicable) {
		return memberAccessDenied
	}
	return memberAccessUndecided
}

// reports is whether current-user-privilege-set lists privilege, as
// acl.HeldThroughLayers decides it.
func (pc *privilegeContext) reports(privilege string) bool {
	if pc == nil {
		return false
	}
	return pc.owner || acl.HeldThroughLayers(pc.principals, privilege, pc.resourceEntries, pc.collectionEntries)
}

// decideAny is granted on the first of the domain's privileges granted,
// denied when none is granted and some is denied, and otherwise undecided.
func (pc *privilegeContext) decideAny() memberAccess {
	if pc == nil {
		return memberAccessUndecided
	}
	result := memberAccessUndecided
	for _, privilege := range pc.domain.names {
		switch pc.decide(privilege) {
		case memberAccessGranted:
			return memberAccessGranted
		case memberAccessDenied:
			result = memberAccessDenied
		}
	}
	return result
}

// removalHolding is what the context's principal holds of the domain's
// privileges, as acl.DecideRemoval reads it. An entry that names the
// principal but decides none of them, such as a grant of DAV:write-acl alone,
// refuses nothing, as it refuses nothing on an address book. The privileges
// stored resolves count only where the entries decide none.
func (pc *privilegeContext) removalHolding(stored *store.CalendarAccess) acl.Holding {
	if pc == nil {
		return acl.HoldsNothing
	}
	refused := false
	for _, privilege := range pc.domain.names {
		granted, decided := pc.decision(privilege)
		if granted {
			return acl.HoldsSome
		}
		refused = refused || decided
	}
	switch {
	case refused:
		return acl.HoldsDenied
	case stored != nil && stored.EffectivePrivileges().HasAny():
		return acl.HoldsSome
	default:
		return acl.HoldsNothing
	}
}

// currentUserPrivilegeSet is the DAV:current-user-privilege-set the context
// reports.
func (pc *privilegeContext) currentUserPrivilegeSet() *currentUserPrivilegeSet {
	return currentUserPrivilegeSetWhere(pc.reports)
}

// requireAnyPrivilege is nil when pc grants any of its domain's privileges.
func requireAnyPrivilege(pc *privilegeContext, err error) error {
	return requirePrivilegeDecision(pc.decideAny(), err)
}
