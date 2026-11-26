package dav

import (
	"context"
	"errors"
	"strings"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

func calendarCollectionPath(cleanPath string) string {
	return collectionPathForPrefix(cleanPath, calendarPrefix)
}

func (h *DavServer) getCalendar(ctx context.Context, id int64) (*store.Calendar, error) {
	if h == nil || h.store == nil || h.store.Calendars == nil {
		return nil, store.ErrNotFound
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		if calendar, ok := state.calendar(id); ok {
			return calendar, nil
		}
	}
	cal, err := h.store.Calendars.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if cal == nil {
		return nil, store.ErrNotFound
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		state.putCalendar(cal)
	}
	return cal, nil
}

func (h *DavServer) accessibleCalendars(ctx context.Context, user *store.User) ([]store.CalendarAccess, error) {
	if h == nil || h.store == nil || h.store.Calendars == nil || user == nil {
		return nil, nil
	}

	calendars, err := h.store.Calendars.ListAccessible(ctx, user.ID)
	if err != nil {
		return nil, err
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		for i := range calendars {
			state.putCalendar(&calendars[i].Calendar)
		}
	}
	return calendars, nil
}

// calendarPrivilegeNames is every privilege a calendar access decision can
// resolve, in DAV:acl document order.
var calendarPrivilegeNames = acl.CalendarPrivilegeNames

var calendarCurrentPrivilegeNames = []string{
	"all", "read", "read-free-busy", "read-acl", "read-current-user-privilege-set",
	"write", "write-content", "write-properties", "bind", "unbind", "write-acl", "unlock",
}

// calendarPrivilegeContext carries what a calendar privilege decision depends
// on once the canonical path is resolved — ownership, the applicable
// principals, and the ACL entries for the resource and its collection — so
// callers evaluating several privileges (privilege sets, any-privilege probes)
// resolve the path and read the entries once instead of once per privilege.
type calendarPrivilegeContext struct {
	owner                bool
	principals           map[string]struct{}
	resourceEntries      []store.ACLEntry
	collectionEntries    []store.ACLEntry
	sameCollection       bool
	hasApplicable        bool
	collectionApplicable bool
}

func (h *DavServer) calendarPrivilegeContextFor(ctx context.Context, user *store.User, cal *store.Calendar, cleanPath string) (*calendarPrivilegeContext, error) {
	if cal == nil {
		return nil, nil
	}
	decisionPath, err := h.privilegeDecisionPath(ctx, user, cleanPath)
	if err != nil {
		return nil, err
	}
	return h.calendarPrivilegeContextAt(ctx, user, cal, decisionPath)
}

// calendarPrivilegeContextAt is the privilege context of cal's resource at
// the canonical decisionPath: the calendar's own path or one of its members'.
func (h *DavServer) calendarPrivilegeContextAt(ctx context.Context, user *store.User, cal *store.Calendar, decisionPath string) (*calendarPrivilegeContext, error) {
	if cal == nil {
		return nil, nil
	}
	// A calendar is never a principal resource, so DAV:self cannot resolve here;
	// its owner is the row's user, which costs nothing to name.
	pc := &calendarPrivilegeContext{principals: acl.ApplicablePrincipalsFor(user, acl.ResourcePrincipals{
		OwnerHref: acl.PrincipalHref(cal.UserID),
	})}
	if user != nil && cal.UserID == user.ID {
		pc.owner = true
		return pc, nil
	}

	hasACLStore := h != nil && h.store != nil && h.store.ACLEntries != nil
	if hasACLStore {
		entries, err := h.aclEntriesForResource(ctx, decisionPath)
		if err != nil {
			return nil, err
		}
		pc.resourceEntries = entries
		pc.hasApplicable = acl.HasApplicablePrincipal(entries, pc.principals)
	}

	collectionPath := calendarCollectionPath(decisionPath)
	pc.sameCollection = collectionPath == decisionPath
	if !pc.sameCollection && hasACLStore {
		entries, err := h.aclEntriesForResource(ctx, collectionPath)
		if err != nil {
			return nil, err
		}
		pc.collectionEntries = entries
		pc.collectionApplicable = acl.HasApplicablePrincipal(entries, pc.principals)
	}
	return pc, nil
}

// decide evaluates one privilege against the resolved context. The second
// result reports an applicable deny: object entries win over collection
// entries, and with no applicable decision the caller's fallback sees denied
// only when some entry named an applicable principal without granting.
func (pc *calendarPrivilegeContext) decide(privilege string) (allowed, denied bool) {
	if granted, decided := pc.decision(privilege); decided {
		return granted, !granted
	}
	return false, pc.hasApplicable || pc.collectionApplicable
}

// decision is what the entries decide of privilege: whether it is granted,
// and whether they decide it at all, object entries ahead of collection
// entries. The owner holds every privilege.
func (pc *calendarPrivilegeContext) decision(privilege string) (granted, decided bool) {
	if pc.owner {
		return true, true
	}
	return acl.DecisionThroughLayers(pc.principals, privilege, pc.resourceEntries, pc.collectionEntries)
}

// reports is whether current-user-privilege-set lists privilege, as
// acl.HeldThroughLayers decides it.
func (pc *calendarPrivilegeContext) reports(privilege string) bool {
	return pc.owner || acl.HeldThroughLayers(pc.principals, privilege, pc.resourceEntries, pc.collectionEntries)
}

// removalHolding is what the context's principal holds of
// calendarPrivilegeNames, as acl.DecideRemoval reads it. An entry that names
// the principal but decides none of them, such as a grant of DAV:write-acl
// alone, refuses nothing, as it refuses nothing on an address book. The
// privileges stored resolves count only where the entries decide none.
func (pc *calendarPrivilegeContext) removalHolding(stored *store.CalendarAccess) acl.Holding {
	refused := false
	for _, privilege := range calendarPrivilegeNames {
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

// calendarRemovalHolding is what user holds at decisionPath, a member of
// calendarID or the calendar itself, for a removal from it, with the calendar
// it read, nil when there is none.
func (h *DavServer) calendarRemovalHolding(ctx context.Context, user *store.User, calendarID int64, decisionPath string) (acl.Holding, *store.Calendar, error) {
	stored, err := h.storedCalendarAccess(ctx, user, calendarID)
	if err != nil {
		return acl.HoldsNothing, nil, err
	}
	cal, err := h.getCalendar(ctx, calendarID)
	switch {
	case errors.Is(err, store.ErrNotFound) && stored != nil:
		cal = &stored.Calendar
	case errors.Is(err, store.ErrNotFound):
		return acl.HoldsNothing, nil, nil
	case err != nil:
		return acl.HoldsNothing, nil, err
	}
	pc, err := h.calendarPrivilegeContextFor(ctx, user, cal, decisionPath)
	if err != nil {
		return acl.HoldsNothing, nil, err
	}
	return pc.removalHolding(stored), cal, nil
}

func (h *DavServer) calendarPrivilegeDecision(ctx context.Context, user *store.User, cal *store.Calendar, cleanPath, privilege string) (bool, bool, error) {
	pc, err := h.calendarPrivilegeContextFor(ctx, user, cal, cleanPath)
	if err != nil || pc == nil {
		return false, false, err
	}
	allowed, denied := pc.decide(privilege)
	return allowed, denied, nil
}

func (h *DavServer) requireCalendarPrivilege(ctx context.Context, user *store.User, cal *store.Calendar, cleanPath, privilege string) error {
	return requirePrivilegeDecision(h.calendarPrivilegeDecision(ctx, user, cal, cleanPath, privilege))
}

// requireCalendarPrivilegeAt is requireCalendarPrivilege at the canonical
// decisionPath.
func (h *DavServer) requireCalendarPrivilegeAt(ctx context.Context, user *store.User, cal *store.Calendar, decisionPath, privilege string) error {
	pc, err := h.calendarPrivilegeContextAt(ctx, user, cal, decisionPath)
	if err != nil || pc == nil {
		return requirePrivilegeDecision(false, false, err)
	}
	allowed, denied := pc.decide(privilege)
	return requirePrivilegeDecision(allowed, denied, nil)
}

func setCalendarPrivilege(privileges *store.CalendarPrivileges, name string) {
	switch name {
	case "read":
		privileges.Read = true
	case "read-free-busy":
		privileges.ReadFreeBusy = true
	case "write":
		privileges.Write = true
	case "write-content":
		privileges.WriteContent = true
	case "write-properties":
		privileges.WriteProperties = true
	case "bind":
		privileges.Bind = true
	case "unbind":
		privileges.Unbind = true
	}
}

func (h *DavServer) calendarAccessForPath(ctx context.Context, user *store.User, cal *store.Calendar, cleanPath string) (*store.CalendarAccess, error) {
	pc, err := h.calendarPrivilegeContextFor(ctx, user, cal, cleanPath)
	if err != nil {
		return nil, err
	}
	return calendarAccessFromContext(user, cal, pc), nil
}

// calendarAccessFromContext is user's access to cal as pc, the privilege
// context of one of its resources, decides it.
func calendarAccessFromContext(user *store.User, cal *store.Calendar, pc *calendarPrivilegeContext) *store.CalendarAccess {
	privileges := store.CalendarPrivileges{}
	if pc != nil {
		for _, name := range calendarPrivilegeNames {
			if allowed, _ := pc.decide(name); allowed {
				setCalendarPrivilege(&privileges, name)
			}
		}
	}
	privileges = privileges.Normalized()

	return &store.CalendarAccess{
		Calendar:           *cal,
		Shared:             user == nil || cal.UserID != user.ID,
		Editor:             privileges.AllowsEventEditing(),
		Privileges:         privileges,
		PrivilegesResolved: true,
	}
}

// storedCalendarAccess returns the store's resolution of user's access to
// calendar id. It depends on neither the path nor the privilege being decided,
// so a request reads it once however many members it decides.
func (h *DavServer) storedCalendarAccess(ctx context.Context, user *store.User, id int64) (*store.CalendarAccess, error) {
	if user == nil || h == nil || h.store == nil || h.store.Calendars == nil {
		return nil, nil
	}
	state := davRequestStateFromContext(ctx)
	key := calendarAccessKey{calendarID: id, userID: user.ID}
	if access, ok := state.memoizedCalendarAccess(key); ok {
		return access, nil
	}
	access, err := h.store.Calendars.GetAccessible(ctx, id, user.ID)
	if err != nil {
		return nil, err
	}
	state.memoizeCalendarAccess(key, access)
	return access, nil
}

func (h *DavServer) loadCalendarWithPrivilege(ctx context.Context, user *store.User, id int64, cleanPath, privilege string) (*store.CalendarAccess, error) {
	legacy, cal, err := h.calendarForPrivilegeDecision(ctx, user, id)
	if err != nil {
		return nil, err
	}
	decisionPath, err := h.privilegeDecisionPath(ctx, user, cleanPath)
	if err != nil {
		return nil, err
	}
	return h.calendarAccessAt(ctx, user, legacy, cal, decisionPath, privilege)
}

// calendarForPrivilegeDecision reads calendar id and user's stored access to
// it, the calendar a stored share names when its row cannot be read alone.
func (h *DavServer) calendarForPrivilegeDecision(ctx context.Context, user *store.User, id int64) (*store.CalendarAccess, *store.Calendar, error) {
	legacy, err := h.storedCalendarAccess(ctx, user, id)
	if err != nil {
		return nil, nil, err
	}
	cal, err := h.getCalendar(ctx, id)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) || legacy == nil {
			return nil, nil, err
		}
		cal = &legacy.Calendar
	}
	return legacy, cal, nil
}

// calendarAccessAt is user's access to cal, refused unless privilege is held
// at the canonical decisionPath or, where the ACL decides nothing, by the
// stored share legacy.
func (h *DavServer) calendarAccessAt(ctx context.Context, user *store.User, legacy *store.CalendarAccess, cal *store.Calendar, decisionPath, privilege string) (*store.CalendarAccess, error) {
	pc, err := h.calendarPrivilegeContextAt(ctx, user, cal, decisionPath)
	if err != nil {
		return nil, err
	}
	allowed, denied := false, false
	if pc != nil {
		allowed, denied = pc.decide(privilege)
	}
	if err := requirePrivilegeDecision(allowed, denied, nil); err != nil {
		if !errors.Is(err, store.ErrNotFound) || legacy == nil || !legacy.EffectivePrivileges().Allows(privilege) {
			return nil, err
		}
	}
	access := calendarAccessFromContext(user, cal, pc)
	mergeCalendarAccessWithLegacy(access, legacy)
	return access, nil
}

func (h *DavServer) canAccessCalendarObject(ctx context.Context, user *store.User, cal *store.CalendarAccess, resourceName, privilege string) (bool, error) {
	if cal == nil {
		return false, nil
	}
	decisionPath, err := memberDecisionPath(calendarPrefix, cal.ID, resourceName)
	if err != nil {
		return false, nil
	}
	if err := h.requireCalendarPrivilegeAt(ctx, user, &cal.Calendar, decisionPath, privilege); err != nil {
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// loadCalendarForObjectRead loads calendar calendarID for a read of its object
// resourceName, refusing it unless user may read both the calendar and the
// object, whose own ACL can deny what the calendar grants. Both are decided at
// the object's canonical path, built from calendarID and resourceName
// (memberDecisionPath) rather than from the Request-URI.
func (h *DavServer) loadCalendarForObjectRead(ctx context.Context, user *store.User, calendarID int64, resourceName string) (*store.CalendarAccess, error) {
	decisionPath, err := memberDecisionPath(calendarPrefix, calendarID, resourceName)
	if err != nil {
		return nil, err
	}
	legacy, calendar, err := h.calendarForPrivilegeDecision(ctx, user, calendarID)
	if err != nil {
		return nil, err
	}
	cal, err := h.calendarAccessAt(ctx, user, legacy, calendar, decisionPath, "read")
	if err != nil {
		return nil, err
	}
	if err := h.requireCalendarPrivilegeAt(ctx, user, &cal.Calendar, decisionPath, "read"); err != nil {
		return nil, err
	}
	return cal, nil
}

func (h *DavServer) canReadCalendarObject(ctx context.Context, user *store.User, cal *store.CalendarAccess, resourceName string) (bool, error) {
	return h.canAccessCalendarObject(ctx, user, cal, resourceName, "read")
}

func (h *DavServer) prefetchCalendarACLEntries(ctx context.Context, user *store.User, calendarID int64, events []store.Event) (map[string][]store.ACLEntry, error) {
	collectionPath := calendarCollectionResourcePath(calendarID)
	relevantPaths := make([]string, 0, 1+len(events))
	relevantPaths = append(relevantPaths, collectionPath)
	for _, event := range events {
		relevantPaths = append(relevantPaths, objectStatePath(collectionPath, eventResourceName(event)))
	}
	return h.prefetchACLEntries(ctx, user, relevantPaths)
}

// filterCalendarEventsByPrivilege keeps the events user holds privilege on.
// An unaddressable member is held by no one (memberAccessUnaddressable).
func (h *DavServer) filterCalendarEventsByPrivilege(ctx context.Context, user *store.User, cal *store.CalendarAccess, events []store.Event, privilege string) ([]store.Event, error) {
	prefetchedACLEntries, err := h.prefetchCalendarACLEntries(ctx, user, cal.ID, events)
	if err != nil {
		return nil, err
	}
	decider := newBatchedObjectACLDecider(user, cal.UserID, calendarCollectionResourcePath(cal.ID), prefetchedACLEntries)
	visible := make([]store.Event, 0, len(events))
	for _, event := range events {
		if calendarPrivilegeDecisionWithDecider(cal, eventResourceName(event), privilege, decider) == memberAccessGranted {
			visible = append(visible, event)
		}
	}
	return visible, nil
}

func (h *DavServer) filterReadableCalendarEvents(ctx context.Context, user *store.User, cal *store.CalendarAccess, events []store.Event) ([]store.Event, error) {
	return h.filterCalendarEventsByPrivilege(ctx, user, cal, events, "read")
}

func (h *DavServer) loadCalendarWithAnyPrivilege(ctx context.Context, user *store.User, id int64, cleanPath string) (*store.CalendarAccess, error) {
	legacy, err := h.storedCalendarAccess(ctx, user, id)
	if err != nil {
		return nil, err
	}

	cal, err := h.getCalendar(ctx, id)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) || legacy == nil {
			return nil, err
		}
		cal = &legacy.Calendar
	}

	if err := h.requireAnyCalendarPrivilege(ctx, user, cal, cleanPath); err != nil {
		if !errors.Is(err, store.ErrNotFound) || legacy == nil || !legacy.EffectivePrivileges().HasAny() {
			return nil, err
		}
	}

	access, err := h.calendarAccessForPath(ctx, user, cal, cleanPath)
	if err != nil {
		return nil, err
	}
	mergeCalendarAccessWithLegacy(access, legacy)
	if !access.Privileges.HasAny() {
		return nil, store.ErrNotFound
	}
	return access, nil
}

func (h *DavServer) requireAnyCalendarPrivilege(ctx context.Context, user *store.User, cal *store.Calendar, cleanPath string) error {
	pc, err := h.calendarPrivilegeContextFor(ctx, user, cal, cleanPath)
	if err != nil {
		return err
	}
	if pc == nil {
		return store.ErrNotFound
	}
	sawForbidden := false
	for _, privilege := range calendarPrivilegeNames {
		allowed, denied := pc.decide(privilege)
		if allowed {
			return nil
		}
		if denied {
			sawForbidden = true
		}
	}
	if sawForbidden {
		return errForbidden
	}
	return store.ErrNotFound
}

func mergeCalendarAccessWithLegacy(access, legacy *store.CalendarAccess) {
	if access == nil {
		return
	}
	if legacy != nil {
		if legacy.Shared {
			access.Shared = true
		}
		if access.OwnerEmail == "" {
			access.OwnerEmail = legacy.OwnerEmail
		}
		if !access.Privileges.HasAny() {
			access.Privileges = legacy.EffectivePrivileges()
			access.PrivilegesResolved = legacy.PrivilegesResolved || legacy.Privileges.HasAny()
		}
	}
	access.Privileges = access.Privileges.Normalized()
	access.Editor = access.Privileges.AllowsEventEditing()
}

func calendarCollectionResourcePath(calendarID int64) string {
	return collectionResourcePath(calendarPrefix, calendarID)
}

// calendarPrivilegeDecisionWithDecider is what decider makes of privilege on
// cal's member resourceName: granted, denied, or unaddressable. Where no entry
// decides it and none names the requester, the stored share decides, as it
// does for a request naming the member (calendarAccessAt).
func calendarPrivilegeDecisionWithDecider(cal *store.CalendarAccess, resourceName, privilege string, decider *batchedObjectACLDecider) memberAccess {
	if cal == nil {
		return memberAccessDenied
	}
	access := decider.decide(resourceName, privilege)
	if access == memberAccessUndecided && decider.hasApplicable(resourceName) {
		return memberAccessDenied
	}
	return calendarAccessWithStoredShare(cal, privilege, access)
}

// calendarCollectionTransferDecision is what decider makes of privilege on
// cal's member resourceName as a member a collection COPY carries along. A
// member with a path of its own is decided as any request naming it is
// (calendarPrivilegeDecisionWithDecider). An unaddressable one is served at no
// URL, but it is still part of the collection's state: RFC 4918 §9.8.3 makes
// a Depth: infinity COPY duplicate every member, so it goes wherever the
// collection does, decided by the collection's entries and stored share, the
// only ones that can name it.
func calendarCollectionTransferDecision(cal *store.CalendarAccess, resourceName, privilege string, decider *batchedObjectACLDecider) memberAccess {
	access := calendarPrivilegeDecisionWithDecider(cal, resourceName, privilege, decider)
	if access != memberAccessUnaddressable {
		return access
	}
	access = decider.decideByCollection(privilege)
	if access == memberAccessUndecided && decider.collectionNamesRequester() {
		return memberAccessDenied
	}
	return calendarAccessWithStoredShare(cal, privilege, access)
}

// calendarAccessWithStoredShare settles an undecided access by what cal's
// stored share allows.
func calendarAccessWithStoredShare(cal *store.CalendarAccess, privilege string, access memberAccess) memberAccess {
	if access != memberAccessUndecided {
		return access
	}
	if cal.EffectivePrivileges().Allows(privilege) {
		return memberAccessGranted
	}
	return memberAccessDenied
}

// prefetchACLEntries loads every entry stored under relevantPaths in one query
// and keys them by the path they are stored under. It reads the entries of
// every principal, as a decision for one resource does: an ACE may name the
// user by any href that denotes it, which only NormalizePrincipalHref matches.
func (h *DavServer) prefetchACLEntries(ctx context.Context, user *store.User, relevantPaths []string) (map[string][]store.ACLEntry, error) {
	if h == nil || h.store == nil || h.store.ACLEntries == nil || user == nil {
		return nil, nil
	}
	entries, err := h.store.ACLEntries.ListByResources(ctx, relevantPaths)
	if err != nil {
		return nil, err
	}
	result := make(map[string][]store.ACLEntry, len(relevantPaths))
	for _, entry := range entries {
		result[entry.ResourcePath] = append(result[entry.ResourcePath], entry)
	}
	for resourcePath := range result {
		acl.SortEntries(result[resourcePath])
	}
	return result, nil
}

// memberAccess is what a batched decision makes of a privilege on one stored
// member of a collection.
type memberAccess uint8

const (
	// memberAccessUndecided: no applicable entry decides the privilege.
	memberAccessUndecided memberAccess = iota
	memberAccessGranted
	memberAccessDenied
	// memberAccessUnaddressable: the member's stored name has no path of its
	// own (addressableMemberName). It is no ACL refusal: the member is served
	// at no URL, so no response, listing or change report names it, for its
	// owner too, and no ACL can have been set at its path. A sync report
	// passes over such a row or its tombstone as if the change had not
	// happened rather than reading it as access revoked.
	memberAccessUnaddressable
)

type batchedObjectACLDecider struct {
	owner                   bool
	principals              map[string]struct{}
	entriesByPath           map[string][]store.ACLEntry
	collectionPath          string
	collectionEntries       []store.ACLEntry
	collectionDecisions     [7]batchedACLDecision
	collectionHasApplicable bool
	hasObjectEntries        bool
}

type batchedACLDecision struct {
	granted    bool
	applicable bool
}

func newBatchedObjectACLDecider(user *store.User, ownerID int64, collectionPath string, entriesByPath map[string][]store.ACLEntry) *batchedObjectACLDecider {
	decider := &batchedObjectACLDecider{
		owner: user != nil && ownerID == user.ID,
		principals: acl.ApplicablePrincipalsFor(user, acl.ResourcePrincipals{
			OwnerHref: acl.PrincipalHref(ownerID),
		}),
		entriesByPath:  entriesByPath,
		collectionPath: cleanDAVPath(collectionPath),
	}
	decider.collectionEntries = entriesByPath[decider.collectionPath]
	decider.collectionHasApplicable = acl.HasApplicablePrincipal(decider.collectionEntries, decider.principals)
	for i, privilege := range calendarPrivilegeNames {
		granted, applicable := acl.DecisionForPrivilege(decider.collectionEntries, decider.principals, privilege)
		decider.collectionDecisions[i] = batchedACLDecision{granted: granted, applicable: applicable}
	}
	for resourcePath, entries := range entriesByPath {
		if resourcePath != decider.collectionPath && len(entries) != 0 {
			decider.hasObjectEntries = true
			break
		}
	}
	return decider
}

// decide is what the entries decide of privilege on the member resourceName:
// its own entries ahead of the collection's, every privilege for the owner,
// and memberAccessUnaddressable for a member served at no URL whatever the
// entries say.
func (d *batchedObjectACLDecider) decide(resourceName, privilege string) memberAccess {
	// A member with no path of its own would be decided by the entries of the
	// resource its path cleans to, so no entry decides it.
	if !addressableMemberName(resourceName) {
		return memberAccessUnaddressable
	}
	if d == nil {
		return memberAccessUndecided
	}
	if d.owner {
		return memberAccessGranted
	}
	if d.hasObjectEntries {
		if objectEntries := d.objectEntries(resourceName); len(objectEntries) != 0 {
			granted, applicable := acl.DecisionThroughLayers(d.principals, privilege, objectEntries, d.collectionEntries)
			return accessFromDecision(granted, applicable)
		}
	}
	return d.decideByCollection(privilege)
}

// decideByCollection is what the collection's own entries decide of
// privilege on any of its members, every privilege for the owner.
func (d *batchedObjectACLDecider) decideByCollection(privilege string) memberAccess {
	if d == nil {
		return memberAccessUndecided
	}
	if d.owner {
		return memberAccessGranted
	}
	decision, ok := d.collectionDecision(privilege)
	if !ok {
		decision.granted, decision.applicable = acl.DecisionForPrivilege(d.collectionEntries, d.principals, privilege)
	}
	return accessFromDecision(decision.granted, decision.applicable)
}

func accessFromDecision(granted, applicable bool) memberAccess {
	switch {
	case !applicable:
		return memberAccessUndecided
	case granted:
		return memberAccessGranted
	default:
		return memberAccessDenied
	}
}

// collectionNamesRequester reports whether some entry of the collection names
// an applicable principal of the requester.
func (d *batchedObjectACLDecider) collectionNamesRequester() bool {
	return d != nil && d.collectionHasApplicable
}

func (d *batchedObjectACLDecider) hasApplicable(resourceName string) bool {
	if d == nil {
		return false
	}
	if !d.hasObjectEntries {
		return d.collectionHasApplicable
	}
	return acl.HasApplicablePrincipal(d.objectEntries(resourceName), d.principals) || d.collectionHasApplicable
}

func (d *batchedObjectACLDecider) collectionDecision(privilege string) (batchedACLDecision, bool) {
	var index int
	switch privilege {
	case "read":
		index = 0
	case "read-free-busy":
		index = 1
	case "write":
		index = 2
	case "write-content":
		index = 3
	case "write-properties":
		index = 4
	case "bind":
		index = 5
	case "unbind":
		index = 6
	default:
		return batchedACLDecision{}, false
	}
	return d.collectionDecisions[index], true
}

// objectEntries returns the ACL of the member resourceName in ACE order.
func (d *batchedObjectACLDecider) objectEntries(resourceName string) []store.ACLEntry {
	return d.entriesByPath[objectStatePath(d.collectionPath, resourceName)]
}

func (h *DavServer) loadCalendar(ctx context.Context, user *store.User, id int64) (*store.CalendarAccess, error) {
	return h.loadCalendarWithAnyPrivilege(ctx, user, id, collectionResourcePath(calendarPrefix, id))
}

// calendarSegmentBinding ranks how a non-numeric collection segment names a
// calendar, strongest first.
type calendarSegmentBinding int

const (
	bindingOwnSlug calendarSegmentBinding = iota
	bindingOwnName
	bindingSharedSlug
	bindingSharedName
	bindingNone
)

func segmentBinding(user *store.User, cal store.CalendarAccess, segment string) calendarSegmentBinding {
	own := user != nil && cal.UserID == user.ID
	switch {
	case cal.Slug != nil && *cal.Slug == strings.ToLower(segment) && own:
		return bindingOwnSlug
	case cal.Name == segment && own:
		return bindingOwnName
	case cal.Slug != nil && *cal.Slug == strings.ToLower(segment):
		return bindingSharedSlug
	case cal.Name == segment:
		return bindingSharedName
	}
	return bindingNone
}

// loadCalendarByName resolves a non-numeric collection segment. A slug is the
// URL a client bound by MKCALENDAR (RFC 4791 §5.3.1), so it outranks any
// display name, and the user's own calendars outrank those shared with them:
// neither a later displayname nor someone else's share can take a URL away
// from the calendar it names. Only two calendars bound equally strongly make
// the segment ambiguous.
func (h *DavServer) loadCalendarByName(ctx context.Context, user *store.User, name string) (*store.CalendarAccess, error) {
	accessible, err := h.accessibleCalendars(ctx, user)
	if err != nil {
		return nil, err
	}
	var match *store.CalendarAccess
	best, ambiguous := bindingNone, false
	for i := range accessible {
		binding := segmentBinding(user, accessible[i], name)
		switch {
		case binding < best:
			copy := accessible[i]
			match, best, ambiguous = &copy, binding, false
		case binding == best && binding != bindingNone:
			ambiguous = true
		}
	}
	if match == nil {
		return nil, store.ErrNotFound
	}
	if ambiguous {
		return nil, errAmbiguousCalendar
	}
	return match, nil
}
