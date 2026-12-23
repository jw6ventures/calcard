package dav

import (
	"context"
	"errors"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) getCalendar(ctx context.Context, id int64) (*store.Calendar, error) {
	if h.store == nil || h.store.Calendars == nil {
		return nil, store.ErrNotFound
	}
	state := davRequestStateFromContext(ctx)
	if calendar, ok := state.calendar(id); ok {
		return calendar, nil
	}
	cal, err := h.store.Calendars.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if cal == nil {
		return nil, store.ErrNotFound
	}
	state.putCalendar(cal)
	return cal, nil
}

func (h *DavServer) accessibleCalendars(ctx context.Context, user *store.User) ([]store.CalendarAccess, error) {
	if h.store == nil || h.store.Calendars == nil || user == nil {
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

// prepareCalendarListingDecisions readies the privilege decisions a listing
// of cals, as accessibleCalendars returned them to user, makes on each
// calendar: it memoizes each one's access as storedCalendarAccess's, and reads
// the ACLs of the calendars shared with user in one query where each decision
// would read its own. Calendars.ListAccessible answers each calendar it lists
// as Calendars.GetAccessible does, the same columns of the same predicates, so
// it may only be called where the two would read the same state: a read
// request, whose reads share one snapshot. A write request resolves names
// through accessibleCalendars before its ACL guard, and must read a sharee's
// access after it (calendarMemberWriteGuard).
func (h *DavServer) prepareCalendarListingDecisions(ctx context.Context, user *store.User, cals []store.CalendarAccess) error {
	if user == nil {
		return nil
	}
	state := davRequestStateFromContext(ctx)
	shared := make([]string, 0, len(cals))
	for i := range cals {
		key := calendarAccessKey{calendarID: cals[i].ID, userID: user.ID}
		if _, memoized := state.memoizedCalendarAccess(key); !memoized {
			state.memoizeCalendarAccess(key, &cals[i])
		}
		if cals[i].UserID != user.ID {
			shared = append(shared, calendarCollectionResourcePath(cals[i].ID))
		}
	}
	return h.cacheACLEntries(ctx, shared)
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

func (h *DavServer) calendarPrivilegeDecision(ctx context.Context, user *store.User, cal *store.Calendar, cleanPath, privilege string) (memberAccess, error) {
	pc, err := h.calendarPrivilegeContextFor(ctx, user, cal, cleanPath)
	return pc.decide(privilege), err
}

func (h *DavServer) requireCalendarPrivilege(ctx context.Context, user *store.User, cal *store.Calendar, cleanPath, privilege string) error {
	return requirePrivilegeDecision(h.calendarPrivilegeDecision(ctx, user, cal, cleanPath, privilege))
}

// requireCalendarPrivilegeAt is requireCalendarPrivilege at the canonical
// decisionPath.
func (h *DavServer) requireCalendarPrivilegeAt(ctx context.Context, user *store.User, cal *store.Calendar, decisionPath, privilege string) error {
	pc, err := h.calendarPrivilegeContextAt(ctx, user, cal, decisionPath)
	return requirePrivilegeDecision(pc.decide(privilege), err)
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
func calendarAccessFromContext(user *store.User, cal *store.Calendar, pc *privilegeContext) *store.CalendarAccess {
	privileges := store.CalendarPrivileges{}
	for _, name := range acl.CalendarPrivilegeNames {
		if pc.decide(name) == memberAccessGranted {
			setCalendarPrivilege(&privileges, name)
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
// so a request reads it once however many members it decides. The calendar
// row it carries is the one GetByID reads, so getCalendar serves it from then
// on rather than reading it again.
func (h *DavServer) storedCalendarAccess(ctx context.Context, user *store.User, id int64) (*store.CalendarAccess, error) {
	if user == nil || h.store == nil || h.store.Calendars == nil {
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
	if access != nil {
		state.putCalendar(&access.Calendar)
	}
	return access, nil
}

func (h *DavServer) loadCalendarWithPrivilege(ctx context.Context, user *store.User, id int64, cleanPath, privilege string) (*store.CalendarAccess, error) {
	legacy, cal, err := h.calendarForPrivilegeDecision(ctx, user, id)
	if err != nil {
		return nil, err
	}
	decisionPath, err := h.collectionDecisionPath(ctx, user, calendarPrefix, id, cleanPath)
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
	if err := requirePrivilegeDecision(pc.decide(privilege), nil); err != nil {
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

func (h *DavServer) loadCalendarWithAnyPrivilege(ctx context.Context, user *store.User, id int64, cleanPath string) (*store.CalendarAccess, error) {
	legacy, cal, err := h.calendarForPrivilegeDecision(ctx, user, id)
	if err != nil {
		return nil, err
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
	return requireAnyPrivilege(h.calendarPrivilegeContextFor(ctx, user, cal, cleanPath))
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

// calendarCollectionTransferDecision is what decider makes of privilege on a
// calendar member resourceName as a member a collection COPY carries along,
// p being the calendar's memberPolicy. A member with a path of its own is
// decided as any request naming it is (batchedObjectACLDecider.member). An
// unaddressable one is served at no URL, but it is still part of the
// collection's state: RFC 4918 §9.8.3 makes a Depth: infinity COPY duplicate
// every member, so it goes wherever the collection does, decided by the
// collection's entries and stored share, the only ones that can name it.
func calendarCollectionTransferDecision(p memberPolicy, resourceName, privilege string, decider *batchedObjectACLDecider) memberAccess {
	access := decider.member(p, resourceName, privilege)
	if access != memberAccessUnaddressable {
		return access
	}
	return decider.collectionMember(p, privilege)
}

func (h *DavServer) loadCalendar(ctx context.Context, user *store.User, id int64) (*store.CalendarAccess, error) {
	return h.loadCalendarWithAnyPrivilege(ctx, user, id, collectionResourcePath(calendarPrefix, id))
}

// loadCalendarByName resolves a non-numeric collection segment by the
// ranking store.BindCalendarSegment gives each calendar user can reach, which
// the store resolves it by again for a write relying on it: neither a later
// displayname nor someone else's share can take a URL away from the calendar
// it names. Only two calendars bound equally strongly make the segment
// ambiguous.
func (h *DavServer) loadCalendarByName(ctx context.Context, user *store.User, name string) (*store.CalendarAccess, error) {
	accessible, err := h.accessibleCalendars(ctx, user)
	if err != nil {
		return nil, err
	}
	return calendarBoundBy(accessible, user, name)
}

// calendarBoundBy is the calendar of accessible, those user can access, that
// the collection segment name binds.
func calendarBoundBy(accessible []store.CalendarAccess, user *store.User, name string) (*store.CalendarAccess, error) {
	var match *store.CalendarAccess
	best, ambiguous := store.CalendarUnbound, false
	for i := range accessible {
		own := user != nil && accessible[i].UserID == user.ID
		binding := store.BindCalendarSegment(own, accessible[i].Slug, accessible[i].Name, name)
		switch {
		case binding < best:
			candidate := accessible[i]
			match, best, ambiguous = &candidate, binding, false
		case binding == best && binding != store.CalendarUnbound:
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
