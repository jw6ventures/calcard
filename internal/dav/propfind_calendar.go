package dav

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// calendarResponses appends to res the calendar hierarchy at cleanPath down to
// depth.
func (b *propfindBuild) calendarResponses(ctx context.Context, cleanPath, depth string, res []response) ([]response, error) {
	relPath := strings.Trim(strings.TrimPrefix(cleanPath, calendarPrefix), "/")
	if relPath == "" {
		return b.calendarHomeResponses(ctx, depth, res)
	}
	return b.calendarMemberResponses(ctx, cleanPath, relPath, depth, res)
}

// calendarHomeResponses appends to res the calendar home and, below depth 0, its collections.
func (b *propfindBuild) calendarHomeResponses(ctx context.Context, depth string, res []response) ([]response, error) {
	h, user := b.h, b.user
	base := ensureCollectionHref(calendarPrefix)
	res = h.appendMultistatusResponses(res, []response{collectionResponse(base, "Calendars")})
	if !depthIncludesChildren(depth) || h.multistatusBuildComplete(res) {
		return res, nil
	}
	principalHref := aclutil.PrincipalHref(user.ID)

	birthdayHref := birthdayCalendarHref()
	birthdayState, err := h.readBirthdayCollectionState(ctx, user.ID)
	if err != nil {
		return nil, err
	}
	res = h.appendMultistatusResponses(res, []response{birthdayCalendarCollection(birthdayHref, principalHref, birthdayState)})
	if depth == depthInfinity && !h.multistatusBuildComplete(res) && h.store != nil && h.store.Contacts != nil {
		res, err = b.appendBirthdayMembers(ctx, birthdayHref, res)
		if err != nil {
			return nil, err
		}
	}
	if h.multistatusBuildComplete(res) {
		return res, nil
	}
	cals, err := h.accessibleCalendars(ctx, user)
	if err != nil {
		return nil, err
	}
	return b.appendCalendarCollections(ctx, cals, principalHref, depth, res)
}

// appendCalendarCollections appends to res the collections of cals user may
// read and, at Depth: infinity, their members. Their decisions are readied
// (prepareCalendarListingDecisions) a batch at a time, each no larger than
// the responses the build still has room for, so a listing the limit cuts
// short reads little for the calendars it cannot answer, and one fitting a
// single batch reads the shared calendars' ACLs in one query. A batch that
// answers nothing -- every calendar in it one the user may not read, such as
// one shared for free-busy alone -- leaves that room as it was, so the next
// is twice its size instead: a long run of them costs a few queries, not one
// per calendar.
func (b *propfindBuild) appendCalendarCollections(ctx context.Context, cals []store.CalendarAccess, principalHref, depth string, res []response) ([]response, error) {
	h, user := b.h, b.user
	grownSize := 0
	for start := 0; start < len(cals) && !h.multistatusBuildComplete(res); {
		room := h.multistatusBuildLimit() - len(res)
		batch := cals[start : start+min(len(cals)-start, multistatusPageSize, max(room, grownSize))]
		start += len(batch)
		if err := h.prepareCalendarListingDecisions(ctx, user, batch); err != nil {
			return nil, err
		}
		answeredBefore := len(res)
		for i := range batch {
			if h.multistatusBuildComplete(res) {
				break
			}
			c := &batch[i]
			readable, err := h.canReadCalendarCollection(ctx, user, c)
			if err != nil {
				return nil, err
			}
			if !readable {
				continue
			}
			href := ensureCollectionHref(calendarCollectionResourcePath(c.ID))
			ctag := strconv.FormatInt(c.CTag, 10)
			syncToken := buildSyncToken(syncKindCalendar, c.ID, c.UpdatedAt)
			res = h.appendMultistatusResponses(res, []response{calendarCollectionResponseWithPrivileges(href, c.Name, c.Calendar, principalHref, syncToken, ctag, c.EffectivePrivileges())})
			if depth == depthInfinity && !h.multistatusBuildComplete(res) {
				res, err = b.appendCalendarMembers(ctx, c, href, res)
				if err != nil {
					return nil, err
				}
			}
		}
		grownSize = 0
		if len(res) == answeredBefore {
			grownSize = 2 * len(batch)
		}
	}
	return res, nil
}

// calendarMemberResponses appends to res the collection or member at cleanPath, relPath below the home.
func (b *propfindBuild) calendarMemberResponses(ctx context.Context, cleanPath, relPath, depth string, res []response) ([]response, error) {
	h, user := b.h, b.user
	segments, ok := propfindPathSegments(ctx, cleanPath, relPath)
	if !ok {
		return nil, http.ErrNotSupported
	}
	calID, parseErr := strconv.ParseInt(segments[0], 10, 64)
	if parseErr == nil && calID == birthdayCalendarID && len(segments) == 2 {
		return b.appendBirthdayMember(ctx, cleanPath, segments[1], res)
	}
	if parseErr == nil && calID == birthdayCalendarID {
		href := birthdayCalendarHref()
		principalHref := aclutil.PrincipalHref(user.ID)
		state, err := h.readBirthdayCollectionState(ctx, user.ID)
		if err != nil {
			return nil, err
		}
		res = h.appendMultistatusResponses(res, []response{birthdayCalendarCollection(href, principalHref, state)})
		if depthIncludesChildren(depth) {
			return b.appendBirthdayMembers(ctx, ensureCollectionHref(href), res)
		}
		return res, nil
	}

	var cal *store.CalendarAccess
	var err error
	if parseErr != nil {
		cal, err = h.loadCalendarByName(ctx, user, segments[0])
		if err != nil {
			if errors.Is(err, errAmbiguousCalendar) {
				return nil, errAmbiguousCalendar
			}
			if errors.Is(err, store.ErrNotFound) {
				return nil, http.ErrNotSupported
			}
			return nil, err
		}
	} else {
		cal, err = h.loadDiscoverableCalendar(ctx, user, calID)
		if err != nil {
			return nil, err
		}
	}

	if len(segments) == 2 {
		resourceName, err := h.resolveMemberName(ctx, davPathCalendar, cal.ID, segments[1])
		if err != nil {
			return nil, err
		}
		if resourceName == "" {
			return nil, http.ErrNotSupported
		}
		resourceHref := requestObjectHref(ctx, cleanPath)
		allowed, err := h.canAccessCalendarObject(ctx, user, cal, resourceName, "read")
		if err != nil {
			return nil, err
		}
		if !allowed {
			return append(res, response{Href: resourceHref, Status: httpStatusNotFound}), nil
		}
		event, err := h.propfindCalendarMember(ctx, cal.ID, resourceName, b.dataSent(func(q *propfindPropQuery) bool { return q.CalendarData != nil }))
		if err != nil {
			return nil, err
		}
		if event == nil {
			return append(res, response{Href: resourceHref, Status: httpStatusNotFound}), nil
		}
		return append(res, resourceResponse(resourceHref, etagProp(event.ETag, event.RawICAL, event.LastModified, true))), nil
	}
	readable, err := h.canReadCalendarCollection(ctx, user, cal)
	if err != nil {
		return nil, err
	}
	if !readable {
		return nil, store.ErrNotFound
	}

	href := requestCollectionHref(cleanPath)
	ctag := strconv.FormatInt(cal.CTag, 10)
	syncToken := buildSyncToken(syncKindCalendar, cal.ID, cal.UpdatedAt)
	principalHref := aclutil.PrincipalHref(user.ID)
	res = h.appendMultistatusResponses(res, []response{calendarCollectionResponseWithPrivileges(href, cal.Name, cal.Calendar, principalHref, syncToken, ctag, cal.EffectivePrivileges())})
	if depthIncludesChildren(depth) {
		return b.appendCalendarMembers(ctx, cal, ensureCollectionHref(href), res)
	}
	return res, nil
}

// propfindCalendarMember is the event of calendarID named resourceName, or
// nil, as a PROPFIND answering for it alone reads it: with its body only for
// a build that sends calendar data (dataSent), and otherwise as the metadata
// row appendCalendarMembers lists it by, so an entity tag does not cost the
// body.
func (h *DavServer) propfindCalendarMember(ctx context.Context, calendarID int64, resourceName string, withData bool) (*store.Event, error) {
	if withData {
		return h.store.Events.GetByResourceName(ctx, calendarID, resourceName)
	}
	events, err := h.store.Events.ListMetadataByResourceNames(ctx, calendarID, []string{resourceName})
	if err != nil || len(events) == 0 {
		return nil, err
	}
	return &events[0], nil
}

// appendBirthdayMember appends to res the response for the generated
// birthday member at cleanPath, whose decoded member segment is segment. The
// name resolves as a GET of the path resolves it, and the event is generated
// alone from the one contact it names (birthdayEvent), so it is answered as
// the collection's listing answers it without reading the listing; a name
// generating no event answers 404, as an absent stored member does. A member
// has no children, so Depth: 1 answers the same.
func (b *propfindBuild) appendBirthdayMember(ctx context.Context, cleanPath, segment string, res []response) ([]response, error) {
	name, err := b.h.resolveMemberName(ctx, davPathCalendar, birthdayCalendarID, segment)
	if err != nil {
		return nil, err
	}
	if name == "" {
		return nil, http.ErrNotSupported
	}
	href := requestObjectHref(ctx, cleanPath)
	event, err := b.h.birthdayEvent(ctx, b.user, name)
	if err != nil {
		return nil, err
	}
	if event == nil {
		return append(res, response{Href: href, Status: httpStatusNotFound}), nil
	}
	return append(res, rawCalendarResourceReportResponse(href, *event, calendarDataProjection{})), nil
}

// appendBirthdayMembers appends the generated birthday events, one contact at
// a time (birthdaySource), finishing them a page at a time. A candidate walk
// that sends calendar data projects the events its visitor keeps alone, as
// it projects the stored members it keeps (projectedCalendarMembers).
func (b *propfindBuild) appendBirthdayMembers(ctx context.Context, baseHref string, res []response) ([]response, error) {
	h := b.h
	contacts, err := h.listBoundedBirthdayContacts(ctx, b.user.ID)
	if err != nil {
		return nil, err
	}
	base := ensureCollectionHref(baseHref)
	var rebuild memberRebuild[store.Event]
	if b.visit != nil && b.dataSent(func(q *propfindPropQuery) bool { return q.CalendarData != nil }) {
		rebuild = projectedCalendarMembers(base, b.projection, b.projectionBudget)
	}
	// page holds the events generated since the last flush, which close the
	// batch it visits.
	var page []store.Event
	flush := func() error {
		if rebuild != nil {
			batch := res[b.finished:]
			b.bodies = generatedCandidateBodies(rebuild, page, batch, len(batch)-len(page))
		}
		err := b.flush(ctx, res)
		b.bodies, page = nil, nil
		return err
	}
	source := birthdaySource{contacts: contacts, year: birthdayGenerationYear()}
	err = source.each(ctx, func(event store.Event) error {
		if h.multistatusBuildComplete(res) {
			return errBirthdayMembersComplete
		}
		res = append(res, rawCalendarResourceReportResponse(calendarObjectHref(base, eventResourceName(event)), event, calendarDataProjection{}))
		if rebuild != nil {
			page = append(page, event)
		}
		if len(res)-b.finished >= multistatusPageSize {
			return flush()
		}
		return nil
	})
	if err != nil && !errors.Is(err, errBirthdayMembersComplete) {
		return nil, err
	}
	return res, flush()
}

// errBirthdayMembersComplete stops generating birthday members once the
// build holds as many responses as the answer may.
var errBirthdayMembersComplete = errors.New("birthday members complete")

func (h *DavServer) canReadCalendarCollection(ctx context.Context, user *store.User, cal *store.CalendarAccess) (bool, error) {
	if cal == nil {
		return false, nil
	}
	access, err := h.calendarPrivilegeDecision(ctx, user, &cal.Calendar, calendarCollectionResourcePath(cal.ID), "read")
	if err != nil || access != memberAccessUndecided {
		return access == memberAccessGranted, err
	}
	return cal.EffectivePrivileges().Allows("read"), nil
}

func (h *DavServer) loadDiscoverableCalendar(ctx context.Context, user *store.User, calendarID int64) (*store.CalendarAccess, error) {
	cal, err := h.loadCalendar(ctx, user, calendarID)
	if err == nil {
		return cal, nil
	}
	if !errors.Is(err, store.ErrNotFound) && !errors.Is(err, errForbidden) {
		return nil, err
	}

	calendars, err := h.accessibleCalendars(ctx, user)
	if err != nil {
		return nil, err
	}
	for _, candidate := range calendars {
		if candidate.ID == calendarID {
			matched := candidate
			return &matched, nil
		}
	}
	return nil, store.ErrNotFound
}

// appendCalendarMembers appends the members of cal the user may read, in
// keyset pages of metadata. Their bodies are read only when the selection
// sends calendar data, in batches capped at reportBodyBatchBytes, and each
// page or batch is finished before the next is read.
func (b *propfindBuild) appendCalendarMembers(ctx context.Context, cal *store.CalendarAccess, baseHref string, responses []response) ([]response, error) {
	h := b.h
	kind := h.calendarMemberKind(b.user, cal, "read")
	withData := b.dataSent(func(q *propfindPropQuery) bool { return q.CalendarData != nil })
	build := func(responses []response, events []store.Event) []response {
		return h.appendMultistatusResponses(responses, calendarResourceResponsesFilteredLimit(baseHref, events, calendarDataProjection{}, h.multistatusBuildLimit()-len(responses)))
	}
	var rebuild memberRebuild[store.Event]
	if b.visit != nil && withData {
		// No report that projects here carries a CALDAV:timezone, so RFC 4791
		// §7.3 resolves floating values in each calendar's own zone.
		rebuild = projectedCalendarMembers(baseHref, b.projection.withZone(reportFloatingZone("", cal.Timezone)), b.projectionBudget)
	}
	return appendPropfindMembers(ctx, b, kind, withData, responses, build, rebuild,
		func(ctx context.Context, afterID int64) ([]store.Event, error) {
			return h.store.Events.ListMetadataForCalendarPageAfter(ctx, cal.ID, afterID, multistatusPageSize, store.EventFilter{})
		}, func(e store.Event) int64 { return e.ID })
}

// projectedCalendarMembers answers the calendar members a candidate walk's
// visitor keeps with their calendar data projected through projection. Each
// projection is bounded, as calendarReportResourceResponse bounds it, by what
// budget has left less the data projected before it in the same run, which
// the answer is charged for when the run is finished: one that cannot fit
// stops the walk with errMultistatusTooLarge before more is built. A
// projection that fails otherwise answers its member with a 500 of its own.
func projectedCalendarMembers(baseHref string, projection calendarDataProjection, budget *multistatusByteBudget) memberRebuild[store.Event] {
	return func(_ context.Context, events []store.Event) ([]response, error) {
		responses := make([]response, 0, len(events))
		projected := 0
		for _, event := range events {
			data, err := filterICalendarData(event.RawICAL, projection.withOutputLimit(max(budget.remaining-projected, 1)))
			if errors.Is(err, errMultistatusTooLarge) {
				return nil, err
			}
			responses = append(responses, calendarDataResponse(calendarObjectHref(baseHref, eventResourceName(event)), event, data, err == nil))
			projected += len(data)
		}
		return responses, nil
	}
}
