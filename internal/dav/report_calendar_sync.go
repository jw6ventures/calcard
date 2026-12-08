package dav

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) calendarSyncCollection(ctx context.Context, req calendarReportRequest, report reportRequest) (reportAnswer, error) {
	position, err := parseStoredSyncPosition(report.SyncToken, syncKindCalendar, req.cal.ID)
	if err != nil {
		return reportAnswer{}, err
	}
	if position.fresh {
		position.anchor = req.cal.UpdatedAt
	}
	if !h.syncTokenAnswerable(position.anchor, req.cal.UpdatedAt) {
		return reportAnswer{}, errInvalidSyncToken
	}
	limit, err := h.syncPageLimit(report.SyncLimit)
	if err != nil {
		return reportAnswer{}, err
	}
	answer, err := h.fitSyncPage(limit, func(limit int) ([]response, string, error) {
		return h.calendarSyncPage(ctx, req, report, position, limit)
	})
	if err != nil {
		return reportAnswer{}, err
	}
	if !h.syncTokenAnswerable(position.anchor, req.cal.UpdatedAt) {
		return reportAnswer{}, errInvalidSyncToken
	}
	return answer, nil
}

// calendarSyncPage reports up to limit changes of the calendar's change stream
// after position. A page that leaves changes unreported is truncated under RFC
// 6578 §3.6, with a token resuming after its last change; one that reaches the
// end of the stream carries the collection's own token.
//
// A member, or a tombstone, whose name has no path of its own
// (addressableMemberName) is passed over: no href can name it, so the page
// neither lists it nor reports it removed, and the cursor still moves past it.
func (h *DavServer) calendarSyncPage(ctx context.Context, req calendarReportRequest, report reportRequest, position syncPosition, limit int) ([]response, string, error) {
	page, err := h.store.Events.ListChangesAfter(ctx, req.cal.ID, position.after, !position.fresh, limit)
	if err != nil {
		return nil, "", fmt.Errorf("failed to list changes: %w", err)
	}
	members := addressableMembers(page.Members, eventResourceName)
	kind := h.calendarMemberKind(req.user, req.cal)
	readable, access, err := kind.readable(ctx, members)
	if err != nil {
		return nil, "", err
	}

	collectionHref := ensureCollectionHref(req.collectionPath)
	syncToken := buildSyncToken(syncKindCalendar, req.cal.ID, req.cal.UpdatedAt)
	selector := propertySelector{Prop: report.Prop}
	out := h.newReportResponseBuilder(h.newReportResponseFinisher(req.user, selector, req.projection.requested(), nil, true))
	if !page.More {
		collection := calendarCollectionResponseWithPrivileges(collectionHref, req.cal.Name, req.cal.Calendar, req.principalHref, syncToken, strconv.FormatInt(req.cal.CTag, 10), req.cal.EffectivePrivileges())
		if err := out.add(ctx, []response{collection}); err != nil && !errors.Is(err, errMultistatusTooLarge) {
			return nil, "", err
		}
	}
	// The page's members are read without their objects. Their responses are
	// built and kept one at a time -- the objects read in bounded batches when
	// calendar data is sent -- only while what they carry fits the
	// multistatus ceiling: a page whose responses pass it cannot be encoded
	// whatever follows, so fitSyncPage reads a smaller one, scaled by the
	// leading responses that fitted, and the rest of this page is never read
	// or projected.
	if err := h.addCalendarSyncMembers(ctx, req, kind, out, collectionHref, readable, calendarDataSent(selector, req.projection)); err != nil {
		return nil, "", err
	}
	if out.overflowed {
		return nil, "", &syncPageOverflow{fitted: len(out.responses)}
	}
	responses := out.responses

	// A member the requester can no longer read is reported removed, so a
	// client that holds it drops it. A first page reports no removals: the
	// client holds nothing yet.
	removed := make(map[string]struct{}, len(page.Removals))
	report404 := func(name string) {
		href := calendarObjectHref(collectionHref, name)
		if _, ok := removed[href]; ok {
			return
		}
		removed[href] = struct{}{}
		responses = append(responses, deletedResponse(href))
	}
	if !position.fresh {
		for i, event := range members {
			if access[i] != memberAccessGranted {
				report404(eventResourceName(event))
			}
		}
	}
	for _, tombstone := range page.Removals {
		if name := deletedResourceName(tombstone); addressableMemberName(name) {
			report404(name)
		}
	}

	if page.More {
		responses = append(responses, syncTruncationMarker(collectionHref))
		syncToken = buildSyncPageToken(syncKindCalendar, req.cal.ID, position, page.Last)
	}
	return responses, syncToken, nil
}

// addCalendarSyncMembers adds the responses of a sync page's readable members
// to out until the multistatus ceiling is passed. The request's snapshot
// holds every member the change stream listed, so none is ever omitted: a
// member the body read cannot find fails the page rather than letting its
// token advance past a change the client never saw (RFC 6578 §3.4, §3.6).
// Only unaddressable rows were passed over, by calendarSyncPage.
func (h *DavServer) addCalendarSyncMembers(ctx context.Context, req calendarReportRequest, kind memberKind[store.Event], out *reportResponseBuilder, collectionHref string, members []reportMember[store.Event], dataSent bool) error {
	href := func(event store.Event) string { return calendarObjectHref(collectionHref, eventResourceName(event)) }
	if !dataSent {
		for start := 0; start < len(members) && !out.overflowed; start += multistatusPageSize {
			batch := members[start:min(start+multistatusPageSize, len(members))]
			built := make([]response, len(batch))
			for i, member := range batch {
				built[i] = resourceResponse(href(member.row), etagProp(member.row.ETag, "", true))
			}
			if err := out.add(ctx, built); err != nil && !errors.Is(err, errMultistatusTooLarge) {
				return err
			}
		}
		return nil
	}
	bodies := newMemberBodyStream(kind, members, h.reportBodyBatchBytes())
	for !bodies.done() && !out.overflowed {
		outcomes, err := bodies.read(ctx)
		if err != nil {
			return err
		}
		if err := putCalendarResources(ctx, out, foundRows(outcomes), href, req.projection, true); err != nil {
			return err
		}
	}
	return nil
}
